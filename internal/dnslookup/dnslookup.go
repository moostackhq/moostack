// Package dnslookup resolves hostnames against authoritative public DNS
// servers without relying on recursive negative caches, with fallbacks for
// port-53 firewalls and private or split-horizon networks.
package dnslookup

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

const (
	maxReferrals         = 16
	maxNSDepth           = 4
	maxCNAMEHops         = 10
	maxRootProbesV4      = 3
	maxRootProbesV6      = 1
	maxDelegationServers = 4
)

// ErrNotFound reports that a hostname has no address records.
var ErrNotFound = errors.New("no such host")

// NSAnswer is what one authoritative nameserver returned for a hostname.
type NSAnswer struct {
	Nameserver string
	Addresses  []netip.Addr
	CNAME      string
	Referral   string
	NotFound   bool
}

func (a NSAnswer) equal(b NSAnswer) bool {
	return a.NotFound == b.NotFound &&
		a.CNAME == b.CNAME &&
		a.Referral == b.Referral &&
		slices.Equal(a.Addresses, b.Addresses)
}

func (a NSAnswer) summary() string {
	switch {
	case len(a.Addresses) > 0:
		parts := make([]string, len(a.Addresses))
		for i, addr := range a.Addresses {
			parts[i] = addr.String()
		}
		return strings.Join(parts, ", ")
	case a.CNAME != "":
		return "CNAME " + trimDot(a.CNAME)
	case a.Referral != "":
		return "delegates " + trimDot(a.Referral)
	default:
		return "not found"
	}
}

// DisagreementError reports that responding authoritative nameservers returned
// conflicting answers, indicating DNS propagation is still in progress.
type DisagreementError struct {
	Host    string
	Answers []NSAnswer
}

func (e *DisagreementError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "authoritative nameservers disagree on %s (DNS propagation may still be in progress; wait a moment and run again):", e.Host)
	for _, a := range e.Answers {
		fmt.Fprintf(&b, "\n  %s: %s", a.Nameserver, a.summary())
	}
	return b.String()
}

// DefaultResolver is the default cache-bypassing resolver.
var DefaultResolver = &Resolver{}

// Resolver resolves hostnames by walking delegation top-down from IANA root
// hints, falling back to DNS-over-HTTPS when port 53 is unreachable and to the
// system resolver for private or split-horizon names.
type Resolver struct {
	Roots        []netip.Addr
	Exchange     func(ctx context.Context, server netip.Addr, query dnsmessage.Message) (dnsmessage.Message, error)
	DoHEndpoints []string
	DoHClient    *http.Client
	LocalLookup  func(ctx context.Context, host string) ([]netip.Addr, error)
	QueryTimeout time.Duration
}

// Options configures a single Lookup call.
type Options struct {
	PrivateOnly bool
}

type nameserver struct {
	name  string
	addrs []netip.Addr
}

// Lookup resolves host to IPv4 and IPv6 addresses.
func (r *Resolver) Lookup(ctx context.Context, host string, opts Options) ([]netip.Addr, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	qname, err := canonicalName(host)
	if err != nil {
		return nil, err
	}
	trimmed := trimDot(qname)
	if opts.PrivateOnly {
		return r.lookupPrivateFirst(ctx, trimmed, qname)
	}
	addrs, err := r.lookupPublic(ctx, qname)
	if err == nil {
		return addrs, nil
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if errors.Is(err, ErrNotFound) || isTransportError(err) {
		return r.fallbackLocal(ctx, trimmed, err)
	}
	return nil, err
}

func (r *Resolver) fallbackLocal(ctx context.Context, host string, pubErr error) ([]netip.Addr, error) {
	localAddrs, localErr := r.localLookup(ctx, host)
	if localErr == nil && len(localAddrs) > 0 {
		return localAddrs, nil
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if errors.Is(pubErr, ErrNotFound) || isNotFoundError(localErr) {
		return nil, ErrNotFound
	}
	if localErr != nil {
		return nil, localErr
	}
	return nil, pubErr
}

func (r *Resolver) lookupPrivateFirst(ctx context.Context, host, qname string) ([]netip.Addr, error) {
	localAddrs, localErr := r.localLookup(ctx, host)
	if localErr == nil && len(localAddrs) > 0 {
		return localAddrs, nil
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	addrs, pubErr := r.lookupPublic(ctx, qname)
	if pubErr == nil && len(addrs) > 0 {
		return addrs, nil
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if errors.Is(pubErr, ErrNotFound) {
		return nil, ErrNotFound
	}
	if isTransportError(pubErr) && (localErr == nil || isNotFoundError(localErr)) {
		return nil, ErrNotFound
	}
	if pubErr != nil {
		return nil, pubErr
	}
	return nil, ErrNotFound
}

func (r *Resolver) localLookup(ctx context.Context, host string) ([]netip.Addr, error) {
	var addrs []netip.Addr
	var err error
	if r.LocalLookup != nil {
		addrs, err = r.LocalLookup(ctx, host)
	} else {
		addrs, err = net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	}
	if err != nil {
		return nil, err
	}
	return normalizeAddrs(addrs), nil
}

func isNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrNotFound) {
		return true
	}
	var dnsErr *net.DNSError
	return errors.As(err, &dnsErr) && dnsErr.IsNotFound
}

func (r *Resolver) lookupPublic(ctx context.Context, qname string) ([]netip.Addr, error) {
	addrs, err := r.lookupAuthoritative(ctx, qname, nil)
	if err == nil {
		return addrs, nil
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if isTransportError(err) {
		return r.lookupDoH(ctx, qname)
	}
	return nil, err
}

func canonicalName(host string) (string, error) {
	h := strings.TrimSpace(host)
	if h == "" {
		return "", errors.New("empty hostname")
	}
	if !strings.HasSuffix(h, ".") {
		h += "."
	}
	h = strings.ToLower(h)
	if _, err := dnsmessage.NewName(h); err != nil {
		return "", fmt.Errorf("invalid hostname %q: %w", host, err)
	}
	return h, nil
}

func trimDot(name string) string {
	return strings.TrimSuffix(name, ".")
}

func rrName(rr dnsmessage.Resource) string {
	return strings.ToLower(rr.Header.Name.String())
}

func (r *Resolver) roots() []nameserver {
	if len(r.Roots) > 0 {
		out := make([]nameserver, len(r.Roots))
		for i, a := range r.Roots {
			out[i] = nameserver{name: a.String(), addrs: []netip.Addr{a.Unmap()}}
		}
		return out
	}
	var v4, v6 []netip.Addr
	for _, a := range defaultRoots {
		if a.Is4() {
			v4 = append(v4, a)
		} else {
			v6 = append(v6, a)
		}
	}
	var selected []netip.Addr
	if len(v4) > 0 {
		start := rand.IntN(len(v4))
		for i := 0; i < min(maxRootProbesV4, len(v4)); i++ {
			selected = append(selected, v4[(start+i)%len(v4)])
		}
	}
	if len(v6) > 0 {
		start := rand.IntN(len(v6))
		for i := 0; i < min(maxRootProbesV6, len(v6)); i++ {
			selected = append(selected, v6[(start+i)%len(v6)])
		}
	}
	out := make([]nameserver, len(selected))
	for i, a := range selected {
		out[i] = nameserver{name: a.String(), addrs: []netip.Addr{a}}
	}
	return out
}

func newQuery(qname string, qtype dnsmessage.Type, rd bool) dnsmessage.Message {
	var id uint16
	if !rd {
		id = uint16(rand.Uint32())
	}
	return dnsmessage.Message{
		Header: dnsmessage.Header{
			ID:               id,
			RecursionDesired: rd,
		},
		Questions: []dnsmessage.Question{{
			Name:  dnsmessage.MustNewName(qname),
			Type:  qtype,
			Class: dnsmessage.ClassINET,
		}},
		Additionals: []dnsmessage.Resource{{
			Header: dnsmessage.ResourceHeader{
				Name:  dnsmessage.MustNewName("."),
				Type:  dnsmessage.TypeOPT,
				Class: 1232,
			},
			Body: &dnsmessage.OPTResource{},
		}},
	}
}

func (r *Resolver) queryTimeout() time.Duration {
	if r.QueryTimeout > 0 {
		return r.QueryTimeout
	}
	return defaultQueryTimeout
}

func (r *Resolver) exchange(ctx context.Context, server netip.Addr, query dnsmessage.Message) (dnsmessage.Message, error) {
	if r.Exchange != nil {
		resp, err := r.Exchange(ctx, server, query)
		if err != nil {
			return dnsmessage.Message{}, &transportError{err: err}
		}
		return resp, nil
	}
	return exchangeWithTimeout(ctx, netip.AddrPortFrom(server, 53), query, r.queryTimeout())
}

func (r *Resolver) lookupAuthoritative(ctx context.Context, qname string, resolvingNS []string) ([]netip.Addr, error) {
	seen := []string{qname}
	cur := qname

	for hop := 0; hop <= maxCNAMEHops; hop++ {
		ans, err := r.lookupSingleAuthoritative(ctx, cur, resolvingNS)
		if err != nil {
			return nil, err
		}
		if ans.NotFound {
			return nil, ErrNotFound
		}
		if len(ans.Addresses) > 0 {
			return ans.Addresses, nil
		}
		if ans.CNAME != "" {
			if slices.Contains(seen, ans.CNAME) {
				return nil, fmt.Errorf("CNAME cycle resolving %s at %s", trimDot(qname), trimDot(ans.CNAME))
			}
			if hop == maxCNAMEHops {
				return nil, fmt.Errorf("too many CNAME hops resolving %s", trimDot(qname))
			}
			seen = append(seen, ans.CNAME)
			cur = ans.CNAME
			continue
		}
		return nil, ErrNotFound
	}
	return nil, fmt.Errorf("too many CNAME hops resolving %s", trimDot(qname))
}

func (r *Resolver) walkToZone(ctx context.Context, qname string, resolvingNS []string) (zone string, servers []nameserver, resp dnsmessage.Message, err error) {
	zone = "."
	servers = r.roots()

	for step := 0; step < maxReferrals; step++ {
		resp, err = r.queryAny(ctx, servers, qname, dnsmessage.TypeA)
		if err != nil {
			return "", nil, dnsmessage.Message{}, err
		}
		if nextZone, nsNames, glue, ok := parseReferral(zone, qname, resp); ok {
			nextServers, err := r.resolveNameservers(ctx, nextZone, nsNames, glue, resolvingNS)
			if err != nil {
				return "", nil, dnsmessage.Message{}, err
			}
			zone = nextZone
			servers = nextServers
			continue
		}
		return zone, servers, resp, nil
	}
	return "", nil, dnsmessage.Message{}, fmt.Errorf("too many referrals resolving %s", trimDot(qname))
}

func (r *Resolver) lookupSingleAuthoritative(ctx context.Context, qname string, resolvingNS []string) (NSAnswer, error) {
	zone, servers, resp, err := r.walkToZone(ctx, qname, resolvingNS)
	if err != nil {
		return NSAnswer{}, err
	}
	if zone == "." && resp.Header.RCode == dnsmessage.RCodeNameError {
		return NSAnswer{NotFound: true}, nil
	}
	return r.queryAllAuthoritative(ctx, zone, servers, qname)
}

func (r *Resolver) queryAllAuthoritative(ctx context.Context, zone string, servers []nameserver, qname string) (NSAnswer, error) {
	type result struct {
		ans NSAnswer
		err error
	}
	results := make([]result, len(servers))
	var wg sync.WaitGroup
	for i, ns := range servers {
		wg.Add(1)
		go func(idx int, server nameserver) {
			defer wg.Done()
			ans, err := r.queryNSAnswer(ctx, zone, server, qname)
			results[idx] = result{ans: ans, err: err}
		}(i, ns)
	}
	wg.Wait()

	var answered []NSAnswer
	var lastErr, nonTransportErr error
	for _, res := range results {
		if res.err != nil {
			lastErr = res.err
			if !isTransportError(res.err) {
				nonTransportErr = res.err
			}
			continue
		}
		answered = append(answered, res.ans)
	}
	if len(answered) == 0 {
		if nonTransportErr != nil {
			return NSAnswer{}, nonTransportErr
		}
		if lastErr != nil {
			return NSAnswer{}, lastErr
		}
		return NSAnswer{}, fmt.Errorf("no authoritative nameservers answered for %s", trimDot(qname))
	}
	slices.SortFunc(answered, func(a, b NSAnswer) int {
		return strings.Compare(a.Nameserver, b.Nameserver)
	})
	first := answered[0]
	for _, other := range answered[1:] {
		if !first.equal(other) {
			return NSAnswer{}, &DisagreementError{
				Host:    trimDot(qname),
				Answers: answered,
			}
		}
	}
	return first, nil
}

func queryAddrPairResponses(query func(dnsmessage.Type) (dnsmessage.Message, error)) ([]dnsmessage.Resource, error) {
	aResp, aErr := query(dnsmessage.TypeA)
	aaaaResp, aaaaErr := query(dnsmessage.TypeAAAA)
	if aErr != nil && aaaaErr != nil {
		if !isTransportError(aErr) {
			return nil, aErr
		}
		if !isTransportError(aaaaErr) {
			return nil, aaaaErr
		}
		return nil, aErr
	}
	var combined []dnsmessage.Resource
	if aErr == nil && aResp.Header.RCode == dnsmessage.RCodeSuccess {
		combined = append(combined, aResp.Answers...)
	}
	if aaaaErr == nil && aaaaResp.Header.RCode == dnsmessage.RCodeSuccess {
		combined = append(combined, aaaaResp.Answers...)
	}
	return combined, nil
}

func (r *Resolver) queryNSAnswer(ctx context.Context, zone string, ns nameserver, qname string) (NSAnswer, error) {
	aResp, aErr := r.queryOneNS(ctx, ns, qname, dnsmessage.TypeA)
	aaaaResp, aaaaErr := r.queryOneNS(ctx, ns, qname, dnsmessage.TypeAAAA)
	if aErr != nil && aaaaErr != nil {
		if !isTransportError(aErr) {
			return NSAnswer{}, aErr
		}
		if !isTransportError(aaaaErr) {
			return NSAnswer{}, aaaaErr
		}
		return NSAnswer{}, aErr
	}
	name := trimDot(ns.name)
	if aErr == nil {
		if childZone, _, _, ok := parseReferral(zone, qname, aResp); ok {
			return NSAnswer{Nameserver: name, Referral: childZone}, nil
		}
	}
	if aaaaErr == nil {
		if childZone, _, _, ok := parseReferral(zone, qname, aaaaResp); ok {
			return NSAnswer{Nameserver: name, Referral: childZone}, nil
		}
	}
	var combined []dnsmessage.Resource
	if aErr == nil && aResp.Header.RCode == dnsmessage.RCodeSuccess {
		combined = append(combined, aResp.Answers...)
	}
	if aaaaErr == nil && aaaaResp.Header.RCode == dnsmessage.RCodeSuccess {
		combined = append(combined, aaaaResp.Answers...)
	}
	if next, ok := directCNAME(combined, qname); ok {
		return NSAnswer{Nameserver: name, CNAME: next}, nil
	}
	addrs := normalizeAddrs(extractAddrs(combined, qname))
	return NSAnswer{
		Nameserver: name,
		Addresses:  addrs,
		NotFound:   len(addrs) == 0,
	}, nil
}

func directCNAME(rrs []dnsmessage.Resource, qname string) (string, bool) {
	for _, rr := range rrs {
		if rr.Header.Type != dnsmessage.TypeCNAME || rrName(rr) != qname {
			continue
		}
		if body, ok := rr.Body.(*dnsmessage.CNAMEResource); ok {
			return strings.ToLower(body.CNAME.String()), true
		}
	}
	return "", false
}

func followCNAMEs(rrs []dnsmessage.Resource, qname string) (target string, followed bool, err error) {
	cur := qname
	seen := []string{cur}
	for hop := 0; hop <= maxCNAMEHops; hop++ {
		next, ok := directCNAME(rrs, cur)
		if !ok {
			return cur, followed, nil
		}
		if slices.Contains(seen, next) {
			return "", true, fmt.Errorf("CNAME cycle resolving %s at %s", trimDot(qname), trimDot(next))
		}
		if hop == maxCNAMEHops {
			return "", true, fmt.Errorf("too many CNAME hops resolving %s", trimDot(qname))
		}
		seen = append(seen, next)
		cur = next
		followed = true
	}
	return cur, followed, nil
}

func (r *Resolver) queryOneNS(ctx context.Context, ns nameserver, qname string, qtype dnsmessage.Type) (dnsmessage.Message, error) {
	var lastErr error
	for _, addr := range ns.addrs {
		resp, err := r.exchange(ctx, addr, newQuery(qname, qtype, false))
		if err != nil {
			lastErr = err
			continue
		}
		if resp.Header.RCode != dnsmessage.RCodeSuccess && resp.Header.RCode != dnsmessage.RCodeNameError {
			lastErr = fmt.Errorf("server %s returned %s", ns.name, resp.Header.RCode)
			continue
		}
		return resp, nil
	}
	if lastErr != nil {
		return dnsmessage.Message{}, lastErr
	}
	return dnsmessage.Message{}, fmt.Errorf("no addresses for nameserver %s", ns.name)
}

func (r *Resolver) resolveNameservers(ctx context.Context, zone string, nsNames []string, glue map[string][]netip.Addr, resolvingNS []string) ([]nameserver, error) {
	out := make([]nameserver, len(nsNames))
	nsErrs := make([]error, len(nsNames))
	var missing []int
	for i, name := range nsNames {
		if addrs := normalizeAddrs(glue[name]); len(addrs) > 0 {
			out[i] = nameserver{name: name, addrs: addrs}
		} else {
			out[i] = nameserver{name: name}
			missing = append(missing, i)
		}
	}
	if len(missing) > 0 && len(resolvingNS) < maxNSDepth {
		var wg sync.WaitGroup
		for _, idx := range missing {
			name := nsNames[idx]
			if isSameOrSubzone(name, zone) || slices.Contains(resolvingNS, name) {
				continue
			}
			wg.Add(1)
			go func(i int, nsName string) {
				defer wg.Done()
				nextChain := append(slices.Clone(resolvingNS), nsName)
				addrs, err := r.lookupNSAddrs(ctx, nsName, nextChain)
				if err == nil && len(addrs) > 0 {
					out[i].addrs = addrs
				} else if err != nil {
					nsErrs[i] = err
				}
			}(idx, name)
		}
		wg.Wait()
	}
	var resolved []nameserver
	for _, ns := range out {
		if len(ns.addrs) > 0 {
			resolved = append(resolved, ns)
		}
	}
	if len(resolved) > 0 {
		return resolved, nil
	}
	var transportErr error
	allTransport := len(missing) > 0
	for _, idx := range missing {
		if nsErrs[idx] == nil || !isTransportError(nsErrs[idx]) {
			allTransport = false
			break
		}
		transportErr = nsErrs[idx]
	}
	if allTransport && transportErr != nil {
		return nil, transportErr
	}
	return nil, fmt.Errorf("no glue or reachable addresses for nameservers of %s", trimDot(zone))
}

func (r *Resolver) lookupNSAddrs(ctx context.Context, nsName string, resolvingNS []string) ([]netip.Addr, error) {
	_, servers, resp, err := r.walkToZone(ctx, nsName, resolvingNS)
	if err != nil {
		return nil, err
	}
	addrs := extractAddrs(resp.Answers, nsName)
	if aaaaResp, err := r.queryAny(ctx, servers, nsName, dnsmessage.TypeAAAA); err == nil {
		addrs = append(addrs, extractAddrs(aaaaResp.Answers, nsName)...)
	}
	if normalized := normalizeAddrs(addrs); len(normalized) > 0 {
		return normalized, nil
	}
	return nil, ErrNotFound
}

func (r *Resolver) queryAny(ctx context.Context, servers []nameserver, qname string, qtype dnsmessage.Type) (dnsmessage.Message, error) {
	var lastErr error
	tried := 0
	for _, ns := range servers {
		if tried >= maxDelegationServers {
			break
		}
		for _, addr := range ns.addrs {
			if ctx.Err() != nil {
				return dnsmessage.Message{}, context.Cause(ctx)
			}
			tried++
			resp, err := r.exchange(ctx, addr, newQuery(qname, qtype, false))
			if err != nil {
				lastErr = err
				if tried >= maxDelegationServers {
					break
				}
				continue
			}
			if resp.Header.RCode != dnsmessage.RCodeSuccess && resp.Header.RCode != dnsmessage.RCodeNameError {
				lastErr = fmt.Errorf("server %s returned %s", ns.name, resp.Header.RCode)
				if tried >= maxDelegationServers {
					break
				}
				continue
			}
			return resp, nil
		}
	}
	if lastErr != nil {
		return dnsmessage.Message{}, lastErr
	}
	return dnsmessage.Message{}, fmt.Errorf("no nameserver addresses for %s", trimDot(qname))
}

func parseReferral(currentZone, qname string, resp dnsmessage.Message) (string, []string, map[string][]netip.Addr, bool) {
	if resp.Header.Authoritative || len(resp.Answers) > 0 || resp.Header.RCode != dnsmessage.RCodeSuccess {
		return "", nil, nil, false
	}
	var zone string
	var nsNames []string
	for _, rr := range resp.Authorities {
		if rr.Header.Type != dnsmessage.TypeNS {
			continue
		}
		nsBody, ok := rr.Body.(*dnsmessage.NSResource)
		if !ok {
			continue
		}
		rrZone := rrName(rr)
		if !isStrictSubzone(rrZone, currentZone) || !isSameOrSubzone(qname, rrZone) {
			continue
		}
		if zone == "" {
			zone = rrZone
		}
		if rrZone != zone {
			continue
		}
		nsName := strings.ToLower(nsBody.NS.String())
		if !slices.Contains(nsNames, nsName) {
			nsNames = append(nsNames, nsName)
		}
	}
	if len(nsNames) == 0 {
		return "", nil, nil, false
	}
	glue := map[string][]netip.Addr{}
	for _, rr := range resp.Additionals {
		if addr, ok := addrFromResource(rr); ok {
			glue[rrName(rr)] = append(glue[rrName(rr)], addr)
		}
	}
	return zone, nsNames, glue, true
}

func isSameOrSubzone(name, zone string) bool {
	if zone == "." {
		return strings.HasSuffix(name, ".")
	}
	return name == zone || strings.HasSuffix(name, "."+zone)
}

func isStrictSubzone(child, parent string) bool {
	if child == parent {
		return false
	}
	if parent == "." {
		return strings.HasSuffix(child, ".") && len(child) > 1
	}
	return strings.HasSuffix(child, "."+parent)
}

func addrFromResource(rr dnsmessage.Resource) (netip.Addr, bool) {
	switch body := rr.Body.(type) {
	case *dnsmessage.AResource:
		return netip.AddrFrom4(body.A), true
	case *dnsmessage.AAAAResource:
		return netip.AddrFrom16(body.AAAA).Unmap(), true
	default:
		return netip.Addr{}, false
	}
}

func extractAddrs(rrs []dnsmessage.Resource, name string) []netip.Addr {
	var out []netip.Addr
	for _, rr := range rrs {
		if rrName(rr) != name {
			continue
		}
		if addr, ok := addrFromResource(rr); ok {
			out = append(out, addr)
		}
	}
	return out
}

func normalizeAddrs(addrs []netip.Addr) []netip.Addr {
	if len(addrs) == 0 {
		return nil
	}
	out := make([]netip.Addr, 0, len(addrs))
	for _, a := range addrs {
		if a.IsValid() {
			out = append(out, a.Unmap())
		}
	}
	slices.SortFunc(out, func(a, b netip.Addr) int {
		if a.Is4() != b.Is4() {
			if a.Is4() {
				return -1
			}
			return 1
		}
		return a.Compare(b)
	})
	return slices.Compact(out)
}
