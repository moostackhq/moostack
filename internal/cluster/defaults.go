package cluster

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	neturl "net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/dnslookup"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/release"
)

const (
	ConsoleRepository = "moostack-system/server"

	zotDirScript           = "mkdir -p " + registry.ZotDir + " && chmod 755 /etc/moostack && chown root:root /etc/moostack " + registry.ZotDir + " && chmod 700 " + registry.ZotDir
	dialTimeout            = 3 * time.Second
	consoleTimeout         = 2 * time.Minute
	maxConsoleTarballBytes = 512 << 20
)

func DefaultRegistry() Registry {
	return defaultRegistry{}
}

type defaultRegistry struct{}

type defaultRegistrySetup struct {
	pki registry.PKI
}

func (defaultRegistry) PrepareInstall(cpAddr netip.Addr) (RegistrySetup, error) {
	pki, err := registry.GeneratePKI(cpAddr)
	if err != nil {
		return nil, err
	}
	return defaultRegistrySetup{pki: pki}, nil
}

func (s defaultRegistrySetup) NodeTLS() *model.RegistryTLS {
	return modelRegistryTLS(s.pki.NodeTLS())
}

func (s defaultRegistrySetup) ServerTLS(cpAddr netip.Addr) *model.ServerRegistryTLS {
	if !cpAddr.IsValid() {
		return nil
	}
	return &model.ServerRegistryTLS{
		Address:   net.JoinHostPort(cpAddr.Unmap().WithZone("").String(), strconv.Itoa(registry.Port)),
		CACert:    bytes.Clone(s.pki.CACert),
		AdminCert: bytes.Clone(s.pki.AdminCert),
		AdminKey:  bytes.Clone(s.pki.AdminKey),
		NodeCert:  bytes.Clone(s.pki.NodeCert),
		NodeKey:   bytes.Clone(s.pki.NodeKey),
	}
}

func (s defaultRegistrySetup) Install(ctx context.Context, cp Host, node Node, zotVersion string) error {
	zotScript, err := registry.ZotScript(zotVersion, node.Architecture, node.PrivateAddress)
	if err != nil {
		return err
	}
	if err := uploadZotPKI(ctx, cp, s.pki); err != nil {
		return err
	}
	_, err = cp.RunStoppable(ctx, zotScript)
	return err
}

func (s defaultRegistrySetup) PushConsole(ctx context.Context, cp Host, node Node, tarballPath string, progress func(complete, total int64)) (string, string, error) {
	return pushConsoleWithTLS(ctx, cp, node, tarballPath, s.pki.AdminTLS(), progress)
}

func (s defaultRegistrySetup) TagConsoleLive(ctx context.Context, cp Host, node Node, digest string) error {
	return tagConsoleWithTLS(ctx, cp, node, digest, s.pki.AdminTLS())
}

func (defaultRegistry) ReadNodeTLS(ctx context.Context, cp Host) (*model.RegistryTLS, error) {
	tlsCfg, err := readRegistryTLS(ctx, cp, registry.ZotNodeCert, registry.ZotNodeKey, "node")
	if err != nil {
		return nil, err
	}
	return modelRegistryTLS(tlsCfg), nil
}

func (defaultRegistry) ReadServerTLS(ctx context.Context, cp Host, cpAddr netip.Addr) (*model.ServerRegistryTLS, error) {
	if !cpAddr.IsValid() {
		return nil, errors.New("control plane address is invalid")
	}
	adminTLS, err := readRegistryTLS(ctx, cp, registry.ZotAdminCert, registry.ZotAdminKey, "admin")
	if err != nil {
		return nil, err
	}
	nodeTLS, err := readRegistryTLS(ctx, cp, registry.ZotNodeCert, registry.ZotNodeKey, "node")
	if err != nil {
		return nil, err
	}
	return &model.ServerRegistryTLS{
		Address:   net.JoinHostPort(cpAddr.Unmap().WithZone("").String(), strconv.Itoa(registry.Port)),
		CACert:    bytes.Clone(adminTLS.CACert),
		AdminCert: bytes.Clone(adminTLS.ClientCert),
		AdminKey:  bytes.Clone(adminTLS.ClientKey),
		NodeCert:  bytes.Clone(nodeTLS.ClientCert),
		NodeKey:   bytes.Clone(nodeTLS.ClientKey),
	}, nil
}

func (defaultRegistry) PushConsole(ctx context.Context, cp Host, node Node, tarballPath string, progress func(complete, total int64)) (string, string, error) {
	adminTLS, err := readRegistryTLS(ctx, cp, registry.ZotAdminCert, registry.ZotAdminKey, "admin")
	if err != nil {
		return "", "", err
	}
	return pushConsoleWithTLS(ctx, cp, node, tarballPath, adminTLS, progress)
}

func (defaultRegistry) TagConsoleLive(ctx context.Context, cp Host, node Node, digest string) error {
	adminTLS, err := readRegistryTLS(ctx, cp, registry.ZotAdminCert, registry.ZotAdminKey, "admin")
	if err != nil {
		return err
	}
	return tagConsoleWithTLS(ctx, cp, node, digest, adminTLS)
}

func (defaultRegistry) Uninstall(ctx context.Context, cp Host) error {
	_, err := cp.Run(ctx, registry.ZotUninstallScript, nil)
	return err
}

func pushConsoleWithTLS(ctx context.Context, cp Host, node Node, tarballPath string, adminTLS registry.TLS, progress func(complete, total int64)) (string, string, error) {
	digest, err := registry.Push(ctx, map[string]string{node.Architecture: tarballPath}, registryAddr(node), ConsoleRepository, cp.DialTCP, adminTLS, progress)
	if err != nil {
		if orchestrator.IsLockLost(ctx, err) {
			return "", "", orchestrator.ErrLockLost
		}
		if ctx.Err() != nil {
			return "", "", context.Cause(ctx)
		}
		return "", "", fmt.Errorf("the console's image: %w", err)
	}
	return digest, registry.Image(ConsoleRepository, digest), nil
}

func tagConsoleWithTLS(ctx context.Context, cp Host, node Node, digest string, adminTLS registry.TLS) error {
	if err := registry.Tag(ctx, registryAddr(node), ConsoleRepository, digest, registry.LiveTag, cp.DialTCP, adminTLS); err != nil {
		if orchestrator.IsLockLost(ctx, err) {
			return orchestrator.ErrLockLost
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("the console's image: %w", err)
	}
	return nil
}

func registryAddr(n Node) string {
	return net.JoinHostPort(n.PrivateAddress.Unmap().WithZone("").String(), strconv.Itoa(registry.Port))
}

func uploadZotPKI(ctx context.Context, host Host, pki registry.PKI) error {
	if _, err := host.Run(ctx, zotDirScript, nil); err != nil {
		return fmt.Errorf("creating %s: %w", registry.ZotDir, err)
	}
	for _, f := range pki.Files() {
		if err := host.Upload(ctx, f.Path, bytes.NewReader(f.Content), 0o600); err != nil {
			return fmt.Errorf("writing %s: %w", f.Path, err)
		}
	}
	return nil
}

func modelRegistryTLS(t registry.TLS) *model.RegistryTLS {
	return &model.RegistryTLS{
		CACert:     bytes.Clone(t.CACert),
		ClientCert: bytes.Clone(t.ClientCert),
		ClientKey:  bytes.Clone(t.ClientKey),
	}
}

func readRegistryTLS(ctx context.Context, cp Host, certPath, keyPath, role string) (registry.TLS, error) {
	ca, err := cp.Run(ctx, "cat "+registry.ZotCACert, nil)
	if err != nil {
		if ctx.Err() != nil {
			return registry.TLS{}, context.Cause(ctx)
		}
		return registry.TLS{}, fmt.Errorf("reading %s on the control plane: %w", registry.ZotCACert, err)
	}
	cert, err := cp.Run(ctx, "cat "+certPath, nil)
	if err != nil {
		if ctx.Err() != nil {
			return registry.TLS{}, context.Cause(ctx)
		}
		return registry.TLS{}, fmt.Errorf("reading %s on the control plane: %w", certPath, err)
	}
	key, err := cp.Run(ctx, "cat "+keyPath, nil)
	if err != nil {
		if ctx.Err() != nil {
			return registry.TLS{}, context.Cause(ctx)
		}
		return registry.TLS{}, fmt.Errorf("reading %s on the control plane: %w", keyPath, err)
	}
	tlsCfg := registry.TLS{
		CACert:     []byte(ca),
		ClientCert: []byte(cert),
		ClientKey:  []byte(key),
	}
	if err := tlsCfg.ValidateRole(role); err != nil {
		return registry.TLS{}, fmt.Errorf("reading registry TLS credentials on the control plane: %w", err)
	}
	return tlsCfg, nil
}

func DefaultConsoleProbe() ConsoleProbe {
	return defaultConsoleProbe{}
}

type defaultConsoleProbe struct{}

func (defaultConsoleProbe) WaitForLogin(ctx context.Context, cp Host, host string, resolved []netip.Addr, onRetry func(err error)) error {
	url := "https://" + host + "/console/login"
	valid := make([]netip.Addr, 0, len(resolved))
	for _, a := range resolved {
		if a.IsValid() {
			valid = append(valid, a.Unmap().WithZone(""))
		}
	}
	if len(valid) == 0 {
		return fmt.Errorf("the console doesn't answer at %s: no valid addresses resolved", url)
	}
	waitCtx, cancel := context.WithTimeout(ctx, consoleTimeout)
	defer cancel()
	client := ingressHTTPClient(waitCtx, cp, valid)
	for last := error(nil); ; {
		err := loginPageAnswers(waitCtx, client, url)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if waitCtx.Err() == nil {
			last = err
			if onRetry != nil {
				onRetry(err)
			}
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-waitCtx.Done():
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			return fmt.Errorf("the console doesn't answer at %s: %w", url, cmp.Or(last, err))
		case <-time.After(2 * time.Second):
		}
	}
}

func ingressHTTPClient(outerCtx context.Context, cp Host, addresses []netip.Addr) *http.Client {
	config := &tls.Config{
		InsecureSkipVerify: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) == 0 || state.PeerCertificates[0].VerifyHostname(state.ServerName) != nil {
				return fmt.Errorf("the certificate served doesn't name %s", state.ServerName)
			}
			if now, leaf := time.Now(), state.PeerCertificates[0]; now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
				return fmt.Errorf("the certificate served for %s is of %s to %s", state.ServerName, leaf.NotBefore.Format(time.DateOnly), leaf.NotAfter.Format(time.DateOnly))
			}
			return nil
		},
	}
	return &http.Client{
		Timeout: 10*time.Second + time.Duration(len(addresses))*dialTimeout,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (conn net.Conn, err error) {
				for _, a := range addresses {
					if outerCtx.Err() != nil {
						return nil, context.Cause(outerCtx)
					}
					if ctx.Err() != nil {
						return nil, context.Cause(ctx)
					}
					if !a.IsValid() {
						continue
					}
					dialing, cancel := context.WithTimeout(ctx, dialTimeout)
					conn, err = cp.DialTCP(dialing, netip.AddrPortFrom(a.Unmap().WithZone(""), 443).String())
					cancel()
					if err == nil {
						return conn, nil
					}
					if outerCtx.Err() != nil {
						return nil, context.Cause(outerCtx)
					}
					if ctx.Err() != nil {
						return nil, context.Cause(ctx)
					}
				}
				if err == nil {
					return nil, errors.New("no valid addresses resolved")
				}
				return nil, err
			},
			TLSClientConfig:   config,
			DisableKeepAlives: true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func loginPageAnswers(ctx context.Context, client *http.Client, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		var failed *neturl.Error
		if errors.As(err, &failed) {
			return failed.Err
		}
		return err
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("it answered %d", res.StatusCode)
	}
	return nil
}

func DefaultDNSResolver() DNSResolver {
	return defaultDNSResolver{}
}

type defaultDNSResolver struct{}

func (defaultDNSResolver) Lookup(ctx context.Context, host string, privateOnly bool) ([]netip.Addr, error) {
	resolved, err := dnslookup.DefaultResolver.Lookup(ctx, host, dnslookup.Options{PrivateOnly: privateOnly})
	out := make([]netip.Addr, len(resolved))
	for i, a := range resolved {
		out[i] = a.Unmap()
	}
	return out, err
}

func DefaultReleaseFetcher() ReleaseFetcher {
	return defaultReleaseFetcher{}
}

type defaultReleaseFetcher struct{}

func isSafeReleaseArch(arch string) bool {
	if arch == "" || len(arch) > 32 {
		return false
	}
	for i := 0; i < len(arch); i++ {
		c := arch[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

type boundedTransport struct {
	base     http.RoundTripper
	maxBytes int64
}

func (t boundedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	res, err := base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if res.ContentLength > t.maxBytes {
		res.Body.Close()
		return nil, fmt.Errorf("response size %d exceeds maximum %d bytes", res.ContentLength, t.maxBytes)
	}
	res.Body = &boundedReadCloser{rc: res.Body, remain: t.maxBytes, maxBytes: t.maxBytes}
	return res, nil
}

type boundedReadCloser struct {
	rc       io.ReadCloser
	remain   int64
	maxBytes int64
}

func (b *boundedReadCloser) Read(p []byte) (int, error) {
	if b.remain <= 0 {
		var probe [1]byte
		n, err := b.rc.Read(probe[:])
		if n > 0 {
			return 0, fmt.Errorf("download exceeds maximum size of %d bytes", b.maxBytes)
		}
		return 0, err
	}
	if int64(len(p)) > b.remain {
		p = p[:b.remain]
	}
	n, err := b.rc.Read(p)
	b.remain -= int64(n)
	return n, err
}

func (b *boundedReadCloser) Close() error {
	return b.rc.Close()
}

type redactedURLError struct {
	msg   string
	cause error
}

func (e redactedURLError) Error() string { return e.msg }
func (e redactedURLError) Unwrap() error { return e.cause }

func redactReleaseURLError(ctx context.Context, rawURL string, err error) error {
	if err == nil {
		return nil
	}
	u, perr := neturl.Parse(rawURL)
	if perr != nil || u.User == nil {
		return err
	}
	msg := err.Error()
	redacted := u.Redacted()
	msg = strings.ReplaceAll(msg, rawURL, redacted)
	if userInfo := u.User.String(); userInfo != "" {
		msg = strings.ReplaceAll(msg, userInfo+"@", u.User.Username()+":xxxxx@")
		if pwd, hasPwd := u.User.Password(); hasPwd && pwd != "" {
			msg = strings.ReplaceAll(msg, pwd, "xxxxx")
		}
	}
	if ctx.Err() != nil {
		return redactedURLError{msg: msg, cause: context.Cause(ctx)}
	}
	return errors.New(msg)
}

func (defaultReleaseFetcher) FetchConsole(ctx context.Context, releaseURL, arch string, progress func(complete, total int64)) (string, func(), error) {
	if !isSafeReleaseArch(arch) {
		return "", func() {}, fmt.Errorf("invalid console architecture %q", arch)
	}
	baseURL := strings.TrimRight(releaseURL, "/")
	tmpDir, err := os.MkdirTemp("", "mooctl-console-")
	if err != nil {
		return "", func() {}, err
	}
	cleanup := func() {
		os.RemoveAll(tmpDir)
	}
	client := &http.Client{
		Timeout:   10 * time.Minute,
		Transport: boundedTransport{base: http.DefaultTransport, maxBytes: maxConsoleTarballBytes},
	}
	tarPath, err := release.Fetch(ctx, client, baseURL, "server-linux-"+arch+".tar", tmpDir, progress)
	if err != nil {
		cleanup()
		return "", func() {}, redactReleaseURLError(ctx, baseURL, err)
	}
	return filepath.Clean(tarPath), cleanup, nil
}

func LookupDomain(ctx context.Context, resolver DNSResolver, domain string, nodes []Node, tell func(Event)) ([]netip.Addr, string, error) {
	return lookupDomain(ctx, resolver, domain, nodes, tell)
}

func lookupDomain(ctx context.Context, resolver DNSResolver, domain string, nodes []Node, tell func(Event)) ([]netip.Addr, string, error) {
	if resolver == nil {
		resolver = DefaultDNSResolver()
	}
	host := clusterdir.ConsoleHost(domain)
	emit(tell, Event{Kind: EventStepStart, Step: StepDNSLookup, Subject: host, Label: "Looking up " + host})
	resolved, err := resolver.Lookup(ctx, host, !HasPublicAddress(nodes))
	valid := make([]netip.Addr, 0, len(resolved))
	for _, a := range resolved {
		if a.IsValid() {
			valid = append(valid, a.Unmap().WithZone(""))
		}
	}
	var dnsErr *net.DNSError
	var disagree *dnslookup.DisagreementError
	switch {
	case ctx.Err() != nil:
		err = context.Cause(ctx)
	case errors.As(err, &disagree):
		err = disagree
	case errors.Is(err, dnslookup.ErrNotFound), errors.As(err, &dnsErr) && dnsErr.IsNotFound, err == nil && len(valid) == 0:
		err = &DNSNotFoundError{Domain: domain, Nodes: nodes}
	case errors.As(err, &dnsErr):
		err = fmt.Errorf("looking up %s: %s", host, dnsErr.Err)
	case err != nil:
		err = fmt.Errorf("looking up %s: %w", host, err)
	}
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepDNSLookup, Subject: host, Err: err})
		return nil, "", err
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepDNSLookup, Subject: host})
	warn := ""
	if !MatchesAnyNode(valid, nodes) {
		warn = "resolved IPs do not match any node's public or private address"
	}
	return valid, warn, nil
}

func IsPEMOptionValue(opt *model.StorageOptionSpec, val string) bool {
	if opt != nil && opt.Kind == model.StorageOptionPEM {
		return true
	}
	return strings.Contains(val, "-----BEGIN ")
}
