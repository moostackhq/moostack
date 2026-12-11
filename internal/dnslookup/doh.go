package dnslookup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"

	"golang.org/x/net/dns/dnsmessage"
)

const (
	dohMediaType   = "application/dns-message"
	maxDoHResponse = 64 << 10
)

var defaultDoHEndpoints = []string{
	"https://1.1.1.1/dns-query",
	"https://8.8.8.8/dns-query",
}

func (r *Resolver) dohEndpoints() []string {
	if len(r.DoHEndpoints) > 0 {
		return r.DoHEndpoints
	}
	return defaultDoHEndpoints
}

func (r *Resolver) dohClient() *http.Client {
	if r.DoHClient != nil {
		return r.DoHClient
	}
	return &http.Client{Timeout: 2 * r.queryTimeout()}
}

func (r *Resolver) lookupDoH(ctx context.Context, qname string) ([]netip.Addr, error) {
	var sawNotFound bool
	var lastErr error

	for _, endpoint := range r.dohEndpoints() {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		addrs, err := r.queryDoHEndpoint(ctx, endpoint, qname)
		if err == nil && len(addrs) > 0 {
			return addrs, nil
		}
		if errors.Is(err, ErrNotFound) || (err == nil && len(addrs) == 0) {
			sawNotFound = true
			continue
		}
		lastErr = err
	}
	if sawNotFound {
		return nil, ErrNotFound
	}
	if lastErr != nil {
		return nil, &transportError{err: lastErr}
	}
	return nil, ErrNotFound
}

func (r *Resolver) queryDoHEndpoint(ctx context.Context, endpoint, qname string) ([]netip.Addr, error) {
	combined, err := queryAddrPairResponses(func(qtype dnsmessage.Type) (dnsmessage.Message, error) {
		return r.exchangeDoH(ctx, endpoint, qname, qtype)
	})
	if err != nil {
		return nil, err
	}
	target, _, err := followCNAMEs(combined, qname)
	if err != nil {
		return nil, err
	}
	addrs := normalizeAddrs(extractAddrs(combined, target))
	if len(addrs) == 0 {
		return nil, ErrNotFound
	}
	return addrs, nil
}

func (r *Resolver) exchangeDoH(ctx context.Context, endpoint, qname string, qtype dnsmessage.Type) (dnsmessage.Message, error) {
	query := newQuery(qname, qtype, true)
	wire, err := query.Pack()
	if err != nil {
		return dnsmessage.Message{}, fmt.Errorf("packing DoH query: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(wire))
	if err != nil {
		return dnsmessage.Message{}, err
	}
	req.Header.Set("Content-Type", dohMediaType)
	req.Header.Set("Accept", dohMediaType)
	res, err := r.dohClient().Do(req)
	if err != nil {
		return dnsmessage.Message{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return dnsmessage.Message{}, fmt.Errorf("DoH %s answered %d", endpoint, res.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, maxDoHResponse))
	if err != nil {
		return dnsmessage.Message{}, err
	}
	var resp dnsmessage.Message
	if err := resp.Unpack(body); err != nil {
		return dnsmessage.Message{}, fmt.Errorf("unpacking DoH response from %s: %w", endpoint, err)
	}
	if resp.Header.RCode != dnsmessage.RCodeSuccess && resp.Header.RCode != dnsmessage.RCodeNameError {
		return dnsmessage.Message{}, fmt.Errorf("DoH %s returned %s", endpoint, resp.Header.RCode)
	}
	return resp, nil
}
