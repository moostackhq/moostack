package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/registry"
)

// RegistryClient proxies requests to the cluster's OCI image registry, tags
// images as live, and lists or removes pushed images.
type RegistryClient interface {
	ProxyHandler() http.Handler
	TagLive(ctx context.Context, repo, digest string) error
	PushedUnder(ctx context.Context, prefix string) ([]registry.Pushed, error)
	RemovePushed(ctx context.Context, pushed []registry.Pushed) error
}

type mtlsRegistryClient struct {
	addr    string
	tlsCfg  registry.TLS
	proxy   http.Handler
	closeFn func()
}

// NewRegistryClient builds a TLS 1.3 mTLS RegistryClient targeting addr
// (host:port) with an admin client certificate.
func NewRegistryClient(addr string, adminTLS registry.TLS) (RegistryClient, error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return nil, errors.New("registry address is required")
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil || strings.TrimSpace(host) == "" {
		return nil, fmt.Errorf("invalid registry address %q: must be host:port", addr)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("invalid registry address %q: port out of range", addr)
	}
	if err := adminTLS.ValidateRole("admin"); err != nil {
		return nil, fmt.Errorf("registry admin credentials: %w", err)
	}
	tlsConfig, err := adminTLS.ClientConfig()
	if err != nil {
		return nil, err
	}
	target := &url.URL{Scheme: "https", Host: addr}
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	tr := &http.Transport{
		DialContext:           dialer.DialContext,
		TLSClientConfig:       tlsConfig,
		TLSHandshakeTimeout:   30 * time.Second,
		ResponseHeaderTimeout: 2 * time.Minute,
		Proxy:                 nil,
	}
	rp := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.Host = target.Host
			pr.Out.Header.Del("Authorization")
			pr.Out.Header.Del("Cookie")
		},
		Transport:     tr,
		FlushInterval: -1,
		ModifyResponse: func(resp *http.Response) error {
			rewriteRegistryLocationHeader(resp.Header)
			return nil
		},
	}
	return &mtlsRegistryClient{
		addr:    addr,
		tlsCfg:  adminTLS,
		proxy:   rp,
		closeFn: tr.CloseIdleConnections,
	}, nil
}

// LoadRegistryClient reads mounted registry credentials from dir (address,
// ca.crt, admin.crt, admin.key). Returns (nil, nil) when the mount directory
// or address file is absent.
func LoadRegistryClient(dir string) (RegistryClient, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, nil
	}
	addrBytes, err := os.ReadFile(filepath.Join(dir, "address"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading registry address: %w", err)
	}
	ca, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, fmt.Errorf("reading registry CA cert: %w", err)
	}
	cert, err := os.ReadFile(filepath.Join(dir, "admin.crt"))
	if err != nil {
		return nil, fmt.Errorf("reading registry admin cert: %w", err)
	}
	key, err := os.ReadFile(filepath.Join(dir, "admin.key"))
	if err != nil {
		return nil, fmt.Errorf("reading registry admin key: %w", err)
	}
	return NewRegistryClient(string(addrBytes), registry.TLS{
		CACert:     ca,
		ClientCert: cert,
		ClientKey:  key,
	})
}

func (c *mtlsRegistryClient) ProxyHandler() http.Handler {
	return c.proxy
}

func (c *mtlsRegistryClient) dial(ctx context.Context, addr string) (net.Conn, error) {
	return (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext(ctx, "tcp", addr)
}

func (c *mtlsRegistryClient) TagLive(ctx context.Context, repo, digest string) error {
	return registry.Tag(ctx, c.addr, repo, digest, registry.LiveTag, c.dial, c.tlsCfg)
}

func (c *mtlsRegistryClient) PushedUnder(ctx context.Context, prefix string) ([]registry.Pushed, error) {
	return registry.PushedUnder(ctx, c.addr, prefix, c.dial, c.tlsCfg)
}

func (c *mtlsRegistryClient) RemovePushed(ctx context.Context, pushed []registry.Pushed) error {
	return registry.RemovePushed(ctx, c.addr, pushed, c.dial, c.tlsCfg)
}

func (c *mtlsRegistryClient) Close() error {
	if c.closeFn != nil {
		c.closeFn()
	}
	return nil
}
