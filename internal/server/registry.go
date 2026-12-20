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

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
)

// RegistryClient proxies requests to the cluster's OCI image registry, tags
// images as live, lists or removes pushed images, and provides read-only node
// pull TLS credentials for joining workers.
type RegistryClient interface {
	ProxyHandler() http.Handler
	TagLive(ctx context.Context, repo, digest string) error
	PushedUnder(ctx context.Context, prefix string) ([]registry.Pushed, error)
	RemovePushed(ctx context.Context, pushed []registry.Pushed) error
	NodePullTLS() (addr string, nodeTLS *model.RegistryTLS)
}

type mtlsRegistryClient struct {
	addr    string
	tlsCfg  registry.TLS
	nodeTLS *model.RegistryTLS
	proxy   http.Handler
	closeFn func()
}

// NewRegistryClient builds a TLS 1.3 mTLS RegistryClient targeting addr
// (host:port) with an admin client certificate.
func NewRegistryClient(addr string, adminTLS registry.TLS) (RegistryClient, error) {
	return NewRegistryClientWithNodeTLS(addr, adminTLS, nil)
}

// NewRegistryClientWithNodeTLS builds a TLS 1.3 mTLS RegistryClient with
// optional read-only node pull credentials for worker enrollment.
func NewRegistryClientWithNodeTLS(addr string, adminTLS registry.TLS, nodeTLS *model.RegistryTLS) (RegistryClient, error) {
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
	if nodeTLS != nil {
		if err := nodeTLS.ValidateRole("node"); err != nil {
			return nil, fmt.Errorf("registry node credentials: %w", err)
		}
	}
	return &mtlsRegistryClient{
		addr:    addr,
		tlsCfg:  adminTLS,
		nodeTLS: nodeTLS.Clone(),
		proxy:   rp,
		closeFn: tr.CloseIdleConnections,
	}, nil
}

// LoadRegistryClient reads mounted registry credentials from dir (address,
// ca.crt, admin.crt, admin.key, and optional node.crt, node.key). Returns
// (nil, nil) when the mount directory or address file is absent.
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
	var nodeTLS *model.RegistryTLS
	nodeCert, ncErr := os.ReadFile(filepath.Join(dir, "node.crt"))
	nodeKey, nkErr := os.ReadFile(filepath.Join(dir, "node.key"))
	ncMissing := errors.Is(ncErr, os.ErrNotExist)
	nkMissing := errors.Is(nkErr, os.ErrNotExist)
	switch {
	case ncMissing && nkMissing:
	case ncErr != nil && !ncMissing:
		return nil, fmt.Errorf("reading registry node cert: %w", ncErr)
	case nkErr != nil && !nkMissing:
		return nil, fmt.Errorf("reading registry node key: %w", nkErr)
	case ncMissing != nkMissing:
		return nil, errors.New("registry node credentials are incomplete: both node.crt and node.key must be present")
	case len(nodeCert) == 0 || len(nodeKey) == 0:
		return nil, errors.New("registry node credentials are empty")
	default:
		nodeTLS = &model.RegistryTLS{
			CACert:     ca,
			ClientCert: nodeCert,
			ClientKey:  nodeKey,
		}
	}
	return NewRegistryClientWithNodeTLS(string(addrBytes), registry.TLS{
		CACert:     ca,
		ClientCert: cert,
		ClientKey:  key,
	}, nodeTLS)
}

func (c *mtlsRegistryClient) NodePullTLS() (string, *model.RegistryTLS) {
	return c.addr, c.nodeTLS.Clone()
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

func (c *mtlsRegistryClient) AssembleIndex(ctx context.Context, repo string, archDigests map[string]string) (string, error) {
	return registry.AssembleIndex(ctx, c.addr, repo, archDigests, c.dial, c.tlsCfg)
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
