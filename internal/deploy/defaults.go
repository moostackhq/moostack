package deploy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/registry"
)

func DefaultRegistry() Registry {
	return defaultRegistry{}
}

type defaultRegistry struct{}

type defaultRegistrySession struct {
	cp       Host
	addr     string
	adminTLS registry.TLS
}

func (s defaultRegistrySession) String() string {
	return fmt.Sprintf("defaultRegistrySession{addr:%q adminTLS:[REDACTED]}", s.addr)
}

func (s defaultRegistrySession) GoString() string {
	return s.String()
}

func (s defaultRegistrySession) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("addr", s.addr),
		slog.String("admin_tls", "[REDACTED]"),
	)
}

func (defaultRegistry) Open(ctx context.Context, cp Host, node clusterdir.Node) (RegistrySession, error) {
	if cp == nil {
		return nil, errors.New("deploy: control plane host is required")
	}
	if !node.PrivateAddress.IsValid() {
		return nil, fmt.Errorf("deploy: control plane %s has no valid private address", node.Name)
	}
	adminTLS, err := readRegistryAdminTLS(ctx, cp)
	if err != nil {
		return nil, err
	}
	return &defaultRegistrySession{
		cp:       cp,
		addr:     registryAddr(node),
		adminTLS: adminTLS,
	}, nil
}

func (s *defaultRegistrySession) Push(ctx context.Context, repo string, layouts map[string]string, progress func(complete, total int64)) (string, error) {
	return registry.Push(ctx, layouts, s.addr, repo, s.cp.DialTCP, s.adminTLS, progress)
}

func (s *defaultRegistrySession) TagLive(ctx context.Context, repo, digest string) error {
	return registry.Tag(ctx, s.addr, repo, digest, registry.LiveTag, s.cp.DialTCP, s.adminTLS)
}

func (s *defaultRegistrySession) PushedUnder(ctx context.Context, prefix string) ([]registry.Pushed, error) {
	return registry.PushedUnder(ctx, s.addr, prefix, s.cp.DialTCP, s.adminTLS)
}

func (s *defaultRegistrySession) RemovePushed(ctx context.Context, pushed []registry.Pushed) error {
	return registry.RemovePushed(ctx, s.addr, pushed, s.cp.DialTCP, s.adminTLS)
}

func registryAddr(cp clusterdir.Node) string {
	return net.JoinHostPort(cp.PrivateAddress.Unmap().WithZone("").String(), strconv.Itoa(registry.Port))
}

func readRegistryAdminTLS(ctx context.Context, cp Host) (registry.TLS, error) {
	ca, err := cp.Run(ctx, "cat "+registry.ZotCACert, nil)
	if err != nil {
		if ctx.Err() != nil {
			return registry.TLS{}, context.Cause(ctx)
		}
		return registry.TLS{}, fmt.Errorf("reading %s on the control plane: %w", registry.ZotCACert, err)
	}
	cert, err := cp.Run(ctx, "cat "+registry.ZotAdminCert, nil)
	if err != nil {
		if ctx.Err() != nil {
			return registry.TLS{}, context.Cause(ctx)
		}
		return registry.TLS{}, fmt.Errorf("reading %s on the control plane: %w", registry.ZotAdminCert, err)
	}
	key, err := cp.Run(ctx, "cat "+registry.ZotAdminKey, nil)
	if err != nil {
		if ctx.Err() != nil {
			return registry.TLS{}, context.Cause(ctx)
		}
		return registry.TLS{}, fmt.Errorf("reading %s on the control plane: %w", registry.ZotAdminKey, err)
	}
	tlsCfg := registry.TLS{
		CACert:     []byte(ca),
		ClientCert: []byte(cert),
		ClientKey:  []byte(key),
	}
	if err := tlsCfg.ValidateRole("admin"); err != nil {
		return registry.TLS{}, fmt.Errorf("reading registry TLS credentials on the control plane: %w", err)
	}
	return tlsCfg, nil
}
