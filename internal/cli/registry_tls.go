package cli

import (
	"bytes"
	"context"
	"fmt"
	"strings"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
)

const zotDirScript = "mkdir -p " + registry.ZotDir + " && chmod 755 /etc/moostack && chown root:root /etc/moostack " + registry.ZotDir + " && chmod 700 " + registry.ZotDir

func uploadZotPKI(ctx context.Context, host remote, pki registry.PKI) error {
	if _, err := run(ctx, host, zotDirScript, ""); err != nil {
		return fmt.Errorf("creating %s: %w", registry.ZotDir, err)
	}
	for _, f := range pki.Files() {
		if err := host.Upload(ctx, f.Path, bytes.NewReader(f.Content), 0o600, "root:root"); err != nil {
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

func readRemoteFileNoStdoutLeak(ctx context.Context, cp remote, path string) ([]byte, error) {
	res, err := cp.Run(ctx, "cat "+path, nil)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, err
	}
	if res.ExitCode != 0 {
		if msg := strings.TrimSpace(string(res.Stderr)); msg != "" {
			return nil, fmt.Errorf("exit %d: %s", res.ExitCode, msg)
		}
		return nil, fmt.Errorf("exit %d", res.ExitCode)
	}
	return res.Stdout, nil
}

func readRegistryTLS(ctx context.Context, cp remote, certPath, keyPath, role string) (registry.TLS, error) {
	ca, err := readRemoteFileNoStdoutLeak(ctx, cp, registry.ZotCACert)
	if err != nil {
		if ctx.Err() != nil {
			return registry.TLS{}, context.Cause(ctx)
		}
		return registry.TLS{}, fmt.Errorf("reading %s on the control plane: %w", registry.ZotCACert, err)
	}
	cert, err := readRemoteFileNoStdoutLeak(ctx, cp, certPath)
	if err != nil {
		if ctx.Err() != nil {
			return registry.TLS{}, context.Cause(ctx)
		}
		return registry.TLS{}, fmt.Errorf("reading %s on the control plane: %w", certPath, err)
	}
	key, err := readRemoteFileNoStdoutLeak(ctx, cp, keyPath)
	if err != nil {
		if ctx.Err() != nil {
			return registry.TLS{}, context.Cause(ctx)
		}
		return registry.TLS{}, fmt.Errorf("reading %s on the control plane: %w", keyPath, err)
	}
	tlsCfg := registry.TLS{
		CACert:     ca,
		ClientCert: cert,
		ClientKey:  key,
	}
	if err := tlsCfg.ValidateRole(role); err != nil {
		return registry.TLS{}, fmt.Errorf("reading registry TLS credentials on the control plane: %w", err)
	}
	return tlsCfg, nil
}

func readRegistryNodeTLS(ctx context.Context, cp remote) (*model.RegistryTLS, error) {
	tlsCfg, err := readRegistryTLS(ctx, cp, registry.ZotNodeCert, registry.ZotNodeKey, "node")
	if err != nil {
		return nil, err
	}
	return modelRegistryTLS(tlsCfg), nil
}

func readRegistryAdminTLS(ctx context.Context, cp remote) (registry.TLS, error) {
	return readRegistryTLS(ctx, cp, registry.ZotAdminCert, registry.ZotAdminKey, "admin")
}
