package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func explicitServerFlag(cmd *cli.Command) (string, bool, error) {
	if cmd.IsSet("server") {
		if cmd.IsSet("cluster") || cmd.IsSet("dir") {
			return "", false, errors.New("--server cannot be combined with -c or -C")
		}
		v := strings.TrimSpace(cmd.String("server"))
		if v == "" {
			return "", false, errors.New("--server is empty; give a server URL")
		}
		return v, true, nil
	}
	if hasExplicitClusterTarget(cmd) {
		return "", false, nil
	}
	if v, ok := os.LookupEnv("MOOCTL_SERVER"); ok {
		v = strings.TrimSpace(v)
		if v == "" {
			return "", false, errors.New("MOOCTL_SERVER is set to nothing; unset it, or give a server URL")
		}
		return v, true, nil
	}
	return "", false, nil
}

func hasExplicitClusterTarget(cmd *cli.Command) bool {
	if cmd.IsSet("cluster") || cmd.IsSet("dir") {
		return true
	}
	if _, ok := os.LookupEnv("MOOCTL_DIR"); ok {
		return true
	}
	return false
}

// resolveDirectAPIClient returns a direct HTTPS API client when --server /
// MOOCTL_SERVER is given, or when allowFallback is true and saved login
// credentials (or MOOCTL_TOKEN) exist.
func resolveDirectAPIClient(env Env, cmd *cli.Command, allowFallback bool) (*apiclient.Client, string, bool, error) {
	rawURL, explicit, err := explicitServerFlag(cmd)
	if err != nil {
		return nil, "", false, err
	}
	if !explicit && !allowFallback {
		return nil, "", false, nil
	}
	if !explicit && hasExplicitClusterTarget(cmd) {
		return nil, "", false, nil
	}

	cfgDir, cfgErr := env.moostackConfigDir()
	var creds apiclient.Credentials
	if cfgErr == nil {
		loaded, loadErr := apiclient.LoadCredentials(cfgDir)
		if loadErr != nil {
			return nil, "", false, loadErr
		}
		creds = loaded
	}

	var entry apiclient.ServerAuth
	var found bool
	if explicit {
		norm, err := apiclient.NormalizeURL(rawURL)
		if err != nil {
			return nil, "", false, err
		}
		entry, found = creds.Lookup(norm)
		entry.URL = norm
	} else {
		entry, found = creds.Lookup("")
		if !found {
			return nil, "", false, nil
		}
	}

	token := entry.Token
	if v, ok := os.LookupEnv("MOOCTL_TOKEN"); ok {
		v = strings.TrimSpace(v)
		if v == "" {
			return nil, "", false, errors.New("MOOCTL_TOKEN is set to nothing; unset it, or provide an API token")
		}
		token = v
	}
	if token == "" {
		return nil, "", false, fmt.Errorf("no API token for %s; run mooctl login %s or set MOOCTL_TOKEN", entry.URL, entry.URL)
	}

	certPin := entry.CertPin
	if v, ok := os.LookupEnv("MOOCTL_CERT_PIN"); ok {
		v = strings.TrimSpace(v)
		if v == "" {
			return nil, "", false, errors.New("MOOCTL_CERT_PIN is set to nothing; unset it, or provide a SHA-256 certificate fingerprint")
		}
		certPin = v
	}

	client, err := apiclient.NewDirect(entry.URL, token, certPin)
	if err != nil {
		return nil, "", false, err
	}
	return client, entry.URL, true, nil
}

func sshAPIClient(
	ctx context.Context,
	env Env,
	c clusterdir.Cluster,
	cp cluster.Node,
	cpClient remote,
	orch orchestrator.Orchestrator,
) (*apiclient.Client, func(), error) {
	if env.APIClient != nil {
		return env.APIClient(ctx, cpClient, c, orch)
	}
	apiTok, err := orch.ServerAPIToken(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, func() {}, context.Cause(ctx)
		}
		return nil, func() {}, fmt.Errorf("minting API token from Moostack server: %w", err)
	}
	if !cp.PrivateAddress.IsValid() && !cp.PublicAddress.IsValid() {
		if nodes, nerr := orch.Nodes(ctx); nerr == nil {
			for _, n := range nodes {
				if n.Name == cp.Name || n.ControlPlane {
					if a, aerr := netip.ParseAddr(strings.TrimSpace(n.Address)); aerr == nil {
						cp.PrivateAddress = a.Unmap()
					}
					if a, aerr := netip.ParseAddr(strings.TrimSpace(n.PublicAddress)); aerr == nil {
						cp.PublicAddress = a.Unmap()
					}
					break
				}
			}
		}
	}
	baseURL, addrs := serverSSHOrigin(cp)
	client, err := apiclient.NewSSH(baseURL, cpClient.DialTCP, addrs, apiTok)
	if err != nil {
		return nil, func() {}, err
	}
	client.SetTokenRefresher(orch.ServerAPIToken)
	return client, func() {}, nil
}

func serverSSHOrigin(cp cluster.Node) (string, []netip.Addr) {
	var addrs []netip.Addr
	if cp.PrivateAddress.IsValid() {
		addrs = append(addrs, cp.PrivateAddress)
	}
	if cp.PublicAddress.IsValid() && cp.PublicAddress != cp.PrivateAddress {
		addrs = append(addrs, cp.PublicAddress)
	}
	addr := cp.PrivateAddress
	if !addr.IsValid() {
		addr = cp.PublicAddress
	}
	host := addr.String()
	if addr.Is6() {
		host = "[" + host + "]"
	}
	return "https://" + host, addrs
}

func isUnauthenticatedAPIError(err error) bool {
	var se *apiclient.StatusError
	return errors.As(err, &se) && se.StatusCode == http.StatusUnauthorized
}

func directAuthError(targetURL string, err error) error {
	if isUnauthenticatedAPIError(err) {
		return fmt.Errorf("authentication failed for %s; run mooctl login %s or set MOOCTL_TOKEN", targetURL, targetURL)
	}
	return err
}
