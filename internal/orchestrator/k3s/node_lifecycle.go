package k3s

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const (
	defaultJoinTokenTTL    = 15 * time.Minute
	maxJoinTokenTTL        = time.Hour
	bootstrapTokenIDLen    = 6
	bootstrapTokenSecLen   = 16
	bootstrapAlphabet      = "abcdefghijklmnopqrstuvwxyz0123456789"
	bootstrapExtraGroups   = "system:bootstrappers:k3s:default-node-token"
	bootstrapSecretPrefix  = "bootstrap-token-"
	privateServerTLSExpiry = 10 * 365 * 24 * time.Hour
)

func randomBootstrapString(n int) (string, error) {
	const limit = 256 - (256 % len(bootstrapAlphabet))
	out := make([]byte, 0, n)
	buf := make([]byte, n*2)
	for len(out) < n {
		if _, err := rand.Read(buf); err != nil {
			return "", fmt.Errorf("generating random token: %w", err)
		}
		for _, b := range buf {
			if int(b) >= limit {
				continue
			}
			out = append(out, bootstrapAlphabet[int(b)%len(bootstrapAlphabet)])
			if len(out) == n {
				break
			}
		}
	}
	return string(out), nil
}

func isBootstrapTokenID(id string) bool {
	if len(id) != bootstrapTokenIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
			return false
		}
	}
	return true
}

func (a *api) clusterCABytes() ([]byte, error) {
	if len(a.config.CAData) > 0 {
		return a.config.CAData, nil
	}
	if strings.TrimSpace(a.config.CAFile) != "" {
		raw, err := os.ReadFile(a.config.CAFile)
		if err != nil {
			return nil, fmt.Errorf("reading cluster CA file: %w", err)
		}
		if len(raw) > 0 {
			return raw, nil
		}
	}
	return nil, errors.New("cluster CA certificate is unavailable")
}

// CreateJoinToken creates a short-lived Kubernetes bootstrap token Secret in
// kube-system and returns the K10-formatted token pinning the cluster CA SHA-256.
func (b *Backend) CreateJoinToken(ctx context.Context, ttl time.Duration) (model.JoinToken, error) {
	if ctx.Err() != nil {
		return model.JoinToken{}, context.Cause(ctx)
	}
	jt, err := b.createJoinToken(ctx, ttl)
	if err != nil {
		return model.JoinToken{}, causeIfEnded(ctx, err)
	}
	return jt, nil
}

func (b *Backend) createJoinToken(ctx context.Context, ttl time.Duration) (model.JoinToken, error) {
	if ttl == 0 {
		ttl = defaultJoinTokenTTL
	}
	if ttl < time.Second || ttl > maxJoinTokenTTL {
		return model.JoinToken{}, fmt.Errorf("join token TTL %s must be between 1s and %s", ttl, maxJoinTokenTTL)
	}
	a, err := b.connect(ctx)
	if err != nil {
		return model.JoinToken{}, err
	}
	caBytes, err := a.clusterCABytes()
	if err != nil {
		return model.JoinToken{}, err
	}
	caHash := sha256.Sum256(caBytes)

	nowFn := a.now
	if nowFn == nil {
		nowFn = time.Now
	}
	expiresAt := nowFn().UTC().Add(ttl).Truncate(time.Second)
	expStr := expiresAt.Format(time.RFC3339)

	for range 3 {
		id, err := randomBootstrapString(bootstrapTokenIDLen)
		if err != nil {
			return model.JoinToken{}, err
		}
		secret, err := randomBootstrapString(bootstrapTokenSecLen)
		if err != nil {
			return model.JoinToken{}, err
		}
		labels := make(map[string]string)
		for k, v := range systemLabels(partSystem) {
			if s, ok := v.(string); ok {
				labels[k] = s
			}
		}
		sec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      bootstrapSecretPrefix + id,
				Namespace: kubeSystemNamespace,
				Labels:    labels,
			},
			Type: corev1.SecretTypeBootstrapToken,
			Data: map[string][]byte{
				"token-id":                       []byte(id),
				"token-secret":                   []byte(secret),
				"expiration":                     []byte(expStr),
				"usage-bootstrap-authentication": []byte("true"),
				"usage-bootstrap-signing":        []byte("true"),
				"auth-extra-groups":              []byte(bootstrapExtraGroups),
			},
		}
		if _, err := a.client.CoreV1().Secrets(kubeSystemNamespace).Create(ctx, sec, metav1.CreateOptions{}); err != nil {
			if apierrors.IsAlreadyExists(err) {
				continue
			}
			return model.JoinToken{}, fmt.Errorf("creating bootstrap token secret: %w", err)
		}
		return model.JoinToken{
			ID:        id,
			Token:     fmt.Sprintf("K10%s::%s.%s", hex.EncodeToString(caHash[:]), id, secret),
			ExpiresAt: expiresAt,
		}, nil
	}
	return model.JoinToken{}, errors.New("creating bootstrap token secret: exceeded ID collision retries")
}

// DeleteJoinToken deletes kube-system/bootstrap-token-<id>, succeeding if
// already absent.
func (b *Backend) DeleteJoinToken(ctx context.Context, id string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.deleteJoinToken(ctx, id))
}

func (b *Backend) deleteJoinToken(ctx context.Context, id string) error {
	if !isBootstrapTokenID(id) {
		return fmt.Errorf("invalid join token id %q", id)
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	if err := a.client.CoreV1().Secrets(kubeSystemNamespace).Delete(ctx, bootstrapSecretPrefix+id, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting bootstrap token %s: %w", id, err)
	}
	return nil
}

// ReconcileNodeIsolation updates moostack-system/NetworkPolicy/server
// and every app namespace's NetworkPolicy/app-default to include pending
// nodes and exclude a leaving node's addresses.
func (b *Backend) ReconcileNodeIsolation(ctx context.Context, pending []model.Node, leaving string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.reconcileNodeIsolation(ctx, pending, leaving))
}

func (b *Backend) reconcileNodeIsolation(ctx context.Context, pending []model.Node, leaving string) error {
	for _, added := range pending {
		if added.Name != "" {
			if err := checkNodeNames(added.Name, ""); err != nil {
				return err
			}
			if added.PrivateAddress.IsValid() {
				if !added.PrivateAddress.Is4() {
					return fmt.Errorf("%q isn't an IPv4 private address", added.PrivateAddress)
				}
				if err := checkClusterNetworkOverlap(added.PrivateAddress); err != nil {
					return err
				}
			}
		}
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	if err := a.reconcileAppNetworkPoliciesWithPending(ctx, pending, leaving); err != nil {
		return err
	}
	b.setPendingNodes(pending, leaving)
	return nil
}

// ReconcileNodeCertificates updates node-address certificates and Traefik's
// default TLSStore to reflect an added or leaving node.
func (b *Backend) ReconcileNodeCertificates(ctx context.Context, acme model.ACMEConfig, added model.Node, leaving string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.reconcileNodeCertificates(ctx, acme, added, leaving))
}

func (b *Backend) reconcileNodeCertificates(ctx context.Context, acme model.ACMEConfig, added model.Node, leaving string) error {
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	if acme == (model.ACMEConfig{}) {
		acme, err = b.effectiveACME(ctx, a)
		if err != nil {
			return err
		}
	}
	_, err = b.reconcileCertificates(ctx, a, acme, added, leaving)
	return err
}

// NodeVolumes returns the names of local PersistentVolumes bound to name.
func (b *Backend) NodeVolumes(ctx context.Context, name string) ([]string, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	vols, err := b.nodeVolumes(ctx, name)
	return vols, causeIfEnded(ctx, err)
}

func (b *Backend) nodeVolumes(ctx context.Context, name string) ([]string, error) {
	a, err := b.connect(ctx)
	if err != nil {
		return nil, err
	}
	return a.volumes(ctx, name)
}

func (b *Backend) DrainNode(ctx context.Context, name string, o orchestrator.RemoveOptions, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeAndLeft(ctx, b.drainNode(ctx, name, o, tell))
}

func (b *Backend) drainNode(ctx context.Context, name string, o orchestrator.RemoveOptions, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	_, err = a.client.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading node %s: %w", name, err)
	}
	if !o.LoseVolumes {
		held, err := a.volumes(ctx, name)
		if err != nil {
			return err
		}
		if len(held) > 0 {
			return &orchestrator.VolumesError{Node: name, Volumes: held}
		}
	}
	tell(orchestrator.Progress{Step: orchestrator.Draining})
	if !o.LoseVolumes {
		if err := a.schedulable(ctx, name, false); err != nil {
			return err
		}
		held, err := a.volumes(ctx, name)
		if err != nil {
			return err
		}
		if len(held) > 0 {
			_ = a.schedulable(ctx, name, true)
			return &orchestrator.VolumesError{Node: name, Volumes: held}
		}
	}
	return a.drain(ctx, name, tell)
}

func (b *Backend) UncordonNode(ctx context.Context, name string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.uncordonNode(ctx, name))
}

func (b *Backend) uncordonNode(ctx context.Context, name string) error {
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	err = a.schedulable(ctx, name, true)
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// DeleteNode reconciles certificates and NetworkPolicies without the node,
// then deletes the Kubernetes Node object.
func (b *Backend) DeleteNode(ctx context.Context, name string, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeAndLeft(ctx, b.deleteNodeAPI(ctx, name, tell))
}

func (b *Backend) deleteNodeAPI(ctx context.Context, name string, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	acme, err := b.effectiveACME(ctx, a)
	if err != nil {
		return err
	}
	if _, err := b.reconcileCertificates(ctx, a, acme, model.Node{}, name); err != nil {
		return err
	}
	pending := b.effectivePendingNodes(ctx, model.Node{}, name)
	if err := a.reconcileAppNetworkPoliciesWithPending(ctx, pending, name); err != nil {
		return err
	}
	tell(orchestrator.Progress{Step: orchestrator.Deleting})
	if err := a.deleteNode(ctx, name); err != nil {
		return fmt.Errorf("deleting node %s: %w", name, err)
	}
	b.prunePendingNode(name)
	return nil
}

// WaitNodeReady polls until node n is Ready at its expected addresses.
func (b *Backend) WaitNodeReady(ctx context.Context, n model.Node, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.waitNodeReady(ctx, n, tell))
}

func (b *Backend) waitNodeReady(ctx context.Context, n model.Node, tell func(orchestrator.Progress)) error {
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	tell(orchestrator.Progress{Step: orchestrator.WaitingForNode})
	return a.waitReady(ctx, n, tell)
}

// RenderWorkerJoinPayload validates n and bundle and renders all configuration
// files and lifecycle scripts needed for a worker to join.
func (b *Backend) RenderWorkerJoinPayload(n model.Node, bundle model.JoinBundle) (model.WorkerJoinPayload, error) {
	if n.ControlPlane {
		return model.WorkerJoinPayload{}, errors.New("worker join payload cannot be rendered for a control plane node")
	}
	if strings.TrimSpace(n.Interface) == "" {
		return model.WorkerJoinPayload{}, errors.New("network interface is required")
	}
	if err := checkNodeNames(n.Name, n.Interface); err != nil {
		return model.WorkerJoinPayload{}, err
	}
	if !n.PrivateAddress.Is4() || !n.PrivateAddress.IsPrivate() {
		return model.WorkerJoinPayload{}, fmt.Errorf("%q isn't a private IPv4 address", n.PrivateAddress)
	}
	if err := checkClusterNetworkOverlap(n.PrivateAddress); err != nil {
		return model.WorkerJoinPayload{}, err
	}
	if !bundle.ControlPlane.Is4() {
		return model.WorkerJoinPayload{}, fmt.Errorf("%q isn't an IPv4 control-plane address", bundle.ControlPlane)
	}
	if strings.TrimSpace(bundle.Token) == "" {
		return model.WorkerJoinPayload{}, errors.New("join token is required")
	}
	if !model.IsValidVersion(bundle.EngineVersion) {
		return model.WorkerJoinPayload{}, fmt.Errorf("k3s version %q is invalid", bundle.EngineVersion)
	}
	if n.MemoryMiB < minMemoryMiB(agentRole) {
		return model.WorkerJoinPayload{}, fmt.Errorf("node has %d MiB of memory, and a node needs at least %d MiB", n.MemoryMiB, minMemoryMiB(agentRole))
	}
	n.RegistryTLS = bundle.RegistryTLS.Clone()
	if n.RegistryTLS != nil {
		if err := n.RegistryTLS.Validate(); err != nil {
			return model.WorkerJoinPayload{}, err
		}
	}
	if bundle.Registry != "" {
		if bundle.RegistryPort == 0 {
			return model.WorkerJoinPayload{}, errors.New("registry port is required")
		}
		if n.RegistryTLS == nil {
			return model.WorkerJoinPayload{}, errors.New("registry TLS credentials are required")
		}
	}
	if n.GOGC == "" || n.GOMEMLIMIT == "" {
		n.GOGC, n.GOMEMLIMIT = memorySettings(n.MemoryMiB, agentRole)
	}
	c := Cluster{
		Version:      bundle.EngineVersion,
		Registry:     bundle.Registry,
		RegistryPort: bundle.RegistryPort,
		ControlPlane: bundle.ControlPlane,
	}
	script, err := installScript(c, n.Architecture, agentRole)
	if err != nil {
		return model.WorkerJoinPayload{}, err
	}
	rawFiles := nodeFiles(n, c, bundle.ControlPlane, bundle.Token)
	files := make([]model.NodeFile, len(rawFiles))
	for i, f := range rawFiles {
		files[i] = model.NodeFile{Path: f.path, Content: f.content, Mode: 0o600}
	}
	return model.WorkerJoinPayload{
		Files:           files,
		InstallScript:   script,
		StartScript:     startScript,
		UninstallScript: uninstallScript(agentRole),
	}, nil
}

// JoinNode installs and starts k3s-agent on host using the bootstrap token
// and Zot pull bundle. On failure, it runs the worker uninstall cleanup on host.
func (b *Backend) JoinNode(ctx context.Context, host orchestrator.Host, n model.Node, bundle model.JoinBundle, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeAndLeft(ctx, b.joinNode(ctx, host, n, bundle, tell))
}

func (b *Backend) joinNode(ctx context.Context, host orchestrator.Host, n model.Node, bundle model.JoinBundle, tell func(orchestrator.Progress)) error {
	if host == nil {
		return errors.New("worker host is required")
	}
	if tell == nil {
		tell = func(orchestrator.Progress) {}
	}
	payload, err := b.RenderWorkerJoinPayload(n, bundle)
	if err != nil {
		return err
	}
	tell(orchestrator.Progress{Step: orchestrator.Installing})
	installErr := func() error {
		for _, f := range payload.Files {
			if err := write(ctx, host, f.Path, f.Content); err != nil {
				return fmt.Errorf("writing %s: %w", f.Path, err)
			}
		}
		tell(orchestrator.Progress{Step: orchestrator.Installing, State: "downloading k3s " + bundle.EngineVersion})
		if _, err := host.RunStoppable(ctx, payload.InstallScript); err != nil {
			return fmt.Errorf("installing k3s: %w", err)
		}
		tell(orchestrator.Progress{Step: orchestrator.Starting})
		if _, err := host.RunStoppable(ctx, payload.StartScript); err != nil {
			return fmt.Errorf("starting k3s: %w", err)
		}
		return nil
	}()
	if installErr != nil {
		if ctx.Err() == nil {
			installErr = leftError{installErr}
		}
		tell(orchestrator.Progress{Step: orchestrator.Uninstalling})
		undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
		defer cancel()
		if _, uerr := host.Run(undo, payload.UninstallScript, nil); uerr != nil {
			installErr = errors.Join(installErr, leftError{fmt.Errorf("uninstalling from %s: %w", n.Name, uerr)})
		}
		return installErr
	}
	return nil
}

// NodeUninstallCommand returns the host command an operator runs on a worker
// during two-phase UI node removal.
func (b *Backend) NodeUninstallCommand() string {
	return "sudo sh -c 'rc=0; if [ -x /usr/local/bin/k3s-agent-uninstall.sh ]; then /usr/local/bin/k3s-agent-uninstall.sh || rc=$?; fi; rm -rf /etc/rancher/k3s /etc/systemd/system/k3s-agent.service.d; systemctl daemon-reload; exit $rc'"
}

func validateJoinTokenID(id string) error {
	if len(id) == 0 || len(id) > 64 {
		return fmt.Errorf("join ID %q is invalid", id)
	}
	for _, r := range id {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_') {
			return fmt.Errorf("join ID %q contains invalid characters", id)
		}
	}
	return nil
}

func validateJoinSecret(sec string) error {
	if len(sec) == 0 || len(sec) > 256 {
		return errors.New("join secret is invalid")
	}
	for _, r := range sec {
		if unicode.IsControl(r) || unicode.IsSpace(r) || r == '"' || r == '\\' {
			return errors.New("join secret contains invalid characters")
		}
	}
	return nil
}

func validateJoinServerURL(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", fmt.Errorf("server URL is invalid: %w", err)
	}
	if u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("server URL must be an https URL without credentials, query, or fragment")
	}
	if strings.ContainsFunc(raw, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) {
		return "", errors.New("server URL contains whitespace or control characters")
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func validateConnectTo(raw string) error {
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ":")
	if len(parts) != 4 {
		return fmt.Errorf("connect-to %q must have format host:port:host:port", raw)
	}
	for _, host := range []string{parts[0], parts[2]} {
		if host == "" {
			return fmt.Errorf("connect-to %q has empty host", raw)
		}
		if _, err := netip.ParseAddr(host); err != nil {
			if err := model.CheckHost(host); err != nil {
				return fmt.Errorf("connect-to host %q is invalid: %w", host, err)
			}
		}
	}
	for _, portStr := range []string{parts[1], parts[3]} {
		p, err := strconv.Atoi(portStr)
		if err != nil || p < 1 || p > 65535 {
			return fmt.Errorf("connect-to port %q is invalid", portStr)
		}
	}
	return nil
}

// RenderWorkerJoinScript builds a POSIX sh script that runs preflight checks,
// posts host facts to /prepare (triggering pre-join NetworkPolicy updates and
// receiving single-use files/scripts), installs and starts k3s-agent, and
// calls /complete (or rolls back via uninstall + /fail on any error).
func (b *Backend) RenderWorkerJoinScript(cfg model.WorkerJoinScriptConfig) (string, error) {
	baseURL, err := validateJoinServerURL(cfg.ServerURL)
	if err != nil {
		return "", err
	}
	if err := validateJoinTokenID(cfg.JoinID); err != nil {
		return "", err
	}
	if err := validateJoinSecret(cfg.JoinSecret); err != nil {
		return "", err
	}
	if !cfg.ControlPlane.Is4() {
		return "", fmt.Errorf("control plane address %q isn't IPv4", cfg.ControlPlane)
	}
	if !model.IsValidVersion(cfg.EngineVersion) {
		return "", fmt.Errorf("k3s version %q is invalid", cfg.EngineVersion)
	}
	if err := validateConnectTo(cfg.ConnectTo); err != nil {
		return "", err
	}
	var privOverride string
	if cfg.PrivateAddress.IsValid() {
		if !cfg.PrivateAddress.Is4() || !cfg.PrivateAddress.IsPrivate() {
			return "", fmt.Errorf("%s isn't a private IPv4 address", cfg.PrivateAddress)
		}
		if err := checkClusterNetworkOverlap(cfg.PrivateAddress); err != nil {
			return "", err
		}
		privOverride = cfg.PrivateAddress.String()
	}
	if cfg.NodeName != "" {
		if err := checkNodeNames(cfg.NodeName, ""); err != nil {
			return "", err
		}
	}

	caB64 := ""
	if trimmedCA := strings.TrimSpace(cfg.ServerCACert); trimmedCA != "" {
		block, _ := pem.Decode([]byte(trimmedCA))
		if block == nil || block.Type != "CERTIFICATE" {
			return "", errors.New("server CA certificate is not valid PEM")
		}
		if _, err := x509.ParseCertificate(block.Bytes); err != nil {
			return "", fmt.Errorf("server CA certificate is invalid: %w", err)
		}
		caB64 = base64.StdEncoding.EncodeToString([]byte(trimmedCA))
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, `#!/bin/sh
set -eu
umask 077

if [ "$(id -u)" -ne 0 ]; then
	echo "error: run this join script as root (e.g. with sudo sh)" >&2
	exit 1
fi

SERVER_URL=%s
JOIN_ID=%s
JOIN_SECRET=%s
NODE_NAME=%s
PRIV_OVERRIDE=%s
CONNECT_TO=%s
CA_B64=%s
MIN_MEM_MIB=%d

TMPDIR_JOIN=$(mktemp -d)
AUTH_CFG="$TMPDIR_JOIN/curl-auth.cfg"
CA_FILE=""
UNINSTALL_FILE=""
PREPARED=0
COMPLETED=0

curl_api() {
	if [ -n "$CA_FILE" ] && [ -n "$CONNECT_TO" ]; then
		curl -fsSL --connect-timeout 15 --max-time 120 --cacert "$CA_FILE" --connect-to "$CONNECT_TO" -K "$AUTH_CFG" "$@"
	elif [ -n "$CA_FILE" ]; then
		curl -fsSL --connect-timeout 15 --max-time 120 --cacert "$CA_FILE" -K "$AUTH_CFG" "$@"
	elif [ -n "$CONNECT_TO" ]; then
		curl -fsSL --connect-timeout 15 --max-time 120 --connect-to "$CONNECT_TO" -K "$AUTH_CFG" "$@"
	else
		curl -fsSL --connect-timeout 15 --max-time 120 -K "$AUTH_CFG" "$@"
	fi
}

cleanup() {
	rc=$?
	trap - EXIT INT TERM
	if [ "$PREPARED" -eq 1 ] && [ "$COMPLETED" -ne 1 ]; then
		echo "Join failed (exit $rc); rolling back..." >&2
		if [ -n "$UNINSTALL_FILE" ] && [ -f "$UNINSTALL_FILE" ]; then
			sh "$UNINSTALL_FILE" >&2 || true
		fi
		curl_api --max-time 30 -X POST \
			--data-urlencode "reason=worker join failed (exit $rc)" \
			"$SERVER_URL/api/v1/nodes/join/$JOIN_ID/fail" >/dev/null 2>&1 || true
	fi
	rm -rf "$TMPDIR_JOIN"
	exit "$rc"
}
on_signal() {
	rc=130
	trap - EXIT INT TERM
	if [ "$PREPARED" -eq 1 ] && [ "$COMPLETED" -ne 1 ]; then
		echo "Join interrupted; rolling back..." >&2
		if [ -n "$UNINSTALL_FILE" ] && [ -f "$UNINSTALL_FILE" ]; then
			sh "$UNINSTALL_FILE" >&2 || true
		fi
		curl_api --max-time 30 -X POST \
			--data-urlencode "reason=worker join interrupted" \
			"$SERVER_URL/api/v1/nodes/join/$JOIN_ID/fail" >/dev/null 2>&1 || true
	fi
	rm -rf "$TMPDIR_JOIN"
	exit "$rc"
}
trap cleanup EXIT
trap on_signal INT TERM

printf 'header = "Authorization: Bearer %%s"\n' "$JOIN_SECRET" > "$AUTH_CFG"
chmod 600 "$AUTH_CFG"

# 1. Host preflight checks
RAW_ARCH=$(uname -m)
case "$RAW_ARCH" in
	x86_64) ARCH="amd64" ;;
	aarch64|arm64) ARCH="arm64" ;;
	*) echo "error: unsupported architecture $RAW_ARCH (expected amd64 or arm64)" >&2; exit 1 ;;
esac

if [ ! -d /run/systemd/system ]; then
	echo "error: host does not run systemd" >&2
	exit 1
fi
if [ -e /usr/local/bin/k3s ] || [ -e /etc/rancher/k3s ]; then
	echo "error: host already has k3s or /etc/rancher/k3s; uninstall first" >&2
	exit 1
fi
for c in curl flock ip base64 awk; do
	if ! command -v "$c" >/dev/null 2>&1; then
		echo "error: missing required command: $c" >&2
		exit 1
	fi
done

if [ -n "$CA_B64" ]; then
	CA_FILE="$TMPDIR_JOIN/server-ca.crt"
	printf '%%s' "$CA_B64" | base64 -d > "$CA_FILE"
fi

MEM_KIB=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)
MEM_MIB=$((MEM_KIB / 1024))
if [ "$MEM_MIB" -lt "$MIN_MEM_MIB" ]; then
	echo "error: host has ${MEM_MIB} MiB memory, minimum required is ${MIN_MEM_MIB} MiB" >&2
	exit 1
fi

is_skipped_iface() {
	case "$1" in
		lo|cni*|flannel*|docker*|br-*|veth*) return 0 ;;
		*) return 1 ;;
	esac
}

is_private_ipv4() {
	case "$1" in
		10.*) return 0 ;;
		192.168.*) return 0 ;;
		172.1[6-9].*|172.2[0-9].*|172.3[0-1].*) return 0 ;;
		*) return 1 ;;
	esac
}

is_cluster_cidr() {
	case "$1" in
		10.42.*|10.43.*) return 0 ;;
		*) return 1 ;;
	esac
}

is_public_ipv4() {
	case "$1" in
		10.*|127.*|169.254.*|192.168.*|0.*|22[4-9].*|23[0-9].*|24[0-9].*|25[0-5].*) return 1 ;;
		172.1[6-9].*|172.2[0-9].*|172.3[0-1].*) return 1 ;;
		100.6[4-9].*|100.[7-9][0-9].*|100.1[0-1][0-9].*|100.12[0-7].*) return 1 ;;
		*) return 0 ;;
	esac
}

ROUTE_IFACES=$(ip -4 route show default 2>/dev/null | awk '{for (i = 1; i < NF; i++) if ($i == "dev") print $(i+1)}')
ALL_ADDRS=$(ip -o -4 addr show 2>/dev/null | awk '{iface=$2; sub(/:.*/,"",iface); sub(/@.*/,"",iface); ip=$4; sub(/\/.*/,"",ip); print iface " " ip}')

PRIV_ADDR=""
PRIV_IFACE=""
if [ -n "$PRIV_OVERRIDE" ]; then
	while read -r iface ip; do
		[ -n "$ip" ] || continue
		if [ "$ip" = "$PRIV_OVERRIDE" ]; then
			PRIV_ADDR="$ip"
			PRIV_IFACE="$iface"
			break
		fi
	done <<EOF_ADDRS
$ALL_ADDRS
EOF_ADDRS
	if [ -z "$PRIV_ADDR" ]; then
		echo "error: host has no address $PRIV_OVERRIDE" >&2
		exit 1
	fi
else
	CANDS=""
	CAND_COUNT=0
	while read -r iface ip; do
		[ -n "$ip" ] || continue
		is_skipped_iface "$iface" && continue
		is_private_ipv4 "$ip" || continue
		is_cluster_cidr "$ip" && continue
		CANDS="${CANDS}${iface} ${ip}
"
		CAND_COUNT=$((CAND_COUNT + 1))
	done <<EOF_ADDRS
$ALL_ADDRS
EOF_ADDRS
	if [ "$CAND_COUNT" -gt 1 ]; then
		OFF_ROUTE=""
		OFF_COUNT=0
		while read -r iface ip; do
			[ -n "$ip" ] || continue
			on_route=0
			for ri in $ROUTE_IFACES; do
				[ "$ri" = "$iface" ] && on_route=1
			done
			if [ "$on_route" -eq 0 ]; then
				OFF_ROUTE="${OFF_ROUTE}${iface} ${ip}
"
				OFF_COUNT=$((OFF_COUNT + 1))
			fi
		done <<EOF_CANDS
$CANDS
EOF_CANDS
		if [ "$OFF_COUNT" -gt 0 ]; then
			CANDS="$OFF_ROUTE"
			CAND_COUNT="$OFF_COUNT"
		fi
	fi
	if [ "$CAND_COUNT" -eq 0 ]; then
		echo "error: host has no private IPv4 address outside 10.42.0.0/16 and 10.43.0.0/16" >&2
		exit 1
	fi
	if [ "$CAND_COUNT" -gt 1 ]; then
		echo "error: host has multiple private IPv4 addresses; re-generate join command with private_address set" >&2
		exit 1
	fi
	PRIV_IFACE=$(printf '%%s' "$CANDS" | awk 'NR==1{print $1}')
	PRIV_ADDR=$(printf '%%s' "$CANDS" | awk 'NR==1{print $2}')
fi

PUB_ADDR=""
FIRST_PUB=""
while read -r iface ip; do
	[ -n "$ip" ] || continue
	is_skipped_iface "$iface" && continue
	is_public_ipv4 "$ip" || continue
	[ -z "$FIRST_PUB" ] && FIRST_PUB="$ip"
	for ri in $ROUTE_IFACES; do
		if [ "$ri" = "$iface" ]; then
			PUB_ADDR="$ip"
			break 2
		fi
	done
done <<EOF_ADDRS
$ALL_ADDRS
EOF_ADDRS
[ -z "$PUB_ADDR" ] && PUB_ADDR="$FIRST_PUB"

echo "Preparing node join (arch=$ARCH, mem=${MEM_MIB}MiB, private=$PRIV_ADDR on $PRIV_IFACE)..."

PAYLOAD_FILE="$TMPDIR_JOIN/payload.txt"
curl_api -X POST \
	-H "Accept: text/plain" \
	--data-urlencode "name=$NODE_NAME" \
	--data-urlencode "private_address=$PRIV_ADDR" \
	--data-urlencode "public_address=$PUB_ADDR" \
	--data-urlencode "interface=$PRIV_IFACE" \
	--data-urlencode "architecture=$ARCH" \
	--data-urlencode "memory_mib=$MEM_MIB" \
	-o "$PAYLOAD_FILE" \
	"$SERVER_URL/api/v1/nodes/join/$JOIN_ID/prepare"

PREPARED=1
INSTALL_FILE="$TMPDIR_JOIN/install.sh"
START_FILE="$TMPDIR_JOIN/start.sh"
UNINSTALL_FILE="$TMPDIR_JOIN/uninstall.sh"

while read -r kind a b c; do
	case "$kind" in
		FILE)
			dir=$(dirname "$b")
			mkdir -p "$dir"
			printf '%%s' "$c" | base64 -d > "$b"
			chmod "$a" "$b"
			;;
		INSTALL)
			printf '%%s' "$a" | base64 -d > "$INSTALL_FILE"
			;;
		START)
			printf '%%s' "$a" | base64 -d > "$START_FILE"
			;;
		UNINSTALL)
			printf '%%s' "$a" | base64 -d > "$UNINSTALL_FILE"
			;;
	esac
done < "$PAYLOAD_FILE"

echo "Installing cluster engine..."
sh "$INSTALL_FILE"

echo "Starting cluster agent..."
sh "$START_FILE"

echo "Completing node registration..."
curl_api --max-time 660 -X POST \
	"$SERVER_URL/api/v1/nodes/join/$JOIN_ID/complete" >/dev/null

COMPLETED=1
echo "Node joined successfully."
`,
		shellQuote(baseURL),
		shellQuote(cfg.JoinID),
		shellQuote(cfg.JoinSecret),
		shellQuote(cfg.NodeName),
		shellQuote(privOverride),
		shellQuote(cfg.ConnectTo),
		shellQuote(caB64),
		minMemoryMiB(agentRole),
	)
	return sb.String(), nil
}

// ServerTLSCA returns the public PEM CA certificate for private-only clusters
// from moostack-system/ConfigMap/server-tls-ca.
func (b *Backend) ServerTLSCA(ctx context.Context) (string, error) {
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	ca, err := b.serverTLSCA(ctx)
	return ca, causeIfEnded(ctx, err)
}

func (b *Backend) serverTLSCA(ctx context.Context) (string, error) {
	a, err := b.connect(ctx)
	if err != nil {
		return "", err
	}
	cm, err := a.client.CoreV1().ConfigMaps(systemNamespace).Get(ctx, serverTLSCAName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("reading %s: %w", serverTLSCAName, err)
	}
	return strings.TrimSpace(cm.Data["ca.crt"]), nil
}

func (a *api) hasPrivateServerTLSCA(ctx context.Context) (bool, error) {
	cm, err := a.client.CoreV1().ConfigMaps(systemNamespace).Get(ctx, serverTLSCAName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(cm.Data["ca.crt"]) != "", nil
}

func privateDefaultTLSStoreObject() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "traefik.io/v1alpha1",
		"kind":       "TLSStore",
		"metadata": map[string]any{
			"name":      tlsStoreDefaultName,
			"namespace": systemNamespace,
			"labels":    systemLabels(partNodeAddresses),
		},
		"spec": map[string]any{
			"defaultCertificate": map[string]any{
				"secretName": serverPrivateTLSSecretName,
			},
		},
	}}
}

func certMatchesPrivateIP(certPEM []byte, ip netip.Addr) bool {
	block, _ := pem.Decode(certPEM)
	if block == nil || block.Type != "CERTIFICATE" {
		return false
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return false
	}
	if !cert.IsCA || time.Until(cert.NotAfter) < 365*24*time.Hour {
		return false
	}
	return slices.ContainsFunc(cert.IPAddresses, func(candidate net.IP) bool {
		a, ok := netip.AddrFromSlice(candidate)
		return ok && a.Unmap() == ip.Unmap()
	})
}

func generatePrivateServerTLS(ip netip.Addr) (certPEM, keyPEM []byte, err error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("generating private server TLS key: %w", err)
	}
	serialLimit := new(big.Int).Lsh(big.NewInt(1), 127)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return nil, nil, fmt.Errorf("generating private server TLS serial: %w", err)
	}
	serial.Add(serial, big.NewInt(1))
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   ip.String(),
			Organization: []string{"Moostack"},
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(privateServerTLSExpiry),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.IP(ip.AsSlice())},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		return nil, nil, fmt.Errorf("creating private server TLS certificate: %w", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return nil, nil, fmt.Errorf("encoding private server TLS key: %w", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, nil
}

func (b *Backend) ensurePrivateServerTLS(ctx context.Context, a *api, cpPriv netip.Addr) error {
	cpPriv = cpPriv.Unmap()
	if !cpPriv.Is4() {
		return nil
	}
	var certPEM []byte
	existingSec, err := a.client.CoreV1().Secrets(systemNamespace).Get(ctx, serverPrivateTLSSecretName, metav1.GetOptions{})
	if err == nil && existingSec != nil && existingSec.DeletionTimestamp == nil && certMatchesPrivateIP(existingSec.Data["tls.crt"], cpPriv) && len(existingSec.Data["tls.key"]) > 0 {
		certPEM = existingSec.Data["tls.crt"]
	} else if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("reading %s: %w", serverPrivateTLSSecretName, err)
	} else {
		var keyPEM []byte
		certPEM, keyPEM, err = generatePrivateServerTLS(cpPriv)
		if err != nil {
			return err
		}
		secObj := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Secret",
			"metadata": map[string]any{
				"name":      serverPrivateTLSSecretName,
				"namespace": systemNamespace,
				"labels":    systemLabels(partConsole),
			},
			"type": string(corev1.SecretTypeTLS),
			"data": map[string]any{
				"tls.crt": base64.StdEncoding.EncodeToString(certPEM),
				"tls.key": base64.StdEncoding.EncodeToString(keyPEM),
			},
		}}
		if err := a.objects().put(ctx, secObj, putOptions{check: refuseClusterTerminating}); err != nil {
			return err
		}
	}

	cmObj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      serverTLSCAName,
			"namespace": systemNamespace,
			"labels":    systemLabels(partConsole),
		},
		"data": map[string]any{
			"ca.crt": string(certPEM),
		},
	}}
	if err := a.objects().put(ctx, cmObj, putOptions{check: refuseClusterTerminating}); err != nil {
		return err
	}

	cpPub, others, err := a.publicAddresses(ctx, model.Node{}, "")
	if err != nil {
		return err
	}
	if !cpPub.IsValid() && len(others) == 0 {
		if err := a.objects().put(ctx, privateDefaultTLSStoreObject(), putOptions{check: refuseClusterTerminating}); err != nil {
			return err
		}
	}
	return nil
}
