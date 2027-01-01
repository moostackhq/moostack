package server

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/store"
)

const (
	defaultJoinTokenTTL = 15 * time.Minute
	maxJoinRequestLen   = 64 << 10
	joinReconcilePeriod = 10 * time.Second
	joinRollbackTimeout = 30 * time.Second
	minWorkerMemoryMiB   = 806
	maxWorkerMemoryMiB   = 16 * 1024 * 1024
	joinTokenExpiredMsg         = "join token expired"
	joinTokenExpiringIntent     = "join token expiring"
	joinTokenPrepInterruptedMsg = "join preparation interrupted"
	maxPendingJoinRollbacks     = 256
)

var (
	clusterPodCIDR     = netip.MustParsePrefix("10.42.0.0/16")
	clusterServiceCIDR = netip.MustParsePrefix("10.43.0.0/16")
)

var (
	ErrInvalidNodeRequest = errors.New("invalid node request")
	ErrNodeStillRunning   = fmt.Errorf("%w: node is still running", store.ErrConflict)
	ErrNodeNotDrained     = fmt.Errorf("%w: node is not drained", store.ErrConflict)
	ErrJoinTokenUsed      = fmt.Errorf("%w: join token already succeeded", store.ErrConflict)
	ErrJoinFailed         = errors.New("node join failed")
)

type nodeValidationError struct{ err error }

func (e nodeValidationError) Error() string { return e.err.Error() }
func (e nodeValidationError) Unwrap() error { return e.err }
func (e nodeValidationError) Is(target error) bool {
	return target == ErrInvalidNodeRequest
}

type nodeVolumesError struct {
	node    string
	volumes []string
}

func (e *nodeVolumesError) Error() string {
	return fmt.Sprintf("%s holds the local volumes %s, which will be lost when it is removed", e.node, strings.Join(e.volumes, ", "))
}

func (e *nodeVolumesError) Is(target error) bool {
	return target == store.ErrConflict
}

type ephemeralJoin struct {
	bootstrapToken string
	joinSecret     string
	serverURL      string
	connectTo      string
	serverCACert   string
	engineVersion  string
	controlPlane   netip.Addr
}

type CreateJoinTokenRequest struct {
	Name           string `json:"name,omitempty"`
	PrivateAddress string `json:"private_address,omitempty"`
	Target         string `json:"target,omitempty"`
	HostKey        string `json:"host_key,omitempty"`
	ServerURL      string `json:"server_url,omitempty"`
	UsePrivateLink bool   `json:"use_private_link,omitempty"`
}

type JoinBundleResponse struct {
	EngineVersion    string `json:"engine_version"`
	ControlPlane     string `json:"control_plane"`
	BootstrapToken   string `json:"bootstrap_token"`
	JoinSecret       string `json:"join_secret"`
	Registry         string `json:"registry,omitempty"`
	RegistryPort     uint16 `json:"registry_port,omitempty"`
	RegistryCACert   string `json:"registry_ca_cert,omitempty"`
	RegistryNodeCert string `json:"registry_node_cert,omitempty"`
	RegistryNodeKey  string `json:"registry_node_key,omitempty"`
}

type CreateJoinTokenResponse struct {
	ID           string              `json:"id"`
	NodeName     string              `json:"node_name,omitempty"`
	ExpiresAt    time.Time           `json:"expires_at"`
	JoinCommand  string              `json:"join_command"`
	ServerURL    string              `json:"server_url"`
	ConnectTo    string              `json:"connect_to,omitempty"`
	ServerCACert string              `json:"server_ca_cert,omitempty"`
	Bundle       *JoinBundleResponse `json:"bundle,omitempty"`
}

type JoinTokenView struct {
	ID             string                `json:"id"`
	NodeName       string                `json:"node_name,omitempty"`
	PrivateAddress string                `json:"private_address,omitempty"`
	Status         store.JoinTokenStatus `json:"status"`
	Error          string                `json:"error,omitempty"`
	CreatedAt      time.Time             `json:"created_at"`
	ExpiresAt      time.Time             `json:"expires_at"`
	UsedAt         *time.Time            `json:"used_at,omitempty"`
	RevokedAt      *time.Time            `json:"revoked_at,omitempty"`
}

type PrepareNodeJoinRequest struct {
	Name           string `json:"name,omitempty"`
	PrivateAddress string `json:"private_address"`
	PublicAddress  string `json:"public_address,omitempty"`
	Interface      string `json:"interface"`
	Architecture   string `json:"architecture"`
	MemoryMiB      int    `json:"memory_mib"`
	Target         string `json:"target,omitempty"`
	HostKey        string `json:"host_key,omitempty"`
	Mode           string `json:"mode,omitempty"` // "" (pull script) or "cli"
}

type PrepareNodeJoinResponse struct {
	NodeName string                   `json:"node_name"`
	Payload  *model.WorkerJoinPayload `json:"payload,omitempty"`
}

type FailNodeJoinRequest struct {
	Reason string `json:"reason,omitempty"`
}

type DrainNodeRequest struct {
	ExpectedClusterRevision int64  `json:"expected_cluster_revision"`
	LoseVolumes             bool   `json:"lose_volumes,omitempty"`
	IdempotencyKey          string `json:"idempotency_key,omitempty"`
}

type CancelNodeRemoveRequest struct {
	ExpectedClusterRevision int64 `json:"expected_cluster_revision"`
}

type BeginNodeUninstallRequest struct {
	ExpectedClusterRevision int64  `json:"expected_cluster_revision"`
	ExpectedTarget          string `json:"expected_target,omitempty"`
	ExpectedHostKey         string `json:"expected_host_key,omitempty"`
	ExpectedPrivateAddress  string `json:"expected_private_address,omitempty"`
	Force                   bool   `json:"force,omitempty"`
	LoseVolumes             bool   `json:"lose_volumes,omitempty"`
}

type BeginNodeUninstallResponse struct {
	Node            string           `json:"node"`
	Status          store.NodeStatus `json:"status"`
	ClusterRevision int64            `json:"cluster_revision"`
	ReservationID   string           `json:"reservation_id"`
}

type RemoveNodeRequest struct {
	ExpectedClusterRevision int64  `json:"expected_cluster_revision"`
	Force                   bool   `json:"force,omitempty"`
	Uninstalled             bool   `json:"uninstalled,omitempty"`
	UninstallToken          string `json:"uninstall_token,omitempty"`
	LoseVolumes             bool   `json:"lose_volumes,omitempty"`
	IdempotencyKey          string `json:"idempotency_key,omitempty"`
}

type SyncNodeSSHRequest struct {
	Target  string `json:"target"`
	HostKey string `json:"host_key"`
}

type NodeLifecycleView struct {
	Name             string              `json:"name"`
	ControlPlane     bool                `json:"control_plane"`
	Address          string              `json:"address,omitempty"`
	PublicAddress    string              `json:"public_address,omitempty"`
	Architecture     string              `json:"architecture,omitempty"`
	Version          string              `json:"version,omitempty"`
	MemoryMiB        int                 `json:"memory_mib,omitempty"`
	Readiness        model.NodeReadiness `json:"readiness"`
	Cordoned         bool                `json:"cordoned"`
	Status           store.NodeStatus    `json:"status"`
	Managed          bool                `json:"managed,omitempty"`
	Target           string              `json:"target,omitempty"`
	HostKey          string              `json:"host_key,omitempty"`
	LocalVolumes     []string            `json:"local_volumes,omitempty"`
	UninstallCommand string              `json:"uninstall_command,omitempty"`
}

type NodesOverviewResponse struct {
	ClusterRevision  int64               `json:"cluster_revision"`
	Nodes            []NodeLifecycleView `json:"nodes"`
	JoinTokens       []JoinTokenView     `json:"join_tokens,omitempty"`
	UninstallCommand string              `json:"uninstall_command,omitempty"`
}

func randomSecretHex(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func (s *Service) setEphemeralJoin(id string, ej ephemeralJoin) {
	s.joinMu.Lock()
	defer s.joinMu.Unlock()
	if s.ephemeralJoins == nil {
		s.ephemeralJoins = map[string]ephemeralJoin{}
	}
	s.ephemeralJoins[id] = ej
}

func (s *Service) getEphemeralJoin(id string) (ephemeralJoin, bool) {
	s.joinMu.Lock()
	defer s.joinMu.Unlock()
	ej, ok := s.ephemeralJoins[id]
	return ej, ok
}

func (s *Service) deleteEphemeralJoin(id string) {
	s.joinMu.Lock()
	defer s.joinMu.Unlock()
	delete(s.ephemeralJoins, id)
}

func (s *Service) resolveControlPlane(base clusterBaseline) (priv, pub netip.Addr, err error) {
	for _, ln := range base.liveNodes {
		if !ln.ControlPlane {
			continue
		}
		if a, perr := netip.ParseAddr(ln.Address); perr == nil && a.Unmap().Is4() {
			priv = a.Unmap()
		}
		if a, perr := netip.ParseAddr(ln.PublicAddress); perr == nil && isPublicIPv4(a) {
			pub = a.Unmap()
		}
		if priv.IsValid() {
			return priv, pub, nil
		}
	}
	for _, sn := range base.storedNodes {
		if !sn.ControlPlane {
			continue
		}
		if a, perr := netip.ParseAddr(sn.PrivateAddress); perr == nil && a.Unmap().Is4() {
			priv = a.Unmap()
		}
		if a, perr := netip.ParseAddr(sn.PublicAddress); perr == nil && isPublicIPv4(a) {
			pub = a.Unmap()
		}
		if priv.IsValid() {
			return priv, pub, nil
		}
	}
	return netip.Addr{}, netip.Addr{}, errors.New("cluster control plane address could not be determined")
}

func checkClusterCIDROverlap(addr netip.Addr) error {
	a := addr.Unmap()
	if clusterPodCIDR.Contains(a) || clusterServiceCIDR.Contains(a) {
		return fmt.Errorf("%s overlaps cluster networks (%s, %s)", a, clusterPodCIDR, clusterServiceCIDR)
	}
	return nil
}

func checkInterfaceName(iface string) error {
	if iface == "" || len(iface) > 15 {
		return fmt.Errorf("interface %q is invalid", iface)
	}
	for _, r := range iface {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.') {
			return fmt.Errorf("interface %q contains invalid characters", iface)
		}
	}
	return nil
}

func validateSSHTargetAndHostKey(target, hostKey string) (string, string, error) {
	t := strings.TrimSpace(target)
	hk := strings.TrimSpace(hostKey)
	if len(t) > 256 || strings.ContainsFunc(t, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) {
		return "", "", nodeValidationError{err: errors.New("target contains invalid characters")}
	}
	if hk != "" {
		if len(hk) > 4096 || strings.ContainsAny(hk, "\r\n") {
			return "", "", nodeValidationError{err: errors.New("host_key must be a single-line SSH public key")}
		}
		_, _, _, rest, err := ssh.ParseAuthorizedKey([]byte(hk))
		if err != nil {
			return "", "", nodeValidationError{err: fmt.Errorf("host_key is not a valid SSH public key: %w", err)}
		}
		if len(strings.TrimSpace(string(rest))) > 0 {
			return "", "", nodeValidationError{err: errors.New("host_key must be a single-line SSH public key")}
		}
	}
	return t, hk, nil
}

func (s *Service) resolveJoinEndpoint(ctx context.Context, base clusterBaseline, cpPriv, cpPub netip.Addr, reqURL string, usePrivateLink bool) (serverURL, connectTo, caCert string, err error) {
	effectiveDomain := cmp.Or(base.live.Domain, base.stored.Domain)
	effectiveACMECA := strings.TrimSpace(cmp.Or(base.live.ACME.CA, base.stored.ACME.CA))

	firstPub := cpPub
	for _, ln := range base.liveNodes {
		if !firstPub.IsValid() {
			if a, perr := netip.ParseAddr(ln.PublicAddress); perr == nil && isPublicIPv4(a) {
				firstPub = a.Unmap()
			}
		}
	}
	hasPublic := firstPub.IsValid()

	if strings.TrimSpace(reqURL) != "" {
		u, perr := url.Parse(strings.TrimSpace(reqURL))
		if perr != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
			return "", "", "", nodeValidationError{err: errors.New("invalid server_url: must be an https:// origin without credentials, path, query, or fragment")}
		}
		serverURL = "https://" + u.Host
		hostOnly := u.Hostname()
		if addr, aerr := netip.ParseAddr(hostOnly); aerr == nil && addr.Unmap() == cpPriv {
			if !hasPublic {
				ca, cerr := s.cluster.ServerTLSCA(ctx)
				if cerr != nil {
					return "", "", "", fmt.Errorf("reading private server TLS CA: %w", cerr)
				}
				if strings.TrimSpace(ca) == "" {
					return "", "", "", errors.New("private server TLS CA is unavailable; re-apply the cluster server to generate it")
				}
				caCert = ca
			} else if firstPub.IsValid() {
				serverURL = "https://" + firstPub.String()
				connectTo = fmt.Sprintf("%s:443:%s:443", firstPub.String(), cpPriv.String())
				caCert = effectiveACMECA
			}
		} else {
			caCert = effectiveACMECA
		}
		return serverURL, connectTo, caCert, nil
	}

	switch {
	case !hasPublic:
		serverURL = "https://" + cpPriv.String()
		ca, cerr := s.cluster.ServerTLSCA(ctx)
		if cerr != nil {
			return "", "", "", fmt.Errorf("reading private server TLS CA: %w", cerr)
		}
		if strings.TrimSpace(ca) == "" {
			return "", "", "", errors.New("private server TLS CA is unavailable; re-apply the cluster server to generate it")
		}
		caCert = ca
	case effectiveDomain != "":
		serverURL = "https://console." + effectiveDomain
		caCert = effectiveACMECA
		if usePrivateLink {
			connectTo = fmt.Sprintf("console.%s:443:%s:443", effectiveDomain, cpPriv.String())
		}
	default:
		serverURL = "https://" + firstPub.String()
		caCert = effectiveACMECA
		if usePrivateLink {
			connectTo = fmt.Sprintf("%s:443:%s:443", firstPub.String(), cpPriv.String())
		}
	}
	return serverURL, connectTo, caCert, nil
}

func formatJoinCommand(serverURL, connectTo, caCert, joinID, joinSecret string) string {
	scriptURL := strings.TrimRight(serverURL, "/") + "/api/v1/nodes/join/" + joinID + "/script"
	connectFlag := ""
	if connectTo != "" {
		connectFlag = " --connect-to " + shellSingleQuote(connectTo)
	}
	if strings.TrimSpace(caCert) == "" {
		inner := fmt.Sprintf(`s=$(mktemp); trap 'rm -f "$s"' EXIT INT TERM; curl -fsSL --connect-timeout 15 --max-time 60%s -H %s -o "$s" %s && sudo sh "$s"`,
			connectFlag,
			shellSingleQuote("Authorization: Bearer "+joinSecret),
			shellSingleQuote(scriptURL),
		)
		return "sh -c " + shellSingleQuote(inner)
	}
	caB64 := base64.StdEncoding.EncodeToString([]byte(caCert))
	inner := fmt.Sprintf(`ca=$(mktemp); s=$(mktemp); trap 'rm -f "$ca" "$s"' EXIT INT TERM; printf '%%s' %s | base64 -d > "$ca"; curl -fsSL --connect-timeout 15 --max-time 60 --cacert "$ca"%s -H %s -o "$s" %s && sudo sh "$s"`,
		shellSingleQuote(caB64),
		connectFlag,
		shellSingleQuote("Authorization: Bearer "+joinSecret),
		shellSingleQuote(scriptURL),
	)
	return "sh -c " + shellSingleQuote(inner)
}

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func joinTokenActive(tok store.JoinTokenRecord, now time.Time) bool {
	return !tok.Status.Terminal() && tok.Error == "" && tok.RevokedAt == nil && tok.ExpiresAt.After(now)
}

func (s *Service) setPreparingJoinToken(id string) {
	if id == "" {
		return
	}
	s.joinMu.Lock()
	if s.preparingJoins == nil {
		s.preparingJoins = map[string]struct{}{}
	}
	s.preparingJoins[id] = struct{}{}
	s.joinMu.Unlock()
}

func (s *Service) clearPreparingJoinToken(id string) {
	if id == "" {
		return
	}
	s.joinMu.Lock()
	delete(s.preparingJoins, id)
	s.joinMu.Unlock()
}

func (s *Service) isPreparingJoinToken(id string) bool {
	if id == "" {
		return false
	}
	s.joinMu.Lock()
	_, ok := s.preparingJoins[id]
	s.joinMu.Unlock()
	return ok
}

func (s *Service) isJoinTokenActive(tok store.JoinTokenRecord, now time.Time) bool {
	if tok.Status == store.JoinTokenPending && tok.BundleFetchedAt != nil && !s.isPreparingJoinToken(tok.ID) {
		return false
	}
	return joinTokenActive(tok, now) && !s.hasPendingJoinRollback(tok.ID)
}

func (s *Service) nextFreeNodeName(live []model.NodeState, stored []store.NodeRecord, tokens []store.JoinTokenRecord, now time.Time) string {
	used := map[string]bool{}
	for _, n := range live {
		used[n.Name] = true
	}
	for _, n := range stored {
		used[n.Name] = true
	}
	for _, tok := range tokens {
		if s.isJoinTokenActive(tok, now) && tok.NodeName != "" {
			used[tok.NodeName] = true
		}
	}
	for i := 1; ; i++ {
		cand := fmt.Sprintf("node%d", i)
		if !used[cand] {
			return cand
		}
	}
}

func (s *Service) bumpClusterRevision(ctx context.Context, source model.AppSource) (int64, error) {
	if s.store == nil {
		return 0, nil
	}
	rec, err := s.store.GetClusterState(ctx)
	if errors.Is(err, store.ErrNotFound) {
		base, berr := s.readClusterBaseline(ctx)
		if berr != nil {
			return 0, berr
		}
		rec = initialClusterRecordFromBaseline(base)
		rec.Source = cmp.Or(source, model.AppSourceConsole)
		updated, perr := s.store.PutClusterState(ctx, rec, 0)
		if perr != nil {
			return 0, perr
		}
		return updated.Revision, nil
	}
	if err != nil {
		return 0, err
	}
	if source != "" && rec.Source == "" {
		rec.Source = source
	}
	rec.UpdatedAt = time.Now().UTC()
	updated, err := s.store.PutClusterState(ctx, rec, rec.Revision)
	if err != nil {
		return 0, err
	}
	return updated.Revision, nil
}

// NodesOverview returns merged live and SQLite node state along with active
// and recent join tokens.
func (s *Service) NodesOverview(ctx context.Context) (NodesOverviewResponse, error) {
	base, err := s.readClusterBaseline(ctx)
	if err != nil {
		return NodesOverviewResponse{}, err
	}
	liveByName := make(map[string]model.NodeState, len(base.liveNodes))
	for _, ln := range base.liveNodes {
		liveByName[ln.Name] = ln
	}
	storedByName := make(map[string]store.NodeRecord, len(base.storedNodes))
	for _, sn := range base.storedNodes {
		storedByName[sn.Name] = sn
	}

	namesSet := map[string]struct{}{}
	for name := range liveByName {
		namesSet[name] = struct{}{}
	}
	for name := range storedByName {
		namesSet[name] = struct{}{}
	}
	names := make([]string, 0, len(namesSet))
	for name := range namesSet {
		names = append(names, name)
	}
	slices.Sort(names)

	uninstallCmd := s.cluster.NodeUninstallCommand()
	views := make([]NodeLifecycleView, 0, len(names))
	for _, name := range names {
		ln, hasLive := liveByName[name]
		sn, hasStored := storedByName[name]
		v := NodeLifecycleView{
			Name:   name,
			Status: store.NodeStatusActive,
		}
		if hasStored {
			v.Managed = true
			v.ControlPlane = sn.ControlPlane
			v.Address = sn.PrivateAddress
			v.PublicAddress = sn.PublicAddress
			v.Architecture = sn.Architecture
			v.MemoryMiB = sn.MemoryMiB
			v.Status = sn.Status
			v.Target = sn.Target
			v.HostKey = sn.HostKey
		}
		if hasLive {
			v.ControlPlane = ln.ControlPlane
			v.Address = cmp.Or(ln.Address, v.Address)
			v.PublicAddress = cmp.Or(ln.PublicAddress, v.PublicAddress)
			v.Architecture = cmp.Or(ln.Architecture, v.Architecture)
			v.Version = ln.Version
			if ln.MemoryMiB > 0 {
				v.MemoryMiB = ln.MemoryMiB
			}
			v.Readiness = ln.Readiness
			v.Cordoned = ln.Cordoned
		} else {
			v.Readiness = model.NodeNotReady
		}
		if !v.ControlPlane {
			if vols, verr := s.cluster.NodeVolumes(ctx, name); verr == nil && len(vols) > 0 {
				v.LocalVolumes = vols
			}
		}
		if v.Status == store.NodeStatusPendingUninstall || v.Status == store.NodeStatusUninstalling {
			v.UninstallCommand = uninstallCmd
		}
		views = append(views, v)
	}

	var tokenViews []JoinTokenView
	if s.store != nil {
		if toks, terr := s.store.ListJoinTokens(ctx); terr == nil {
			for _, tok := range toks {
				tokenViews = append(tokenViews, joinTokenViewFromRecord(tok))
			}
		}
	}
	return NodesOverviewResponse{
		ClusterRevision:  base.stored.Revision,
		Nodes:            views,
		JoinTokens:       tokenViews,
		UninstallCommand: uninstallCmd,
	}, nil
}

func joinTokenViewFromRecord(tok store.JoinTokenRecord) JoinTokenView {
	return JoinTokenView{
		ID:             tok.ID,
		NodeName:       tok.NodeName,
		PrivateAddress: tok.PrivateAddress,
		Status:         tok.Status,
		Error:          tok.Error,
		CreatedAt:      tok.CreatedAt,
		ExpiresAt:      tok.ExpiresAt,
		UsedAt:         tok.UsedAt,
		RevokedAt:      tok.RevokedAt,
	}
}

// CreateJoinToken mints a short-lived cluster bootstrap token paired with a
// single-use join pull secret and returns the CA-pinned join command + bundle.
func (s *Service) CreateJoinToken(ctx context.Context, req CreateJoinTokenRequest) (CreateJoinTokenResponse, error) {
	if s.store == nil || s.ops == nil {
		return CreateJoinTokenResponse{}, errors.New("state store is unavailable")
	}
	s.joinOpMu.Lock()
	defer s.joinOpMu.Unlock()
	var resp CreateJoinTokenResponse
	err := s.ops.RunSync(ctx, "node.join-token", func(ctx context.Context) error {
		var rerr error
		resp, rerr = s.createJoinTokenLocked(ctx, req)
		return rerr
	})
	return resp, err
}

func (s *Service) createJoinTokenLocked(ctx context.Context, req CreateJoinTokenRequest) (CreateJoinTokenResponse, error) {
	base, err := s.readClusterBaseline(ctx)
	if err != nil {
		return CreateJoinTokenResponse{}, err
	}
	cpPriv, cpPub, err := s.resolveControlPlane(base)
	if err != nil {
		return CreateJoinTokenResponse{}, err
	}

	now := time.Now().UTC()
	existingTokens, err := s.store.ListJoinTokens(ctx)
	if err != nil {
		return CreateJoinTokenResponse{}, fmt.Errorf("listing join tokens: %w", err)
	}

	nodeName := strings.TrimSpace(req.Name)
	if nodeName != "" {
		if err := clusterdir.CheckName(nodeName); err != nil {
			return CreateJoinTokenResponse{}, nodeValidationError{err: fmt.Errorf("name: %w", err)}
		}
		for _, ln := range base.liveNodes {
			if ln.Name == nodeName {
				return CreateJoinTokenResponse{}, fmt.Errorf("%w: node %s already exists", store.ErrConflict, nodeName)
			}
		}
		for _, sn := range base.storedNodes {
			if sn.Name == nodeName {
				return CreateJoinTokenResponse{}, fmt.Errorf("%w: node %s already exists", store.ErrConflict, nodeName)
			}
		}
		for _, tok := range existingTokens {
			if s.isJoinTokenActive(tok, now) && tok.NodeName == nodeName {
				return CreateJoinTokenResponse{}, fmt.Errorf("%w: an active join token already reserves node %s", store.ErrConflict, nodeName)
			}
		}
	}

	var privOverride string
	if rawPriv := strings.TrimSpace(req.PrivateAddress); rawPriv != "" {
		addr, perr := netip.ParseAddr(rawPriv)
		if perr != nil || !addr.Unmap().Is4() || !addr.Unmap().IsPrivate() {
			return CreateJoinTokenResponse{}, nodeValidationError{err: fmt.Errorf("private_address %q isn't a private IPv4 address", rawPriv)}
		}
		addr = addr.Unmap()
		if err := checkClusterCIDROverlap(addr); err != nil {
			return CreateJoinTokenResponse{}, nodeValidationError{err: err}
		}
		for _, ln := range base.liveNodes {
			if ln.Address == addr.String() {
				return CreateJoinTokenResponse{}, fmt.Errorf("%w: private address %s is already used by %s", store.ErrConflict, addr, ln.Name)
			}
		}
		for _, sn := range base.storedNodes {
			if sn.PrivateAddress == addr.String() {
				return CreateJoinTokenResponse{}, fmt.Errorf("%w: private address %s is already used by %s", store.ErrConflict, addr, sn.Name)
			}
		}
		for _, tok := range existingTokens {
			if s.isJoinTokenActive(tok, now) && tok.PrivateAddress == addr.String() {
				return CreateJoinTokenResponse{}, fmt.Errorf("%w: an active join token already reserves private address %s", store.ErrConflict, addr)
			}
		}
		privOverride = addr.String()
	}

	sshTarget, sshHostKey, err := validateSSHTargetAndHostKey(req.Target, req.HostKey)
	if err != nil {
		return CreateJoinTokenResponse{}, err
	}

	serverURL, connectTo, caCert, err := s.resolveJoinEndpoint(ctx, base, cpPriv, cpPub, req.ServerURL, req.UsePrivateLink)
	if err != nil {
		return CreateJoinTokenResponse{}, err
	}

	jt, err := s.cluster.CreateJoinToken(ctx, defaultJoinTokenTTL)
	if err != nil {
		return CreateJoinTokenResponse{}, fmt.Errorf("creating cluster bootstrap token: %w", err)
	}
	deleteBootstrap := func() {
		undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), joinRollbackTimeout)
		defer cancel()
		_ = s.cluster.DeleteJoinToken(undo, jt.ID)
	}

	joinID, err := randomSecretHex(8)
	if err != nil {
		deleteBootstrap()
		return CreateJoinTokenResponse{}, err
	}
	joinSecret, err := randomSecretHex(24)
	if err != nil {
		deleteBootstrap()
		return CreateJoinTokenResponse{}, err
	}
	secretHash := sha256.Sum256([]byte(joinSecret))

	rec := store.JoinTokenRecord{
		ID:               joinID,
		SecretHash:       secretHash,
		BootstrapTokenID: jt.ID,
		NodeName:         nodeName,
		PrivateAddress:   privOverride,
		Target:           sshTarget,
		HostKey:          sshHostKey,
		Status:           store.JoinTokenPending,
		CreatedAt:        now,
		ExpiresAt:        jt.ExpiresAt,
	}
	if err := s.store.CreateJoinToken(ctx, rec); err != nil {
		deleteBootstrap()
		return CreateJoinTokenResponse{}, fmt.Errorf("persisting join token: %w", err)
	}

	s.setEphemeralJoin(joinID, ephemeralJoin{
		bootstrapToken: jt.Token,
		joinSecret:     joinSecret,
		serverURL:      serverURL,
		connectTo:      connectTo,
		serverCACert:   caCert,
		engineVersion:  base.engine.Version,
		controlPlane:   cpPriv,
	})

	bundle := &JoinBundleResponse{
		EngineVersion:  base.engine.Version,
		ControlPlane:   cpPriv.String(),
		BootstrapToken: jt.Token,
		JoinSecret:     joinSecret,
	}
	if s.registry != nil {
		regAddr, nodeTLS := s.registry.NodePullTLS()
		if regAddr != "" && nodeTLS != nil {
			_, portStr, perr := net.SplitHostPort(regAddr)
			if perr == nil {
				if p, err := strconv.Atoi(portStr); err == nil && p > 0 && p <= 65535 {
					bundle.Registry = registry.Name
					bundle.RegistryPort = uint16(p)
					bundle.RegistryCACert = string(nodeTLS.CACert)
					bundle.RegistryNodeCert = string(nodeTLS.ClientCert)
					bundle.RegistryNodeKey = string(nodeTLS.ClientKey)
				}
			}
		}
	}

	return CreateJoinTokenResponse{
		ID:           joinID,
		NodeName:     nodeName,
		ExpiresAt:    jt.ExpiresAt,
		JoinCommand:  formatJoinCommand(serverURL, connectTo, caCert, joinID, joinSecret),
		ServerURL:    serverURL,
		ConnectTo:    connectTo,
		ServerCACert: caCert,
		Bundle:       bundle,
	}, nil
}

func (s *Service) ListJoinTokens(ctx context.Context) ([]JoinTokenView, error) {
	if s.store == nil {
		return nil, nil
	}
	toks, err := s.store.ListJoinTokens(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]JoinTokenView, len(toks))
	for i, tok := range toks {
		out[i] = joinTokenViewFromRecord(tok)
	}
	return out, nil
}

func (s *Service) authenticateJoinSecret(ctx context.Context, id, secret string) (store.JoinTokenRecord, error) {
	if s.store == nil || strings.TrimSpace(id) == "" || strings.TrimSpace(secret) == "" {
		return store.JoinTokenRecord{}, auth.ErrInvalidToken
	}
	tok, err := s.store.GetJoinToken(ctx, id)
	if err != nil {
		return store.JoinTokenRecord{}, auth.ErrInvalidToken
	}
	gotHash := sha256.Sum256([]byte(secret))
	if subtle.ConstantTimeCompare(tok.SecretHash[:], gotHash[:]) != 1 {
		return store.JoinTokenRecord{}, auth.ErrInvalidToken
	}
	return tok, nil
}

// RenderJoinScript renders the POSIX sh pull-join script for a valid,
// unexpired, unconsumed join token.
func (s *Service) RenderJoinScript(ctx context.Context, id, secret string) (string, error) {
	tok, err := s.authenticateJoinSecret(ctx, id, secret)
	if err != nil {
		return "", err
	}
	now := time.Now().UTC()
	if !s.isJoinTokenActive(tok, now) {
		return "", fmt.Errorf("%w: join token is expired or no longer active", store.ErrConflict)
	}
	if tok.BundleFetchedAt != nil {
		return "", store.ErrJoinTokenConsumed
	}
	ej, ok := s.getEphemeralJoin(id)
	if !ok {
		return "", fmt.Errorf("%w: join token session is no longer available; generate a new join token", store.ErrConflict)
	}
	var privOverride netip.Addr
	if tok.PrivateAddress != "" {
		privOverride, _ = netip.ParseAddr(tok.PrivateAddress)
	}
	return s.cluster.RenderWorkerJoinScript(model.WorkerJoinScriptConfig{
		EngineVersion:  ej.engineVersion,
		ControlPlane:   ej.controlPlane,
		NodeName:       tok.NodeName,
		PrivateAddress: privOverride,
		ServerURL:      ej.serverURL,
		ConnectTo:      ej.connectTo,
		ServerCACert:   ej.serverCACert,
		JoinID:         id,
		JoinSecret:     secret,
	})
}

// PrepareNodeJoin consumes the single-use join bundle, validates discovered
// worker facts, reconciles pre-join node isolation (blocking the new worker's
// IPs before the agent starts), and returns the single-use worker join payload.
func (s *Service) PrepareNodeJoin(ctx context.Context, id, secret string, req PrepareNodeJoinRequest) (PrepareNodeJoinResponse, error) {
	if s.store == nil || s.ops == nil {
		return PrepareNodeJoinResponse{}, errors.New("state store is unavailable")
	}
	secretHash := sha256.Sum256([]byte(secret))

	if req.Mode != "" && req.Mode != "cli" {
		return PrepareNodeJoinResponse{}, nodeValidationError{err: fmt.Errorf("unsupported join mode %q", req.Mode)}
	}
	privAddr, err := netip.ParseAddr(strings.TrimSpace(req.PrivateAddress))
	if err != nil || !privAddr.Unmap().Is4() || !privAddr.Unmap().IsPrivate() {
		return PrepareNodeJoinResponse{}, nodeValidationError{err: fmt.Errorf("private_address %q isn't a private IPv4 address", req.PrivateAddress)}
	}
	privAddr = privAddr.Unmap()
	if err := checkClusterCIDROverlap(privAddr); err != nil {
		return PrepareNodeJoinResponse{}, nodeValidationError{err: err}
	}

	var pubAddr netip.Addr
	if rawPub := strings.TrimSpace(req.PublicAddress); rawPub != "" {
		a, perr := netip.ParseAddr(rawPub)
		if perr != nil || !isPublicIPv4(a) {
			return PrepareNodeJoinResponse{}, nodeValidationError{err: fmt.Errorf("public_address %q isn't a public IPv4 address", rawPub)}
		}
		pubAddr = a.Unmap()
	}
	iface := strings.TrimSpace(req.Interface)
	if err := checkInterfaceName(iface); err != nil {
		return PrepareNodeJoinResponse{}, nodeValidationError{err: err}
	}
	arch := strings.TrimSpace(req.Architecture)
	if arch != "amd64" && arch != "arm64" {
		return PrepareNodeJoinResponse{}, nodeValidationError{err: fmt.Errorf("unsupported architecture %q", arch)}
	}
	if req.MemoryMiB < minWorkerMemoryMiB || req.MemoryMiB > maxWorkerMemoryMiB {
		return PrepareNodeJoinResponse{}, nodeValidationError{err: fmt.Errorf("memory_mib %d must be between %d and %d", req.MemoryMiB, minWorkerMemoryMiB, maxWorkerMemoryMiB)}
	}

	s.joinOpMu.Lock()
	defer s.joinOpMu.Unlock()

	var resp PrepareNodeJoinResponse
	err = s.ops.RunSync(ctx, "node.join-prepare", func(ctx context.Context) error {
		var perr error
		resp, perr = s.prepareNodeJoinLocked(ctx, id, secretHash, req, privAddr, pubAddr, iface, arch)
		return perr
	})
	return resp, err
}

func (s *Service) prepareNodeJoinLocked(ctx context.Context, id string, secretHash [32]byte, req PrepareNodeJoinRequest, privAddr, pubAddr netip.Addr, iface, arch string) (PrepareNodeJoinResponse, error) {
	if s.hasPendingJoinRollback(id) {
		cur, gerr := s.store.GetJoinToken(ctx, id)
		if gerr != nil {
			if errors.Is(gerr, store.ErrNotFound) {
				return PrepareNodeJoinResponse{}, auth.ErrInvalidToken
			}
			return PrepareNodeJoinResponse{}, gerr
		}
		if subtle.ConstantTimeCompare(cur.SecretHash[:], secretHash[:]) != 1 {
			return PrepareNodeJoinResponse{}, auth.ErrInvalidToken
		}
		return PrepareNodeJoinResponse{}, fmt.Errorf("%w: join token is rolling back", store.ErrConflict)
	}
	s.setPreparingJoinToken(id)
	defer s.clearPreparingJoinToken(id)
	now := time.Now().UTC()
	ej, hasEJ := s.getEphemeralJoin(id)
	tok, err := s.store.ClaimJoinTokenBundle(ctx, id, secretHash, now)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return PrepareNodeJoinResponse{}, auth.ErrInvalidToken
		}
		return PrepareNodeJoinResponse{}, err
	}
	rollbackClaimedLocked := func(reason string) {
		undo, cancel := lockAwareRollbackContext(ctx, joinRollbackTimeout)
		defer cancel()
		if rerr := s.rollbackJoinTokenLocked(undo, tok, reason, store.JoinTokenFailed); rerr != nil {
			s.recordPendingJoinRollback(tok.ID, reason, store.JoinTokenFailed, time.Now().UTC())
		}
	}
	if !hasEJ && req.Mode != "cli" {
		rollbackClaimedLocked("join session expired on server restart")
		return PrepareNodeJoinResponse{}, fmt.Errorf("%w: join token session is no longer available; generate a new join token", store.ErrConflict)
	}
	if tok.PrivateAddress != "" && tok.PrivateAddress != privAddr.String() {
		rollbackClaimedLocked("private address mismatch")
		return PrepareNodeJoinResponse{}, nodeValidationError{err: fmt.Errorf("private_address %s does not match token pinned address %s", privAddr, tok.PrivateAddress)}
	}

	base, err := s.readClusterBaseline(ctx)
	if err != nil {
		rollbackClaimedLocked(err.Error())
		return PrepareNodeJoinResponse{}, err
	}
	tokens, err := s.store.ListJoinTokens(ctx)
	if err != nil {
		rollbackClaimedLocked(err.Error())
		return PrepareNodeJoinResponse{}, err
	}
	nodeName := cmp.Or(strings.TrimSpace(tok.NodeName), strings.TrimSpace(req.Name))
	if nodeName == "" {
		nodeName = s.nextFreeNodeName(base.liveNodes, base.storedNodes, tokens, now)
	}
	if err := clusterdir.CheckName(nodeName); err != nil {
		rollbackClaimedLocked(err.Error())
		return PrepareNodeJoinResponse{}, nodeValidationError{err: err}
	}
	for _, ln := range base.liveNodes {
		if ln.Name == nodeName {
			rollbackClaimedLocked("node name collision")
			return PrepareNodeJoinResponse{}, fmt.Errorf("%w: node %s already exists", store.ErrConflict, nodeName)
		}
		if ln.Address == privAddr.String() {
			rollbackClaimedLocked("node IP collision")
			return PrepareNodeJoinResponse{}, fmt.Errorf("%w: private address %s is already used by %s", store.ErrConflict, privAddr, ln.Name)
		}
	}
	for _, sn := range base.storedNodes {
		if sn.Name == nodeName {
			rollbackClaimedLocked("node name collision")
			return PrepareNodeJoinResponse{}, fmt.Errorf("%w: node %s already exists", store.ErrConflict, nodeName)
		}
		if sn.PrivateAddress == privAddr.String() {
			rollbackClaimedLocked("node IP collision")
			return PrepareNodeJoinResponse{}, fmt.Errorf("%w: private address %s is already used by %s", store.ErrConflict, privAddr, sn.Name)
		}
	}
	for _, other := range tokens {
		if other.ID == tok.ID || !s.isJoinTokenActive(other, now) {
			continue
		}
		if other.NodeName != "" && other.NodeName == nodeName {
			rollbackClaimedLocked("node name collision with active join token")
			return PrepareNodeJoinResponse{}, fmt.Errorf("%w: node %s is already reserved by an active join token", store.ErrConflict, nodeName)
		}
		if other.PrivateAddress != "" && other.PrivateAddress == privAddr.String() {
			rollbackClaimedLocked("node IP collision with active join token")
			return PrepareNodeJoinResponse{}, fmt.Errorf("%w: private address %s is already reserved by an active join token", store.ErrConflict, privAddr)
		}
	}

	plannedNode := model.Node{
		Name:           nodeName,
		PrivateAddress: privAddr,
		Interface:      iface,
		PublicAddress:  pubAddr,
		Architecture:   arch,
		MemoryMiB:      req.MemoryMiB,
	}

	var payloadPtr *model.WorkerJoinPayload
	if req.Mode != "cli" {
		bundle := model.JoinBundle{
			EngineVersion: ej.engineVersion,
			ControlPlane:  ej.controlPlane,
			Token:         ej.bootstrapToken,
		}
		if s.registry != nil {
			regAddr, nodeTLS := s.registry.NodePullTLS()
			if regAddr != "" && nodeTLS != nil {
				if _, portStr, perr := net.SplitHostPort(regAddr); perr == nil {
					if p, err := strconv.Atoi(portStr); err == nil && p > 0 && p <= 65535 {
						bundle.Registry = registry.Name
						bundle.RegistryPort = uint16(p)
						bundle.RegistryTLS = nodeTLS
					}
				}
			}
		}
		payload, perr := s.cluster.RenderWorkerJoinPayload(plannedNode, bundle)
		if perr != nil {
			rollbackClaimedLocked(perr.Error())
			return PrepareNodeJoinResponse{}, nodeValidationError{err: perr}
		}
		payloadPtr = &payload
	}

	if err := s.reconcilePendingNodeIsolationLocked(ctx, &plannedNode, "", ""); err != nil {
		rollbackClaimedLocked(err.Error())
		return PrepareNodeJoinResponse{}, fmt.Errorf("reconciling pre-join node isolation: %w", err)
	}

	origTok := tok
	tok.NodeName = nodeName
	tok.PrivateAddress = privAddr.String()
	if pubAddr.IsValid() {
		tok.PublicAddress = pubAddr.String()
	}
	tok.Interface = iface
	tok.Architecture = arch
	tok.MemoryMiB = req.MemoryMiB
	tok.Status = store.JoinTokenPrepared
	if err := s.store.UpdateJoinToken(ctx, tok); err != nil {
		undo, cancel := lockAwareRollbackContext(ctx, joinRollbackTimeout)
		defer cancel()
		if rerr := s.rollbackJoinTokenLocked(undo, origTok, err.Error(), store.JoinTokenFailed); rerr != nil {
			s.recordPendingJoinRollback(origTok.ID, err.Error(), store.JoinTokenFailed, time.Now().UTC())
		}
		return PrepareNodeJoinResponse{}, fmt.Errorf("updating prepared join token: %w", err)
	}
	s.deleteEphemeralJoin(id)

	return PrepareNodeJoinResponse{
		NodeName: nodeName,
		Payload:  payloadPtr,
	}, nil
}

// reconcilePendingNodeIsolation serializes node-isolation reconciliation and
// includes all active prepared join tokens from SQLite.
func (s *Service) reconcilePendingNodeIsolation(ctx context.Context, extra *model.Node, exclude string) error {
	s.joinOpMu.Lock()
	defer s.joinOpMu.Unlock()
	return s.reconcilePendingNodeIsolationLocked(ctx, extra, exclude, "")
}

func (s *Service) activePendingNodes(ctx context.Context, exclude, excludeTokenID string) ([]model.Node, error) {
	if s.store == nil {
		return nil, nil
	}
	toks, err := s.store.ListJoinTokens(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing join tokens: %w", err)
	}
	now := time.Now().UTC()
	var pending []model.Node
	seen := map[string]bool{}
	for _, t := range toks {
		if t.ID == excludeTokenID {
			continue
		}
		if t.Status == store.JoinTokenPrepared && s.isJoinTokenActive(t, now) && t.NodeName != "" && t.NodeName != exclude && !seen[t.NodeName] {
			pending = append(pending, nodeFromJoinToken(t))
			seen[t.NodeName] = true
		}
	}
	return pending, nil
}

func (s *Service) reconcilePendingNodeIsolationLocked(ctx context.Context, extra *model.Node, exclude, excludeTokenID string) error {
	var pending []model.Node
	seen := map[string]bool{}
	if extra != nil && extra.Name != "" && extra.Name != exclude {
		pending = append(pending, *extra)
		seen[extra.Name] = true
	}
	storedPending, err := s.activePendingNodes(ctx, exclude, excludeTokenID)
	if err != nil {
		return err
	}
	for _, n := range storedPending {
		if !seen[n.Name] {
			pending = append(pending, n)
			seen[n.Name] = true
		}
	}
	return s.cluster.ReconcileNodeIsolation(ctx, pending, exclude)
}

// CompleteNodeJoin waits for the joining worker to become Ready, revokes the
// bootstrap token, reconciles IP certificates, and persists the node in SQLite.
// If the caller disconnects mid-wait, the token stays prepared; ReconcileJoinTokens
// finalizes it once the node is Ready or rolls it back on expiry.
func (s *Service) CompleteNodeJoin(ctx context.Context, id, secret string) (store.NodeRecord, error) {
	return s.CompleteNodeJoinWithProgress(ctx, id, secret, nil)
}

func idempotencyRequestHash(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func (s *Service) nodeRecordFromUsedToken(ctx context.Context, tok store.JoinTokenRecord) (store.NodeRecord, error) {
	if existing, err := s.store.GetNode(ctx, tok.NodeName); err == nil {
		if !existing.ControlPlane &&
			existing.PrivateAddress == tok.PrivateAddress &&
			existing.PublicAddress == tok.PublicAddress &&
			existing.Target == tok.Target &&
			existing.HostKey == tok.HostKey {
			return existing, nil
		}
	} else if !errors.Is(err, store.ErrNotFound) {
		return store.NodeRecord{}, err
	}
	ts := tok.CreatedAt
	if tok.UsedAt != nil && !tok.UsedAt.IsZero() {
		ts = *tok.UsedAt
	}
	return store.NodeRecord{
		Name:           tok.NodeName,
		ControlPlane:   false,
		Target:         tok.Target,
		HostKey:        tok.HostKey,
		PrivateAddress: tok.PrivateAddress,
		Interface:      tok.Interface,
		PublicAddress:  tok.PublicAddress,
		Architecture:   tok.Architecture,
		MemoryMiB:      tok.MemoryMiB,
		Status:         store.NodeStatusActive,
		CreatedAt:      ts,
		UpdatedAt:      ts,
	}, nil
}

func (s *Service) initClusterFallback(ctx context.Context) *store.ClusterRecord {
	if s.store == nil {
		return nil
	}
	if _, err := s.store.GetClusterState(ctx); err == nil {
		return nil
	}
	base, err := s.readClusterBaseline(ctx)
	if err != nil {
		return nil
	}
	rec := initialClusterRecordFromBaseline(base)
	rec.Source = cmp.Or(rec.Source, model.AppSourceConsole)
	return &rec
}

// CompleteNodeJoinWithProgress forwards readiness wait progress events to onProgress.
func (s *Service) CompleteNodeJoinWithProgress(ctx context.Context, id, secret string, onProgress func(orchestrator.Progress)) (store.NodeRecord, error) {
	tok, err := s.authenticateJoinSecret(ctx, id, secret)
	if err != nil {
		return store.NodeRecord{}, err
	}
	if tok.Status == store.JoinTokenUsed {
		return s.nodeRecordFromUsedToken(ctx, tok)
	}
	if tok.Status != store.JoinTokenPrepared {
		return store.NodeRecord{}, fmt.Errorf("%w: join token is in state %s", store.ErrConflict, tok.Status)
	}
	if tok.Error != "" || tok.RevokedAt != nil || s.hasPendingJoinRollback(tok.ID) {
		return store.NodeRecord{}, fmt.Errorf("%w: join token for %s is rolling back", store.ErrConflict, tok.NodeName)
	}
	now := time.Now().UTC()
	if !tok.ExpiresAt.After(now) {
		s.joinOpMu.Lock()
		replaced, rerr := s.hasActiveReplacementJoinTokenLocked(ctx, tok.ID, tok.NodeName, now)
		s.joinOpMu.Unlock()
		if rerr != nil {
			return store.NodeRecord{}, rerr
		}
		if replaced {
			return store.NodeRecord{}, fmt.Errorf("%w: join token for %s is expired and superseded", store.ErrConflict, tok.NodeName)
		}
	}
	node := nodeFromJoinToken(tok)
	if err := s.cluster.WaitNodeReady(ctx, node, onProgress); err != nil {
		if ctx.Err() != nil {
			return store.NodeRecord{}, context.Cause(ctx)
		}
		undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), joinRollbackTimeout)
		defer cancel()
		if rerr := s.rollbackJoinToken(undo, tok, err.Error(), store.JoinTokenFailed); errors.Is(rerr, ErrJoinTokenUsed) {
			if latest, gerr := s.store.GetJoinToken(undo, tok.ID); gerr == nil && latest.Status == store.JoinTokenUsed {
				return s.nodeRecordFromUsedToken(undo, latest)
			}
			return s.nodeRecordFromUsedToken(undo, tok)
		} else if rerr != nil {
			s.recordPendingJoinRollback(tok.ID, err.Error(), store.JoinTokenFailed, time.Now().UTC())
		}
		return store.NodeRecord{}, fmt.Errorf("%w: waiting for %s to join: %w", ErrJoinFailed, tok.NodeName, err)
	}
	return s.finalizeJoinedNode(ctx, tok, node)
}

func (s *Service) effectiveStoredACME(ctx context.Context) model.ACMEConfig {
	if s.store == nil {
		return model.ACMEConfig{}
	}
	rec, err := s.store.GetClusterState(ctx)
	if err != nil {
		return model.ACMEConfig{}
	}
	return rec.ACME
}

func (s *Service) finalizeJoinedNode(ctx context.Context, tok store.JoinTokenRecord, node model.Node) (store.NodeRecord, error) {
	if s.store == nil || s.ops == nil {
		return store.NodeRecord{}, errors.New("state store is unavailable")
	}
	s.joinOpMu.Lock()
	defer s.joinOpMu.Unlock()

	var rec store.NodeRecord
	err := s.ops.RunSync(ctx, "node.join-finalize", func(ctx context.Context) error {
		var ferr error
		rec, ferr = s.finalizeJoinedNodeLocked(ctx, tok, node)
		return ferr
	})
	return rec, err
}

func (s *Service) finalizeJoinedNodeLocked(ctx context.Context, tok store.JoinTokenRecord, node model.Node) (store.NodeRecord, error) {

	cur, err := s.store.GetJoinToken(ctx, tok.ID)
	if err != nil {
		return store.NodeRecord{}, err
	}
	if cur.Status == store.JoinTokenUsed {
		s.clearPendingJoinRollback(cur.ID)
		return s.nodeRecordFromUsedToken(ctx, cur)
	}
	if cur.Status != store.JoinTokenPrepared {
		return store.NodeRecord{}, fmt.Errorf("%w: join token is in state %s", store.ErrConflict, cur.Status)
	}
	if cur.Error != "" || cur.RevokedAt != nil || s.hasPendingJoinRollback(cur.ID) {
		return store.NodeRecord{}, fmt.Errorf("%w: join token for %s is rolling back", store.ErrConflict, cur.NodeName)
	}
	tok = cur

	now := time.Now().UTC()
	if !tok.ExpiresAt.After(now) {
		replaced, rerr := s.hasActiveReplacementJoinTokenLocked(ctx, tok.ID, tok.NodeName, now)
		if rerr != nil {
			return store.NodeRecord{}, rerr
		}
		if replaced {
			return store.NodeRecord{}, fmt.Errorf("%w: join token for %s is expired and superseded", store.ErrConflict, tok.NodeName)
		}
	}

	if existing, gerr := s.store.GetNode(ctx, node.Name); gerr == nil {
		if existing.ControlPlane ||
			existing.Status != store.NodeStatusActive ||
			existing.PrivateAddress != tok.PrivateAddress ||
			existing.PublicAddress != tok.PublicAddress ||
			existing.Interface != tok.Interface ||
			existing.Architecture != tok.Architecture ||
			existing.Target != tok.Target ||
			existing.HostKey != tok.HostKey {
			return store.NodeRecord{}, fmt.Errorf("%w: node %s is already registered", store.ErrConflict, node.Name)
		}
	} else if !errors.Is(gerr, store.ErrNotFound) {
		return store.NodeRecord{}, gerr
	}

	if err := s.cluster.DeleteJoinToken(ctx, tok.BootstrapTokenID); err != nil {
		slog.ErrorContext(ctx, "revoking bootstrap token after node join", "id", tok.BootstrapTokenID, "err", err)
	}
	s.deleteEphemeralJoin(tok.ID)

	if err := s.cluster.ReconcileNodeCertificates(ctx, s.effectiveStoredACME(ctx), node, ""); err != nil {
		return store.NodeRecord{}, fmt.Errorf("reconciling certificates for %s: %w", node.Name, err)
	}
	if err := s.reconcilePendingNodeIsolationLocked(ctx, &node, "", ""); err != nil {
		return store.NodeRecord{}, fmt.Errorf("reconciling node isolation for %s: %w", node.Name, err)
	}

	now = time.Now().UTC()
	rec := store.NodeRecord{
		Name:           node.Name,
		ControlPlane:   false,
		Target:         tok.Target,
		HostKey:        tok.HostKey,
		PrivateAddress: tok.PrivateAddress,
		Interface:      tok.Interface,
		PublicAddress:  tok.PublicAddress,
		Architecture:   tok.Architecture,
		MemoryMiB:      tok.MemoryMiB,
		Status:         store.NodeStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	tok.Status = store.JoinTokenUsed
	tok.UsedAt = &now
	initCluster := s.initClusterFallback(ctx)
	if _, err := s.store.FinalizeNodeJoin(ctx, rec, tok, initCluster, now); err != nil {
		return store.NodeRecord{}, fmt.Errorf("finalizing joined node %s: %w", node.Name, err)
	}
	s.clearPendingJoinRollback(tok.ID)
	return rec, nil
}

// FailNodeJoin rolls back pre-join isolation, deletes any partial node, and
// revokes the bootstrap token when a worker join fails or is interrupted.
func (s *Service) FailNodeJoin(ctx context.Context, id, secret, reason string) error {
	tok, err := s.authenticateJoinSecret(ctx, id, secret)
	if err != nil {
		return err
	}
	if tok.Status == store.JoinTokenUsed {
		return ErrJoinTokenUsed
	}
	if tok.Status.Terminal() {
		return nil
	}
	reason = cmp.Or(strings.TrimSpace(reason), "join failed")
	if reason == joinTokenExpiringIntent {
		reason = joinTokenExpiredMsg
	} else if reason == joinTokenPrepInterruptedMsg {
		reason = "join failed"
	}
	return s.rollbackJoinToken(ctx, tok, reason, store.JoinTokenFailed)
}

// RevokeJoinToken revokes an active join token, deleting its bootstrap token
// and rolling back any pre-join isolation.
func (s *Service) RevokeJoinToken(ctx context.Context, id string) error {
	if s.store == nil {
		return errors.New("state store is unavailable")
	}
	tok, err := s.store.GetJoinToken(ctx, id)
	if err != nil {
		return err
	}
	if tok.Status.Terminal() {
		return nil
	}
	if err := s.rollbackJoinToken(ctx, tok, "revoked by operator", store.JoinTokenRevoked); err != nil && !errors.Is(err, ErrJoinTokenUsed) {
		return err
	}
	return nil
}

func (s *Service) recordPendingJoinRollback(id, reason string, status store.JoinTokenStatus, now time.Time) {
	if id == "" {
		return
	}
	s.joinMu.Lock()
	defer s.joinMu.Unlock()
	if s.pendingRollbacks == nil {
		s.pendingRollbacks = map[string]pendingJoinRollback{}
	}
	prev, exists := s.pendingRollbacks[id]
	if !exists && len(s.pendingRollbacks) >= maxPendingJoinRollbacks {
		var oldestID string
		var oldestAt time.Time
		first := true
		for pid, cur := range s.pendingRollbacks {
			if first || cur.at.Before(oldestAt) || (cur.at.Equal(oldestAt) && pid < oldestID) {
				oldestID = pid
				oldestAt = cur.at
				first = false
			}
		}
		if !first {
			delete(s.pendingRollbacks, oldestID)
		}
	}
	s.pendingRollbackSeq++
	entry := prev
	if !exists {
		entry = pendingJoinRollback{status: status, reason: reason, at: now, seq: s.pendingRollbackSeq}
	} else {
		entry.seq = s.pendingRollbackSeq
	}
	if status == store.JoinTokenRevoked {
		entry.status = store.JoinTokenRevoked
		if entry.revokedAt == nil {
			t := now
			entry.revokedAt = &t
		}
	} else if !exists {
		entry.status = status
	}
	if entry.reason == "" && reason != "" {
		entry.reason = reason
	}
	s.pendingRollbacks[id] = entry
}

func (s *Service) currentPendingRollbackSeq() uint64 {
	s.joinMu.Lock()
	defer s.joinMu.Unlock()
	return s.pendingRollbackSeq
}

func (s *Service) prunePendingJoinRollbacks(toks []store.JoinTokenRecord, snapSeq uint64) {
	s.joinMu.Lock()
	defer s.joinMu.Unlock()
	if len(s.pendingRollbacks) == 0 {
		return
	}
	seen := make(map[string]store.JoinTokenStatus, len(toks))
	for _, tok := range toks {
		seen[tok.ID] = tok.Status
	}
	for id, entry := range s.pendingRollbacks {
		status, ok := seen[id]
		if ok {
			if status.Terminal() {
				delete(s.pendingRollbacks, id)
			}
		} else if entry.seq <= snapSeq {
			delete(s.pendingRollbacks, id)
		}
	}
}

func (s *Service) pendingJoinRollback(id string) (pendingJoinRollback, bool) {
	if id == "" {
		return pendingJoinRollback{}, false
	}
	s.joinMu.Lock()
	defer s.joinMu.Unlock()
	entry, ok := s.pendingRollbacks[id]
	return entry, ok
}

func (s *Service) hasPendingJoinRollback(id string) bool {
	_, ok := s.pendingJoinRollback(id)
	return ok
}

func (s *Service) clearPendingJoinRollback(id string) {
	if id == "" {
		return
	}
	s.joinMu.Lock()
	delete(s.pendingRollbacks, id)
	s.joinMu.Unlock()
}

type expiryAction int

const (
	expirySkip expiryAction = iota
	expiryFinalize
	expiryRollback
)

func (s *Service) recheckJoinExpiryLocked(ctx context.Context, snap store.JoinTokenRecord, now time.Time) (store.JoinTokenRecord, expiryAction, model.Node, error) {
	cur, err := s.store.GetJoinToken(ctx, snap.ID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			s.clearPendingJoinRollback(snap.ID)
			return store.JoinTokenRecord{}, expirySkip, model.Node{}, nil
		}
		return store.JoinTokenRecord{}, expirySkip, model.Node{}, err
	}
	if cur.Status.Terminal() {
		s.clearPendingJoinRollback(cur.ID)
		return cur, expirySkip, model.Node{}, nil
	}
	if cur.RevokedAt != nil || cur.Error != "" || s.hasPendingJoinRollback(cur.ID) {
		return cur, expiryRollback, model.Node{}, nil
	}
	if cur.ExpiresAt.After(now) {
		return cur, expirySkip, model.Node{}, nil
	}
	if cur.Status == store.JoinTokenPending && cur.BundleFetchedAt != nil && s.isPreparingJoinToken(cur.ID) {
		return cur, expirySkip, model.Node{}, nil
	}
	if cur.Status == store.JoinTokenPrepared && cur.NodeName != "" {
		superseded, serr := s.hasActiveReplacementJoinTokenLocked(ctx, cur.ID, cur.NodeName, now)
		if serr != nil {
			return cur, expirySkip, model.Node{}, serr
		}
		if !superseded {
			if _, gerr := s.store.GetNode(ctx, cur.NodeName); gerr == nil {
				superseded = true
			} else if !errors.Is(gerr, store.ErrNotFound) {
				return cur, expirySkip, model.Node{}, gerr
			}
		}
		if !superseded {
			liveNodes, nerr := s.cluster.Nodes(ctx)
			if nerr != nil {
				return cur, expirySkip, model.Node{}, nerr
			}
			node := nodeFromJoinToken(cur)
			for _, ln := range liveNodes {
				if ln.Name == cur.NodeName && ln.Readiness == model.NodeReady && liveNodeMatchesExpectedAddresses(ln, node) {
					return cur, expiryFinalize, node, nil
				}
			}
		}
	}
	return cur, expiryRollback, model.Node{}, nil
}

func (s *Service) expireJoinToken(ctx context.Context, snap store.JoinTokenRecord) error {
	if s.store == nil || s.ops == nil {
		return errors.New("state store is unavailable")
	}
	s.joinOpMu.Lock()
	defer s.joinOpMu.Unlock()
	return s.ops.RunSync(ctx, "node.join-rollback", func(opCtx context.Context) error {
		cur, action, readyNode, err := s.recheckJoinExpiryLocked(opCtx, snap, time.Now().UTC())
		if err != nil {
			return err
		}
		switch action {
		case expirySkip:
			return nil
		case expiryFinalize:
			_, ferr := s.finalizeJoinedNodeLocked(opCtx, cur, readyNode)
			return ferr
		default:
			reason := joinTokenExpiredMsg
			status := store.JoinTokenExpired
			if cur.RevokedAt != nil {
				reason = cmp.Or(cur.Error, "revoked by operator")
				status = store.JoinTokenRevoked
			} else if cur.Error != "" && cur.Error != joinTokenExpiringIntent {
				reason = cur.Error
				status = store.JoinTokenFailed
			} else if pending, ok := s.pendingJoinRollback(cur.ID); ok && pending.status != "" {
				reason = cmp.Or(pending.reason, reason)
				status = pending.status
			}
			if rerr := s.rollbackJoinTokenLocked(opCtx, cur, reason, status); rerr != nil && !errors.Is(rerr, ErrJoinTokenUsed) {
				return rerr
			}
			return nil
		}
	})
}

func (s *Service) rollbackJoinToken(ctx context.Context, tok store.JoinTokenRecord, reason string, status store.JoinTokenStatus) error {
	if s.store == nil || s.ops == nil {
		return errors.New("state store is unavailable")
	}
	s.joinOpMu.Lock()
	defer s.joinOpMu.Unlock()
	err := s.ops.RunSync(ctx, "node.join-rollback", func(opCtx context.Context) error {
		return s.rollbackJoinTokenLocked(opCtx, tok, reason, status)
	})
	if err != nil && !errors.Is(err, ErrJoinTokenUsed) {
		s.persistDeferredRollbackIntentLocked(ctx, tok, reason, status, time.Now().UTC())
	}
	return err
}

func (s *Service) persistDeferredRollbackIntentLocked(ctx context.Context, tok store.JoinTokenRecord, reason string, status store.JoinTokenStatus, now time.Time) {
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	cur, gerr := s.store.GetJoinToken(saveCtx, tok.ID)
	if gerr != nil {
		if reason == joinTokenPrepInterruptedMsg {
			return
		}
	} else {
		if cur.Status.Terminal() {
			s.clearPendingJoinRollback(tok.ID)
			return
		}
		if reason == joinTokenPrepInterruptedMsg && (cur.Status != store.JoinTokenPending || cur.BundleFetchedAt == nil || s.isPreparingJoinToken(cur.ID)) && cur.Error == "" && cur.RevokedAt == nil && !s.hasPendingJoinRollback(cur.ID) {
			return
		}
		tok = cur
	}
	if tok.RevokedAt != nil {
		status = store.JoinTokenRevoked
	}
	intentRevokedAt := now
	if pending, ok := s.pendingJoinRollback(tok.ID); ok {
		if pending.status == store.JoinTokenRevoked {
			status = store.JoinTokenRevoked
			if pending.revokedAt != nil {
				intentRevokedAt = *pending.revokedAt
			}
		}
		if reason == "" && pending.reason != "" {
			reason = pending.reason
		}
	}
	s.recordPendingJoinRollback(tok.ID, reason, status, now)
	if gerr == nil {
		s.persistRollbackIntentLocked(saveCtx, tok, reason, status, now, intentRevokedAt)
	}
}

func (s *Service) hasActiveReplacementJoinTokenLocked(ctx context.Context, selfID, nodeName string, now time.Time) (bool, error) {
	if nodeName == "" {
		return false, nil
	}
	tokens, err := s.store.ListJoinTokens(ctx)
	if err != nil {
		return false, err
	}
	for _, other := range tokens {
		if other.ID != selfID && s.isJoinTokenActive(other, now) && other.NodeName == nodeName {
			return true, nil
		}
	}
	return false, nil
}

func (s *Service) rollbackJoinTokenLocked(ctx context.Context, tok store.JoinTokenRecord, reason string, status store.JoinTokenStatus) error {
	cur, err := s.store.GetJoinToken(ctx, tok.ID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	inStore := err == nil
	if inStore {
		if cur.Status.Terminal() {
			s.clearPendingJoinRollback(tok.ID)
			if cur.Status == store.JoinTokenUsed {
				return ErrJoinTokenUsed
			}
			return nil
		}
		if reason == joinTokenPrepInterruptedMsg && (cur.Status != store.JoinTokenPending || cur.BundleFetchedAt == nil || s.isPreparingJoinToken(cur.ID)) && cur.Error == "" && cur.RevokedAt == nil && !s.hasPendingJoinRollback(cur.ID) {
			return nil
		}
		tok = cur
	}
	s.deleteEphemeralJoin(tok.ID)
	now := time.Now().UTC()
	if tok.RevokedAt != nil {
		status = store.JoinTokenRevoked
	}
	intentRevokedAt := now
	if pending, ok := s.pendingJoinRollback(tok.ID); ok {
		if pending.status == store.JoinTokenRevoked {
			status = store.JoinTokenRevoked
			if pending.revokedAt != nil {
				intentRevokedAt = *pending.revokedAt
			}
		}
		if reason == "" && pending.reason != "" {
			reason = pending.reason
		}
	}
	intentPersisted := false
	if inStore {
		s.recordPendingJoinRollback(tok.ID, reason, status, now)
		tok, intentPersisted = s.persistRollbackIntentLocked(ctx, tok, reason, status, now, intentRevokedAt)
	}
	if err := s.cluster.DeleteJoinToken(ctx, tok.BootstrapTokenID); err != nil {
		if inStore && !intentPersisted {
			tok, intentPersisted = s.persistRollbackIntentLocked(ctx, tok, reason, status, now, intentRevokedAt)
		}
		slog.WarnContext(ctx, "deleting bootstrap token during rollback", "id", tok.BootstrapTokenID, "err", err)
		return fmt.Errorf("deleting bootstrap token %s: %w", tok.BootstrapTokenID, err)
	}
	wasPrepared := tok.Status == store.JoinTokenPrepared && tok.NodeName != ""

	var (
		deleteNode  bool
		excludeName string
	)
	if wasPrepared {
		_, nodeErr := s.store.GetNode(ctx, tok.NodeName)
		if nodeErr != nil && !errors.Is(nodeErr, store.ErrNotFound) {
			if inStore && !intentPersisted {
				s.persistRollbackIntentLocked(ctx, tok, reason, status, now, intentRevokedAt)
			}
			return nodeErr
		}
		if errors.Is(nodeErr, store.ErrNotFound) {
			replaced, lerr := s.hasActiveReplacementJoinTokenLocked(ctx, tok.ID, tok.NodeName, now)
			if lerr != nil {
				if inStore && !intentPersisted {
					s.persistRollbackIntentLocked(ctx, tok, reason, status, now, intentRevokedAt)
				}
				return lerr
			}
			if !replaced {
				liveNodes, nerr := s.cluster.Nodes(ctx)
				if nerr != nil {
					if inStore && !intentPersisted {
						s.persistRollbackIntentLocked(ctx, tok, reason, status, now, intentRevokedAt)
					}
					return nerr
				}
				var matched *model.NodeState
				for i := range liveNodes {
					if liveNodes[i].Name == tok.NodeName {
						matched = &liveNodes[i]
						break
					}
				}
				switch {
				case matched == nil:
					excludeName = tok.NodeName
				case liveNodeBelongsToJoinToken(*matched, tok):
					deleteNode = true
					excludeName = tok.NodeName
				}
			}
		}
	}

	if wasPrepared {
		if deleteNode {
			deleteCtx := ctx
			if pending, perr := s.activePendingNodes(ctx, excludeName, tok.ID); perr == nil {
				deleteCtx = orchestrator.WithPendingNodes(ctx, pending)
			}
			if err := s.cluster.DeleteNode(deleteCtx, tok.NodeName, nil); err != nil {
				if inStore && !intentPersisted {
					s.persistRollbackIntentLocked(ctx, tok, reason, status, now, intentRevokedAt)
				}
				return fmt.Errorf("deleting partial worker node %s: %w", tok.NodeName, err)
			}
		}
		if err := s.reconcilePendingNodeIsolationLocked(ctx, nil, excludeName, tok.ID); err != nil {
			if inStore && !intentPersisted {
				s.persistRollbackIntentLocked(ctx, tok, reason, status, now, intentRevokedAt)
			}
			return fmt.Errorf("reconciling node isolation for %s: %w", tok.NodeName, err)
		}
	} else if tok.BundleFetchedAt != nil {
		if err := s.reconcilePendingNodeIsolationLocked(ctx, nil, "", tok.ID); err != nil {
			if inStore && !intentPersisted {
				s.persistRollbackIntentLocked(ctx, tok, reason, status, now, intentRevokedAt)
			}
			return fmt.Errorf("reconciling node isolation for %s: %w", cmp.Or(tok.NodeName, tok.ID), err)
		}
	}

	if tok.RevokedAt != nil {
		status = store.JoinTokenRevoked
	}
	origTok := tok
	tok.Status = status
	tok.Error = reason
	if status == store.JoinTokenRevoked && tok.RevokedAt == nil {
		t := intentRevokedAt
		tok.RevokedAt = &t
	}
	saveCtx, cancelSave := lockAwareRollbackContext(ctx, 5*time.Second)
	defer cancelSave()
	if err := s.store.UpdateJoinToken(saveCtx, tok); err != nil {
		if inStore && !intentPersisted {
			s.persistRollbackIntentLocked(ctx, origTok, reason, status, now, intentRevokedAt)
		}
		slog.WarnContext(ctx, "updating rolled-back join token", "id", tok.ID, "err", err)
		return err
	}
	s.clearPendingJoinRollback(tok.ID)
	return nil
}

func (s *Service) persistRollbackIntentLocked(ctx context.Context, tok store.JoinTokenRecord, reason string, status store.JoinTokenStatus, now, revokedAt time.Time) (store.JoinTokenRecord, bool) {
	updated := tok
	changed := false
	if status == store.JoinTokenExpired {
		if updated.Error == "" {
			updated.Error = joinTokenExpiringIntent
			changed = true
		}
	} else if updated.Error == "" && reason != "" {
		updated.Error = reason
		changed = true
	}
	if status == store.JoinTokenRevoked && updated.RevokedAt == nil {
		t := revokedAt
		updated.RevokedAt = &t
		changed = true
	}
	if updated.ExpiresAt.After(now) {
		updated.ExpiresAt = now
		changed = true
	}
	if !changed {
		return tok, true
	}
	saveCtx, cancelSave := lockAwareRollbackContext(ctx, 5*time.Second)
	defer cancelSave()
	if err := s.store.UpdateJoinToken(saveCtx, updated); err != nil {
		slog.WarnContext(ctx, "recording pending rollback state for join token", "id", tok.ID, "err", err)
		return tok, false
	}
	return updated, true
}

func liveNodeBelongsToJoinToken(ln model.NodeState, tok store.JoinTokenRecord) bool {
	if ln.ControlPlane {
		return false
	}
	want := nodeFromJoinToken(tok)
	if !want.PrivateAddress.IsValid() || strings.TrimSpace(ln.Address) == "" {
		return false
	}
	return liveNodeMatchesExpectedAddresses(ln, want)
}

func nodeFromJoinToken(tok store.JoinTokenRecord) model.Node {
	n := model.Node{
		Name:         tok.NodeName,
		Interface:    tok.Interface,
		Architecture: tok.Architecture,
		MemoryMiB:    tok.MemoryMiB,
	}
	if a, err := netip.ParseAddr(tok.PrivateAddress); err == nil {
		n.PrivateAddress = a.Unmap()
	}
	if a, err := netip.ParseAddr(tok.PublicAddress); err == nil {
		n.PublicAddress = a.Unmap()
	}
	return n
}

// ReconcileJoinTokens finalizes prepared tokens whose node is Ready and rolls
// back expired tokens.
func (s *Service) ReconcileJoinTokens(ctx context.Context) error {
	if s.store == nil {
		return nil
	}
	snapSeq := s.currentPendingRollbackSeq()
	toks, err := s.store.ListJoinTokens(ctx)
	if err != nil {
		return err
	}
	s.prunePendingJoinRollbacks(toks, snapSeq)
	var active []store.JoinTokenRecord
	for _, tok := range toks {
		if !tok.Status.Terminal() {
			active = append(active, tok)
		}
	}
	if len(active) == 0 {
		return nil
	}
	liveNodes, nodesErr := s.cluster.Nodes(ctx)
	liveByName := make(map[string]model.NodeState, len(liveNodes))
	if nodesErr == nil {
		for _, ln := range liveNodes {
			liveByName[ln.Name] = ln
		}
	}
	now := time.Now().UTC()
	activeByName := make(map[string]string, len(active))
	for _, tok := range active {
		if tok.NodeName != "" && s.isJoinTokenActive(tok, now) {
			activeByName[tok.NodeName] = tok.ID
		}
	}
	var errs []error
	if nodesErr != nil {
		errs = append(errs, nodesErr)
	}
	for _, tok := range active {
		pending, hasPending := s.pendingJoinRollback(tok.ID)
		orphanedPrep := tok.Status == store.JoinTokenPending && tok.BundleFetchedAt != nil && !s.isPreparingJoinToken(tok.ID)
		rollingBack := tok.Error != "" || tok.RevokedAt != nil || hasPending || orphanedPrep
		if !rollingBack && nodesErr == nil && tok.Status == store.JoinTokenPrepared && tok.NodeName != "" {
			superseded := !tok.ExpiresAt.After(now) && activeByName[tok.NodeName] != "" && activeByName[tok.NodeName] != tok.ID
			if !superseded && !tok.ExpiresAt.After(now) {
				if _, gerr := s.store.GetNode(ctx, tok.NodeName); gerr == nil {
					superseded = true
				}
			}
			if !superseded {
				if ln, ok := liveByName[tok.NodeName]; ok && ln.Readiness == model.NodeReady {
					node := nodeFromJoinToken(tok)
					if liveNodeMatchesExpectedAddresses(ln, node) {
						if _, ferr := s.finalizeJoinedNode(ctx, tok, node); ferr != nil {
							slog.WarnContext(ctx, "auto-finalizing joined node", "node", tok.NodeName, "err", ferr)
						}
						continue
					}
				}
			}
		}
		if rollingBack {
			if tok.Status == store.JoinTokenPrepared && nodesErr != nil {
				continue
			}
			targetStatus := store.JoinTokenExpired
			reason := joinTokenExpiredMsg
			switch {
			case tok.RevokedAt != nil || (hasPending && pending.status == store.JoinTokenRevoked):
				targetStatus = store.JoinTokenRevoked
				if tok.Error != "" && tok.Error != joinTokenExpiringIntent {
					reason = tok.Error
				} else {
					reason = cmp.Or(pending.reason, "revoked by operator")
				}
			case tok.Error == joinTokenExpiringIntent || (hasPending && pending.status == store.JoinTokenExpired):
				targetStatus = store.JoinTokenExpired
				reason = joinTokenExpiredMsg
			case tok.Error != "" || (hasPending && pending.status == store.JoinTokenFailed):
				targetStatus = store.JoinTokenFailed
				reason = cmp.Or(tok.Error, pending.reason, "join failed")
			case orphanedPrep:
				targetStatus = store.JoinTokenFailed
				reason = joinTokenPrepInterruptedMsg
			}
			if rerr := s.rollbackJoinToken(ctx, tok, reason, targetStatus); rerr != nil {
				slog.WarnContext(ctx, "expiring join token", "id", tok.ID, "err", rerr)
				errs = append(errs, rerr)
			}
		} else if !tok.ExpiresAt.After(now) {
			if tok.Status == store.JoinTokenPrepared && nodesErr != nil {
				continue
			}
			if rerr := s.expireJoinToken(ctx, tok); rerr != nil {
				slog.WarnContext(ctx, "expiring join token", "id", tok.ID, "err", rerr)
				errs = append(errs, rerr)
			}
		}
	}
	return errors.Join(errs...)
}

func liveNodeMatchesExpectedAddresses(ln model.NodeState, want model.Node) bool {
	if !want.PrivateAddress.IsValid() {
		return false
	}
	gotPriv, err := netip.ParseAddr(strings.TrimSpace(ln.Address))
	if err != nil || gotPriv.Unmap() != want.PrivateAddress.Unmap() {
		return false
	}
	rawPub := strings.TrimSpace(ln.PublicAddress)
	if isPublicIPv4(want.PublicAddress) {
		gotPub, err := netip.ParseAddr(rawPub)
		return err == nil && gotPub.Unmap() == want.PublicAddress.Unmap()
	}
	return rawPub == ""
}

// SyncNodeSSH records an SSH target and public host key for an existing node
// in SQLite.
func (s *Service) SyncNodeSSH(ctx context.Context, name string, req SyncNodeSSHRequest) error {
	if s.store == nil || s.ops == nil {
		return errors.New("state store is unavailable")
	}
	if err := clusterdir.CheckName(name); err != nil {
		return nodeValidationError{err: err}
	}
	sshTarget, sshHostKey, err := validateSSHTargetAndHostKey(req.Target, req.HostKey)
	if err != nil {
		return err
	}
	return s.ops.RunSync(ctx, "node.sync-ssh", func(ctx context.Context) error {
		var fallback *store.NodeRecord
		if _, err := s.store.GetNode(ctx, name); errors.Is(err, store.ErrNotFound) {
			nodes, nerr := s.cluster.Nodes(ctx)
			if nerr != nil {
				return nerr
			}
			var found *model.NodeState
			for i := range nodes {
				if nodes[i].Name == name {
					found = &nodes[i]
					break
				}
			}
			if found == nil {
				return store.ErrNotFound
			}
			fallback = &store.NodeRecord{
				Name:           found.Name,
				ControlPlane:   found.ControlPlane,
				PrivateAddress: found.Address,
				PublicAddress:  found.PublicAddress,
				Architecture:   found.Architecture,
				MemoryMiB:      found.MemoryMiB,
				Status:         store.NodeStatusActive,
			}
		} else if err != nil {
			return err
		}
		initCluster := s.initClusterFallback(ctx)
		_, _, err := s.store.SyncNodeSSHAndBumpRevision(ctx, name, sshTarget, sshHostKey, fallback, initCluster, time.Now().UTC())
		return err
	})
}

// DrainNode executes Phase 1 of two-phase node removal: verifies the node
// is a worker, checks local volume loss unless LoseVolumes is set, acquires
// the cluster lock + cluster_revision CAS, drains the node, and marks it
// pending-uninstall in SQLite.
func (s *Service) DrainNode(ctx context.Context, name string, req DrainNodeRequest) (store.Operation, bool, error) {
	if s.store == nil || s.ops == nil {
		return store.Operation{}, false, errors.New("operations manager is unavailable")
	}
	if err := clusterdir.CheckName(name); err != nil {
		return store.Operation{}, false, nodeValidationError{err: err}
	}
	reqHash := idempotencyRequestHash(struct {
		Name                    string `json:"name"`
		LoseVolumes             bool   `json:"lose_volumes"`
		ExpectedClusterRevision int64  `json:"expected_cluster_revision"`
	}{
		Name:                    name,
		LoseVolumes:             req.LoseVolumes,
		ExpectedClusterRevision: req.ExpectedClusterRevision,
	})
	if req.IdempotencyKey != "" {
		if existing, ierr := s.store.GetOperationByIdempotencyKey(ctx, req.IdempotencyKey); ierr == nil {
			if existing.Kind == "node.drain" && existing.Target == name && existing.RequestHash == reqHash {
				return existing, true, nil
			}
			return store.Operation{}, false, store.ErrIdempotencyConflict
		}
	}
	base, err := s.readClusterBaseline(ctx)
	if err != nil {
		return store.Operation{}, false, err
	}
	var (
		liveNode   *model.NodeState
		storedNode *store.NodeRecord
	)
	for i := range base.liveNodes {
		if base.liveNodes[i].Name == name {
			liveNode = &base.liveNodes[i]
			break
		}
	}
	for i := range base.storedNodes {
		if base.storedNodes[i].Name == name {
			storedNode = &base.storedNodes[i]
			break
		}
	}
	if liveNode == nil && storedNode == nil {
		return store.Operation{}, false, store.ErrNotFound
	}
	if (liveNode != nil && liveNode.ControlPlane) || (storedNode != nil && storedNode.ControlPlane) {
		return store.Operation{}, false, nodeValidationError{err: errors.New("cannot drain or remove the control plane node through the server API")}
	}
	if storedNode != nil && storedNode.Status == store.NodeStatusUninstalling {
		return store.Operation{}, false, fmt.Errorf("%w: node %s uninstall has already started", store.ErrConflict, name)
	}
	if !req.LoseVolumes {
		vols, verr := s.cluster.NodeVolumes(ctx, name)
		if verr != nil {
			return store.Operation{}, false, verr
		}
		if len(vols) > 0 {
			return store.Operation{}, false, &nodeVolumesError{node: name, volumes: vols}
		}
	}

	expectedRev := req.ExpectedClusterRevision
	return s.ops.Start(ctx, operations.StartRequest{
		Kind:             "node.drain",
		Target:           name,
		RequestHash:      reqHash,
		IdempotencyKey:   req.IdempotencyKey,
		ExpectedRevision: &expectedRev,
	}, func(opCtx context.Context, h *operations.Handle) error {
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "drain", Target: name, Status: "running"})

		curStored, gerr := s.store.GetNode(opCtx, name)
		hasStored := gerr == nil
		if gerr != nil && !errors.Is(gerr, store.ErrNotFound) {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "drain", Target: name, Status: "failed"})
			return gerr
		}
		if hasStored {
			if curStored.ControlPlane {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "drain", Target: name, Status: "failed"})
				return nodeValidationError{err: errors.New("cannot drain or remove the control plane node through the server API")}
			}
			if curStored.Status == store.NodeStatusUninstalling {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "drain", Target: name, Status: "failed"})
				return fmt.Errorf("%w: node %s uninstall has already started", store.ErrConflict, name)
			}
		}
		var fallbackInsert *store.NodeRecord
		if !hasStored {
			nodesNow, nerr := s.cluster.Nodes(opCtx)
			if nerr != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "drain", Target: name, Status: "failed"})
				return nerr
			}
			var foundLive *model.NodeState
			for i := range nodesNow {
				if nodesNow[i].Name == name {
					foundLive = &nodesNow[i]
					break
				}
			}
			if foundLive == nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "drain", Target: name, Status: "failed"})
				return store.ErrNotFound
			}
			if foundLive.ControlPlane {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "drain", Target: name, Status: "failed"})
				return nodeValidationError{err: errors.New("cannot drain or remove the control plane node through the server API")}
			}
			now := time.Now().UTC()
			fallbackInsert = &store.NodeRecord{
				Name:           name,
				PrivateAddress: foundLive.Address,
				PublicAddress:  foundLive.PublicAddress,
				Architecture:   foundLive.Architecture,
				MemoryMiB:      foundLive.MemoryMiB,
				CreatedAt:      now,
			}
		}

		tell := func(p orchestrator.Progress) {
			_ = h.Emit(opCtx, "progress", ProgressEventPayload{
				Phase:   "drain",
				Step:    p.Step,
				Item:    p.Item,
				State:   p.State,
				Outcome: p.Outcome,
			})
		}
		if err := s.cluster.DrainNode(opCtx, name, orchestrator.RemoveOptions{LoseVolumes: req.LoseVolumes}, tell); err != nil {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "drain", Target: name, Status: "failed"})
			return err
		}

		initCluster := s.initClusterFallback(opCtx)
		_, newRev, err := s.store.TransitionNodeStatusAndBumpRevision(
			opCtx,
			name,
			[]store.NodeStatus{store.NodeStatusActive, store.NodeStatusPendingUninstall},
			store.NodeStatusPendingUninstall,
			"",
			fallbackInsert,
			initCluster,
			time.Now().UTC(),
		)
		if err != nil {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "drain", Target: name, Status: "failed"})
			return fmt.Errorf("marking %s pending-uninstall: %w", name, err)
		}
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "drain", Target: name, Status: "succeeded", Checkpointed: true})
		_ = h.Emit(opCtx, "result", map[string]any{
			"node":              name,
			"status":            store.NodeStatusPendingUninstall,
			"uninstall_command": s.cluster.NodeUninstallCommand(),
			"cluster_revision":  newRev,
		})
		return nil
	})
}

// BeginNodeUninstall reserves exclusive uninstall ownership for a worker node
// against expected identity, revision, and local-volume checks,
// blocking concurrent cancellation.
func (s *Service) BeginNodeUninstall(ctx context.Context, name string, req BeginNodeUninstallRequest) (BeginNodeUninstallResponse, error) {
	if s.store == nil || s.ops == nil {
		return BeginNodeUninstallResponse{}, errors.New("state store is unavailable")
	}
	if err := clusterdir.CheckName(name); err != nil {
		return BeginNodeUninstallResponse{}, nodeValidationError{err: err}
	}
	expectedRev := req.ExpectedClusterRevision
	var resp BeginNodeUninstallResponse
	err := s.ops.RunSyncRequest(ctx, operations.StartRequest{
		Kind:             "node.begin-uninstall",
		Target:           name,
		ExpectedRevision: &expectedRev,
	}, func(opCtx context.Context) error {
		cur, gerr := s.store.GetNode(opCtx, name)
		hasStored := gerr == nil
		if gerr != nil && !errors.Is(gerr, store.ErrNotFound) {
			return gerr
		}
		liveNodes, nerr := s.cluster.Nodes(opCtx)
		if nerr != nil {
			return nerr
		}
		var liveNow *model.NodeState
		for i := range liveNodes {
			if liveNodes[i].Name == name {
				liveNow = &liveNodes[i]
				break
			}
		}
		var fallbackInsert *store.NodeRecord
		if !hasStored {
			if !req.Force || liveNow == nil {
				return store.ErrNotFound
			}
			if liveNow.ControlPlane {
				return nodeValidationError{err: errors.New("cannot uninstall the control plane node through the server API")}
			}
			if req.ExpectedPrivateAddress != "" && strings.TrimSpace(liveNow.Address) != "" && strings.TrimSpace(liveNow.Address) != req.ExpectedPrivateAddress {
				return fmt.Errorf("%w: node %s address changed", store.ErrConflict, name)
			}
			now := time.Now().UTC()
			fallbackInsert = &store.NodeRecord{
				Name:           name,
				Target:         strings.TrimSpace(req.ExpectedTarget),
				HostKey:        strings.TrimSpace(req.ExpectedHostKey),
				PrivateAddress: liveNow.Address,
				PublicAddress:  liveNow.PublicAddress,
				Architecture:   liveNow.Architecture,
				MemoryMiB:      liveNow.MemoryMiB,
				CreatedAt:      now,
			}
		} else {
			if cur.ControlPlane || (liveNow != nil && liveNow.ControlPlane) {
				return nodeValidationError{err: errors.New("cannot uninstall the control plane node through the server API")}
			}
			if cur.Target != "" && req.ExpectedTarget != "" && cur.Target != req.ExpectedTarget {
				return fmt.Errorf("%w: node %s target changed", store.ErrConflict, name)
			}
			if cur.HostKey != "" && req.ExpectedHostKey != "" && cur.HostKey != req.ExpectedHostKey {
				return fmt.Errorf("%w: node %s host key changed", store.ErrConflict, name)
			}
			if cur.PrivateAddress != "" && req.ExpectedPrivateAddress != "" && cur.PrivateAddress != req.ExpectedPrivateAddress {
				return fmt.Errorf("%w: node %s address changed", store.ErrConflict, name)
			}
			if liveNow != nil && cur.PrivateAddress != "" && strings.TrimSpace(liveNow.Address) != "" && strings.TrimSpace(liveNow.Address) != cur.PrivateAddress {
				return fmt.Errorf("%w: node %s was replaced by another host", store.ErrConflict, name)
			}
		}
		allowedFrom := []store.NodeStatus{store.NodeStatusPendingUninstall, store.NodeStatusUninstalling}
		if liveNow == nil || req.Force {
			allowedFrom = append(allowedFrom, store.NodeStatusActive)
		}
		if hasStored && !slices.Contains(allowedFrom, cur.Status) {
			return fmt.Errorf("%w: node %s is %s; drain it before uninstalling", ErrNodeNotDrained, name, cur.Status)
		}
		if !req.Force && liveNow != nil && !liveNow.Cordoned {
			return fmt.Errorf("%w: node %s is schedulable; drain it before uninstalling", ErrNodeNotDrained, name)
		}
		if req.Force && liveNow != nil && liveNow.Readiness == model.NodeReady && (!hasStored || cur.Status == store.NodeStatusActive || !liveNow.Cordoned) {
			return fmt.Errorf("%w: node %s is Ready and undrained; drain it before uninstalling", ErrNodeNotDrained, name)
		}
		if liveNow != nil && !req.LoseVolumes {
			vols, verr := s.cluster.NodeVolumes(opCtx, name)
			if verr != nil {
				return verr
			}
			if len(vols) > 0 {
				return &nodeVolumesError{node: name, volumes: vols}
			}
		}
		token, terr := randomSecretHex(16)
		if terr != nil {
			return fmt.Errorf("generating uninstall reservation token: %w", terr)
		}
		initCluster := s.initClusterFallback(opCtx)
		_, newRev, terr := s.store.TransitionNodeStatusAndBumpRevision(
			opCtx,
			name,
			allowedFrom,
			store.NodeStatusUninstalling,
			token,
			fallbackInsert,
			initCluster,
			time.Now().UTC(),
		)
		if terr != nil {
			return terr
		}
		resp = BeginNodeUninstallResponse{
			Node:            name,
			Status:          store.NodeStatusUninstalling,
			ClusterRevision: newRev,
			ReservationID:   token,
		}
		return nil
	})
	if err != nil {
		return BeginNodeUninstallResponse{}, err
	}
	return resp, nil
}

// CancelNodeRemove uncordons a pending-uninstall node under the cluster
// mutation lock and restores it to active.
func (s *Service) CancelNodeRemove(ctx context.Context, name string, req CancelNodeRemoveRequest) (int64, error) {
	if s.store == nil || s.ops == nil {
		return 0, errors.New("state store is unavailable")
	}
	if err := clusterdir.CheckName(name); err != nil {
		return 0, nodeValidationError{err: err}
	}
	rec, err := s.store.GetNode(ctx, name)
	if err != nil {
		return 0, err
	}
	if rec.ControlPlane {
		return 0, nodeValidationError{err: errors.New("cannot cancel removal on the control plane node")}
	}
	if rec.Status != store.NodeStatusPendingUninstall && rec.Status != store.NodeStatusActive {
		return 0, fmt.Errorf("%w: node %s is not pending uninstall", store.ErrConflict, name)
	}
	expectedRev := req.ExpectedClusterRevision
	var newRev int64
	err = s.ops.RunSyncRequest(ctx, operations.StartRequest{
		Kind:             "node.cancel-remove",
		Target:           name,
		ExpectedRevision: &expectedRev,
	}, func(opCtx context.Context) error {
		cur, gerr := s.store.GetNode(opCtx, name)
		if gerr != nil {
			return gerr
		}
		nodesNow, nerr := s.cluster.Nodes(opCtx)
		if nerr != nil {
			return nerr
		}
		var liveNow *model.NodeState
		for i := range nodesNow {
			if nodesNow[i].Name == name {
				liveNow = &nodesNow[i]
				break
			}
		}
		if liveNow == nil {
			return fmt.Errorf("%w: node %s is no longer present in the cluster", store.ErrConflict, name)
		}
		if cur.Status == store.NodeStatusActive {
			if !liveNow.Cordoned {
				return fmt.Errorf("%w: node %s is not pending uninstall", store.ErrConflict, name)
			}
			if err := s.cluster.UncordonNode(opCtx, name); err != nil {
				return fmt.Errorf("uncordoning %s: %w", name, err)
			}
			if st, serr := s.store.GetClusterState(opCtx); serr == nil {
				newRev = st.Revision
			} else if !errors.Is(serr, store.ErrNotFound) {
				return serr
			}
			return nil
		}
		if cur.Status != store.NodeStatusPendingUninstall {
			return fmt.Errorf("%w: node %s is not pending uninstall", store.ErrConflict, name)
		}
		initCluster := s.initClusterFallback(opCtx)
		_, rev, terr := s.store.TransitionNodeStatusAndBumpRevision(
			opCtx,
			name,
			[]store.NodeStatus{store.NodeStatusPendingUninstall},
			store.NodeStatusActive,
			"",
			nil,
			initCluster,
			time.Now().UTC(),
		)
		if terr != nil {
			return terr
		}
		newRev = rev
		if err := s.cluster.UncordonNode(opCtx, name); err != nil {
			return fmt.Errorf("uncordoning %s: %w", name, err)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return newRev, nil
}

// RemoveNode executes Phase 2 of two-phase node removal, or Force removal
// for unreachable nodes. Unless Force is set, Uninstalled requires an active
// server uninstall reservation, and non-Uninstalled requires pending-uninstall
// or uninstalling while not reporting NodeReady.
func (s *Service) RemoveNode(ctx context.Context, name string, req RemoveNodeRequest) (store.Operation, bool, error) {
	if s.store == nil || s.ops == nil {
		return store.Operation{}, false, errors.New("operations manager is unavailable")
	}
	if err := clusterdir.CheckName(name); err != nil {
		return store.Operation{}, false, nodeValidationError{err: err}
	}
	reqHash := idempotencyRequestHash(struct {
		Name                    string `json:"name"`
		Force                   bool   `json:"force"`
		Uninstalled             bool   `json:"uninstalled"`
		UninstallToken          string `json:"uninstall_token,omitempty"`
		LoseVolumes             bool   `json:"lose_volumes"`
		ExpectedClusterRevision int64  `json:"expected_cluster_revision"`
	}{
		Name:                    name,
		Force:                   req.Force,
		Uninstalled:             req.Uninstalled,
		UninstallToken:          req.UninstallToken,
		LoseVolumes:             req.LoseVolumes,
		ExpectedClusterRevision: req.ExpectedClusterRevision,
	})
	if req.IdempotencyKey != "" {
		if existing, ierr := s.store.GetOperationByIdempotencyKey(ctx, req.IdempotencyKey); ierr == nil {
			if existing.Kind == "node.remove" && existing.Target == name && existing.RequestHash == reqHash {
				return existing, true, nil
			}
			return store.Operation{}, false, store.ErrIdempotencyConflict
		}
	}
	base, err := s.readClusterBaseline(ctx)
	if err != nil {
		return store.Operation{}, false, err
	}
	var (
		liveNode   *model.NodeState
		storedNode *store.NodeRecord
	)
	for i := range base.liveNodes {
		if base.liveNodes[i].Name == name {
			liveNode = &base.liveNodes[i]
			break
		}
	}
	for i := range base.storedNodes {
		if base.storedNodes[i].Name == name {
			storedNode = &base.storedNodes[i]
			break
		}
	}
	if liveNode == nil && storedNode == nil {
		return store.Operation{}, false, store.ErrNotFound
	}
	if (liveNode != nil && liveNode.ControlPlane) || (storedNode != nil && storedNode.ControlPlane) {
		return store.Operation{}, false, nodeValidationError{err: errors.New("cannot remove the control plane node through the server API")}
	}

	if !req.Force {
		if req.Uninstalled {
			if storedNode == nil || storedNode.Status != store.NodeStatusUninstalling {
				return store.Operation{}, false, fmt.Errorf("%w: reserve uninstall for %s before removing it", ErrNodeNotDrained, name)
			}
			if storedNode.UninstallToken != "" && subtle.ConstantTimeCompare([]byte(req.UninstallToken), []byte(storedNode.UninstallToken)) != 1 {
				return store.Operation{}, false, fmt.Errorf("%w: uninstall reservation for %s does not match", store.ErrConflict, name)
			}
		} else {
			if liveNode != nil && (storedNode == nil || (storedNode.Status != store.NodeStatusPendingUninstall && storedNode.Status != store.NodeStatusUninstalling)) {
				return store.Operation{}, false, fmt.Errorf("%w: drain %s first before removing it", ErrNodeNotDrained, name)
			}
			if liveNode != nil && liveNode.Readiness == model.NodeReady {
				return store.Operation{}, false, fmt.Errorf("%w: %s is still Ready; run the uninstall command on the host and wait for it to stop (~40s), or choose Force remove if the host is permanently gone", ErrNodeStillRunning, name)
			}
		}
	}
	alreadyDrained := storedNode != nil && (storedNode.Status == store.NodeStatusPendingUninstall || storedNode.Status == store.NodeStatusUninstalling)
	if liveNode != nil && !req.LoseVolumes && (!alreadyDrained || req.Force) {
		vols, verr := s.cluster.NodeVolumes(ctx, name)
		if verr != nil {
			return store.Operation{}, false, verr
		}
		if len(vols) > 0 {
			return store.Operation{}, false, &nodeVolumesError{node: name, volumes: vols}
		}
	}

	expectedRev := req.ExpectedClusterRevision
	return s.ops.Start(ctx, operations.StartRequest{
		Kind:             "node.remove",
		Target:           name,
		RequestHash:      reqHash,
		IdempotencyKey:   req.IdempotencyKey,
		ExpectedRevision: &expectedRev,
	}, func(opCtx context.Context, h *operations.Handle) error {
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "running"})

		curStored, gerr := s.store.GetNode(opCtx, name)
		hasCurStored := gerr == nil
		if gerr != nil && !errors.Is(gerr, store.ErrNotFound) {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "failed"})
			return gerr
		}
		if hasCurStored && curStored.ControlPlane {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "failed"})
			return nodeValidationError{err: errors.New("cannot remove the control plane node through the server API")}
		}

		nodesNow, nerr := s.cluster.Nodes(opCtx)
		if nerr != nil && !req.Force {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "failed"})
			return fmt.Errorf("checking live node readiness: %w", nerr)
		}
		var liveNow *model.NodeState
		if nerr == nil {
			for i := range nodesNow {
				if nodesNow[i].Name == name {
					liveNow = &nodesNow[i]
					break
				}
			}
		}
		if !req.Force {
			if req.Uninstalled {
				if !hasCurStored || curStored.Status != store.NodeStatusUninstalling {
					err := fmt.Errorf("%w: reserve uninstall for %s before removing it", ErrNodeNotDrained, name)
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "failed"})
					return err
				}
				if curStored.UninstallToken != "" && subtle.ConstantTimeCompare([]byte(req.UninstallToken), []byte(curStored.UninstallToken)) != 1 {
					err := fmt.Errorf("%w: uninstall reservation for %s does not match", store.ErrConflict, name)
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "failed"})
					return err
				}
			} else {
				if liveNow != nil && (!hasCurStored || (curStored.Status != store.NodeStatusPendingUninstall && curStored.Status != store.NodeStatusUninstalling)) {
					err := fmt.Errorf("%w: drain %s first before removing it", ErrNodeNotDrained, name)
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "failed"})
					return err
				}
				if liveNow != nil && !liveNow.Cordoned {
					err := fmt.Errorf("%w: %s is schedulable; drain it before removing it", ErrNodeNotDrained, name)
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "failed"})
					return err
				}
				if liveNow != nil && liveNow.Readiness == model.NodeReady {
					err := fmt.Errorf("%w: %s is still Ready", ErrNodeStillRunning, name)
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "failed"})
					return err
				}
			}
		}
		alreadyDrainedNow := hasCurStored && (curStored.Status == store.NodeStatusPendingUninstall || curStored.Status == store.NodeStatusUninstalling)
		if (liveNow != nil || (nerr != nil && liveNode != nil)) && !req.LoseVolumes && (!alreadyDrainedNow || req.Force) {
			vols, verr := s.cluster.NodeVolumes(opCtx, name)
			if verr != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "failed"})
				return verr
			}
			if len(vols) > 0 {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "failed"})
				return &nodeVolumesError{node: name, volumes: vols}
			}
		}

		tell := func(p orchestrator.Progress) {
			_ = h.Emit(opCtx, "progress", ProgressEventPayload{
				Phase:   "delete",
				Step:    p.Step,
				Item:    p.Item,
				State:   p.State,
				Outcome: p.Outcome,
			})
		}
		if liveNow != nil || (nerr != nil && liveNode != nil) {
			deleteCtx := opCtx
			if pending, perr := s.activePendingNodes(opCtx, name, ""); perr == nil {
				deleteCtx = orchestrator.WithPendingNodes(opCtx, pending)
			}
			if err := s.cluster.DeleteNode(deleteCtx, name, tell); err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "failed"})
				return err
			}
			if err := s.reconcilePendingNodeIsolation(opCtx, nil, name); err != nil {
				slog.WarnContext(opCtx, "reconciling pending node isolation after node deletion", "node", name, "err", err)
			}
		}
		initCluster := s.initClusterFallback(opCtx)
		newRev, err := s.store.DeleteNodeAndBumpRevision(opCtx, name, initCluster, time.Now().UTC())
		if err != nil {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "failed"})
			return fmt.Errorf("removing %s from state store: %w", name, err)
		}
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "delete", Target: name, Status: "succeeded", Checkpointed: true})
		_ = h.Emit(opCtx, "result", map[string]any{
			"node":             name,
			"removed":          true,
			"cluster_revision": newRev,
		})
		return nil
	})
}

func (s *Server) handleNodesOverview(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	overview, err := s.service.NodesOverview(ctx)
	if err != nil {
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "reading nodes overview", "err", err)
		}
		writeAPIError(w, http.StatusBadGateway, "cluster_error", "failed to read cluster nodes")
		return
	}
	writeJSON(w, http.StatusOK, overview)
}

func (s *Server) handleCreateJoinToken(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	var req CreateJoinTokenRequest
	if r.ContentLength != 0 {
		if !decodeJSONBody(w, r, &req) {
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	resp, err := s.service.CreateJoinToken(ctx, req)
	if err != nil {
		writeNodeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, resp)
}

func (s *Server) handleListJoinTokens(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	toks, err := s.service.ListJoinTokens(ctx)
	if err != nil {
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "listing join tokens", "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	writeJSON(w, http.StatusOK, toks)
}

func (s *Server) handleRevokeJoinToken(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	id := r.PathValue("id")
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	if err := s.service.RevokeJoinToken(ctx, id); err != nil {
		writeNodeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"revoked": true, "id": id})
}

func bearerSecret(r *http.Request) string {
	h := strings.TrimSpace(r.Header.Get("Authorization"))
	if tok, ok := strings.CutPrefix(h, "Bearer "); ok {
		return strings.TrimSpace(tok)
	}
	return ""
}

func (s *Server) handleJoinScript(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	secret := bearerSecret(r)
	if secret == "" {
		writeAPIError(w, http.StatusUnauthorized, "unauthenticated", "join token required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	script, err := s.service.RenderJoinScript(ctx, id, secret)
	if err != nil {
		writeNodeError(w, r, err)
		return
	}
	w.Header().Set("Content-Type", "text/x-shellscript; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(script))
}

func (s *Server) handlePrepareNodeJoin(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	secret := bearerSecret(r)
	if secret == "" {
		writeAPIError(w, http.StatusUnauthorized, "unauthenticated", "join token required")
		return
	}
	var req PrepareNodeJoinRequest
	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(ct, "application/x-www-form-urlencoded") {
		r.Body = http.MaxBytesReader(w, r.Body, maxJoinRequestLen)
		if err := r.ParseForm(); err != nil {
			if _, tooLong := errors.AsType[*http.MaxBytesError](err); tooLong {
				writeAPIError(w, http.StatusRequestEntityTooLarge, "too_large", "request body too large")
				return
			}
			writeAPIError(w, http.StatusBadRequest, "bad_request", "invalid form body")
			return
		}
		var mem int
		if rawMem := strings.TrimSpace(r.FormValue("memory_mib")); rawMem != "" {
			parsed, perr := strconv.Atoi(rawMem)
			if perr != nil {
				writeAPIError(w, http.StatusBadRequest, "invalid_request", "memory_mib must be an integer")
				return
			}
			mem = parsed
		}
		req = PrepareNodeJoinRequest{
			Name:           r.FormValue("name"),
			PrivateAddress: r.FormValue("private_address"),
			PublicAddress:  r.FormValue("public_address"),
			Interface:      r.FormValue("interface"),
			Architecture:   r.FormValue("architecture"),
			MemoryMiB:      mem,
			Mode:           r.FormValue("mode"),
		}
	} else {
		if !decodeJSONBody(w, r, &req) {
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	resp, err := s.service.PrepareNodeJoin(ctx, id, secret, req)
	if err != nil {
		writeNodeError(w, r, err)
		return
	}
	if strings.Contains(r.Header.Get("Accept"), "text/plain") && resp.Payload != nil {
		var sb strings.Builder
		for _, f := range resp.Payload.Files {
			mode := f.Mode
			if mode == 0 {
				mode = 0o600
			}
			fmt.Fprintf(&sb, "FILE %04o %s %s\n", mode, f.Path, base64.StdEncoding.EncodeToString([]byte(f.Content)))
		}
		fmt.Fprintf(&sb, "INSTALL %s\n", base64.StdEncoding.EncodeToString([]byte(resp.Payload.InstallScript)))
		fmt.Fprintf(&sb, "START %s\n", base64.StdEncoding.EncodeToString([]byte(resp.Payload.StartScript)))
		fmt.Fprintf(&sb, "UNINSTALL %s\n", base64.StdEncoding.EncodeToString([]byte(resp.Payload.UninstallScript)))
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(sb.String()))
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleCompleteNodeJoin(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	secret := bearerSecret(r)
	if secret == "" {
		writeAPIError(w, http.StatusUnauthorized, "unauthenticated", "join token required")
		return
	}
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(12 * time.Minute))
	ctx, cancel := context.WithTimeout(r.Context(), 11*time.Minute)
	defer cancel()
	if strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
		tok, err := s.service.authenticateJoinSecret(ctx, id, secret)
		if err != nil {
			writeNodeError(w, r, err)
			return
		}
		if tok.Status != store.JoinTokenPrepared && tok.Status != store.JoinTokenUsed {
			writeNodeError(w, r, fmt.Errorf("%w: join token is in state %s", store.ErrConflict, tok.Status))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		_ = rc.Flush()
		var sseMu sync.Mutex
		writeSSE := func(event string, v any) {
			raw, err := json.Marshal(v)
			if err != nil {
				return
			}
			sseMu.Lock()
			_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, raw)
			_ = rc.Flush()
			sseMu.Unlock()
		}
		kaDone := make(chan struct{})
		kaExited := make(chan struct{})
		stopKA := sync.OnceFunc(func() {
			close(kaDone)
			<-kaExited
		})
		go func() {
			defer close(kaExited)
			ticker := time.NewTicker(20 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-kaDone:
					return
				case <-ctx.Done():
					return
				case <-ticker.C:
					sseMu.Lock()
					_, _ = fmt.Fprint(w, ": keepalive\n\n")
					_ = rc.Flush()
					sseMu.Unlock()
				}
			}
		}()
		defer stopKA()
		rec, err := s.service.CompleteNodeJoinWithProgress(ctx, id, secret, func(p orchestrator.Progress) {
			writeSSE("progress", ProgressEventPayload{
				Phase:   "join",
				Step:    p.Step,
				Item:    p.Item,
				State:   p.State,
				Outcome: p.Outcome,
			})
		})
		stopKA()
		if err != nil {
			code := "internal_error"
			msg := "node join failed"
			switch {
			case errors.Is(err, store.ErrLockHeld):
				code = "lock_held"
				msg = "another cluster operation is already in progress"
			case errors.Is(err, operations.ErrManagerClosed):
				code = "server_shutting_down"
				msg = "server is shutting down"
			case errors.Is(err, auth.ErrInvalidToken):
				code = "invalid_token"
				msg = "invalid or expired join token"
			case errors.Is(err, ErrJoinFailed):
				code = "join_failed"
				msg = err.Error()
			case errors.Is(err, store.ErrConflict):
				code = "conflict"
				msg = err.Error()
			case errors.Is(err, ErrInvalidNodeRequest):
				code = "invalid_request"
				msg = err.Error()
			default:
				if r.Context().Err() == nil {
					slog.ErrorContext(ctx, "node join completion failed", "id", id, "err", err)
				}
			}
			writeSSE("error", map[string]string{"code": code, "error": msg})
			return
		}
		writeSSE("done", rec)
		return
	}
	rec, err := s.service.CompleteNodeJoin(ctx, id, secret)
	if err != nil {
		writeNodeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (s *Server) handleFailNodeJoin(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	secret := bearerSecret(r)
	if secret == "" {
		writeAPIError(w, http.StatusUnauthorized, "unauthenticated", "join token required")
		return
	}
	var reason string
	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(ct, "application/x-www-form-urlencoded") {
		r.Body = http.MaxBytesReader(w, r.Body, maxJoinRequestLen)
		if err := r.ParseForm(); err != nil {
			if _, tooLong := errors.AsType[*http.MaxBytesError](err); tooLong {
				writeAPIError(w, http.StatusRequestEntityTooLarge, "too_large", "request body too large")
				return
			}
			writeAPIError(w, http.StatusBadRequest, "bad_request", "invalid form body")
			return
		}
		reason = r.FormValue("reason")
	} else if r.ContentLength != 0 {
		var req FailNodeJoinRequest
		if !decodeJSONBody(w, r, &req) {
			return
		}
		reason = req.Reason
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Minute)
	defer cancel()
	if err := s.service.FailNodeJoin(ctx, id, secret, reason); err != nil {
		writeNodeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"rolled_back": true})
}

func (s *Server) handleSyncNodeSSH(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	name := r.PathValue("name")
	var req SyncNodeSSHRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	if err := s.service.SyncNodeSSH(ctx, name, req); err != nil {
		writeNodeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"node": name, "synced": true})
}

func (s *Server) handleDrainNode(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	name := r.PathValue("name")
	var req DrainNodeRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	op, dedup, err := s.service.DrainNode(ctx, name, req)
	if err != nil {
		writeNodeError(w, r, err)
		return
	}
	if dedup {
		writeJSON(w, http.StatusOK, op)
		return
	}
	writeJSON(w, http.StatusAccepted, op)
}

func (s *Server) handleBeginNodeUninstall(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	name := r.PathValue("name")
	var req BeginNodeUninstallRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	resp, err := s.service.BeginNodeUninstall(ctx, name, req)
	if err != nil {
		writeNodeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleCancelNodeRemove(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	name := r.PathValue("name")
	var req CancelNodeRemoveRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	rev, err := s.service.CancelNodeRemove(ctx, name, req)
	if err != nil {
		writeNodeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"node": name, "status": store.NodeStatusActive, "cluster_revision": rev})
}

func (s *Server) handleRemoveNode(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	name := r.PathValue("name")
	var req RemoveNodeRequest
	if r.ContentLength != 0 {
		if !decodeJSONBody(w, r, &req) {
			return
		}
	} else {
		q := r.URL.Query()
		if rawRev := q.Get("expected_cluster_revision"); rawRev != "" {
			rev, err := strconv.ParseInt(rawRev, 10, 64)
			if err != nil || rev < 0 {
				writeAPIError(w, http.StatusBadRequest, "invalid_request", "expected_cluster_revision must be a non-negative integer")
				return
			}
			req.ExpectedClusterRevision = rev
		}
		req.Force = q.Get("force") == "true"
		req.Uninstalled = q.Get("uninstalled") == "true"
		req.UninstallToken = q.Get("uninstall_token")
		req.LoseVolumes = q.Get("lose_volumes") == "true"
		req.IdempotencyKey = q.Get("idempotency_key")
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	op, dedup, err := s.service.RemoveNode(ctx, name, req)
	if err != nil {
		writeNodeError(w, r, err)
		return
	}
	if dedup {
		writeJSON(w, http.StatusOK, op)
		return
	}
	writeJSON(w, http.StatusAccepted, op)
}

func writeNodeError(w http.ResponseWriter, r *http.Request, err error) {
	var volErr *nodeVolumesError
	switch {
	case errors.Is(err, auth.ErrInvalidToken):
		writeAPIError(w, http.StatusUnauthorized, "invalid_token", "invalid or expired join token")
	case errors.Is(err, ErrInvalidNodeRequest):
		writeAPIError(w, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, store.ErrNotFound):
		writeAPIError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.As(err, &volErr):
		writeJSON(w, http.StatusConflict, map[string]any{
			"code":    "node_has_volumes",
			"message": volErr.Error(),
			"node":    volErr.node,
			"volumes": volErr.volumes,
		})
	case errors.Is(err, ErrNodeStillRunning):
		writeAPIError(w, http.StatusConflict, "node_still_running", err.Error())
	case errors.Is(err, ErrNodeNotDrained):
		writeAPIError(w, http.StatusConflict, "node_not_drained", err.Error())
	case errors.Is(err, ErrJoinTokenUsed):
		writeAPIError(w, http.StatusConflict, "join_token_used", err.Error())
	case errors.Is(err, ErrJoinFailed):
		writeAPIError(w, http.StatusConflict, "join_failed", err.Error())
	case errors.Is(err, store.ErrJoinTokenConsumed):
		writeAPIError(w, http.StatusConflict, "join_token_consumed", err.Error())
	case errors.Is(err, store.ErrRevisionMismatch):
		writeAPIError(w, http.StatusConflict, "cluster_revision_mismatch", err.Error())
	case errors.Is(err, store.ErrLockHeld):
		writeAPIError(w, http.StatusConflict, "lock_held", "another cluster operation is already in progress")
	case errors.Is(err, operations.ErrManagerClosed):
		writeAPIError(w, http.StatusServiceUnavailable, "server_shutting_down", "server is shutting down")
	case errors.Is(err, store.ErrIdempotencyConflict):
		writeAPIError(w, http.StatusConflict, "idempotency_conflict", err.Error())
	case errors.Is(err, store.ErrConflict):
		writeAPIError(w, http.StatusConflict, "conflict", err.Error())
	default:
		if r.Context().Err() == nil {
			slog.ErrorContext(r.Context(), "node lifecycle operation failed", "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}
