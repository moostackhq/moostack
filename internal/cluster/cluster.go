package cluster

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

type Orchestrator interface {
	Capabilities() orchestrator.Capabilities
	Nodes(ctx context.Context) ([]model.NodeState, error)
	Apps(ctx context.Context) ([]model.AppState, error)
	ClusterState(ctx context.Context) (model.ClusterState, error)

	Preflight(ctx context.Context, host orchestrator.Host, want orchestrator.NodeRequest) (model.Node, error)
	AddNode(ctx context.Context, host orchestrator.Host, n model.Node, tell func(orchestrator.Progress)) error
	JoinNode(ctx context.Context, host orchestrator.Host, n model.Node, bundle model.JoinBundle, tell func(orchestrator.Progress)) error
	RemoveNode(ctx context.Context, name string, host orchestrator.Host, o orchestrator.RemoveOptions, tell func(orchestrator.Progress)) error
	Uninstall(ctx context.Context, host orchestrator.Host, n model.Node) error

	ReconcileACME(ctx context.Context, acme model.ACMEConfig, nodes []model.Node, tell func(orchestrator.Progress)) error
	ReconcileFeatures(ctx context.Context, want model.ClusterFeatures, tell func(orchestrator.Progress)) error
	ReconcileStorage(ctx context.Context, want model.StorageConfig, tell func(orchestrator.Progress)) error

	RunConsole(ctx context.Context, console model.ConsoleSpec, addresses []netip.Addr, tell func(orchestrator.Progress)) error
	BackfillAppExecAccess(ctx context.Context) error
	ServeConsoleAt(ctx context.Context, host string) error
	ServeDefaultHostsUnder(ctx context.Context, domain string) error
}

type OrchestratorSpec struct {
	Engine             clusterdir.Engine
	CertManagerVersion string
	ACME               clusterdir.ACME
	ControlPlane       netip.Addr
}

type OrchestratorFactory func(cp orchestrator.Host, spec OrchestratorSpec) (Orchestrator, error)

type Host interface {
	orchestrator.Host
	Close() error
}

type HostDialer interface {
	Dial(ctx context.Context, target string, pinnedKey ssh.PublicKey) (Host, ssh.PublicKey, error)
}

type LockTarget struct {
	Host Host
}

type CommitResult struct {
	CommitID string
	PushErr  error
}

type Transaction interface {
	Context() context.Context
	Commit(ctx context.Context, message string, paths []string) (CommitResult, error)
	Release()
}

type OperationStore interface {
	DirtyFiles(ctx context.Context, dir string) ([]string, error)
	HasRemote(ctx context.Context, dir string) (bool, error)
	Sync(ctx context.Context, dir string) error
	HeadCluster(ctx context.Context, dir string) (clusterdir.Cluster, bool)
	ExpectedRef(ctx context.Context, dir string) string
	Begin(ctx context.Context, dir string, lock LockTarget) (Transaction, error)
	MarkServerManaged(ctx context.Context, cp Host) error
	ClearGeneration(ctx context.Context, cp Host) error
}

type SecretSnapshot struct {
	Path    string
	RelPath string
	Exists  bool
	Raw     []byte
}

type UnlockedSecretStore interface {
	Get(key string) (value string, found bool, err error)
}

type SecretStore interface {
	Snapshot(dir, ref string) (SecretSnapshot, error)
	Unlock(dir, ref string) (UnlockedSecretStore, error)
}

type RegistrySetup interface {
	NodeTLS() *model.RegistryTLS
	Install(ctx context.Context, cp Host, node Node, zotVersion string) error
	PushConsole(ctx context.Context, cp Host, node Node, tarballPath string, progress func(complete, total int64)) (digest, imageRef string, err error)
	TagConsoleLive(ctx context.Context, cp Host, node Node, digest string) error
}

type Registry interface {
	PrepareInstall(cpAddr netip.Addr) (RegistrySetup, error)
	ReadNodeTLS(ctx context.Context, cp Host) (*model.RegistryTLS, error)
	PushConsole(ctx context.Context, cp Host, node Node, tarballPath string, progress func(complete, total int64)) (digest, imageRef string, err error)
	TagConsoleLive(ctx context.Context, cp Host, node Node, digest string) error
	Uninstall(ctx context.Context, cp Host) error
}

type ConsoleProbe interface {
	WaitForLogin(ctx context.Context, cp Host, host string, resolved []netip.Addr, onRetry func(err error)) error
}

type DNSResolver interface {
	Lookup(ctx context.Context, host string, privateOnly bool) ([]netip.Addr, error)
}

type ReleaseFetcher interface {
	FetchConsole(ctx context.Context, releaseURL, arch string, progress func(complete, total int64)) (tarballPath string, cleanup func(), err error)
}

type ServerNodeInfo struct {
	Name         string
	ControlPlane bool
	Managed      bool
	Status       string
	Address      string
	Target       string
	HostKey      string
	Readiness    model.NodeReadiness
}

type ServerNodesOverview struct {
	ClusterRevision  int64
	Nodes            []ServerNodeInfo
	UninstallCommand string
}

type ServerJoinToken struct {
	ID         string
	JoinSecret string
	Bundle     model.JoinBundle
}

// ErrServerConfigUnsupported reports that the cluster's server does not expose
// server-side cluster configuration endpoints.
var ErrServerConfigUnsupported = errors.New("server does not support cluster configuration API")

// ErrJoinRejected reports an authoritative server rejection of a join token.
var ErrJoinRejected = errors.New("worker join rejected by server")

// ErrJoinAlreadySucceeded reports that a join token already finalized on the
// server when attempting to report failure.
var ErrJoinAlreadySucceeded = errors.New("worker join already succeeded")

type ConfirmedConfigPlan struct {
	ACME     *PlannedACMEChange
	Storage  *PlannedStorageChange
	Features *PlannedFeaturesChange
	Domain   *PlannedDomainChange
}

type UpgradeLockReservation struct {
	OperationID string
	Token       string
	ExpiresAt   time.Time
}

type UpgradeLockClient interface {
	AcquireUpgradeLock(ctx context.Context, kind string, ttl time.Duration) (UpgradeLockReservation, error)
	RenewUpgradeLock(ctx context.Context, opID, token string, ttl time.Duration) (UpgradeLockReservation, error)
	ReleaseUpgradeLock(ctx context.Context, opID, token string, failed bool, errMsg string) error
	BootstrapClusterWithLock(ctx context.Context, ref string, engine clusterdir.Engine, comps clusterdir.Components, cp *Node, lock *UpgradeLockReservation) error
}

type NodeLifecycleClient interface {
	ClusterSnapshot(ctx context.Context) (State, bool, error)
	BootstrapCluster(ctx context.Context, ref string, engine clusterdir.Engine, comps clusterdir.Components, cp *Node) error
	ApplyClusterConfig(ctx context.Context, desired clusterdir.Cluster, creds map[string]map[string]string, confirmed ConfirmedConfigPlan, onProgress func(phase string, p orchestrator.Progress)) error
	NodesOverview(ctx context.Context) (ServerNodesOverview, error)
	SyncNodeSSH(ctx context.Context, name, target, hostKey string) error
	CreateJoinToken(ctx context.Context, name, privateAddr, target, hostKey string) (ServerJoinToken, error)
	PrepareNodeJoin(ctx context.Context, id, joinSecret string, node model.Node, target, hostKey string) error
	CompleteNodeJoin(ctx context.Context, id, joinSecret string, onProgress func(orchestrator.Progress)) error
	FailNodeJoin(ctx context.Context, id, joinSecret, reason string) error
	DrainNode(ctx context.Context, name string, expectedRev int64, loseVolumes bool, onProgress func(orchestrator.Progress)) (int64, error)
	BeginNodeUninstall(ctx context.Context, name string, expectedRev int64, target, hostKey, privateAddr string) (int64, string, error)
	RemoveNode(ctx context.Context, name string, expectedRev int64, force, uninstalled bool, uninstallToken string, loseVolumes bool, onProgress func(orchestrator.Progress)) error
}

type NodeServerFactory func(ctx context.Context, cp Host, cpNode Node, cl clusterdir.Cluster, orch Orchestrator) (NodeLifecycleClient, func(), error)

type BuildConfig struct {
	Info          buildinfo.Info
	ReleaseURL    string
	ReleaseURLSet bool
}

type Deps struct {
	Orchestrator OrchestratorFactory
	Hosts        HostDialer
	HostKeys     HostKeyStore
	Operations   OperationStore
	Secrets      SecretStore
	Build        BuildConfig

	Registry     Registry
	ConsoleProbe ConsoleProbe
	DNS          DNSResolver
	Release      ReleaseFetcher
	NodeServer   NodeServerFactory
}

type Reconciler struct {
	deps Deps
}

func New(deps Deps) (*Reconciler, error) {
	if deps.Orchestrator == nil {
		return nil, errors.New("cluster: Orchestrator factory is required")
	}
	if deps.Hosts == nil {
		return nil, errors.New("cluster: Hosts dialer is required")
	}
	if deps.Operations == nil {
		return nil, errors.New("cluster: Operations store is required")
	}
	if deps.Build.Info.Version == "" && deps.Build.Info.Channel == "" {
		deps.Build.Info = buildinfo.Current()
	}
	if deps.Registry == nil {
		deps.Registry = DefaultRegistry()
	}
	if deps.ConsoleProbe == nil {
		deps.ConsoleProbe = DefaultConsoleProbe()
	}
	if deps.DNS == nil {
		deps.DNS = DefaultDNSResolver()
	}
	if deps.Release == nil {
		deps.Release = DefaultReleaseFetcher()
	}
	return &Reconciler{deps: deps}, nil
}

type planOptions struct {
	dryRun      bool
	unreachable bool
	loseVolumes bool
}

type PlanOption func(*planOptions)

func DryRun(v bool) PlanOption {
	return func(o *planOptions) { o.dryRun = v }
}

func Unreachable(v bool) PlanOption {
	return func(o *planOptions) { o.unreachable = v }
}

func LoseVolumes(v bool) PlanOption {
	return func(o *planOptions) { o.loseVolumes = v }
}

type Change interface {
	clusterChange()
}

type NodeAdd struct {
	Target         string
	Name           string
	PrivateAddress netip.Addr
}

func (NodeAdd) clusterChange() {}

type NodeRemove struct {
	Name        string
	Unreachable bool
	LoseVolumes bool
}

func (NodeRemove) clusterChange() {}

type OperationKind int

const (
	OpApply OperationKind = iota
	OpNodeAdd
	OpNodeRemove
)

type PlannedNodeAdd struct {
	Node        Node
	Declared    clusterdir.DeclaredNode
	Preflight   model.Node
	Fingerprint string
}

type PlannedTargetUpdate struct {
	Name         string
	ControlPlane bool
	OldTarget    string
	NewTarget    string
	HostKey      ssh.PublicKey
}

type PlannedNodeRemove struct {
	Name          string
	ControlPlane  bool
	Node          Node
	InDir         bool
	OnCluster     bool
	LastNode      bool
	WithoutCP     bool
	HostReachable bool
	LoseVolumes   bool
}

type PlannedConsoleChange struct {
	From model.ComponentState
	To   ResolvedConsole
}

type PlannedACMEChange struct {
	From        model.ACMEConfig
	To          model.ACMEConfig
	PrivateOnly bool
}

type PlannedFeaturesChange struct {
	From model.ClusterFeatures
	To   model.ClusterFeatures
}

type PlannedDomainChange struct {
	From     string
	To       string
	Resolved []netip.Addr
	Nodes    []Node
}

type StorageChangeKind int

const (
	StorageChangeAdd StorageChangeKind = iota
	StorageChangeUpdate
	StorageChangeRemove
)

type StorageOptionDiff struct {
	Name        string
	From        string
	To          string
	IsPEM       bool
	FromUnknown bool
}

type PlannedStorageBackend struct {
	Name        string
	Kind        StorageChangeKind
	NotReady    bool
	Options     map[string]string
	OptionSpecs []model.StorageOptionSpec
	OptionDiffs []StorageOptionDiff
}

type PlannedStorageProvider struct {
	Name               string
	Kind               StorageChangeKind
	SingleShorthand    bool
	NotReady           bool
	VersionFrom        string
	VersionTo          string
	CredentialsUpdated bool
	SingleCredName     string
	Options            map[string]string
	OptionSpecs        []model.StorageOptionSpec
	BackendOptionSpecs []model.StorageOptionSpec
	OptionDiffs        []StorageOptionDiff
	Backends           []PlannedStorageBackend
}

type PlannedStorageChange struct {
	DefaultFrom    string
	DefaultTo      string
	Providers      []PlannedStorageProvider
	Config         model.StorageConfig
	NeedsReconcile bool
}

type Plan struct {
	Ref           string
	Engine        clusterdir.Engine
	Versions      ResolvedVersions
	CPName        string
	Operation     OperationKind
	DryRun        bool
	AddCP         *PlannedNodeAdd
	AddWorkers    []PlannedNodeAdd
	TargetUpdates []PlannedTargetUpdate
	RemoveWorkers []PlannedNodeRemove
	RemoveCP      *PlannedNodeRemove
	Console       *PlannedConsoleChange
	ACME          *PlannedACMEChange
	Storage       *PlannedStorageChange
	Features      *PlannedFeaturesChange
	Domain          *PlannedDomainChange
	BackfillAppExec bool
	Warnings        []string
	StateDirty      bool

	applied atomic.Bool
	exec    *planExec
}

func (p *Plan) HasNodeChanges() bool {
	if p == nil {
		return false
	}
	return p.AddCP != nil || len(p.AddWorkers) > 0 || len(p.TargetUpdates) > 0 || len(p.RemoveWorkers) > 0 || p.RemoveCP != nil
}

func (p *Plan) IsEmpty() bool {
	if p == nil {
		return true
	}
	return !p.HasNodeChanges() && p.Console == nil && p.ACME == nil && p.Storage == nil && p.Features == nil && p.Domain == nil && !p.BackfillAppExec
}

func (p *Plan) IsNoOp() bool {
	if p == nil {
		return true
	}
	return p.IsEmpty() && !p.StateDirty
}

type StageKind int

const (
	StageTargetUpdate StageKind = iota
	StageAddControlPlane
	StageAddWorker
	StageConsole
	StageACME
	StageStorage
	StageFeatures
	StageDomain
	StageRemoveWorker
	StageRemoveControlPlane
	StageSyncState
	StagePersistConfig
	StageCommit
)

type StageRecord struct {
	Stage        StageKind
	Target       string
	Checkpointed bool
	Err          error
}

type Outcome struct {
	Ref            string
	Operation      OperationKind
	NoOp           bool
	Applied        []StageRecord
	Failed         *StageRecord
	Checkpointed   bool
	Committed      bool
	CommitID       string
	Warnings       []string
	PushErr        error
	ChosenNodeName string
}

type EventKind int

const (
	EventSay EventKind = iota
	EventStepStart
	EventStepState
	EventStepProgress
	EventStepDone
	EventStepFail
	EventOrchProgress
	EventWarn
)

type StepKind int

const (
	StepInspect StepKind = iota
	StepUpdateRepo
	StepConnect
	StepCheck
	StepDNSLookup
	StepDownloadConsole
	StepPushConsole
	StepInstallEngine
	StepInstallRegistry
	StepWaitNodeReady
	StepWaitConsoleReady
	StepRouteConsole
	StepWaitConsoleLogin
	StepRouteDefaultHosts
	StepReconcileACME
	StepReconcileStorage
	StepReconcileFeatures
	StepReconcileDomain
	StepUninstallNode
	StepRemoveNode
)

type WarningCode int

const (
	WarnGeneric WarningCode = iota
	WarnUnreachableNodeLeftover
	WarnStrayNodeLeftover
	WarnWithoutCPNodeLeftover
)

type Event struct {
	Kind        EventKind
	Step        StepKind
	OrchStep    orchestrator.Step
	WarningCode WarningCode
	Label       string
	Subject     string
	Item        string
	State       string
	Complete    int64
	Total       int64
	Outcome     orchestrator.Outcome
	Message     string
	EngineType  string
	ControlPlane bool
	Err         error
}

var (
	ErrInvalidPlan        = errors.New("invalid cluster plan")
	ErrPlanAlreadyApplied = errors.New("cluster plan has already been applied")
	ErrDryRunPlan         = errors.New("cannot apply a dry-run cluster plan")
	ErrHostKeyMismatch    = errors.New("SSH host key mismatch")
)

type DriftError struct {
	Ref     string
	Items   []DriftItem
	Message string
}

func (e *DriftError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("cluster.yaml has unapplied drift; run mooctl -c %s cluster apply first", e.Ref)
}

type ConcurrentChangeError struct {
	Ref     string
	Subject string
	Message string
}

func (e *ConcurrentChangeError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("%s changed in the remote meanwhile; run again", e.Ref)
}

type DNSNotFoundError struct {
	Domain string
	Nodes  []Node
}

func (e *DNSNotFoundError) Error() string {
	var public, private []string
	for _, n := range e.Nodes {
		to, address := &private, n.PrivateAddress
		if n.PublicAddress.IsValid() {
			to, address = &public, n.PublicAddress
		}
		if !address.IsValid() {
			continue
		}
		address = address.Unmap().WithZone("")
		kind := "A"
		if address.Is6() {
			kind = "AAAA"
		}
		record := fmt.Sprintf("  *.%s  %s  %s", e.Domain, kind, address)
		found := false
		for _, existing := range *to {
			if existing == record {
				found = true
				break
			}
		}
		if !found {
			*to = append(*to, record)
		}
	}
	records := public
	if len(records) == 0 {
		records = private
	}
	return fmt.Sprintf("%s doesn't resolve; create the DNS records\n%s\nand run again", clusterdir.ConsoleHost(e.Domain), strings.Join(records, "\n"))
}

type StorageInUseError struct {
	Kind    string
	Name    string
	InUseBy []string
}

func (e *StorageInUseError) Error() string {
	return fmt.Sprintf("storage %s %s is in use by %s; remove those volumes first", e.Kind, e.Name, strings.Join(e.InUseBy, ", "))
}

type StrayNodeCollisionError struct {
	Ref  string
	Node string
}

func (e *StrayNodeCollisionError) Error() string {
	return fmt.Sprintf("cluster %s has a live node %s that isn't in the cluster directory; remove it with mooctl -c %s cluster node-remove %s, or choose another name", e.Ref, e.Node, e.Ref, e.Node)
}

func emit(tell func(Event), e Event) {
	if tell != nil {
		tell(e)
	}
}

func HasPublicAddress(nodes []Node) bool {
	for _, n := range nodes {
		if n.PublicAddress.IsValid() {
			return true
		}
	}
	return false
}

func MatchesAnyNode(resolved []netip.Addr, nodes []Node) bool {
	for _, addr := range resolved {
		if !addr.IsValid() {
			continue
		}
		a := addr.Unmap()
		for _, n := range nodes {
			if n.PrivateAddress.IsValid() && a == n.PrivateAddress.Unmap() {
				return true
			}
			if n.PublicAddress.IsValid() && a == n.PublicAddress.Unmap() {
				return true
			}
		}
	}
	return false
}
