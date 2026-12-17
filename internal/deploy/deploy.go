package deploy

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"unicode/utf8"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/oplock"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
)

type Orchestrator interface {
	Capabilities() orchestrator.Capabilities
	Check(app model.App) error
	CheckOnCluster(ctx context.Context, app model.App) error
	App(ctx context.Context, app model.AppRef) (model.AppState, error)
	Nodes(ctx context.Context) ([]model.NodeState, error)
	Deploy(ctx context.Context, app model.App, tell func(orchestrator.Progress)) error
	Certificate(ctx context.Context, app model.AppRef, hosts []string, tell func(orchestrator.Progress)) error
	Remove(ctx context.Context, app model.AppRef, tell func(orchestrator.Progress)) error
}

type OrchestratorSpec struct {
	Engine             clusterdir.Engine
	CertManagerVersion string
	ACME               clusterdir.ACME
}

type OrchestratorFactory func(cp orchestrator.Host, spec OrchestratorSpec) (Orchestrator, error)

type Lock = oplock.Held

type Host interface {
	orchestrator.Host
	Lock(ctx context.Context) (Lock, error)
	Close() error
}

type HostDialer interface {
	Dial(ctx context.Context, target string, pinnedKey ssh.PublicKey) (Host, error)
}

type ClusterSync interface {
	Sync(ctx context.Context, dir string) error
}

type UnlockedSecretStore interface {
	Get(key string) (value string, found bool, err error)
}

type SecretStore interface {
	ValidateKeyOptions() error
	Unlock(path string) (UnlockedSecretStore, error)
}

type RegistrySession interface {
	Push(ctx context.Context, repo string, layouts map[string]string, progress func(complete, total int64)) (digest string, err error)
	TagLive(ctx context.Context, repo, digest string) error
	PushedUnder(ctx context.Context, prefix string) ([]registry.Pushed, error)
	RemovePushed(ctx context.Context, pushed []registry.Pushed) error
}

type Registry interface {
	Open(ctx context.Context, cp Host, node clusterdir.Node) (RegistrySession, error)
}

type BuildRequest struct {
	Repo   string
	Label  string
	Build  appfile.Build
	Arches []string
}

type BuildCallbacks struct {
	OnArchStart     func(arch string) io.Writer
	OnArchDone      func(arch string)
	OnArchFail      func(arch string)
	OnArchInterrupt func(arch string)
}

type ImageBuilder interface {
	Build(ctx context.Context, req BuildRequest, cb BuildCallbacks) (layouts map[string]string, cleanup func(), err error)
}

type Deps struct {
	Orchestrator OrchestratorFactory
	Hosts        HostDialer
	Sync         ClusterSync
	Secrets      SecretStore
	Registry     Registry
	Builder      ImageBuilder
}

type Deployer struct {
	deps Deps
}

func New(deps Deps) (*Deployer, error) {
	if deps.Orchestrator == nil {
		return nil, errors.New("deploy: Orchestrator factory is required")
	}
	if deps.Hosts == nil {
		return nil, errors.New("deploy: Hosts dialer is required")
	}
	if deps.Registry == nil {
		deps.Registry = DefaultRegistry()
	}
	return &Deployer{deps: deps}, nil
}

type PlanRequest struct {
	AppDir            string
	Environment       string
	ClusterDir        string
	ResolveClusterDir func() (string, error)
	SecretsOverride   *SecretStoreTarget
}

type RemoveRequest struct {
	AppDir            string
	Environment       string
	ClusterDir        string
	ResolveClusterDir func() (string, error)
}

type DeployPlan struct {
	ClusterRef        string
	Spec              *appfile.File
	App               model.App
	Updating          bool
	SecretStore       SecretStoreInfo
	ExistingVolumes   []model.VolumeSpec
	VolumeResizeModes map[string]model.ResizeMode

	mu       sync.Mutex
	executed bool
	closed   bool
	exec     *deployExec
}

func (p *DeployPlan) ResizeMode(backend string) model.ResizeMode {
	if p == nil || len(p.VolumeResizeModes) == 0 {
		return model.ResizeNone
	}
	key := cmp.Or(backend, "local")
	if mode, ok := p.VolumeResizeModes[key]; ok {
		return mode
	}
	return model.ResizeNone
}

func (p *DeployPlan) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	var cp Host
	if p.exec != nil {
		cp = p.exec.cpClient
	}
	p.mu.Unlock()
	if cp != nil {
		return cp.Close()
	}
	return nil
}

func (p *DeployPlan) startExecute() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.executed {
		return ErrPlanAlreadyExecuted
	}
	if p.closed {
		return ErrPlanClosed
	}
	p.executed = true
	return nil
}

type CertificateWarning struct {
	Host   string
	Reason string
}

type DeployOutcome struct {
	ClusterRef          string
	App                 model.AppRef
	Deployed            bool
	Images              []string
	Hosts               []string
	CertificateWarnings []CertificateWarning
}

type RemovePlan struct {
	ClusterRef string
	App        model.AppState
	Pushed     []registry.Pushed

	mu       sync.Mutex
	executed bool
	closed   bool
	exec     *removeExec
}

func (p *RemovePlan) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	var cp Host
	if p.exec != nil {
		cp = p.exec.cpClient
	}
	p.mu.Unlock()
	if cp != nil {
		return cp.Close()
	}
	return nil
}

func (p *RemovePlan) startExecute() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.executed {
		return ErrPlanAlreadyExecuted
	}
	if p.closed {
		return ErrPlanClosed
	}
	p.executed = true
	return nil
}

type RemoveOutcome struct {
	ClusterRef string
	App        model.AppRef
}

type EventKind int

const (
	EventSay EventKind = iota
	EventStepStart
	EventStepState
	EventStepProgress
	EventStepOutput
	EventStepDone
	EventStepFail
	EventStepInterrupt
	EventOrchProgress
	EventWarn
)

type StepKind int

const (
	StepConnect StepKind = iota
	StepCheck
	StepBuild
	StepPush
	StepDeploy
	StepCertificates
	StepRemove
)

type Event struct {
	Kind     EventKind
	Step     StepKind
	OrchStep orchestrator.Step
	Label    string
	Subject  string
	Item     string
	State    string
	Complete int64
	Total    int64
	Output   []byte
	Outcome  orchestrator.Outcome
	Message  string
	Host     string
	Reason   string
	Err      error
}

var (
	ErrInvalidPlan         = errors.New("invalid deploy plan")
	ErrPlanAlreadyExecuted = errors.New("deploy plan has already been executed")
	ErrPlanClosed          = errors.New("deploy plan has been closed")
	ErrNoSecretStore       = errors.New("there is no secret store")
)

type NoNodesError struct {
	ClusterRef string
	ForDeploy  bool
}

func (e *NoNodesError) Error() string {
	ref := sanitizeDisplay(e.ClusterRef)
	if e.ForDeploy {
		return fmt.Sprintf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", ref, ref)
	}
	return fmt.Sprintf("cluster %s has no nodes", ref)
}

type AppNotFoundError struct {
	ClusterRef string
	AppName    string
}

func (e *AppNotFoundError) Error() string {
	return fmt.Sprintf("there is no app %s on %s", sanitizeDisplay(e.AppName), sanitizeDisplay(e.ClusterRef))
}

type ConcurrentChangeError struct {
	ClusterRef string
	Message    string
}

func (e *ConcurrentChangeError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("%s changed meanwhile; run again", sanitizeDisplay(e.ClusterRef))
}

type NoSecretStoreError struct {
	AppRef         model.AppRef
	ClusterRef     string
	Override       *SecretStoreTarget
	LocalFileName  string
	ClusterRelPath string
	ClusterTarget  string
}

func (e *NoSecretStoreError) Unwrap() error {
	return ErrNoSecretStore
}

func (e *NoSecretStoreError) Error() string {
	clusterRef := sanitizeDisplay(e.ClusterRef)
	if e.Override != nil {
		raw := sanitizeDisplay(e.Override.Raw)
		if e.Override.Kind == SecretStoreLocal {
			return fmt.Sprintf("%s at %s; create one with mooctl secret init %s", ErrNoSecretStore, raw, raw)
		}
		rel := sanitizeDisplay(e.ClusterRelPath)
		return fmt.Sprintf("%s at cluster %s (%s); create one with mooctl -c %s secret init %s", ErrNoSecretStore, clusterRef, rel, clusterRef, raw)
	}
	return fmt.Sprintf("%s for %s; create one with:\n  mooctl secret init %s\n  or: mooctl -c %s secret init %s", ErrNoSecretStore, sanitizeDisplay(e.AppRef.String()), sanitizeDisplay(e.LocalFileName), clusterRef, sanitizeDisplay(e.ClusterTarget))
}

type MissingSecretError struct {
	Store SecretStoreInfo
	Ref   appfile.SecretRef
}

func (e *MissingSecretError) Error() string {
	planLabel := sanitizeDisplay(e.Store.PlanLabel)
	storeKey := safeDisplayKey(e.Ref.StoreKey)
	refName := sanitizeDisplay(e.Ref.Name)
	if e.Ref.Name != e.Ref.StoreKey {
		return fmt.Sprintf("secret store %s has no secret %s (mapped from %s)", planLabel, storeKey, refName)
	}
	return fmt.Sprintf("secret store %s has no secret %s", planLabel, storeKey)
}

func safeDisplayKey(s string) string {
	if strings.ContainsAny(s, " \t") || hasControlRune(s) {
		return fmt.Sprintf("%q", s)
	}
	return s
}

func hasControlRune(s string) bool {
	for _, r := range s {
		if r < 0x20 || (r >= 0x7f && r <= 0x9f) {
			return true
		}
	}
	return false
}

func sanitizeDisplay(s string) string {
	if !hasControlRune(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		if s[i] == 0x1b && i+1 < len(s) && s[i+1] == '[' {
			j := i + 2
			for j < len(s) && s[j] >= 0x20 && s[j] <= 0x3f {
				j++
			}
			if j < len(s) && s[j] >= 0x40 && s[j] <= 0x7e {
				i = j + 1
				continue
			}
		}
		if s[i] == 0xc2 && i+1 < len(s) && s[i+1] == 0x9b {
			j := i + 2
			for j < len(s) && s[j] >= 0x20 && s[j] <= 0x3f {
				j++
			}
			if j < len(s) && s[j] >= 0x40 && s[j] <= 0x7e {
				i = j + 1
				continue
			}
		}
		r, width := utf8.DecodeRuneInString(s[i:])
		if r == '\n' || r == '\r' || r == '\t' {
			b.WriteByte(' ')
		} else if r >= 0x20 && !(r >= 0x7f && r <= 0x9f) {
			b.WriteRune(r)
		}
		i += width
	}
	return b.String()
}

func wrapLookupError(name string, err error) error {
	prefix := fmt.Sprintf("looking for %s: ", name)
	if strings.HasPrefix(err.Error(), prefix) {
		return err
	}
	return fmt.Errorf("%s%w", prefix, err)
}

func emit(tell func(Event), e Event) {
	if tell != nil {
		tell(e)
	}
}

func repository(project, environment, app string) string {
	return project + "/" + environment + "/" + app
}

func orchestratorSpecFor(c clusterdir.Cluster) OrchestratorSpec {
	return OrchestratorSpec{
		Engine:             c.Engine,
		CertManagerVersion: c.Components.CertManager,
		ACME:               c.ACME,
	}
}

func isSafeArch(arch string) bool {
	if arch == "" || len(arch) > 64 {
		return false
	}
	for i := 0; i < len(arch); i++ {
		c := arch[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if !isLower && !isDigit && c != '_' && c != '-' {
			return false
		}
	}
	return arch[0] != '-'
}
