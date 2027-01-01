package console

import (
	"bytes"
	"context"
	"embed"
	"html/template"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/store"
)

type ClusterRuntimeInfo struct {
	ClusterRevision int64
	Domain          string
	DefaultStorage  string
	StorageBackends []string
}

type PlanAppResult struct {
	Action          string
	AppRevision     int64
	ClusterRevision int64
	MissingSecrets  []string
}

type RemoveAppPlan struct {
	ClusterRevision int64
	AppRevision     int64
	App             model.AppState
	Pushed          []registry.Pushed
	Record          *store.AppRecord
}

type AppManager interface {
	ClusterRuntime(ctx context.Context) (ClusterRuntimeInfo, error)
	GetAppRecord(ctx context.Context, ref model.AppRef) (store.AppRecord, error)
	PlanApp(ctx context.Context, spec model.AppSpec, secretHashes map[string]string, deleteSecrets []string) (PlanAppResult, error)
	ApplyApp(ctx context.Context, spec model.AppSpec, expectedClusterRev, expectedAppRev int64, secrets map[string]string, deleteSecrets []string, plannedAction string) (store.Operation, error)
	PlanRemoveApp(ctx context.Context, ref model.AppRef) (RemoveAppPlan, error)
	RemoveApp(ctx context.Context, ref model.AppRef, expectedClusterRev, expectedAppRev int64, plannedApp *model.AppState, plannedPushed []registry.Pushed, hasPlannedPushed bool) (store.Operation, error)
	ExportApp(ctx context.Context, ref model.AppRef) ([]byte, error)
	GetOperation(ctx context.Context, id string) (store.Operation, error)
}

type ClusterChangeView struct {
	Kind    string
	Section string
	Target  string
	Detail  string
}

type ClusterPlanView struct {
	Ref             string
	ClusterRevision int64
	Empty           bool
	RequiresSSH     bool
	SSHReasons      []string
	Changes         []ClusterChangeView
	MissingSecrets  []string
	Warnings        []string
}

type ClusterStorageProviderForm struct {
	Name        string
	Enabled     bool
	Version     string
	Options     map[string]string
	SecretRefs  map[string]string
	Credentials map[string]string // input only; omitted from snapshots
	Backends    map[string]map[string]string
}

type ClusterConfigForm struct {
	Ref                  string
	ClusterRevision      int64
	Domain               string
	ACMEEmail            string
	ACMEServer           string
	ACMECA               string
	MetricsServer        bool
	MetricsServerVersion string
	StorageDefault       string
	StorageProviders     map[string]ClusterStorageProviderForm
}

type ClusterSnapshotView struct {
	Ref                  string
	ClusterRevision      int64
	EngineType           string
	EngineVersion        string
	ServerVersion        string
	ZotVersion           string
	CertManagerVersion   string
	Domain               string
	ACME                 model.ACMEConfig
	MetricsServer        bool
	MetricsServerVersion string
	StorageDefault       string
	StorageProviders     map[string]ClusterStorageProviderForm
	ProviderSpecs        []model.StorageProviderSpec
	SecretPresent        map[string]bool
	MetricsSupported     bool
	HasPublicNode        bool
}

type ClusterManager interface {
	ClusterSnapshot(ctx context.Context) (ClusterSnapshotView, error)
	PlanCluster(ctx context.Context, form ClusterConfigForm) (ClusterPlanView, error)
	ApplyCluster(ctx context.Context, form ClusterConfigForm) (store.Operation, error)
	ExportCluster(ctx context.Context) ([]byte, error)
	SubscribeOperation(ctx context.Context, id string, afterSeq int64) (<-chan store.OperationEvent, func(), error)
	ListRecentOperationEvents(ctx context.Context, id, eventType string, limit int) ([]store.OperationEvent, error)
}

type NodeItemView struct {
	Name             string
	ControlPlane     bool
	Address          string
	PublicAddress    string
	Architecture     string
	Version          string
	MemoryMiB        int
	Readiness        model.NodeReadiness
	Cordoned         bool
	Status           store.NodeStatus
	LocalVolumes     []string
	UninstallCommand string
}

type JoinTokenItemView struct {
	ID             string
	NodeName       string
	PrivateAddress string
	Status         store.JoinTokenStatus
	Error          string
	CreatedAt      time.Time
	ExpiresAt      time.Time
}

type NodesOverviewView struct {
	ClusterRevision  int64
	Nodes            []NodeItemView
	JoinTokens       []JoinTokenItemView
	UninstallCommand string
}

type CreatedJoinTokenView struct {
	ID          string
	NodeName    string
	ExpiresAt   time.Time
	JoinCommand string
}

type NodeManager interface {
	NodesOverview(ctx context.Context) (NodesOverviewView, error)
	CreateJoinToken(ctx context.Context, name, privateAddress string, usePrivateLink bool) (CreatedJoinTokenView, error)
	RevokeJoinToken(ctx context.Context, id string) error
	DrainNode(ctx context.Context, name string, expectedRev int64, loseVolumes bool) (store.Operation, error)
	CancelNodeRemove(ctx context.Context, name string, expectedRev int64) error
	RemoveNode(ctx context.Context, name string, expectedRev int64, force, loseVolumes bool) (store.Operation, error)
}

//go:generate npm ci
//go:generate npm run build
//go:embed templates static
var files embed.FS

var templates = template.Must(template.ParseFS(files, "templates/*.html"))

type GitDeployInput struct {
	Git             model.GitSourceSpec
	GitSecret       string
	GitKnownHosts   string
	Spec            *model.AppSpec
	ClusterRevision *int64
	Secrets         map[string]string
	PlannedAction   string
}

type GitBuilderManager interface {
	GitDeploy(ctx context.Context, in GitDeployInput) (store.Operation, error)
	RebuildApp(ctx context.Context, ref model.AppRef, gitRef, gitSecret string, clusterRev, appRev *int64) (store.Operation, error)
}

type Console struct {
	orchestrator  orchestrator.Reader
	auth          *auth.Service
	authenticator auth.Authenticator
	apps          AppManager
	gitBuilder    GitBuilderManager
	cluster       ClusterManager
	nodes         NodeManager
	tokens        *tokens
	sessions      *sessions
	mux           *http.ServeMux
	sameOrigin    http.Handler
}

func New(o orchestrator.Reader) *Console {
	return newConsole(o, nil, nil)
}

func NewWithAuth(o orchestrator.Reader, a *auth.Service) *Console {
	return newConsole(o, a, nil)
}

func NewWithAppManager(o orchestrator.Reader, a *auth.Service, apps AppManager) *Console {
	return newConsole(o, a, apps)
}

func newConsole(o orchestrator.Reader, a *auth.Service, apps AppManager) *Console {
	var authenticator auth.Authenticator
	if a != nil {
		authenticator = a
	}
	var clusterMgr ClusterManager
	if cm, ok := apps.(ClusterManager); ok {
		clusterMgr = cm
	}
	var nodeMgr NodeManager
	if nm, ok := apps.(NodeManager); ok {
		nodeMgr = nm
	}
	var gitMgr GitBuilderManager
	if gm, ok := apps.(GitBuilderManager); ok {
		gitMgr = gm
	}
	c := &Console{orchestrator: o, auth: a, authenticator: authenticator, apps: apps, gitBuilder: gitMgr, cluster: clusterMgr, nodes: nodeMgr, tokens: newTokens(), sessions: newSessions(), mux: http.NewServeMux()}
	c.mux.Handle("GET /console", http.RedirectHandler("/console/", http.StatusPermanentRedirect))
	c.mux.HandleFunc("GET /console/{$}", c.handleProjects)
	c.mux.HandleFunc("GET /console/cluster", c.handleClusterPage)
	c.mux.HandleFunc("POST /console/cluster", c.handleClusterPost)
	c.mux.HandleFunc("GET /console/cluster/export", c.handleClusterExport)
	c.mux.HandleFunc("GET /console/apps/new", c.handleAppNewPage)
	c.mux.HandleFunc("POST /console/apps/new", c.handleAppNew)
	c.mux.HandleFunc("GET /console/apps/new/git", c.handleAppGitNewPage)
	c.mux.HandleFunc("POST /console/apps/new/git", c.handleAppGitNew)
	c.mux.HandleFunc("GET /console/projects/{project}", c.handleProject)
	c.mux.HandleFunc("GET /console/projects/{project}/{environment}", c.handleEnvironment)
	c.mux.HandleFunc("GET /console/projects/{project}/{environment}/{app}", c.handleApp)
	c.mux.HandleFunc("GET /console/projects/{project}/{environment}/{app}/edit", c.handleAppEditPage)
	c.mux.HandleFunc("POST /console/projects/{project}/{environment}/{app}/edit", c.handleAppEdit)
	c.mux.HandleFunc("GET /console/projects/{project}/{environment}/{app}/secrets", c.handleAppSecretsPage)
	c.mux.HandleFunc("POST /console/projects/{project}/{environment}/{app}/secrets", c.handleAppSecrets)
	c.mux.HandleFunc("GET /console/projects/{project}/{environment}/{app}/export", c.handleAppExport)
	c.mux.HandleFunc("POST /console/projects/{project}/{environment}/{app}/rebuild", c.handleAppRebuild)
	c.mux.HandleFunc("POST /console/projects/{project}/{environment}/{app}/remove", c.handleAppRemove)
	c.mux.HandleFunc("GET /console/operations/{id}", c.handleOperation)
	c.mux.HandleFunc("GET /console/operations/{id}/events", c.handleOperationEvents)
	c.mux.HandleFunc("GET /console/container", c.handleContainer)
	c.mux.HandleFunc("GET /console/nodes", c.handleNodes)
	c.mux.HandleFunc("POST /console/nodes/join-tokens", c.handleCreateJoinToken)
	c.mux.HandleFunc("POST /console/nodes/join-tokens/{id}/revoke", c.handleRevokeJoinToken)
	c.mux.HandleFunc("POST /console/nodes/{name}/drain", c.handleDrainNode)
	c.mux.HandleFunc("POST /console/nodes/{name}/cancel-remove", c.handleCancelNodeRemove)
	c.mux.HandleFunc("POST /console/nodes/{name}/remove", c.handleRemoveNode)
	c.mux.HandleFunc("GET /console/system", c.handleSystem)
	c.mux.HandleFunc("GET /console/login", c.handleLoginPage)
	c.mux.HandleFunc("POST /console/login", c.handleLogin)
	c.mux.HandleFunc("GET /console/setup", c.handleSetupPage)
	c.mux.HandleFunc("POST /console/setup", c.handleSetup)
	c.mux.HandleFunc("POST /console/logout", c.handleLogout)
	c.mux.HandleFunc("GET /console/static/{file}", c.handleStatic)
	c.sameOrigin = http.NewCrossOriginProtection().Handler(c.mux)
	return c
}

func (c *Console) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; form-action 'self'; frame-ancestors 'none'")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	c.sameOrigin.ServeHTTP(w, r)
}

func (c *Console) Serve(ctx context.Context, web, tokenSocket net.Listener) error {
	pages := &http.Server{
		Handler:           c,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      time.Minute,
		IdleTimeout:       2 * time.Minute,
	}
	go c.serveTokens(tokenSocket)
	ended := make(chan error, 1)
	go func() { ended <- pages.Serve(web) }()
	var err error
	select {
	case err = <-ended:
	case <-ctx.Done():
	}

	tokenSocket.Close()
	shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if pages.Shutdown(shutdown) != nil {
		pages.Close()
	}
	return err
}

func (c *Console) handleStatic(w http.ResponseWriter, r *http.Request) {
	http.ServeFileFS(w, r, files, "static/"+r.PathValue("file"))
}

func render(w http.ResponseWriter, code int, name string, data any) {
	var buf bytes.Buffer
	if err := templates.ExecuteTemplate(&buf, name, data); err != nil {
		slog.Error("rendering "+name, "err", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	w.Write(buf.Bytes())
}
