package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/moostackhq/moostack/internal/model"
)

var (
	ErrNotFound            = errors.New("not found")
	ErrAlreadyExists       = errors.New("already exists")
	ErrConflict            = errors.New("conflict")
	ErrRevisionMismatch    = errors.New("cluster revision mismatch")
	ErrAppRevisionMismatch = errors.New("app revision mismatch")
	ErrLockHeld            = errors.New("operation lock held")
	ErrLockNotOwned        = errors.New("operation lock not owned")
	ErrIdempotencyConflict = errors.New("idempotency key reused with a different request")
	ErrOperationNotRunning = errors.New("operation is not running")
	ErrJoinTokenConsumed   = errors.New("join token bundle already fetched")
)

const (
	TokenKindAPI = "api"
	TokenKindSSH = "ssh"
)

type NodeStatus string

const (
	NodeStatusActive           NodeStatus = "active"
	NodeStatusPendingUninstall NodeStatus = "pending-uninstall"
	NodeStatusUninstalling     NodeStatus = "uninstalling"
)

type JoinTokenStatus string

const (
	JoinTokenPending  JoinTokenStatus = "pending"
	JoinTokenPrepared JoinTokenStatus = "prepared"
	JoinTokenUsed     JoinTokenStatus = "used"
	JoinTokenRevoked  JoinTokenStatus = "revoked"
	JoinTokenFailed   JoinTokenStatus = "failed"
	JoinTokenExpired  JoinTokenStatus = "expired"
)

func (s JoinTokenStatus) Terminal() bool {
	return s == JoinTokenUsed || s == JoinTokenRevoked || s == JoinTokenFailed || s == JoinTokenExpired
}

type OperationStatus string

const (
	OpRunning     OperationStatus = "running"
	OpSucceeded   OperationStatus = "succeeded"
	OpFailed      OperationStatus = "failed"
	OpInterrupted OperationStatus = "interrupted"
)

func (s OperationStatus) Terminal() bool {
	return s == OpSucceeded || s == OpFailed || s == OpInterrupted
}

type Credential struct {
	ID           string
	Kind         string
	PasswordHash string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type Session struct {
	IDHash    [sha256.Size]byte
	Subject   string
	CreatedAt time.Time
	ExpiresAt time.Time
}

type APIToken struct {
	ID         string
	Name       string
	TokenHash  [sha256.Size]byte
	Subject    string
	Kind       string
	CreatedAt  time.Time
	ExpiresAt  *time.Time
	LastUsedAt *time.Time
	RevokedAt  *time.Time
}

type ClusterMeta struct {
	Key       string
	Value     string
	UpdatedAt time.Time
}

type EngineSpec struct {
	Type    string `json:"type"`
	Version string `json:"version"`
}

type ClusterStorageBackend struct {
	Name    string            `json:"name"`
	Options map[string]string `json:"options,omitempty"`
}

type ClusterStorageProvider struct {
	Name       string                  `json:"name"`
	Version    string                  `json:"version,omitempty"`
	Options    map[string]string       `json:"options,omitempty"`
	SecretRefs map[string]string       `json:"secret_refs,omitempty"`
	SecretHash string                  `json:"secret_hash,omitempty"`
	Shorthand  bool                    `json:"shorthand,omitempty"`
	Backends   []ClusterStorageBackend `json:"backends,omitempty"`
}

type ClusterStorage struct {
	Default   string                   `json:"default,omitempty"`
	Providers []ClusterStorageProvider `json:"providers,omitempty"`
}

// ClusterRecord holds the authoritative cluster specification and monotonic
// revision persisted in the state store.
type ClusterRecord struct {
	Ref        string                `json:"ref,omitempty"`
	Engine     EngineSpec            `json:"engine"`
	Components map[string]string     `json:"components,omitempty"`
	Features   model.ClusterFeatures `json:"features"`
	Storage    ClusterStorage        `json:"storage"`
	ACME       model.ACMEConfig      `json:"acme"`
	Domain     string                `json:"domain,omitempty"`
	Source     model.AppSource       `json:"source,omitempty"`
	Revision   int64                 `json:"cluster_revision"`
	UpdatedAt  time.Time             `json:"updated_at"`
}

// NodeRecord holds a cluster node's persisted facts, public SSH host key,
// optional SSH target, and lifecycle status.
type NodeRecord struct {
	Name           string     `json:"name"`
	ControlPlane   bool       `json:"control_plane"`
	Target         string     `json:"target,omitempty"`
	HostKey        string     `json:"host_key,omitempty"`
	PrivateAddress string     `json:"private_address"`
	Interface      string     `json:"interface,omitempty"`
	PublicAddress  string     `json:"public_address,omitempty"`
	Architecture   string     `json:"architecture,omitempty"`
	MemoryMiB      int        `json:"memory_mib"`
	Status         NodeStatus `json:"status"`
	UninstallToken string     `json:"-"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

// JoinTokenRecord persists a short-lived worker enrollment token's metadata,
// hashed pull secret, discovered node facts, and lifecycle status.
type JoinTokenRecord struct {
	ID               string            `json:"id"`
	SecretHash       [sha256.Size]byte `json:"-"`
	BootstrapTokenID string            `json:"bootstrap_token_id"`
	NodeName         string            `json:"node_name,omitempty"`
	PrivateAddress   string            `json:"private_address,omitempty"`
	PublicAddress    string            `json:"public_address,omitempty"`
	Interface        string            `json:"interface,omitempty"`
	Architecture     string            `json:"architecture,omitempty"`
	MemoryMiB        int               `json:"memory_mib,omitempty"`
	Target           string            `json:"target,omitempty"`
	HostKey          string            `json:"host_key,omitempty"`
	Status           JoinTokenStatus   `json:"status"`
	Error            string            `json:"error,omitempty"`
	BundleFetchedAt  *time.Time        `json:"bundle_fetched_at,omitempty"`
	CreatedAt        time.Time         `json:"created_at"`
	ExpiresAt        time.Time         `json:"expires_at"`
	UsedAt           *time.Time        `json:"used_at,omitempty"`
	RevokedAt        *time.Time        `json:"revoked_at,omitempty"`
}

type AppRecord struct {
	Ref          model.AppRef      `json:"ref"`
	Spec         model.AppSpec     `json:"spec"`
	SecretHashes map[string]string `json:"secret_hashes,omitempty"`
	Source       model.AppSource   `json:"source"`
	Revision     int64             `json:"app_revision"`
	CreatedAt    time.Time         `json:"created_at"`
	UpdatedAt    time.Time         `json:"updated_at"`
}

type AppIntentStage string

const (
	AppIntentDeploying      AppIntentStage = "deploying"
	AppIntentSecretsWritten AppIntentStage = "secrets_written"
)

type AppIntent struct {
	Ref                  model.AppRef      `json:"ref"`
	OperationID          string            `json:"operation_id"`
	ExpectedRevision     int64             `json:"expected_revision"`
	Spec                 model.AppSpec     `json:"spec"`
	ExpectedSecretHashes map[string]string `json:"expected_secret_hashes,omitempty"`
	Source               model.AppSource   `json:"source"`
	Stage                AppIntentStage    `json:"stage"`
	CreatedAt            time.Time         `json:"created_at"`
	UpdatedAt            time.Time         `json:"updated_at"`
}

type OperationStage struct {
	Name         string    `json:"name"`
	Target       string    `json:"target,omitempty"`
	Status       string    `json:"status"`
	Checkpointed bool      `json:"checkpointed,omitempty"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type Operation struct {
	ID              string           `json:"id"`
	IdempotencyKey  string           `json:"idempotency_key,omitempty"`
	Kind            string           `json:"kind"`
	Target          string           `json:"target,omitempty"`
	RequestHash     string           `json:"-"`
	Status          OperationStatus  `json:"status"`
	BootID          string           `json:"boot_id"`
	ClusterRevision int64            `json:"cluster_revision"`
	AppRevision     int64            `json:"app_revision,omitempty"`
	Stages          []OperationStage `json:"stages,omitempty"`
	Error           string           `json:"error,omitempty"`
	CreatedAt       time.Time        `json:"created_at"`
	UpdatedAt       time.Time        `json:"updated_at"`
	FinishedAt      *time.Time       `json:"finished_at,omitempty"`
}

type OperationLock struct {
	OperationID string    `json:"operation_id"`
	BootID      string    `json:"boot_id"`
	Durable     bool      `json:"durable,omitempty"`
	OwnerToken  string    `json:"-"`
	AcquiredAt  time.Time `json:"acquired_at"`
	ExpiresAt   time.Time `json:"expires_at"`
}

type OperationEvent struct {
	Seq         int64     `json:"seq"`
	OperationID string    `json:"operation_id"`
	Type        string    `json:"type"`
	PayloadJSON string    `json:"payload_json"`
	CreatedAt   time.Time `json:"created_at"`
}

type StartOperationParams struct {
	ID                  string
	IdempotencyKey      string
	Kind                string
	Target              string
	RequestHash         string
	BootID              string
	ExpectedRevision    *int64
	AppRef              *model.AppRef
	ExpectedAppRevision *int64
	Now                 time.Time
	LeaseTTL            time.Duration
}

type StartOperationResult struct {
	Operation              Operation
	Deduplicated           bool
	Lock                   OperationLock
	InterruptedOperationID string
}

type Store interface {
	Close() error
	Ping(ctx context.Context) error
	SchemaVersion(ctx context.Context) (int, error)
	Snapshot(ctx context.Context, dstPath string) error

	GetAdminCredential(ctx context.Context) (Credential, error)
	CreateAdminCredentialIfEmpty(ctx context.Context, cred Credential) error
	SetAdminCredential(ctx context.Context, cred Credential) error

	CreateSession(ctx context.Context, s Session) error
	GetSession(ctx context.Context, idHash [sha256.Size]byte) (Session, error)
	DeleteSession(ctx context.Context, idHash [sha256.Size]byte) error
	DeleteExpiredSessions(ctx context.Context, now time.Time) error
	DeleteAllSessions(ctx context.Context) error

	CreateAPIToken(ctx context.Context, tok APIToken) error
	GetAPITokenByHash(ctx context.Context, tokenHash [sha256.Size]byte) (APIToken, error)
	TouchAPIToken(ctx context.Context, id string, usedAt time.Time) error
	ListAPITokens(ctx context.Context) ([]APIToken, error)
	RevokeAPIToken(ctx context.Context, id string, revokedAt time.Time) error
	DeleteExpiredAPITokens(ctx context.Context, now time.Time) error

	GetClusterMeta(ctx context.Context, key string) (ClusterMeta, error)
	SetClusterMeta(ctx context.Context, key, value string, now time.Time) error
	ListClusterMeta(ctx context.Context) ([]ClusterMeta, error)

	GetClusterState(ctx context.Context) (ClusterRecord, error)
	PutClusterState(ctx context.Context, rec ClusterRecord, expectedRevision int64) (ClusterRecord, error)

	UpsertNode(ctx context.Context, node NodeRecord) error
	GetNode(ctx context.Context, name string) (NodeRecord, error)
	ListNodes(ctx context.Context) ([]NodeRecord, error)
	DeleteNode(ctx context.Context, name string) error
	FinalizeNodeJoin(ctx context.Context, node NodeRecord, tok JoinTokenRecord, initCluster *ClusterRecord, now time.Time) (int64, error)
	TransitionNodeStatusAndBumpRevision(ctx context.Context, name string, fromStatuses []NodeStatus, toStatus NodeStatus, uninstallToken string, fallbackInsert *NodeRecord, initCluster *ClusterRecord, now time.Time) (NodeRecord, int64, error)
	SyncNodeSSHAndBumpRevision(ctx context.Context, name, target, hostKey string, fallbackInsert *NodeRecord, initCluster *ClusterRecord, now time.Time) (NodeRecord, int64, error)
	DeleteNodeAndBumpRevision(ctx context.Context, name string, initCluster *ClusterRecord, now time.Time) (int64, error)

	CreateJoinToken(ctx context.Context, tok JoinTokenRecord) error
	GetJoinToken(ctx context.Context, id string) (JoinTokenRecord, error)
	GetJoinTokenBySecretHash(ctx context.Context, secretHash [sha256.Size]byte) (JoinTokenRecord, error)
	ListJoinTokens(ctx context.Context) ([]JoinTokenRecord, error)
	UpdateJoinToken(ctx context.Context, tok JoinTokenRecord) error
	ClaimJoinTokenBundle(ctx context.Context, id string, secretHash [sha256.Size]byte, now time.Time) (JoinTokenRecord, error)

	GetApp(ctx context.Context, ref model.AppRef) (AppRecord, error)
	ListApps(ctx context.Context) ([]AppRecord, error)
	PutApp(ctx context.Context, rec AppRecord, expectedRevision int64) (AppRecord, error)
	DeleteApp(ctx context.Context, ref model.AppRef, expectedRevision int64) error
	PutAppIntent(ctx context.Context, intent AppIntent) error
	GetAppIntent(ctx context.Context, ref model.AppRef) (AppIntent, error)
	ListAppIntents(ctx context.Context) ([]AppIntent, error)
	DeleteAppIntent(ctx context.Context, ref model.AppRef, operationID string) error
	CommitAppIntent(ctx context.Context, rec AppRecord, expectedRevision int64, operationID string) (AppRecord, error)

	StartOperation(ctx context.Context, params StartOperationParams) (StartOperationResult, error)
	RenewOperationLock(ctx context.Context, opID, bootID string, now time.Time, leaseTTL time.Duration) (OperationLock, error)
	ReleaseOperationLock(ctx context.Context, opID, bootID string) error
	AcquireDurableLock(ctx context.Context, opID, kind, bootID, ownerToken string, now time.Time, leaseTTL time.Duration) (OperationLock, string, error)
	RenewDurableLock(ctx context.Context, opID, ownerToken string, now time.Time, leaseTTL time.Duration) (OperationLock, error)
	VerifyDurableLock(ctx context.Context, opID, ownerToken string, now time.Time) (OperationLock, error)
	FinishDurableLock(ctx context.Context, opID, ownerToken string, status OperationStatus, opErr string, now time.Time) error
	GetOperationLock(ctx context.Context) (OperationLock, error)
	GetOperation(ctx context.Context, id string) (Operation, error)
	GetOperationByIdempotencyKey(ctx context.Context, key string) (Operation, error)
	ListOperations(ctx context.Context, limit int) ([]Operation, error)
	UpdateOperationStages(ctx context.Context, id string, stages []OperationStage, now time.Time) error
	FinishOperation(ctx context.Context, id, bootID string, status OperationStatus, opErr string, stages []OperationStage, now time.Time) error
	AppendOperationEvent(ctx context.Context, ev OperationEvent) (OperationEvent, error)
	ListOperationEvents(ctx context.Context, opID string, afterSeq int64) ([]OperationEvent, error)
	ListOperationEventsPage(ctx context.Context, opID string, afterSeq int64, limit int) ([]OperationEvent, error)
	ListRecentOperationEvents(ctx context.Context, opID, eventType string, limit int) ([]OperationEvent, error)
	PruneOperationBuildLogs(ctx context.Context, maxTotalBytes int64, keepRecentOps int) error
	RecoverInterruptedOperations(ctx context.Context, newBootID string, now time.Time) (int, error)
}
