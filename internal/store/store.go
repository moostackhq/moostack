package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"
)

var (
	ErrNotFound      = errors.New("not found")
	ErrAlreadyExists = errors.New("already exists")
	ErrConflict      = errors.New("conflict")
)

const (
	TokenKindAPI = "api"
	TokenKindSSH = "ssh"
)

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
}
