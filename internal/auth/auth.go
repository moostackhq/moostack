package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base32"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/argon2"

	"github.com/moostackhq/moostack/internal/store"
)

const (
	SessionCookieName = "__Secure-console"
	SessionLife       = 12 * time.Hour
	LoginTokenLife    = 5 * time.Minute
	SSHTokenLife      = 15 * time.Minute

	MinPasswordLength = 12
	MaxPasswordBytes  = 1024

	apiTokenPrefix = "mst_"

	argonMemoryKiB    = 16 * 1024
	argonTime         = 2
	argonThreads      = 1
	argonKeyLen       = 32
	argonSaltLen      = 16
	argonMaxInFlight  = 4
	maxSessionCookies = 8
	maxTokenNameLen   = 128

	argonMinMemoryKiB = 1024
	argonMaxMemoryKiB = 256 * 1024
	argonMinTime      = 1
	argonMaxTime      = 16
	argonMinThreads   = 1
	argonMaxThreads   = 8
	argonMinSaltLen   = 16
	argonMinKeyLen    = 16
	argonMaxKeyLen    = 64
)

var (
	ErrUnauthenticated    = errors.New("unauthenticated")
	ErrInvalidToken       = errors.New("invalid or expired token")
	ErrInvalidCredentials = errors.New("invalid credentials")
	ErrPasswordNotSet     = errors.New("admin password is not set")
	ErrPasswordAlreadySet = errors.New("admin password is already set")
	ErrPasswordTooShort   = fmt.Errorf("password must be at least %d characters", MinPasswordLength)
	ErrPasswordTooLong    = fmt.Errorf("password must be at most %d bytes", MaxPasswordBytes)
	ErrInvalidTokenName   = errors.New("invalid token name")
	ErrInvalidTokenTTL    = errors.New("token ttl must be non-negative")
)

type Method string

const (
	MethodSession  Method = "session"
	MethodAPIToken Method = "api_token"
	MethodSSHToken Method = "ssh_token"
)

type Principal struct {
	Subject string
	Method  Method
	TokenID string
}

// Authenticator authenticates an HTTP request.
type Authenticator interface {
	Authenticate(ctx context.Context, r *http.Request) (Principal, error)
}

var tokenEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

func IsLoginToken(s string) bool {
	secret, err := tokenEncoding.DecodeString(s)
	return err == nil && len(secret) == 16 && tokenEncoding.EncodeToString(secret) == s
}

func IsAPIToken(s string) bool {
	rest, ok := strings.CutPrefix(s, apiTokenPrefix)
	if !ok {
		return false
	}
	raw, err := base64.RawURLEncoding.DecodeString(rest)
	return err == nil && len(raw) == 32 && base64.RawURLEncoding.EncodeToString(raw) == rest
}

func IsSessionID(s string) bool {
	if len(s) != 43 {
		return false
	}
	raw, err := base64.RawURLEncoding.DecodeString(s)
	return err == nil && len(raw) == 32 && base64.RawURLEncoding.EncodeToString(raw) == s
}

func ValidateTokenName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", fmt.Errorf("%w: token name is required", ErrInvalidTokenName)
	}
	if len(name) > maxTokenNameLen {
		return "", fmt.Errorf("%w: token name must be at most %d bytes", ErrInvalidTokenName, maxTokenNameLen)
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			return "", fmt.Errorf("%w: token name must not contain control characters", ErrInvalidTokenName)
		}
	}
	return name, nil
}

type Option func(*Service)

func WithClock(now func() time.Time) Option {
	return func(s *Service) {
		if now != nil {
			s.now = now
		}
	}
}

type Service struct {
	store    store.Store
	now      func() time.Time
	argonSem chan struct{}

	loginMu     sync.Mutex
	loginTokens map[[sha256.Size]byte]time.Time
}

var _ Authenticator = (*Service)(nil)

func New(st store.Store, opts ...Option) *Service {
	s := &Service{
		store:       st,
		now:         time.Now,
		argonSem:    make(chan struct{}, argonMaxInFlight),
		loginTokens: map[[sha256.Size]byte]time.Time{},
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

func (s *Service) acquireArgon(ctx context.Context) error {
	select {
	case s.argonSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) releaseArgon() {
	<-s.argonSem
}

func (s *Service) currentTime() time.Time {
	return s.now().UTC()
}

func (s *Service) IssueLoginToken() string {
	var secret [16]byte
	rand.Read(secret[:])
	token := tokenEncoding.EncodeToString(secret[:])

	s.loginMu.Lock()
	defer s.loginMu.Unlock()
	now := s.currentTime()
	maps.DeleteFunc(s.loginTokens, func(_ [sha256.Size]byte, end time.Time) bool { return !now.Before(end) })
	s.loginTokens[sha256.Sum256([]byte(token))] = now.Add(LoginTokenLife)
	return token
}

func (s *Service) RedeemLoginToken(token string) bool {
	key := sha256.Sum256([]byte(strings.TrimSpace(token)))
	s.loginMu.Lock()
	defer s.loginMu.Unlock()
	end, ok := s.loginTokens[key]
	delete(s.loginTokens, key)
	return ok && s.currentTime().Before(end)
}

func (s *Service) HasPassword(ctx context.Context) (bool, error) {
	_, err := s.store.GetAdminCredential(ctx)
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func ValidatePassword(password string) error {
	if len(password) > MaxPasswordBytes {
		return ErrPasswordTooLong
	}
	if len([]rune(password)) < MinPasswordLength {
		return ErrPasswordTooShort
	}
	return nil
}

func (s *Service) SetupPassword(ctx context.Context, bootstrapToken, password string) (string, error) {
	if err := ValidatePassword(password); err != nil {
		return "", err
	}
	has, err := s.HasPassword(ctx)
	if err != nil {
		return "", err
	}
	if has {
		return "", ErrPasswordAlreadySet
	}
	if !s.RedeemLoginToken(bootstrapToken) {
		return "", ErrInvalidToken
	}
	if err := s.acquireArgon(ctx); err != nil {
		return "", err
	}
	hash, err := hashPassword(password)
	s.releaseArgon()
	if err != nil {
		return "", err
	}
	now := s.currentTime()
	err = s.store.CreateAdminCredentialIfEmpty(ctx, store.Credential{
		ID:           "admin",
		Kind:         "admin_password",
		PasswordHash: hash,
		CreatedAt:    now,
		UpdatedAt:    now,
	})
	if errors.Is(err, store.ErrAlreadyExists) {
		return "", ErrPasswordAlreadySet
	}
	if err != nil {
		return "", err
	}
	return s.startSession(ctx, "admin")
}

func (s *Service) SetPassword(ctx context.Context, password string) error {
	if err := ValidatePassword(password); err != nil {
		return err
	}
	if err := s.acquireArgon(ctx); err != nil {
		return err
	}
	hash, err := hashPassword(password)
	s.releaseArgon()
	if err != nil {
		return err
	}
	now := s.currentTime()
	if err := s.store.SetAdminCredential(ctx, store.Credential{
		ID:           "admin",
		Kind:         "admin_password",
		PasswordHash: hash,
		CreatedAt:    now,
		UpdatedAt:    now,
	}); err != nil {
		return err
	}
	return s.store.DeleteAllSessions(ctx)
}

func (s *Service) LoginWithToken(ctx context.Context, token string) (string, error) {
	if !s.RedeemLoginToken(token) {
		return "", ErrInvalidToken
	}
	return s.startSession(ctx, "admin")
}

func (s *Service) LoginWithPassword(ctx context.Context, password string) (string, error) {
	cred, err := s.store.GetAdminCredential(ctx)
	if errors.Is(err, store.ErrNotFound) {
		return "", ErrPasswordNotSet
	}
	if err != nil {
		return "", err
	}
	if len(password) > MaxPasswordBytes {
		return "", ErrInvalidCredentials
	}
	if err := s.acquireArgon(ctx); err != nil {
		return "", err
	}
	ok := verifyPassword(password, cred.PasswordHash)
	s.releaseArgon()
	if !ok {
		return "", ErrInvalidCredentials
	}
	return s.startSession(ctx, "admin")
}

func (s *Service) startSession(ctx context.Context, subject string) (string, error) {
	var secret [32]byte
	rand.Read(secret[:])
	id := base64.RawURLEncoding.EncodeToString(secret[:])
	now := s.currentTime()
	_ = s.store.DeleteExpiredSessions(ctx, now)
	if err := s.store.CreateSession(ctx, store.Session{
		IDHash:    sha256.Sum256([]byte(id)),
		Subject:   subject,
		CreatedAt: now,
		ExpiresAt: now.Add(SessionLife),
	}); err != nil {
		return "", err
	}
	return id, nil
}

func (s *Service) ValidateSession(ctx context.Context, id string) (Principal, bool) {
	if !IsSessionID(id) {
		return Principal{}, false
	}
	sess, err := s.store.GetSession(ctx, sha256.Sum256([]byte(id)))
	if err != nil {
		return Principal{}, false
	}
	if !s.currentTime().Before(sess.ExpiresAt) {
		_ = s.store.DeleteSession(ctx, sess.IDHash)
		return Principal{}, false
	}
	return Principal{
		Subject: sess.Subject,
		Method:  MethodSession,
	}, true
}

func (s *Service) LogoutSession(ctx context.Context, id string) error {
	if id == "" {
		return nil
	}
	return s.store.DeleteSession(ctx, sha256.Sum256([]byte(id)))
}

func (s *Service) CreateAPIToken(ctx context.Context, name string, ttl time.Duration) (string, store.APIToken, error) {
	clean, err := ValidateTokenName(name)
	if err != nil {
		return "", store.APIToken{}, err
	}
	if ttl < 0 {
		return "", store.APIToken{}, ErrInvalidTokenTTL
	}
	return s.createToken(ctx, clean, store.TokenKindAPI, ttl)
}

func (s *Service) MintSSHToken(ctx context.Context) (string, error) {
	now := s.currentTime()
	_ = s.store.DeleteExpiredAPITokens(ctx, now)
	plain, _, err := s.createToken(ctx, "ssh-session", store.TokenKindSSH, SSHTokenLife)
	return plain, err
}

func (s *Service) createToken(ctx context.Context, name, kind string, ttl time.Duration) (string, store.APIToken, error) {
	if ttl < 0 {
		return "", store.APIToken{}, ErrInvalidTokenTTL
	}
	var raw [32]byte
	rand.Read(raw[:])
	plain := apiTokenPrefix + base64.RawURLEncoding.EncodeToString(raw[:])

	var idBytes [8]byte
	rand.Read(idBytes[:])
	id := "tok_" + hex.EncodeToString(idBytes[:])

	now := s.currentTime()
	var exp *time.Time
	if ttl > 0 {
		t := now.Add(ttl)
		exp = &t
	}
	tok := store.APIToken{
		ID:        id,
		Name:      name,
		TokenHash: sha256.Sum256([]byte(plain)),
		Subject:   "admin",
		Kind:      kind,
		CreatedAt: now,
		ExpiresAt: exp,
	}
	if err := s.store.CreateAPIToken(ctx, tok); err != nil {
		return "", store.APIToken{}, err
	}
	return plain, tok, nil
}

func (s *Service) ListAPITokens(ctx context.Context) ([]store.APIToken, error) {
	all, err := s.store.ListAPITokens(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]store.APIToken, 0, len(all))
	for _, tok := range all {
		if tok.Kind == store.TokenKindAPI {
			out = append(out, tok)
		}
	}
	return out, nil
}

func (s *Service) RevokeAPIToken(ctx context.Context, id string) error {
	return s.store.RevokeAPIToken(ctx, id, s.currentTime())
}

func (s *Service) Authenticate(ctx context.Context, r *http.Request) (Principal, error) {
	if authzValues := r.Header.Values("Authorization"); len(authzValues) > 0 {
		if len(authzValues) != 1 {
			return Principal{}, ErrUnauthenticated
		}
		scheme, token, ok := strings.Cut(authzValues[0], " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") {
			return Principal{}, ErrUnauthenticated
		}
		token = strings.TrimSpace(token)
		if !IsAPIToken(token) {
			return Principal{}, ErrUnauthenticated
		}
		return s.authenticateBearer(ctx, token)
	}
	cookies := r.CookiesNamed(SessionCookieName)
	if len(cookies) > maxSessionCookies {
		cookies = cookies[:maxSessionCookies]
	}
	for _, cookie := range cookies {
		if p, ok := s.ValidateSession(ctx, cookie.Value); ok {
			return p, nil
		}
	}
	return Principal{}, ErrUnauthenticated
}

func (s *Service) authenticateBearer(ctx context.Context, token string) (Principal, error) {
	tok, err := s.store.GetAPITokenByHash(ctx, sha256.Sum256([]byte(token)))
	if err != nil {
		return Principal{}, ErrUnauthenticated
	}
	now := s.currentTime()
	if tok.RevokedAt != nil {
		return Principal{}, ErrUnauthenticated
	}
	if tok.ExpiresAt != nil && !now.Before(*tok.ExpiresAt) {
		return Principal{}, ErrUnauthenticated
	}
	var method Method
	switch tok.Kind {
	case store.TokenKindAPI:
		method = MethodAPIToken
	case store.TokenKindSSH:
		method = MethodSSHToken
	default:
		return Principal{}, ErrUnauthenticated
	}
	if tok.LastUsedAt == nil || now.Sub(*tok.LastUsedAt) >= time.Minute {
		_ = s.store.TouchAPIToken(ctx, tok.ID, now)
	}
	return Principal{
		Subject: tok.Subject,
		Method:  method,
		TokenID: tok.ID,
	}, nil
}

func SetSessionCookie(w http.ResponseWriter, id string, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookieName,
		Value:    id,
		Path:     "/console",
		MaxAge:   maxAge,
		Secure:   true,
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
	})
}

func hashPassword(password string) (string, error) {
	var salt [argonSaltLen]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return "", err
	}
	key := argon2.IDKey([]byte(password), salt[:], argonTime, argonMemoryKiB, argonThreads, argonKeyLen)
	return fmt.Sprintf(
		"$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2.Version,
		argonMemoryKiB,
		argonTime,
		argonThreads,
		base64.RawStdEncoding.EncodeToString(salt[:]),
		base64.RawStdEncoding.EncodeToString(key),
	), nil
}

func verifyPassword(password, encoded string) bool {
	parts := strings.Split(encoded, "$")
	if len(parts) != 6 || parts[0] != "" || parts[1] != "argon2id" {
		return false
	}
	if parts[2] != fmt.Sprintf("v=%d", argon2.Version) {
		return false
	}
	var (
		mem        uint32
		iter       uint32
		threads    uint8
		seenM      bool
		seenT      bool
		seenP      bool
	)
	for _, kv := range strings.Split(parts[3], ",") {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			return false
		}
		switch k {
		case "m":
			if seenM {
				return false
			}
			n, err := strconv.ParseUint(v, 10, 32)
			if err != nil {
				return false
			}
			mem = uint32(n)
			seenM = true
		case "t":
			if seenT {
				return false
			}
			n, err := strconv.ParseUint(v, 10, 32)
			if err != nil {
				return false
			}
			iter = uint32(n)
			seenT = true
		case "p":
			if seenP {
				return false
			}
			n, err := strconv.ParseUint(v, 10, 8)
			if err != nil {
				return false
			}
			threads = uint8(n)
			seenP = true
		default:
			return false
		}
	}
	if !seenM || !seenT || !seenP {
		return false
	}
	if mem < argonMinMemoryKiB || mem > argonMaxMemoryKiB ||
		iter < argonMinTime || iter > argonMaxTime ||
		threads < argonMinThreads || threads > argonMaxThreads {
		return false
	}
	salt, err := base64.RawStdEncoding.DecodeString(parts[4])
	if err != nil || len(salt) < argonMinSaltLen || len(salt) > argonMaxKeyLen {
		return false
	}
	want, err := base64.RawStdEncoding.DecodeString(parts[5])
	if err != nil || len(want) < argonMinKeyLen || len(want) > argonMaxKeyLen {
		return false
	}
	got := argon2.IDKey([]byte(password), salt, iter, mem, threads, uint32(len(want)))
	return subtle.ConstantTimeCompare(got, want) == 1
}
