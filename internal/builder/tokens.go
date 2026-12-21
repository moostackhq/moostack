package builder

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// BuildTokenGrant describes the exact scope of an active ephemeral build token.
type BuildTokenGrant struct {
	BuildID       string
	AllowedRepos  []string
	AllowedPrefix string
	AllowAnyApp   bool
	DenyPush      bool
	ExpiresAt     time.Time
}

// AllowsRepo reports whether this grant authorizes pushing to repo.
func (g BuildTokenGrant) AllowsRepo(repo string) bool {
	if g.DenyPush || !isCleanRepoName(repo) {
		return false
	}
	if len(g.AllowedRepos) > 0 {
		return slices.Contains(g.AllowedRepos, repo)
	}
	if g.AllowedPrefix != "" {
		return strings.HasPrefix(repo, g.AllowedPrefix)
	}
	return g.AllowAnyApp
}

func isCleanRepoName(repo string) bool {
	if repo == "" || strings.HasPrefix(repo, "/") || strings.HasSuffix(repo, "/") {
		return false
	}
	for _, seg := range strings.Split(repo, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

type tokenEntry struct {
	hash  [sha256.Size]byte
	grant BuildTokenGrant
}

// TokenStore issues and validates short-lived, per-build scoped tokens for the
// internal builder registry push proxy and result reporting endpoint.
type TokenStore struct {
	mu      sync.Mutex
	now     func() time.Time
	entries map[string]tokenEntry
	results map[string]BuildResultReport
}

func NewTokenStore() *TokenStore {
	return &TokenStore{
		now:     func() time.Time { return time.Now().UTC() },
		entries: make(map[string]tokenEntry),
		results: make(map[string]BuildResultReport),
	}
}

func (s *TokenStore) SetClock(fn func() time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if fn != nil {
		s.now = fn
	}
}

// Mint creates a short-lived token scoped strictly to buildID and either an
// exact list of allowedRepos, an allowedPrefix (e.g. "project/env/app/"), or
// (when both are empty) any valid app repo discovered from app.yaml.
func (s *TokenStore) Mint(buildID string, allowedRepos []string, allowedPrefix string, ttl time.Duration) (string, func()) {
	var raw [32]byte
	_, _ = rand.Read(raw[:])
	token := "ms_bld_" + base64.RawURLEncoding.EncodeToString(raw[:])
	sum := sha256.Sum256([]byte(token))

	if ttl <= 0 {
		ttl = 35 * time.Minute
	}

	s.mu.Lock()
	exp := s.now().Add(ttl)
	grant := BuildTokenGrant{
		BuildID:       buildID,
		AllowedRepos:  slices.Clone(allowedRepos),
		AllowedPrefix: allowedPrefix,
		AllowAnyApp:   len(allowedRepos) == 0 && allowedPrefix == "",
		ExpiresAt:     exp,
	}
	s.entries[buildID] = tokenEntry{hash: sum, grant: grant}
	s.mu.Unlock()

	var once sync.Once
	revoke := func() {
		once.Do(func() {
			s.mu.Lock()
			delete(s.entries, buildID)
			delete(s.results, buildID)
			s.mu.Unlock()
		})
	}
	return token, revoke
}

// MintPlanOnly creates a short-lived token that may only submit a build-plan
// result report and cannot push to any registry repository.
func (s *TokenStore) MintPlanOnly(buildID string, ttl time.Duration) (string, func()) {
	var raw [32]byte
	_, _ = rand.Read(raw[:])
	token := "ms_bld_" + base64.RawURLEncoding.EncodeToString(raw[:])
	sum := sha256.Sum256([]byte(token))

	if ttl <= 0 {
		ttl = 5 * time.Minute
	}

	s.mu.Lock()
	exp := s.now().Add(ttl)
	grant := BuildTokenGrant{
		BuildID:   buildID,
		DenyPush:  true,
		ExpiresAt: exp,
	}
	s.entries[buildID] = tokenEntry{hash: sum, grant: grant}
	s.mu.Unlock()

	var once sync.Once
	revoke := func() {
		once.Do(func() {
			s.mu.Lock()
			delete(s.entries, buildID)
			delete(s.results, buildID)
			s.mu.Unlock()
		})
	}
	return token, revoke
}

func (s *TokenStore) Authenticate(rawToken string) (BuildTokenGrant, bool) {
	if rawToken == "" {
		return BuildTokenGrant{}, false
	}
	sum := sha256.Sum256([]byte(rawToken))

	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for id, e := range s.entries {
		if !now.Before(e.grant.ExpiresAt) {
			delete(s.entries, id)
			delete(s.results, id)
			continue
		}
		if subtle.ConstantTimeCompare(sum[:], e.hash[:]) == 1 {
			return e.grant, true
		}
	}
	return BuildTokenGrant{}, false
}

// AuthorizePush validates rawToken and checks that repo is permitted. For
// appfile-mode tokens whose app coordinates were not known ahead of time, the
// first valid app repository pins the token to that single project/env/app/
// prefix for all subsequent pushes.
func (s *TokenStore) AuthorizePush(rawToken, repo string) (BuildTokenGrant, bool) {
	if rawToken == "" || repo == "" {
		return BuildTokenGrant{}, false
	}
	sum := sha256.Sum256([]byte(rawToken))

	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for id, e := range s.entries {
		if !now.Before(e.grant.ExpiresAt) {
			delete(s.entries, id)
			delete(s.results, id)
			continue
		}
		if subtle.ConstantTimeCompare(sum[:], e.hash[:]) != 1 {
			continue
		}
		if e.grant.DenyPush {
			return BuildTokenGrant{}, false
		}
		if e.grant.AllowAnyApp && len(e.grant.AllowedRepos) == 0 && e.grant.AllowedPrefix == "" {
			prefix, ok := appPrefixFromRepo(repo)
			if !ok {
				return BuildTokenGrant{}, false
			}
			e.grant.AllowedPrefix = prefix
			e.grant.AllowAnyApp = false
			s.entries[id] = e
			return e.grant, true
		}
		if !e.grant.AllowsRepo(repo) {
			return BuildTokenGrant{}, false
		}
		return e.grant, true
	}
	return BuildTokenGrant{}, false
}

func appPrefixFromRepo(repo string) (string, bool) {
	parts := strings.Split(repo, "/")
	if len(parts) < 4 {
		return "", false
	}
	for _, p := range parts[:4] {
		if p == "" {
			return "", false
		}
	}
	return parts[0] + "/" + parts[1] + "/" + parts[2] + "/", true
}

// RecordResult stores the build result reported by the builder's push step.
func (s *TokenStore) RecordResult(buildID string, report BuildResultReport) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.entries[buildID]; !ok {
		return errors.New("unknown or expired build token")
	}
	if _, exists := s.results[buildID]; exists {
		return fmt.Errorf("build %s result already recorded", buildID)
	}
	s.results[buildID] = report
	return nil
}

// TakeResult retrieves and removes the stored build result for buildID.
func (s *TokenStore) TakeResult(buildID string) (BuildResultReport, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.results[buildID]
	if ok {
		delete(s.results, buildID)
	}
	return r, ok
}
