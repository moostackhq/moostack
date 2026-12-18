package auth_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func newTestAuth(t *testing.T) (*auth.Service, *sqlite.Store, *time.Time) {
	t.Helper()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "auth.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	svc := auth.New(st, auth.WithClock(func() time.Time { return now }))
	return svc, st, &now
}

func TestBootstrapTokenSetupAndPasswordLogin(t *testing.T) {
	svc, st, now := newTestAuth(t)
	ctx := t.Context()

	has, err := svc.HasPassword(ctx)
	if err != nil || has {
		t.Fatalf("initial HasPassword = (%v, %v), want (false, nil)", has, err)
	}
	if _, err := svc.LoginWithPassword(ctx, "super-secret-password"); !errors.Is(err, auth.ErrPasswordNotSet) {
		t.Fatalf("LoginWithPassword before setup = %v, want ErrPasswordNotSet", err)
	}

	tok := svc.IssueLoginToken()
	if !auth.IsLoginToken(tok) {
		t.Fatalf("issued token %q failed IsLoginToken", tok)
	}

	if _, err := svc.SetupPassword(ctx, tok, "short"); !errors.Is(err, auth.ErrPasswordTooShort) {
		t.Fatalf("SetupPassword short = %v, want ErrPasswordTooShort", err)
	}

	sessionID, err := svc.SetupPassword(ctx, tok, "correct-horse-battery-staple")
	if err != nil {
		t.Fatalf("SetupPassword: %v", err)
	}
	if sessionID == "" {
		t.Fatal("SetupPassword returned empty sessionID")
	}

	if svc.RedeemLoginToken(tok) {
		t.Fatal("bootstrap token accepted twice")
	}

	cred, err := st.GetAdminCredential(ctx)
	if err != nil {
		t.Fatalf("GetAdminCredential: %v", err)
	}
	if !strings.HasPrefix(cred.PasswordHash, "$argon2id$") || strings.Contains(cred.PasswordHash, "correct-horse") {
		t.Fatalf("unexpected password hash format: %q", cred.PasswordHash)
	}

	tok2 := svc.IssueLoginToken()
	if _, err := svc.SetupPassword(ctx, tok2, "another-long-password"); !errors.Is(err, auth.ErrPasswordAlreadySet) {
		t.Fatalf("second SetupPassword = %v, want ErrPasswordAlreadySet", err)
	}

	if _, err := svc.LoginWithPassword(ctx, "wrong-password-attempt"); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("wrong password err = %v, want ErrInvalidCredentials", err)
	}
	sess2, err := svc.LoginWithPassword(ctx, "correct-horse-battery-staple")
	if err != nil {
		t.Fatalf("LoginWithPassword: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/console/", nil)
	req.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sess2})
	p, err := svc.Authenticate(ctx, req)
	if err != nil {
		t.Fatalf("Authenticate(session): %v", err)
	}
	if p.Method != auth.MethodSession || p.Subject != "admin" {
		t.Errorf("principal = %+v", p)
	}

	*now = now.Add(auth.SessionLife - time.Nanosecond)
	if _, err := svc.Authenticate(ctx, req); err != nil {
		t.Errorf("session at expiresAt-1ns failed: %v", err)
	}
	*now = now.Add(time.Nanosecond)
	if _, err := svc.Authenticate(ctx, req); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Errorf("session at exact expiresAt err = %v, want ErrUnauthenticated", err)
	}
}

func TestLoginTokenExpiryAndSessionLogout(t *testing.T) {
	svc, _, now := newTestAuth(t)
	ctx := t.Context()

	tok := svc.IssueLoginToken()
	*now = now.Add(6 * time.Minute)
	if _, err := svc.LoginWithToken(ctx, tok); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("expired token err = %v, want ErrInvalidToken", err)
	}

	tok2 := svc.IssueLoginToken()
	sessID, err := svc.LoginWithToken(ctx, " "+tok2+"\n")
	if err != nil {
		t.Fatalf("LoginWithToken: %v", err)
	}
	if err := svc.LogoutSession(ctx, sessID); err != nil {
		t.Fatalf("LogoutSession: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/console/", nil)
	req.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sessID})
	if _, err := svc.Authenticate(ctx, req); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Fatalf("logged-out session err = %v, want ErrUnauthenticated", err)
	}
}

func TestAPITokensAndShortLivedSSHTokens(t *testing.T) {
	svc, st, now := newTestAuth(t)
	ctx := t.Context()

	plain, meta, err := svc.CreateAPIToken(ctx, "ci-deploy", 0)
	if err != nil {
		t.Fatalf("CreateAPIToken: %v", err)
	}
	if !auth.IsAPIToken(plain) {
		t.Fatalf("CreateAPIToken returned invalid format %q", plain)
	}
	if meta.Name != "ci-deploy" || meta.Kind != store.TokenKindAPI {
		t.Fatalf("meta = %+v", meta)
	}

	listed, err := svc.ListAPITokens(ctx)
	if err != nil || len(listed) != 1 {
		t.Fatalf("ListAPITokens = (%+v, %v)", listed, err)
	}
	if listed[0].ID != meta.ID {
		t.Errorf("stored ID = %q, want %q", listed[0].ID, meta.ID)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/cluster/status", nil)
	req.Header.Set("Authorization", "Bearer "+plain)
	p, err := svc.Authenticate(ctx, req)
	if err != nil {
		t.Fatalf("Authenticate(bearer): %v", err)
	}
	if p.Method != auth.MethodAPIToken || p.TokenID != meta.ID {
		t.Errorf("principal = %+v", p)
	}

	tok := svc.IssueLoginToken()
	sessID, err := svc.LoginWithToken(ctx, tok)
	if err != nil {
		t.Fatalf("LoginWithToken: %v", err)
	}
	badBearer := httptest.NewRequest(http.MethodGet, "/api/v1/cluster/status", nil)
	badBearer.Header.Set("Authorization", "Bearer mst_bogus")
	badBearer.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sessID})
	if _, err := svc.Authenticate(ctx, badBearer); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Errorf("bad bearer with valid cookie = %v, want ErrUnauthenticated", err)
	}

	if err := svc.RevokeAPIToken(ctx, meta.ID); err != nil {
		t.Fatalf("RevokeAPIToken: %v", err)
	}
	if _, err := svc.Authenticate(ctx, req); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Errorf("revoked token err = %v, want ErrUnauthenticated", err)
	}

	sshPlain, err := svc.MintSSHToken(ctx)
	if err != nil {
		t.Fatalf("MintSSHToken: %v", err)
	}
	apiOnly, err := svc.ListAPITokens(ctx)
	if err != nil || len(apiOnly) != 1 {
		t.Fatalf("ListAPITokens must omit SSH tokens, got %+v (err=%v)", apiOnly, err)
	}
	sshReq := httptest.NewRequest(http.MethodGet, "/api/v1/cluster/status", nil)
	sshReq.Header.Set("Authorization", "Bearer "+sshPlain)
	sp, err := svc.Authenticate(ctx, sshReq)
	if err != nil {
		t.Fatalf("Authenticate(ssh): %v", err)
	}
	if sp.Method != auth.MethodSSHToken {
		t.Errorf("ssh method = %q, want %q", sp.Method, auth.MethodSSHToken)
	}

	*now = now.Add(auth.SSHTokenLife - time.Nanosecond)
	if _, err := svc.Authenticate(ctx, sshReq); err != nil {
		t.Errorf("ssh token at expiresAt-1ns failed: %v", err)
	}
	*now = now.Add(time.Nanosecond)
	if _, err := svc.Authenticate(ctx, sshReq); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Errorf("ssh token at exact expiresAt err = %v, want ErrUnauthenticated", err)
	}

	_ = st
}

func TestSecurityGuardrailsSetPasswordAuthHeadersTokenTTLAndPHCBounds(t *testing.T) {
	svc, st, _ := newTestAuth(t)
	ctx := t.Context()

	tok := svc.IssueLoginToken()
	sess1, err := svc.SetupPassword(ctx, tok, "initial-password-123")
	if err != nil {
		t.Fatalf("SetupPassword: %v", err)
	}

	if err := svc.SetPassword(ctx, "rotated-password-456"); err != nil {
		t.Fatalf("SetPassword: %v", err)
	}
	oldReq := httptest.NewRequest(http.MethodGet, "/console/", nil)
	oldReq.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sess1})
	if _, err := svc.Authenticate(ctx, oldReq); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Errorf("session survived SetPassword rotation: err=%v", err)
	}
	if _, err := svc.LoginWithPassword(ctx, "initial-password-123"); !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Errorf("old password worked after SetPassword: err=%v", err)
	}
	sess2, err := svc.LoginWithPassword(ctx, "rotated-password-456")
	if err != nil {
		t.Fatalf("new password login failed: %v", err)
	}

	if _, _, err := svc.CreateAPIToken(ctx, "bad-ttl", -time.Second); !errors.Is(err, auth.ErrInvalidTokenTTL) {
		t.Errorf("negative ttl err = %v, want ErrInvalidTokenTTL", err)
	}
	for _, badName := range []string{"", "   ", strings.Repeat("a", 129), "bad\nname", "bad\x00name"} {
		if _, _, err := svc.CreateAPIToken(ctx, badName, 0); !errors.Is(err, auth.ErrInvalidTokenName) {
			t.Errorf("CreateAPIToken(%q) err = %v, want ErrInvalidTokenName", badName, err)
		}
	}

	emptyAuthz := httptest.NewRequest(http.MethodGet, "/api/v1/cluster/status", nil)
	emptyAuthz.Header.Add("Authorization", "")
	emptyAuthz.Header.Add("Authorization", "Bearer mst_bogus")
	emptyAuthz.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sess2})
	if _, err := svc.Authenticate(ctx, emptyAuthz); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Errorf("empty+bad Authorization fell back to cookie: err=%v", err)
	}

	plain, _, err := svc.CreateAPIToken(ctx, "good", 0)
	if err != nil {
		t.Fatal(err)
	}
	multiAuthz := httptest.NewRequest(http.MethodGet, "/api/v1/cluster/status", nil)
	multiAuthz.Header.Add("Authorization", "Bearer "+plain)
	multiAuthz.Header.Add("Authorization", "Bearer mst_bogus")
	if _, err := svc.Authenticate(ctx, multiAuthz); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Errorf("multi Authorization accepted: err=%v", err)
	}

	raw := make([]byte, 32)
	unknownPlain := "mst_" + base64.RawURLEncoding.EncodeToString(raw)
	if err := st.CreateAPIToken(ctx, store.APIToken{
		ID:        "tok_unknown",
		Name:      "unknown-kind",
		TokenHash: sha256.Sum256([]byte(unknownPlain)),
		Subject:   "admin",
		Kind:      "restricted_future_kind",
		CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	unkReq := httptest.NewRequest(http.MethodGet, "/api/v1/cluster/status", nil)
	unkReq.Header.Set("Authorization", "Bearer "+unknownPlain)
	if _, err := svc.Authenticate(ctx, unkReq); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Errorf("unknown token kind succeeded: err=%v", err)
	}

	manyCookies := httptest.NewRequest(http.MethodGet, "/console/", nil)
	for range 12 {
		manyCookies.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: "short"})
	}
	manyCookies.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sess2})
	if _, err := svc.Authenticate(ctx, manyCookies); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Errorf("session past cookie cap accepted: err=%v", err)
	}

	rec := httptest.NewRecorder()
	auth.SetSessionCookie(rec, sess2, 3600)
	ck := rec.Result().Cookies()[0]
	if !ck.Secure || !ck.HttpOnly || ck.SameSite != http.SameSiteStrictMode || ck.Path != "/console" {
		t.Errorf("unexpected cookie attrs: %+v", ck)
	}

	for _, badHash := range []string{
		"$argon2id$v=19$m=16384,t=2,p=257$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
		"$argon2id$v=19$m=999999999,t=2,p=1$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
		"$argon2id$v=19$m=16384,m=1024,t=2,p=1$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
		"$argon2id$v=19$m=16384,t=2,p=1$AA$AA",
	} {
		if err := st.SetAdminCredential(ctx, store.Credential{
			ID:           "admin",
			Kind:         "admin_password",
			PasswordHash: badHash,
			CreatedAt:    time.Now().UTC(),
			UpdatedAt:    time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.LoginWithPassword(ctx, "rotated-password-456"); !errors.Is(err, auth.ErrInvalidCredentials) {
			t.Errorf("malformed PHC hash %q accepted: err=%v", badHash, err)
		}
	}
}

func TestConcurrentTokenRedemptionAndArgonCancellation(t *testing.T) {
	svc, _, _ := newTestAuth(t)
	ctx := t.Context()

	tok := svc.IssueLoginToken()
	var wins atomic.Int32
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if svc.RedeemLoginToken(tok) {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("concurrent RedeemLoginToken wins = %d, want 1", wins.Load())
	}

	boot := svc.IssueLoginToken()
	if _, err := svc.SetupPassword(ctx, boot, "concurrent-password-123"); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := svc.LoginWithPassword(canceled, "concurrent-password-123"); err == nil {
		t.Error("LoginWithPassword succeeded with canceled context")
	}
}

func FuzzIsLoginAndAPIToken(f *testing.F) {
	f.Add("")
	f.Add("mst_invalid")
	f.Add("AAAAAAAAAAAAAAAAAAAAAAAAAA")
	f.Fuzz(func(t *testing.T, raw string) {
		_ = auth.IsLoginToken(raw)
		_ = auth.IsAPIToken(raw)
		_ = auth.IsSessionID(raw)
		_, _ = auth.ValidateTokenName(raw)
	})
}
