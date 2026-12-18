package console_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/console"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func TestConsoleWithAuthSetupLoginLogoutAndStoreFailure(t *testing.T) {
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "console.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	authSvc := auth.New(st)
	c := console.NewWithAuth(&orchestratortest.Fake{}, authSvc)

	getSetup := httptest.NewRequest(http.MethodGet, "https://console.example.com/console/setup", nil)
	rec := httptest.NewRecorder()
	c.ServeHTTP(rec, getSetup)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "confirm") {
		t.Fatalf("GET /console/setup = %d", rec.Code)
	}

	boot := authSvc.IssueLoginToken()

	mismatchForm := url.Values{"token": {boot}, "password": {"correct-horse-battery"}, "confirm": {"different-password"}}
	mismatchReq := httptest.NewRequest(http.MethodPost, "https://console.example.com/console/setup", strings.NewReader(mismatchForm.Encode()))
	mismatchReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	mismatchRec := httptest.NewRecorder()
	c.ServeHTTP(mismatchRec, mismatchReq)
	if mismatchRec.Code != http.StatusBadRequest {
		t.Fatalf("mismatched setup = %d, want 400", mismatchRec.Code)
	}

	crossOrigin := httptest.NewRequest(http.MethodPost, "https://console.example.com/console/setup", strings.NewReader(mismatchForm.Encode()))
	crossOrigin.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	crossOrigin.Header.Set("Sec-Fetch-Site", "cross-site")
	crossRec := httptest.NewRecorder()
	c.ServeHTTP(crossRec, crossOrigin)
	if crossRec.Code != http.StatusForbidden {
		t.Fatalf("cross-site POST /console/setup = %d, want 403", crossRec.Code)
	}

	setupForm := url.Values{"token": {boot}, "password": {"correct-horse-battery"}, "confirm": {"correct-horse-battery"}}
	setupReq := httptest.NewRequest(http.MethodPost, "https://console.example.com/console/setup", strings.NewReader(setupForm.Encode()))
	setupReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	setupRec := httptest.NewRecorder()
	c.ServeHTTP(setupRec, setupReq)
	if setupRec.Code != http.StatusSeeOther || setupRec.Header().Get("Location") != "/console/" {
		t.Fatalf("POST /console/setup = %d loc=%q", setupRec.Code, setupRec.Header().Get("Location"))
	}
	cookies := setupRec.Result().Cookies()
	if len(cookies) == 0 || cookies[0].Name != auth.SessionCookieName {
		t.Fatalf("missing session cookie: %+v", cookies)
	}

	afterSetup := httptest.NewRequest(http.MethodGet, "https://console.example.com/console/setup", nil)
	afterRec := httptest.NewRecorder()
	c.ServeHTTP(afterRec, afterSetup)
	if afterRec.Code != http.StatusSeeOther || afterRec.Header().Get("Location") != "/console/login" {
		t.Fatalf("GET /console/setup after setup = %d loc=%q", afterRec.Code, afterRec.Header().Get("Location"))
	}

	badPwd := httptest.NewRequest(http.MethodPost, "https://console.example.com/console/login", strings.NewReader("password=wrong-password-attempt"))
	badPwd.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	badPwdRec := httptest.NewRecorder()
	c.ServeHTTP(badPwdRec, badPwd)
	if badPwdRec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong password = %d, want 401", badPwdRec.Code)
	}

	logoutReq := httptest.NewRequest(http.MethodPost, "https://console.example.com/console/logout", nil)
	logoutReq.AddCookie(cookies[0])
	logoutRec := httptest.NewRecorder()
	c.ServeHTTP(logoutRec, logoutReq)
	if logoutRec.Code != http.StatusSeeOther {
		t.Fatalf("logout = %d, want 303", logoutRec.Code)
	}
	homeAfterLogout := httptest.NewRequest(http.MethodGet, "https://console.example.com/console/", nil)
	homeAfterLogout.AddCookie(cookies[0])
	homeRec := httptest.NewRecorder()
	c.ServeHTTP(homeRec, homeAfterLogout)
	if homeRec.Code != http.StatusSeeOther || homeRec.Header().Get("Location") != "/console/login" {
		t.Fatalf("home after logout = %d loc=%q", homeRec.Code, homeRec.Header().Get("Location"))
	}

	_ = st.Close()
	brokenReq := httptest.NewRequest(http.MethodPost, "https://console.example.com/console/login", strings.NewReader("password=correct-horse-battery"))
	brokenReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	brokenRec := httptest.NewRecorder()
	c.ServeHTTP(brokenRec, brokenReq)
	if brokenRec.Code != http.StatusInternalServerError {
		t.Fatalf("password login on closed store = %d, want 500", brokenRec.Code)
	}
}
