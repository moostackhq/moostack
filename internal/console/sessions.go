package console

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"maps"
	"net/http"
	"sync"
	"time"

	"github.com/moostackhq/moostack/internal/auth"
)

const sessionLife = 12 * time.Hour

const sessionCookie = "__Secure-console"

type sessions struct {
	mu   sync.Mutex
	ends map[[sha256.Size]byte]time.Time
}

func newSessions() *sessions {
	return &sessions{ends: map[[sha256.Size]byte]time.Time{}}
}

func (s *sessions) start() string {
	var secret [32]byte
	rand.Read(secret[:])
	id := base64.RawURLEncoding.EncodeToString(secret[:])

	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	maps.DeleteFunc(s.ends, func(_ [sha256.Size]byte, end time.Time) bool { return !now.Before(end) })
	s.ends[sha256.Sum256([]byte(id))] = now.Add(sessionLife)
	return id
}

func (s *sessions) active(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	end, ok := s.ends[sha256.Sum256([]byte(id))]
	return ok && time.Now().Before(end)
}

func (s *sessions) end(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.ends, sha256.Sum256([]byte(id)))
}

func (c *Console) hasSession(r *http.Request) bool {
	if c.authenticator != nil {
		p, err := c.authenticator.Authenticate(r.Context(), r)
		return err == nil && p.Method == auth.MethodSession
	}
	for _, cookie := range r.CookiesNamed(sessionCookie) {
		if c.sessions.active(cookie.Value) {
			return true
		}
	}
	return false
}

func setSessionCookie(w http.ResponseWriter, id string, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookie,
		Value:    id,
		Path:     "/console",
		MaxAge:   maxAge,
		Secure:   true,
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
	})
}
