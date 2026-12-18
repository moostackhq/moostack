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
	"github.com/moostackhq/moostack/internal/orchestrator"
)

//go:generate npm ci
//go:generate npm run build
//go:embed templates static
var files embed.FS

var templates = template.Must(template.ParseFS(files, "templates/*.html"))

type Console struct {
	orchestrator  orchestrator.Reader
	auth          *auth.Service
	authenticator auth.Authenticator
	tokens        *tokens
	sessions      *sessions
	mux           *http.ServeMux
	sameOrigin    http.Handler
}

func New(o orchestrator.Reader) *Console {
	return newConsole(o, nil)
}

func NewWithAuth(o orchestrator.Reader, a *auth.Service) *Console {
	return newConsole(o, a)
}

func newConsole(o orchestrator.Reader, a *auth.Service) *Console {
	var authenticator auth.Authenticator
	if a != nil {
		authenticator = a
	}
	c := &Console{orchestrator: o, auth: a, authenticator: authenticator, tokens: newTokens(), sessions: newSessions(), mux: http.NewServeMux()}
	c.mux.Handle("GET /console", http.RedirectHandler("/console/", http.StatusPermanentRedirect))
	c.mux.HandleFunc("GET /console/{$}", c.handleProjects)
	c.mux.HandleFunc("GET /console/projects/{project}", c.handleProject)
	c.mux.HandleFunc("GET /console/projects/{project}/{environment}", c.handleEnvironment)
	c.mux.HandleFunc("GET /console/projects/{project}/{environment}/{app}", c.handleApp)
	c.mux.HandleFunc("GET /console/container", c.handleContainer)
	c.mux.HandleFunc("GET /console/nodes", c.handleNodes)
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
