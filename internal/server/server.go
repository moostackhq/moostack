package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/console"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/store"
)

const (
	apiReadTimeout     = 30 * time.Second
	maxAPIRequestLen   = 64 << 10
	maxAppRequestLen   = 1 << 20
	maxTokenTTLSeconds = 10 * 365 * 24 * 3600
	maxSSELineBytes    = 64 << 10
)

type Server struct {
	service     *Service
	auth        *auth.Service
	authn       auth.Authenticator
	console     *console.Console
	mux         *http.ServeMux
	activeExec  sync.WaitGroup
	tokenServer sync.WaitGroup
}

func (s *Server) Wait() {
	s.activeExec.Wait()
}

type APIError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type LoginRequest struct {
	BootstrapToken string `json:"bootstrap_token,omitempty"`
	Token          string `json:"token,omitempty"`
	Password       string `json:"password,omitempty"`
	TokenName      string `json:"token_name,omitempty"`
}

type LoginResponse struct {
	Token   string `json:"token"`
	TokenID string `json:"token_id"`
	Name    string `json:"name"`
}

type CreateTokenRequest struct {
	Name       string `json:"name"`
	TTLSeconds int64  `json:"ttl_seconds,omitempty"`
}

type TokenInfo struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	CreatedAt  time.Time  `json:"created_at"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
	RevokedAt  *time.Time `json:"revoked_at,omitempty"`
}

func New(svc *Service, authSvc *auth.Service) *Server {
	return NewWithAuthenticator(svc, authSvc, authSvc)
}

func NewWithAuthenticator(svc *Service, authSvc *auth.Service, authn auth.Authenticator) *Server {
	var appMgr console.AppManager
	if svc != nil && svc.store != nil {
		appMgr = &consoleAppManager{svc: svc}
	}
	s := &Server{
		service: svc,
		auth:    authSvc,
		authn:   authn,
		console: console.NewWithAppManager(svc, authSvc, appMgr),
		mux:     http.NewServeMux(),
	}

	s.mux.Handle("/console", s.console)
	s.mux.Handle("/console/", s.console)

	apiMux := http.NewServeMux()
	apiMux.HandleFunc("GET /api/v1/healthz", s.handleHealthz)
	apiMux.HandleFunc("POST /api/v1/auth/login", s.handleAuthLogin)
	apiMux.HandleFunc("GET /api/v1/auth/tokens", s.requireAuth(s.handleListTokens))
	apiMux.HandleFunc("POST /api/v1/auth/tokens", s.requireAuth(s.handleCreateToken))
	apiMux.HandleFunc("DELETE /api/v1/auth/tokens/{id}", s.requireAuth(s.handleRevokeToken))

	apiMux.HandleFunc("GET /api/v1/cluster/status", s.requireAuth(s.handleClusterStatus))
	apiMux.HandleFunc("GET /api/v1/cluster/state", s.requireAuth(s.handleClusterStateSnapshot))
	apiMux.HandleFunc("GET /api/v1/cluster/nodes", s.requireAuth(s.handleClusterNodes))
	apiMux.HandleFunc("POST /api/v1/cluster/bootstrap", s.requireAuth(s.handleClusterBootstrap))
	apiMux.HandleFunc("POST /api/v1/cluster/lock", s.requireAuth(s.handleClusterLock))
	apiMux.HandleFunc("POST /api/v1/cluster/lock/{id}/confirm", s.requireAuth(s.handleConfirmClusterLock))
	apiMux.HandleFunc("DELETE /api/v1/cluster/lock/{id}", s.requireAuth(s.handleReleaseClusterLock))
	apiMux.HandleFunc("POST /api/v1/cluster/upgrade-lock", s.requireAuth(s.handleAcquireUpgradeLock))
	apiMux.HandleFunc("POST /api/v1/cluster/upgrade-lock/{id}/renew", s.requireAuth(s.handleRenewUpgradeLock))
	apiMux.HandleFunc("DELETE /api/v1/cluster/upgrade-lock/{id}", s.requireAuth(s.handleReleaseUpgradeLock))
	apiMux.HandleFunc("POST /api/v1/cluster/plan", s.requireAuth(s.handleClusterPlan))
	apiMux.HandleFunc("POST /api/v1/cluster/apply", s.requireAuth(s.handleClusterApply))
	apiMux.HandleFunc("GET /api/v1/cluster/export", s.requireAuth(s.handleClusterExport))

	apiMux.HandleFunc("GET /api/v1/nodes", s.requireAuth(s.handleNodesOverview))
	apiMux.HandleFunc("POST /api/v1/nodes/join-tokens", s.requireAuth(s.handleCreateJoinToken))
	apiMux.HandleFunc("GET /api/v1/nodes/join-tokens", s.requireAuth(s.handleListJoinTokens))
	apiMux.HandleFunc("DELETE /api/v1/nodes/join-tokens/{id}", s.requireAuth(s.handleRevokeJoinToken))
	apiMux.HandleFunc("GET /api/v1/nodes/join/{id}/script", s.handleJoinScript)
	apiMux.HandleFunc("POST /api/v1/nodes/join/{id}/prepare", s.handlePrepareNodeJoin)
	apiMux.HandleFunc("POST /api/v1/nodes/join/{id}/complete", s.handleCompleteNodeJoin)
	apiMux.HandleFunc("POST /api/v1/nodes/join/{id}/fail", s.handleFailNodeJoin)
	apiMux.HandleFunc("PUT /api/v1/nodes/{name}/ssh", s.requireAuth(s.handleSyncNodeSSH))
	apiMux.HandleFunc("POST /api/v1/nodes/{name}/drain", s.requireAuth(s.handleDrainNode))
	apiMux.HandleFunc("POST /api/v1/nodes/{name}/begin-uninstall", s.requireAuth(s.handleBeginNodeUninstall))
	apiMux.HandleFunc("POST /api/v1/nodes/{name}/cancel-remove", s.requireAuth(s.handleCancelNodeRemove))
	apiMux.HandleFunc("DELETE /api/v1/nodes/{name}", s.requireAuth(s.handleRemoveNode))
	apiMux.HandleFunc("GET /api/v1/apps", s.requireAuth(s.handleApps))
	apiMux.HandleFunc("POST /api/v1/apps/plan", s.requireAuth(s.handleAppPlan))
	apiMux.HandleFunc("POST /api/v1/apps/apply", s.requireAuth(s.handleAppApply))
	apiMux.HandleFunc("POST /api/v1/apps/git/plan", s.requireAuth(s.handleAppGitPlan))
	apiMux.HandleFunc("POST /api/v1/apps/git/deploy", s.requireAuth(s.handleAppGitDeploy))
	apiMux.HandleFunc("GET /api/v1/apps/{project}/{env}/{app}", s.requireAuth(s.handleAppDetail))
	apiMux.HandleFunc("GET /api/v1/apps/{project}/{env}/{app}/export", s.requireAuth(s.handleAppExport))
	apiMux.HandleFunc("POST /api/v1/apps/{project}/{env}/{app}/rebuild", s.requireAuth(s.handleAppRebuild))
	apiMux.HandleFunc("POST /api/v1/apps/{project}/{env}/{app}/remove/plan", s.requireAuth(s.handleAppRemovePlan))
	apiMux.HandleFunc("DELETE /api/v1/apps/{project}/{env}/{app}", s.requireAuth(s.handleAppRemove))
	apiMux.HandleFunc("GET /api/v1/apps/{project}/{env}/{app}/logs", s.requireAuth(s.handleAppLogs))
	apiMux.HandleFunc("GET /api/v1/apps/{project}/{env}/{app}/exec", s.requireAuth(s.handleAppExec))

	apiMux.HandleFunc("/api/v1/registry/v2/", s.requireAuth(s.handleRegistryProxy))
	apiMux.HandleFunc("/api/v1/registry/v2", s.requireAuth(s.handleRegistryProxy))

	apiMux.HandleFunc("GET /api/v1/operations", s.requireAuth(s.handleListOperations))
	apiMux.HandleFunc("GET /api/v1/operations/{id}", s.requireAuth(s.handleGetOperation))
	apiMux.HandleFunc("GET /api/v1/operations/{id}/events", s.requireAuth(s.handleOperationEvents))
	apiMux.HandleFunc("POST /api/v1/operations/{id}/domain-ready", s.requireAuth(s.handleOperationDomainReady))

	s.mux.Handle("/api/", http.NewCrossOriginProtection().Handler(apiMux))

	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/") {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
	}
	s.mux.ServeHTTP(w, r)
}

func (s *Server) Serve(ctx context.Context, web, tokenSocket net.Listener) error {
	return s.ServeWithBuilder(ctx, web, nil, tokenSocket)
}

func (s *Server) ServeWithBuilder(ctx context.Context, web, builderListener, tokenSocket net.Listener) error {
	srvCtx, cancelSrv := context.WithCancel(ctx)
	defer cancelSrv()

	httpSrv := &http.Server{
		Handler:           s,
		BaseContext:       func(net.Listener) context.Context { return srvCtx },
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	var builderSrv *http.Server
	if builderListener != nil {
		builderSrv = &http.Server{
			Handler:           s.BuilderHandler(),
			BaseContext:       func(net.Listener) context.Context { return srvCtx },
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       registryProxyDeadline,
			WriteTimeout:      registryProxyDeadline,
			IdleTimeout:       2 * time.Minute,
		}
		s.tokenServer.Add(1)
		go func() {
			defer s.tokenServer.Done()
			if err := builderSrv.Serve(builderListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.WarnContext(srvCtx, "builder proxy server stopped", "err", err)
			}
		}()
	}
	if tokenSocket != nil {
		s.tokenServer.Add(1)
		go func() {
			defer s.tokenServer.Done()
			s.ServeTokens(srvCtx, tokenSocket)
		}()
	}
	if s.service != nil && s.service.store != nil {
		s.tokenServer.Add(1)
		go func() {
			defer s.tokenServer.Done()
			initCtx, cancelInit := context.WithTimeout(srvCtx, apiReadTimeout)
			if err := s.service.ReconcilePendingAppIntents(initCtx); err != nil && initCtx.Err() == nil {
				slog.WarnContext(initCtx, "reconciling pending app intents on startup", "err", err)
			}
			cancelInit()
			ticker := time.NewTicker(joinReconcilePeriod)
			defer ticker.Stop()
			for {
				select {
				case <-srvCtx.Done():
					return
				case <-ticker.C:
					rctx, cancel := context.WithTimeout(srvCtx, apiReadTimeout)
					if err := s.service.ReconcileJoinTokens(rctx); err != nil && rctx.Err() == nil {
						slog.WarnContext(rctx, "reconciling join tokens", "err", err)
					}
					if err := s.service.ReconcilePendingAppIntents(rctx); err != nil && rctx.Err() == nil {
						slog.WarnContext(rctx, "reconciling pending app intents", "err", err)
					}
					cancel()
				}
			}
		}()
	}
	ended := make(chan error, 1)
	go func() { ended <- httpSrv.Serve(web) }()
	var err error
	select {
	case err = <-ended:
	case <-ctx.Done():
	}

	cancelSrv()
	if tokenSocket != nil {
		_ = tokenSocket.Close()
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	opsDone := make(chan struct{})
	go func() {
		defer close(opsDone)
		s.service.Shutdown(shutdown)
	}()
	if httpSrv.Shutdown(shutdown) != nil {
		_ = httpSrv.Close()
	}
	if builderSrv != nil {
		if builderSrv.Shutdown(shutdown) != nil {
			_ = builderSrv.Close()
		}
	}

	drained := make(chan struct{})
	go func() {
		s.activeExec.Wait()
		s.tokenServer.Wait()
		<-opsDone
		close(drained)
	}()
	select {
	case <-drained:
	case <-shutdown.Done():
	}
	return err
}

func (s *Server) requireAuth(next func(http.ResponseWriter, *http.Request, auth.Principal)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p, err := s.authn.Authenticate(r.Context(), r)
		if err != nil {
			writeAPIError(w, http.StatusUnauthorized, "unauthenticated", "authentication required")
			return
		}
		next(w, r, p)
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := s.service.PingStore(ctx); err != nil {
		writeAPIError(w, http.StatusServiceUnavailable, "store_unavailable", "state store unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	return decodeJSONBodyLimit(w, r, dst, maxAPIRequestLen)
}

func decodeJSONBodyLimit(w http.ResponseWriter, r *http.Request, dst any, limit int64) bool {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		if _, tooLong := errors.AsType[*http.MaxBytesError](err); tooLong {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "too_large", "request body too large")
			return false
		}
		writeAPIError(w, http.StatusBadRequest, "bad_request", "invalid JSON request body")
		return false
	}
	var extra struct{}
	if err := dec.Decode(&extra); err != io.EOF {
		if _, tooLong := errors.AsType[*http.MaxBytesError](err); tooLong {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "too_large", "request body too large")
			return false
		}
		writeAPIError(w, http.StatusBadRequest, "bad_request", "invalid JSON request body")
		return false
	}
	return true
}

func (s *Server) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	var req LoginRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}

	name := strings.TrimSpace(req.TokenName)
	if name == "" {
		name = "mooctl"
	}
	cleanName, err := auth.ValidateTokenName(name)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_token_request", err.Error())
		return
	}

	if req.Token != "" && (req.BootstrapToken != "" || req.Password != "") {
		writeAPIError(w, http.StatusBadRequest, "conflicting_credentials", "provide only one of token, password, or bootstrap_token with password")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()

	switch {
	case req.BootstrapToken != "":
		if req.Password == "" {
			writeAPIError(w, http.StatusBadRequest, "password_required", "password is required with bootstrap_token")
			return
		}
		sessID, err := s.auth.SetupPassword(ctx, req.BootstrapToken, req.Password)
		if err != nil {
			switch {
			case errors.Is(err, auth.ErrPasswordAlreadySet):
				writeAPIError(w, http.StatusConflict, "password_already_set", err.Error())
			case errors.Is(err, auth.ErrPasswordTooShort), errors.Is(err, auth.ErrPasswordTooLong):
				writeAPIError(w, http.StatusBadRequest, "invalid_password", err.Error())
			case errors.Is(err, auth.ErrInvalidToken):
				writeAPIError(w, http.StatusUnauthorized, "invalid_token", "invalid or expired bootstrap token")
			default:
				if r.Context().Err() == nil {
					slog.ErrorContext(ctx, "setting up admin password", "err", err)
				}
				writeAPIError(w, http.StatusInternalServerError, "internal_error", "authentication failed")
			}
			return
		}
		_ = s.auth.LogoutSession(ctx, sessID)
	case req.Token != "":
		if !s.auth.RedeemLoginToken(req.Token) {
			writeAPIError(w, http.StatusUnauthorized, "invalid_token", "invalid or expired login token")
			return
		}
	case req.Password != "":
		sessID, err := s.auth.LoginWithPassword(ctx, req.Password)
		if err != nil {
			switch {
			case errors.Is(err, auth.ErrPasswordNotSet):
				writeAPIError(w, http.StatusPreconditionRequired, "password_not_set", "admin password is not set; log in with a one-time token or complete setup")
			case errors.Is(err, auth.ErrInvalidCredentials):
				writeAPIError(w, http.StatusUnauthorized, "invalid_credentials", "invalid password")
			default:
				if r.Context().Err() == nil {
					slog.ErrorContext(ctx, "verifying admin password", "err", err)
				}
				writeAPIError(w, http.StatusInternalServerError, "internal_error", "authentication failed")
			}
			return
		}
		_ = s.auth.LogoutSession(ctx, sessID)
	default:
		writeAPIError(w, http.StatusBadRequest, "credentials_required", "provide password, token, or bootstrap_token with password")
		return
	}

	plain, meta, err := s.auth.CreateAPIToken(ctx, cleanName, 0)
	if err != nil {
		if errors.Is(err, auth.ErrInvalidTokenName) || errors.Is(err, auth.ErrInvalidTokenTTL) {
			writeAPIError(w, http.StatusBadRequest, "invalid_token_request", err.Error())
			return
		}
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "creating API token on login", "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "could not create API token")
		return
	}
	writeJSON(w, http.StatusOK, LoginResponse{
		Token:   plain,
		TokenID: meta.ID,
		Name:    meta.Name,
	})
}

func (s *Server) handleListTokens(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	tokens, err := s.auth.ListAPITokens(ctx)
	if err != nil {
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "listing API tokens", "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "could not list API tokens")
		return
	}
	out := make([]TokenInfo, len(tokens))
	for i, t := range tokens {
		out[i] = TokenInfo{
			ID:         t.ID,
			Name:       t.Name,
			CreatedAt:  t.CreatedAt,
			ExpiresAt:  t.ExpiresAt,
			LastUsedAt: t.LastUsedAt,
			RevokedAt:  t.RevokedAt,
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleCreateToken(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	var req CreateTokenRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	cleanName, err := auth.ValidateTokenName(req.Name)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_token_request", err.Error())
		return
	}
	if req.TTLSeconds < 0 || req.TTLSeconds > maxTokenTTLSeconds {
		writeAPIError(w, http.StatusBadRequest, "bad_request", fmt.Sprintf("ttl_seconds must be between 0 and %d", maxTokenTTLSeconds))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	plain, meta, err := s.auth.CreateAPIToken(ctx, cleanName, time.Duration(req.TTLSeconds)*time.Second)
	if err != nil {
		if errors.Is(err, auth.ErrInvalidTokenName) || errors.Is(err, auth.ErrInvalidTokenTTL) {
			writeAPIError(w, http.StatusBadRequest, "invalid_token_request", err.Error())
			return
		}
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "creating API token", "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "could not create API token")
		return
	}
	writeJSON(w, http.StatusCreated, LoginResponse{
		Token:   plain,
		TokenID: meta.ID,
		Name:    meta.Name,
	})
}

func (s *Server) handleRevokeToken(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	id := r.PathValue("id")
	if id == "" {
		writeAPIError(w, http.StatusBadRequest, "bad_request", "token id is required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	if err := s.auth.RevokeAPIToken(ctx, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "API token not found")
			return
		}
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "revoking API token", "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "could not revoke API token")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleClusterStatus(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	status, err := s.service.ClusterStatus(ctx)
	if err != nil {
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "reading cluster status", "err", err)
		}
		code := "cluster_read_failed"
		if errors.Is(err, ErrNodesRead) {
			code = "nodes_read_failed"
		}
		writeAPIError(w, http.StatusBadGateway, code, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (s *Server) handleClusterStateSnapshot(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	snap, err := s.service.ClusterStateSnapshot(ctx)
	if err != nil {
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "reading cluster state snapshot", "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "state_read_failed", "could not read cluster state")
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleClusterNodes(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	nodes, err := s.service.Nodes(ctx)
	if err != nil {
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "reading cluster nodes", "err", err)
		}
		writeAPIError(w, http.StatusBadGateway, "cluster_read_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, nodes)
}

func (s *Server) handleClusterPlan(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	var req ClusterPlanRequest
	if !decodeJSONBodyLimit(w, r, &req, maxAppRequestLen) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	plan, err := s.service.PlanCluster(ctx, req)
	if err != nil {
		if errors.Is(err, ErrInvalidClusterRequest) {
			writeAPIError(w, http.StatusBadRequest, "invalid_cluster", err.Error())
			return
		}
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "planning cluster apply", "err", err)
		}
		writeAPIError(w, http.StatusBadGateway, "cluster_plan_failed", "could not plan cluster changes")
		return
	}
	writeJSON(w, http.StatusOK, plan)
}

func (s *Server) handleClusterApply(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	var req ClusterApplyRequest
	if !decodeJSONBodyLimit(w, r, &req, maxAppRequestLen) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	op, dedup, err := s.service.ApplyCluster(ctx, req)
	if err != nil {
		s.writeClusterMutationError(w, r, "applying cluster configuration", err)
		return
	}
	code := http.StatusAccepted
	if dedup {
		code = http.StatusOK
	}
	writeJSON(w, code, op)
}

func (s *Server) handleClusterBootstrap(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	var req BootstrapClusterRequest
	if !decodeJSONBodyLimit(w, r, &req, maxAPIRequestLen) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	if err := s.service.BootstrapCluster(ctx, req); err != nil {
		s.writeClusterMutationError(w, r, "seeding bootstrap cluster state", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleClusterLock(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	var req ClusterLockRequest
	r.Body = http.MaxBytesReader(w, r.Body, maxAPIRequestLen)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		if _, tooLong := errors.AsType[*http.MaxBytesError](err); tooLong {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "too_large", "request body too large")
			return
		}
		writeAPIError(w, http.StatusBadRequest, "bad_request", "invalid JSON request body")
		return
	} else if err == nil {
		var extra struct{}
		if err := dec.Decode(&extra); err != io.EOF {
			if _, tooLong := errors.AsType[*http.MaxBytesError](err); tooLong {
				writeAPIError(w, http.StatusRequestEntityTooLarge, "too_large", "request body too large")
				return
			}
			writeAPIError(w, http.StatusBadRequest, "bad_request", "invalid JSON request body")
			return
		}
	}

	const lockWriteTimeout = 10 * time.Second
	acquired := false
	err := s.service.HoldClusterLock(r.Context(), req.Kind, func(holdCtx context.Context, holdID string) error {
		acquired = true
		rc := http.NewResponseController(w)
		_ = rc.SetReadDeadline(time.Time{})

		writeBounded := func(msg string) error {
			_ = rc.SetWriteDeadline(time.Now().Add(lockWriteTimeout))
			if _, werr := io.WriteString(w, msg); werr != nil {
				return werr
			}
			if ferr := rc.Flush(); ferr != nil {
				return ferr
			}
			_ = rc.SetWriteDeadline(time.Time{})
			return nil
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		payload, _ := json.Marshal(map[string]any{"id": holdID, "confirm": true})
		if err := writeBounded(fmt.Sprintf("event: acquired\ndata: %s\n\n", payload)); err != nil {
			return nil
		}

		keepalive := time.NewTicker(10 * time.Second)
		defer keepalive.Stop()
		for {
			select {
			case <-holdCtx.Done():
				if orchestrator.IsLockLost(holdCtx, nil) {
					return orchestrator.ErrLockLost
				}
				if errors.Is(context.Cause(holdCtx), operations.ErrManagerClosed) {
					return operations.ErrManagerClosed
				}
				return nil
			case <-keepalive.C:
				if err := writeBounded(": keepalive\n\n"); err != nil {
					return nil
				}
			}
		}
	})
	if !acquired && err != nil {
		s.writeClusterMutationError(w, r, "acquiring cluster lock", err)
	}
}

func (s *Server) handleConfirmClusterLock(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	id := r.PathValue("id")
	if strings.TrimSpace(id) == "" {
		writeAPIError(w, http.StatusBadRequest, "bad_request", "lock id is required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	if err := s.service.ConfirmClusterLock(ctx, id); err != nil {
		if orchestrator.IsLockLost(ctx, err) || errors.Is(err, store.ErrLockNotOwned) {
			writeAPIError(w, http.StatusConflict, "lock_lost", "cluster lock is no longer held")
			return
		}
		s.writeClusterMutationError(w, r, "confirming cluster lock", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleReleaseClusterLock(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	id := r.PathValue("id")
	if strings.TrimSpace(id) == "" {
		writeAPIError(w, http.StatusBadRequest, "bad_request", "lock id is required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	if err := s.service.ReleaseClusterLock(ctx, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "cluster lock not found")
			return
		}
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "releasing cluster lock", "id", id, "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "could not release cluster lock")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleAcquireUpgradeLock(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	var req UpgradeLockRequest
	if r.ContentLength != 0 {
		if !decodeJSONBody(w, r, &req) {
			return
		}
	}
	if req.TTLSeconds < 0 {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "ttl_seconds must be non-negative")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	resp, err := s.service.AcquireUpgradeLock(ctx, req.Kind, time.Duration(req.TTLSeconds)*time.Second)
	if err != nil {
		s.writeClusterMutationError(w, r, "acquiring upgrade lock", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleRenewUpgradeLock(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	id := r.PathValue("id")
	if strings.TrimSpace(id) == "" {
		writeAPIError(w, http.StatusBadRequest, "bad_request", "lock id is required")
		return
	}
	var req UpgradeLockTokenRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	if req.TTLSeconds < 0 {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "ttl_seconds must be non-negative")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	resp, err := s.service.RenewUpgradeLock(ctx, id, req.Token, time.Duration(req.TTLSeconds)*time.Second)
	if err != nil {
		if errors.Is(err, store.ErrLockNotOwned) {
			writeAPIError(w, http.StatusConflict, "lock_lost", "upgrade lock is no longer held")
			return
		}
		s.writeClusterMutationError(w, r, "renewing upgrade lock", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleReleaseUpgradeLock(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	id := r.PathValue("id")
	if strings.TrimSpace(id) == "" {
		writeAPIError(w, http.StatusBadRequest, "bad_request", "lock id is required")
		return
	}
	var req UpgradeLockReleaseRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	if err := s.service.ReleaseUpgradeLock(ctx, id, req.Token, req.Status, req.Error); err != nil {
		if errors.Is(err, store.ErrLockNotOwned) {
			writeAPIError(w, http.StatusConflict, "lock_lost", "upgrade lock is no longer held")
			return
		}
		s.writeClusterMutationError(w, r, "releasing upgrade lock", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleClusterExport(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	data, err := s.service.ExportCluster(ctx)
	if err != nil {
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "exporting cluster", "err", err)
		}
		writeAPIError(w, http.StatusBadGateway, "export_failed", "could not export cluster")
		return
	}
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) writeClusterMutationError(w http.ResponseWriter, r *http.Request, what string, err error) {
	switch {
	case errors.Is(err, ErrInvalidClusterRequest):
		writeAPIError(w, http.StatusBadRequest, "invalid_cluster", err.Error())
	case errors.Is(err, store.ErrRevisionMismatch):
		writeAPIError(w, http.StatusConflict, "cluster_revision_mismatch", err.Error())
	case errors.Is(err, store.ErrLockHeld):
		writeAPIError(w, http.StatusConflict, "lock_held", err.Error())
	case errors.Is(err, store.ErrLockNotOwned):
		writeAPIError(w, http.StatusConflict, "lock_not_owned", err.Error())
	case errors.Is(err, store.ErrIdempotencyConflict):
		writeAPIError(w, http.StatusConflict, "idempotency_conflict", err.Error())
	case errors.Is(err, ErrStoreUnavailable), errors.Is(err, operations.ErrManagerClosed):
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "server is shutting down or store unavailable")
	default:
		if r.Context().Err() == nil {
			slog.ErrorContext(r.Context(), what, "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

func (s *Server) handleApps(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	apps, err := s.service.Apps(ctx)
	if err != nil {
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "reading apps", "err", err)
		}
		writeAPIError(w, http.StatusBadGateway, "cluster_read_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, apps)
}

func (s *Server) handleAppDetail(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ref, ok := parseAppRef(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	detail, err := s.service.App(ctx, ref)
	if err != nil {
		if errors.Is(err, orchestrator.ErrNoApp) {
			writeAPIError(w, http.StatusNotFound, "no_app", err.Error())
			return
		}
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "reading app detail", "app", ref.String(), "err", err)
		}
		writeAPIError(w, http.StatusBadGateway, "cluster_read_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleAppPlan(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	var req AppPlanRequest
	if !decodeJSONBodyLimit(w, r, &req, maxAppRequestLen) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	plan, err := s.service.PlanApp(ctx, req)
	if err != nil {
		if errors.Is(err, ErrInvalidAppRequest) {
			writeAPIError(w, http.StatusBadRequest, "invalid_app", err.Error())
			return
		}
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "planning app deploy", "app", req.Spec.Ref().String(), "err", err)
		}
		writeAPIError(w, http.StatusBadGateway, "app_plan_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, plan)
}

func (s *Server) handleAppApply(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	var req AppApplyRequest
	if !decodeJSONBodyLimit(w, r, &req, maxAppRequestLen) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	op, dedup, err := s.service.ApplyApp(ctx, req)
	if err != nil {
		s.writeAppMutationError(w, r, "applying app", err)
		return
	}
	code := http.StatusAccepted
	if dedup {
		code = http.StatusOK
	}
	writeJSON(w, code, op)
}

func (s *Server) handleAppRemovePlan(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ref, ok := parseAppRef(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	plan, err := s.service.PlanRemoveApp(ctx, ref)
	if err != nil {
		if errors.Is(err, orchestrator.ErrNoApp) {
			writeAPIError(w, http.StatusNotFound, "no_app", err.Error())
			return
		}
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "planning app removal", "app", ref.String(), "err", err)
		}
		writeAPIError(w, http.StatusBadGateway, "app_remove_plan_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, plan)
}

func (s *Server) handleAppRemove(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ref, ok := parseAppRef(w, r)
	if !ok {
		return
	}
	var req AppRemoveRequest
	if !decodeJSONBody(w, r, &req) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	op, dedup, err := s.service.RemoveApp(ctx, ref, req)
	if err != nil {
		s.writeAppMutationError(w, r, "removing app", err)
		return
	}
	code := http.StatusAccepted
	if dedup {
		code = http.StatusOK
	}
	writeJSON(w, code, op)
}

func (s *Server) handleAppExport(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ref, ok := parseAppRef(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	data, err := s.service.ExportApp(ctx, ref)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "no_app", "no persisted app specification found")
			return
		}
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "exporting app", "app", ref.String(), "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "export_failed", "could not export app")
		return
	}
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) writeAppMutationError(w http.ResponseWriter, r *http.Request, what string, err error) {
	switch {
	case errors.Is(err, ErrInvalidAppRequest):
		writeAPIError(w, http.StatusBadRequest, "invalid_app", err.Error())
	case errors.Is(err, store.ErrRevisionMismatch):
		writeAPIError(w, http.StatusConflict, "cluster_revision_mismatch", err.Error())
	case errors.Is(err, store.ErrAppRevisionMismatch):
		writeAPIError(w, http.StatusConflict, "app_revision_mismatch", err.Error())
	case errors.Is(err, store.ErrLockHeld):
		writeAPIError(w, http.StatusConflict, "lock_held", err.Error())
	case errors.Is(err, store.ErrLockNotOwned):
		writeAPIError(w, http.StatusConflict, "lock_not_owned", err.Error())
	case errors.Is(err, store.ErrIdempotencyConflict):
		writeAPIError(w, http.StatusConflict, "idempotency_conflict", err.Error())
	case errors.Is(err, ErrStoreUnavailable), errors.Is(err, operations.ErrManagerClosed):
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "server is shutting down or store unavailable")
	default:
		if r.Context().Err() == nil {
			slog.ErrorContext(r.Context(), what, "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

func (s *Server) handleListOperations(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > 200 {
			writeAPIError(w, http.StatusBadRequest, "invalid_limit", "limit must be an integer between 1 and 200")
			return
		}
		limit = v
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	ops, err := s.service.ListOperations(ctx, limit)
	if err != nil {
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "listing operations", "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "could not list operations")
		return
	}
	if ops == nil {
		ops = []store.Operation{}
	}
	writeJSON(w, http.StatusOK, ops)
}

func (s *Server) handleGetOperation(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	id := r.PathValue("id")
	if id == "" {
		writeAPIError(w, http.StatusBadRequest, "bad_request", "operation id is required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	op, err := s.service.GetOperation(ctx, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "operation not found")
			return
		}
		if r.Context().Err() == nil {
			slog.ErrorContext(ctx, "reading operation", "id", id, "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "could not read operation")
		return
	}
	writeJSON(w, http.StatusOK, op)
}

func (s *Server) handleOperationDomainReady(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	id := r.PathValue("id")
	if strings.TrimSpace(id) == "" {
		writeAPIError(w, http.StatusBadRequest, "bad_request", "operation id is required")
		return
	}
	var req struct {
		Ready *bool  `json:"ready"`
		Error string `json:"error,omitempty"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}
	if req.Ready == nil {
		writeAPIError(w, http.StatusBadRequest, "bad_request", "ready field is required")
		return
	}
	if err := s.service.DomainProbeReady(r.Context(), id, *req.Ready, req.Error); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "operation is not waiting for a domain probe")
			return
		}
		writeAPIError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleOperationEvents(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	id := r.PathValue("id")
	if id == "" {
		writeAPIError(w, http.StatusBadRequest, "bad_request", "operation id is required")
		return
	}
	var afterSeq int64
	rawAfter := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if rawAfter == "" {
		rawAfter = strings.TrimSpace(r.URL.Query().Get("after"))
	}
	if rawAfter != "" {
		v, err := strconv.ParseInt(rawAfter, 10, 64)
		if err != nil || v < 0 {
			writeAPIError(w, http.StatusBadRequest, "invalid_after", "Last-Event-ID / after must be a non-negative integer")
			return
		}
		afterSeq = v
	}

	events, unsub, err := s.service.SubscribeOperation(r.Context(), id, afterSeq)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "operation not found")
			return
		}
		if errors.Is(err, operations.ErrTooManySubscribers) {
			writeAPIError(w, http.StatusTooManyRequests, "too_many_requests", "too many concurrent event subscribers")
			return
		}
		if r.Context().Err() == nil {
			slog.ErrorContext(r.Context(), "subscribing to operation events", "id", id, "err", err)
		}
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "could not stream operation events")
		return
	}
	defer unsub()

	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Time{})
	_ = rc.SetWriteDeadline(time.Time{})

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	_ = rc.Flush()

	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				return
			}
			if _, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.Seq, sanitizeSSE(ev.Type), sanitizeSSE(ev.PayloadJSON)); err != nil {
				return
			}
			_ = rc.Flush()
		case <-keepalive.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			_ = rc.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

func (s *Server) handleAppLogs(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ref, ok := parseAppRef(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	tail := 100
	if rawTail := q.Get("tail"); rawTail != "" {
		v, err := strconv.Atoi(rawTail)
		if err != nil || v < -1 {
			writeAPIError(w, http.StatusBadRequest, "invalid_tail", "tail must be an integer >= -1")
			return
		}
		tail = v
	}
	follow := false
	if rawFollow := q.Get("follow"); rawFollow != "" {
		v, err := strconv.ParseBool(rawFollow)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_follow", "follow must be true or false")
			return
		}
		follow = v
	}
	sse := strings.Contains(r.Header.Get("Accept"), "text/event-stream") || q.Get("format") == "sse"

	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Time{})
	_ = rc.SetWriteDeadline(time.Time{})

	sw := &lazyLogWriter{
		w:   w,
		rc:  rc,
		sse: sse,
	}
	err := s.service.AppLogs(r.Context(), ref, orchestrator.LogOptions{
		Tail:   tail,
		Follow: follow,
	}, sw)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		if !sw.started {
			switch {
			case errors.Is(err, orchestrator.ErrNoApp):
				writeAPIError(w, http.StatusNotFound, "no_app", err.Error())
			case errors.Is(err, orchestrator.ErrNoReplicas):
				writeAPIError(w, http.StatusConflict, "no_replicas", err.Error())
			default:
				slog.ErrorContext(r.Context(), "streaming app logs", "app", ref.String(), "err", err)
				writeAPIError(w, http.StatusBadGateway, "logs_failed", err.Error())
			}
			return
		}
		slog.ErrorContext(r.Context(), "mid-stream app logs error", "app", ref.String(), "err", err)
		if sse {
			sw.flushRemainder()
			_, _ = fmt.Fprintf(w, "event: error\ndata: %s\n\n", sanitizeSSE(err.Error()))
			_ = rc.Flush()
			return
		}
		panic(http.ErrAbortHandler)
	}
	if !sw.started {
		sw.start()
	}
	if sse {
		sw.flushRemainder()
		_, _ = io.WriteString(w, "event: done\ndata: \n\n")
		_ = rc.Flush()
	}
}

type lazyLogWriter struct {
	w       http.ResponseWriter
	rc      *http.ResponseController
	sse     bool
	started bool
	rem     string
}

func (l *lazyLogWriter) start() {
	if l.started {
		return
	}
	l.started = true
	if l.sse {
		l.w.Header().Set("Content-Type", "text/event-stream")
	} else {
		l.w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	}
	l.w.Header().Set("X-Accel-Buffering", "no")
	l.w.WriteHeader(http.StatusOK)
	_ = l.rc.Flush()
}

func (l *lazyLogWriter) flushRemainder() {
	if !l.sse || l.rem == "" {
		return
	}
	_, _ = fmt.Fprintf(l.w, "data: %s\n\n", sanitizeSSE(l.rem))
	l.rem = ""
}

func (l *lazyLogWriter) Write(p []byte) (int, error) {
	l.start()
	if !l.sse {
		n, err := l.w.Write(p)
		_ = l.rc.Flush()
		return n, err
	}
	rem := l.rem
	l.rem = ""
	rest := string(p)
	for len(rest) > 0 {
		idx := strings.IndexByte(rest, '\n')
		if idx >= 0 {
			line := rem + rest[:idx]
			rem = ""
			rest = rest[idx+1:]
			if _, err := fmt.Fprintf(l.w, "data: %s\n\n", sanitizeSSE(line)); err != nil {
				return 0, err
			}
			continue
		}
		rem += rest
		rest = ""
		for len(rem) >= maxSSELineBytes {
			chunk := rem[:maxSSELineBytes]
			rem = rem[maxSSELineBytes:]
			if _, err := fmt.Fprintf(l.w, "data: %s\n\n", sanitizeSSE(chunk)); err != nil {
				return 0, err
			}
		}
	}
	l.rem = rem
	_ = l.rc.Flush()
	return len(p), nil
}

func sanitizeSSE(s string) string {
	s = strings.ReplaceAll(s, "\r", "")
	return strings.ReplaceAll(s, "\n", " ")
}

func parseAppRef(w http.ResponseWriter, r *http.Request) (model.AppRef, bool) {
	ref := model.AppRef{
		Project:     r.PathValue("project"),
		Environment: r.PathValue("env"),
		Name:        r.PathValue("app"),
	}
	if err := model.CheckName(ref.Project); err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_project", err.Error())
		return model.AppRef{}, false
	}
	if err := model.CheckName(ref.Environment); err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_environment", err.Error())
		return model.AppRef{}, false
	}
	if err := model.CheckName(ref.Name); err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_app", err.Error())
		return model.AppRef{}, false
	}
	return ref, true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		slog.Error("marshaling JSON response", "err", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(data)
}

func writeAPIError(w http.ResponseWriter, code int, errCode, msg string) {
	writeJSON(w, code, APIError{Code: errCode, Message: msg})
}
