package server

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/moostackhq/moostack/internal/builder"
)

const maxBuildResultBodyBytes = 1 << 20

// BuilderHandler returns the HTTP handler for the cluster-internal builder
// listener (:8081). It authenticates requests with per-build tokens and serves
// only the scoped OCI push proxy (/v2/...) and the build result endpoint
// (/internal/builds/{id}/result).
func (s *Server) BuilderHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/", s.handleBuilderRegistryProxy)
	mux.HandleFunc("/v2", s.handleBuilderRegistryProxy)
	mux.HandleFunc("POST /internal/builds/{id}/result", s.handleBuilderResult)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

func (s *Server) BuilderTokens() *builder.TokenStore {
	if s.service == nil {
		return nil
	}
	return s.service.BuilderTokens()
}

func extractBuildToken(r *http.Request) string {
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	if tok, ok := strings.CutPrefix(authz, "Bearer "); ok {
		return strings.TrimSpace(tok)
	}
	if _, pass, ok := r.BasicAuth(); ok && pass != "" {
		return strings.TrimSpace(pass)
	}
	return ""
}

func (s *Server) authenticateBuildRequest(w http.ResponseWriter, r *http.Request) (builder.BuildTokenGrant, bool) {
	tokens := s.BuilderTokens()
	if tokens == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "builder_unavailable", "builder token store unavailable")
		return builder.BuildTokenGrant{}, false
	}
	grant, ok := tokens.Authenticate(extractBuildToken(r))
	if !ok {
		w.Header().Set("WWW-Authenticate", `Bearer realm="moostack-builder"`)
		writeAPIError(w, http.StatusUnauthorized, "unauthenticated", "valid build token required")
		return builder.BuildTokenGrant{}, false
	}
	return grant, true
}

func (s *Server) handleBuilderRegistryProxy(w http.ResponseWriter, r *http.Request) {
	rawToken := extractBuildToken(r)
	grant, ok := s.authenticateBuildRequest(w, r)
	if !ok {
		return
	}
	reg := s.service.Registry()
	if reg == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "registry_unavailable", "cluster image registry is not configured on Moostack server")
		return
	}

	rawPath := r.URL.RawPath
	if rawPath == "" {
		rawPath = r.URL.Path
	}
	if strings.Contains(r.URL.RawQuery, ";") {
		writeAPIError(w, http.StatusForbidden, "forbidden_registry_request", "invalid query separator in registry request")
		return
	}
	query, qerr := url.ParseQuery(r.URL.RawQuery)
	if qerr != nil {
		writeAPIError(w, http.StatusForbidden, "forbidden_registry_request", "malformed query in registry request")
		return
	}
	if strings.ContainsAny(r.URL.Path, "\r\n\x00\\") {
		writeAPIError(w, http.StatusForbidden, "forbidden_registry_request", "invalid characters in registry path")
		return
	}

	if err := validateOCIProxyRequest(r.Method, rawPath, query, s.isReservedRegistryScope); err != nil {
		writeAPIError(w, http.StatusForbidden, "forbidden_registry_request", err.Error())
		return
	}

	if repo, ok := extractOCIRepo(rawPath); ok {
		if r.Method == http.MethodGet {
			writeAPIError(w, http.StatusForbidden, "forbidden_registry_request", "GET on repository blobs or manifests is not permitted on the builder push proxy")
			return
		}
		tokens := s.BuilderTokens()
		pinnedGrant, allowed := tokens.AuthorizePush(rawToken, repo)
		if !allowed {
			writeAPIError(w, http.StatusForbidden, "forbidden_registry_repo", "build token is not authorized for repository "+repo)
			return
		}
		grant = pinnedGrant
		for _, from := range query["from"] {
			if !grant.AllowsRepo(from) {
				writeAPIError(w, http.StatusForbidden, "forbidden_registry_repo", "cross-repo blob mount source outside build scope")
				return
			}
		}
	}

	outReq := prepareOCIProxyRequest(w, r, rawPath, "")
	rw := &builderLocationResponseWriter{ResponseWriter: w}
	reg.ProxyHandler().ServeHTTP(rw, outReq)
}

func extractOCIRepo(ociPath string) (string, bool) {
	if !strings.HasPrefix(ociPath, "/v2/") {
		return "", false
	}
	rest := strings.TrimPrefix(ociPath, "/v2/")
	if rest == "" {
		return "", false
	}
	if repo, _, ok := strings.Cut(rest, "/blobs/"); ok {
		return repo, true
	}
	if repo, _, ok := strings.Cut(rest, "/manifests/"); ok {
		return repo, true
	}
	return "", false
}

func (s *Server) handleBuilderResult(w http.ResponseWriter, r *http.Request) {
	grant, ok := s.authenticateBuildRequest(w, r)
	if !ok {
		return
	}
	buildID := r.PathValue("id")
	if buildID == "" || buildID != grant.BuildID {
		writeAPIError(w, http.StatusForbidden, "forbidden_build_result", "build token does not match build ID")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBuildResultBodyBytes)
	var report builder.BuildResultReport
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&report); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "request_too_large", "build result payload exceeds size limit")
			return
		}
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "invalid build result payload")
		return
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "unexpected trailing data in build result payload")
		return
	}
	if err := s.BuilderTokens().RecordResult(buildID, report); err != nil {
		writeAPIError(w, http.StatusConflict, "build_result_conflict", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "recorded"})
}

type builderLocationResponseWriter struct {
	http.ResponseWriter
	wroteHeader bool
}

func (w *builderLocationResponseWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.wroteHeader = true
		loc := w.Header().Get("Location")
		if strings.HasPrefix(loc, registryProxyPrefix+"/v2/") {
			w.Header().Set("Location", strings.TrimPrefix(loc, registryProxyPrefix))
		} else if loc == registryProxyPrefix+"/v2" {
			w.Header().Set("Location", "/v2")
		}
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *builderLocationResponseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

func (w *builderLocationResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
