package server

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/model"
)

const (
	registryProxyPrefix   = "/api/v1/registry"
	maxManifestBodyBytes  = 16 << 20
	registryProxyDeadline = 30 * time.Minute
)

func (s *Server) handleRegistryProxy(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	reg := s.service.Registry()
	if reg == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "registry_unavailable", "cluster image registry is not configured on Moostack server")
		return
	}

	rawPath := r.URL.RawPath
	if rawPath == "" {
		rawPath = r.URL.Path
	}
	if !strings.HasPrefix(rawPath, registryProxyPrefix+"/v2") {
		writeAPIError(w, http.StatusNotFound, "not_found", "invalid registry path")
		return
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
	ociPath := strings.TrimPrefix(rawPath, registryProxyPrefix)
	decodedPath := strings.TrimPrefix(r.URL.Path, registryProxyPrefix)
	if strings.ContainsAny(decodedPath, "\r\n\x00\\") {
		writeAPIError(w, http.StatusForbidden, "forbidden_registry_request", "invalid characters in registry path")
		return
	}
	if err := validateOCIProxyRequest(r.Method, ociPath, query, s.isReservedRegistryScope); err != nil {
		writeAPIError(w, http.StatusForbidden, "forbidden_registry_request", err.Error())
		return
	}

	outReq := prepareOCIProxyRequest(w, r, ociPath, registryProxyPrefix)
	rw := &locationRewritingResponseWriter{ResponseWriter: w}
	reg.ProxyHandler().ServeHTTP(rw, outReq)
}

func (s *Server) isReservedRegistryScope(name string) bool {
	if name == "default" ||
		name == "moostack-system" || strings.HasPrefix(name, "moostack-system-") ||
		name == "moostack-builds" || strings.HasPrefix(name, "moostack-builds-") {
		return true
	}
	if s.service != nil && s.service.cluster != nil {
		return s.service.cluster.IsReservedScope(name)
	}
	return false
}

func prepareOCIProxyRequest(w http.ResponseWriter, r *http.Request, ociPath, stripPrefix string) *http.Request {
	rc := http.NewResponseController(w)
	deadline := time.Now().Add(registryProxyDeadline)
	_ = rc.SetReadDeadline(deadline)
	_ = rc.SetWriteDeadline(deadline)

	outReq := r.Clone(r.Context())
	if r.Method == http.MethodPut && strings.Contains(ociPath, "/manifests/") {
		outReq.Body = http.MaxBytesReader(w, r.Body, maxManifestBodyBytes)
	}
	if stripPrefix != "" {
		outReq.URL.Path = strings.TrimPrefix(r.URL.Path, stripPrefix)
		if r.URL.RawPath != "" {
			outReq.URL.RawPath = strings.TrimPrefix(r.URL.RawPath, stripPrefix)
		}
	}
	outReq.Header.Del("Authorization")
	outReq.Header.Del("Cookie")
	return outReq
}

func validateOCIProxyRequest(method, ociPath string, query url.Values, isReserved func(string) bool) error {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPatch, http.MethodPut:
	default:
		return fmt.Errorf("method %s is not permitted on the OCI push proxy", method)
	}
	if strings.ContainsAny(ociPath, "\r\n\x00\\") {
		return fmt.Errorf("invalid characters in registry path")
	}
	lowerRaw := strings.ToLower(ociPath)
	if strings.Contains(lowerRaw, "%2f") || strings.Contains(lowerRaw, "%5c") || strings.Contains(lowerRaw, "%2e") || strings.Contains(lowerRaw, "%00") || strings.Contains(lowerRaw, "%0a") || strings.Contains(lowerRaw, "%0d") || strings.Contains(ociPath, "//") {
		return fmt.Errorf("ambiguous path encoding in registry path")
	}
	for _, seg := range strings.Split(ociPath, "/") {
		if seg == "." || seg == ".." {
			return fmt.Errorf("path traversal is not permitted")
		}
	}

	if ociPath == "/v2/" || ociPath == "/v2" {
		if method != http.MethodGet && method != http.MethodHead {
			return fmt.Errorf("method %s not allowed on /v2/", method)
		}
		return nil
	}
	if !strings.HasPrefix(ociPath, "/v2/") {
		return fmt.Errorf("registry path must start with /v2/")
	}
	rest := strings.TrimPrefix(ociPath, "/v2/")
	if rest == "_catalog" || strings.HasPrefix(rest, "_catalog/") {
		return fmt.Errorf("registry catalog access is not permitted")
	}

	var repo, kind, tail string
	switch {
	case strings.Contains(rest, "/blobs/"):
		var ok bool
		repo, tail, ok = strings.Cut(rest, "/blobs/")
		if !ok {
			return fmt.Errorf("invalid blobs path")
		}
		kind = "blobs"
	case strings.Contains(rest, "/manifests/"):
		var ok bool
		repo, tail, ok = strings.Cut(rest, "/manifests/")
		if !ok {
			return fmt.Errorf("invalid manifests path")
		}
		kind = "manifests"
	default:
		return fmt.Errorf("unsupported OCI endpoint")
	}

	if err := validateAppImageRepo(repo, isReserved); err != nil {
		return err
	}

	switch kind {
	case "blobs":
		if tail == "uploads/" || tail == "uploads" {
			if method != http.MethodPost {
				return fmt.Errorf("method %s not allowed on blob uploads start", method)
			}
			for _, from := range query["from"] {
				if from == "" {
					return fmt.Errorf("cross-repo blob mount source cannot be empty")
				}
				if err := validateAppImageRepo(from, isReserved); err != nil {
					return fmt.Errorf("cross-repo blob mount source forbidden: %w", err)
				}
			}
			return nil
		}
		if strings.HasPrefix(tail, "uploads/") {
			uploadID := strings.TrimPrefix(tail, "uploads/")
			if uploadID == "" || strings.Contains(uploadID, "/") {
				return fmt.Errorf("invalid blob upload id")
			}
			if method != http.MethodPatch && method != http.MethodPut && method != http.MethodGet && method != http.MethodHead {
				return fmt.Errorf("method %s not allowed on blob upload", method)
			}
			return nil
		}
		if !isSHA256Digest(tail) {
			return fmt.Errorf("invalid blob digest")
		}
		if method != http.MethodGet && method != http.MethodHead {
			return fmt.Errorf("method %s not allowed on blob", method)
		}
		return nil

	case "manifests":
		if tail == "" || strings.Contains(tail, "/") {
			return fmt.Errorf("invalid manifest reference")
		}
		if method == http.MethodPut {
			if !isSHA256Digest(tail) && !isHex64(tail) {
				return fmt.Errorf("manifest PUT reference %q must be a sha256 digest or 64-char hex digest tag", tail)
			}
			return nil
		}
		if method != http.MethodGet && method != http.MethodHead {
			return fmt.Errorf("method %s not allowed on manifest", method)
		}
		return nil
	}
	return fmt.Errorf("unsupported OCI endpoint")
}

func validateAppImageRepo(repo string, isReserved func(string) bool) error {
	parts := strings.Split(repo, "/")
	var project, env, app, workload string
	switch len(parts) {
	case 4:
		project, env, app, workload = parts[0], parts[1], parts[2], parts[3]
	case 5:
		if parts[3] != "cron" {
			return fmt.Errorf("repository %q is outside app image scope", repo)
		}
		project, env, app, workload = parts[0], parts[1], parts[2], parts[4]
	default:
		return fmt.Errorf("repository %q is outside app image scope", repo)
	}
	for _, seg := range []string{project, env, app, workload} {
		if err := model.CheckName(seg); err != nil {
			return fmt.Errorf("repository %q has invalid segment %q", repo, seg)
		}
	}
	if isReserved != nil && (isReserved(project) || isReserved(project+"-"+env+"-"+app)) {
		return fmt.Errorf("repository %q targets a reserved system scope", repo)
	}
	return nil
}

func isSHA256Digest(s string) bool {
	hexPart, ok := strings.CutPrefix(s, "sha256:")
	return ok && isHex64(hexPart)
}

func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func rewriteRegistryLocationHeader(h http.Header) {
	loc := h.Get("Location")
	if loc == "" {
		return
	}
	if strings.HasPrefix(loc, registryProxyPrefix+"/v2/") {
		return
	}
	if strings.HasPrefix(loc, "/v2/") {
		h.Set("Location", registryProxyPrefix+loc)
		return
	}
	if u, err := url.Parse(loc); err == nil {
		ep := u.EscapedPath()
		if strings.HasPrefix(ep, "/v2/") || ep == "/v2" {
			rewritten := registryProxyPrefix + ep
			if u.RawQuery != "" {
				rewritten += "?" + u.RawQuery
			}
			h.Set("Location", rewritten)
			return
		}
		if u.Scheme != "" || u.Host != "" {
			h.Del("Location")
		}
	}
}

type locationRewritingResponseWriter struct {
	http.ResponseWriter
	wroteHeader bool
}

func (w *locationRewritingResponseWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.wroteHeader = true
		rewriteRegistryLocationHeader(w.Header())
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *locationRewritingResponseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

func (w *locationRewritingResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
