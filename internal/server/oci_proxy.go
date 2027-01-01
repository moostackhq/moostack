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
	parsed, err := parseAndValidateOCIProxyRequest(r.Method, ociPath, query, s.isReservedRegistryScope)
	if err != nil {
		writeAPIError(w, http.StatusForbidden, "forbidden_registry_request", err.Error())
		return
	}

	outReq := prepareOCIProxyRequest(w, r, parsed, registryProxyPrefix)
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

type ociEndpointKind int

const (
	ociEndpointPing ociEndpointKind = iota
	ociEndpointBlobUploadStart
	ociEndpointBlobUpload
	ociEndpointBlob
	ociEndpointManifest
)

type parsedOCIRequest struct {
	kind ociEndpointKind
	repo string
	ref  string
}

func prepareOCIProxyRequest(w http.ResponseWriter, r *http.Request, parsed parsedOCIRequest, stripPrefix string) *http.Request {
	rc := http.NewResponseController(w)
	deadline := time.Now().Add(registryProxyDeadline)
	_ = rc.SetReadDeadline(deadline)
	_ = rc.SetWriteDeadline(deadline)

	outReq := r.Clone(r.Context())
	if r.Method == http.MethodPut && parsed.kind == ociEndpointManifest {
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
	_, err := parseAndValidateOCIProxyRequest(method, ociPath, query, isReserved)
	return err
}

func parseOCIRequestPath(ociPath string) (parsedOCIRequest, error) {
	if strings.ContainsAny(ociPath, "\r\n\x00\\") {
		return parsedOCIRequest{}, fmt.Errorf("invalid characters in registry path")
	}
	lowerRaw := strings.ToLower(ociPath)
	if strings.Contains(lowerRaw, "%2f") || strings.Contains(lowerRaw, "%5c") || strings.Contains(lowerRaw, "%2e") || strings.Contains(lowerRaw, "%00") || strings.Contains(lowerRaw, "%0a") || strings.Contains(lowerRaw, "%0d") || strings.Contains(ociPath, "//") {
		return parsedOCIRequest{}, fmt.Errorf("ambiguous path encoding in registry path")
	}
	for _, seg := range strings.Split(ociPath, "/") {
		if seg == "." || seg == ".." {
			return parsedOCIRequest{}, fmt.Errorf("path traversal is not permitted")
		}
	}

	if ociPath == "/v2/" || ociPath == "/v2" {
		return parsedOCIRequest{kind: ociEndpointPing}, nil
	}
	if !strings.HasPrefix(ociPath, "/v2/") {
		return parsedOCIRequest{}, fmt.Errorf("registry path must start with /v2/")
	}
	rest := strings.TrimPrefix(ociPath, "/v2/")
	if rest == "_catalog" || strings.HasPrefix(rest, "_catalog/") {
		return parsedOCIRequest{}, fmt.Errorf("registry catalog access is not permitted")
	}

	segs := strings.Split(rest, "/")
	n := len(segs)
	switch {
	case n >= 4 && segs[n-3] == "blobs" && segs[n-2] == "uploads" && segs[n-1] == "":
		return parsedOCIRequest{
			kind: ociEndpointBlobUploadStart,
			repo: strings.Join(segs[:n-3], "/"),
		}, nil
	case n >= 4 && segs[n-3] == "blobs" && segs[n-2] == "uploads" && segs[n-1] != "":
		return parsedOCIRequest{
			kind: ociEndpointBlobUpload,
			repo: strings.Join(segs[:n-3], "/"),
			ref:  segs[n-1],
		}, nil
	case n >= 3 && segs[n-2] == "blobs" && segs[n-1] == "uploads":
		return parsedOCIRequest{
			kind: ociEndpointBlobUploadStart,
			repo: strings.Join(segs[:n-2], "/"),
		}, nil
	case n >= 3 && segs[n-2] == "blobs":
		return parsedOCIRequest{
			kind: ociEndpointBlob,
			repo: strings.Join(segs[:n-2], "/"),
			ref:  segs[n-1],
		}, nil
	case n >= 3 && segs[n-2] == "manifests":
		return parsedOCIRequest{
			kind: ociEndpointManifest,
			repo: strings.Join(segs[:n-2], "/"),
			ref:  segs[n-1],
		}, nil
	default:
		return parsedOCIRequest{}, fmt.Errorf("unsupported OCI endpoint")
	}
}

func parseAndValidateOCIProxyRequest(method, ociPath string, query url.Values, isReserved func(string) bool) (parsedOCIRequest, error) {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPatch, http.MethodPut:
	default:
		return parsedOCIRequest{}, fmt.Errorf("method %s is not permitted on the OCI push proxy", method)
	}
	parsed, err := parseOCIRequestPath(ociPath)
	if err != nil {
		return parsedOCIRequest{}, err
	}
	if parsed.kind == ociEndpointPing {
		if method != http.MethodGet && method != http.MethodHead {
			return parsedOCIRequest{}, fmt.Errorf("method %s not allowed on /v2/", method)
		}
		return parsed, nil
	}

	if err := validateAppImageRepo(parsed.repo, isReserved); err != nil {
		return parsedOCIRequest{}, err
	}

	switch parsed.kind {
	case ociEndpointBlobUploadStart:
		if method != http.MethodPost {
			return parsedOCIRequest{}, fmt.Errorf("method %s not allowed on blob uploads start", method)
		}
		for _, from := range query["from"] {
			if from == "" {
				return parsedOCIRequest{}, fmt.Errorf("cross-repo blob mount source cannot be empty")
			}
			if err := validateAppImageRepo(from, isReserved); err != nil {
				return parsedOCIRequest{}, fmt.Errorf("cross-repo blob mount source forbidden: %w", err)
			}
		}
		return parsed, nil

	case ociEndpointBlobUpload:
		if parsed.ref == "" || strings.Contains(parsed.ref, "/") {
			return parsedOCIRequest{}, fmt.Errorf("invalid blob upload id")
		}
		if method != http.MethodPatch && method != http.MethodPut && method != http.MethodGet && method != http.MethodHead {
			return parsedOCIRequest{}, fmt.Errorf("method %s not allowed on blob upload", method)
		}
		return parsed, nil

	case ociEndpointBlob:
		if !isSHA256Digest(parsed.ref) {
			return parsedOCIRequest{}, fmt.Errorf("invalid blob digest")
		}
		if method != http.MethodGet && method != http.MethodHead {
			return parsedOCIRequest{}, fmt.Errorf("method %s not allowed on blob", method)
		}
		return parsed, nil

	case ociEndpointManifest:
		if parsed.ref == "" || strings.Contains(parsed.ref, "/") {
			return parsedOCIRequest{}, fmt.Errorf("invalid manifest reference")
		}
		if method == http.MethodPut {
			if !isSHA256Digest(parsed.ref) && !isHex64(parsed.ref) {
				return parsedOCIRequest{}, fmt.Errorf("manifest PUT reference %q must be a sha256 digest or 64-char hex digest tag", parsed.ref)
			}
			return parsed, nil
		}
		if method != http.MethodGet && method != http.MethodHead {
			return parsedOCIRequest{}, fmt.Errorf("method %s not allowed on manifest", method)
		}
		return parsed, nil
	}
	return parsedOCIRequest{}, fmt.Errorf("unsupported OCI endpoint")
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
