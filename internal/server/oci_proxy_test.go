package server_test

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestOCIPushProxyScopingAuthAndLocationRewrite(t *testing.T) {
	var upstreamHits atomic.Int32
	var sawAuthHeader atomic.Bool
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		if r.Header.Get("Authorization") != "" {
			sawAuthHeader.Store(true)
		}
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/blobs/uploads/") {
			w.Header().Set("Location", "/v2/acme/prod/shop/web/blobs/uploads/uuid-123?_state=abc")
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
		w.WriteHeader(http.StatusOK)
	})

	_, _, reg, ts, tok := newAppTestServer(t)
	reg.handler = upstream

	// 1. Unauthenticated rejected
	resp, err := ts.Client().Get(ts.URL + "/api/v1/registry/v2/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", resp.StatusCode)
	}

	// 2. Authenticated /v2/ ping allowed, Authorization header stripped before upstream
	rPing := doAPIJSON(t, ts, tok, http.MethodGet, "/api/v1/registry/v2/", nil)
	rPing.Body.Close()
	if rPing.StatusCode != http.StatusOK {
		t.Fatalf("GET /v2/ status = %d, want 200", rPing.StatusCode)
	}
	if sawAuthHeader.Load() {
		t.Fatal("proxy leaked Authorization header to upstream registry")
	}

	// 3. Allowed app repo blob upload rewrites Location header
	rUpload := doAPIJSON(t, ts, tok, http.MethodPost, "/api/v1/registry/v2/acme/prod/shop/web/blobs/uploads/", nil)
	rUpload.Body.Close()
	if rUpload.StatusCode != http.StatusAccepted {
		t.Fatalf("POST blob upload status = %d, want 202", rUpload.StatusCode)
	}
	if loc := rUpload.Header.Get("Location"); loc != "/api/v1/registry/v2/acme/prod/shop/web/blobs/uploads/uuid-123?_state=abc" {
		t.Fatalf("rewritten Location = %q", loc)
	}

	// 4. Allowed manifest PUT by 64-hex digest tag and sha256:<64hex>
	hex64 := strings.Repeat("a", 64)
	for _, ref := range []string{hex64, "sha256:" + hex64} {
		rPut := doAPIJSON(t, ts, tok, http.MethodPut, "/api/v1/registry/v2/acme/prod/shop/cron/cleanup/manifests/"+ref, nil)
		rPut.Body.Close()
		if rPut.StatusCode != http.StatusOK {
			t.Fatalf("PUT manifest %s status = %d, want 200", ref, rPut.StatusCode)
		}
	}

	// 5. Forbidden paths & methods blocked BEFORE reaching upstream
	beforeForbidden := upstreamHits.Load()
	forbidden := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/v1/registry/v2/_catalog"},
		{http.MethodDelete, "/api/v1/registry/v2/acme/prod/shop/web/manifests/sha256:" + hex64},
		{http.MethodPut, "/api/v1/registry/v2/acme/prod/shop/web/manifests/live"},
		{http.MethodPut, "/api/v1/registry/v2/acme/prod/shop/web/manifests/latest"},
		{http.MethodPost, "/api/v1/registry/v2/moostack-system/server/blobs/uploads/"},
		{http.MethodPost, "/api/v1/registry/v2/moostack-system/prod/app/web/blobs/uploads/"},
		{http.MethodPost, "/api/v1/registry/v2/default/prod/app/web/blobs/uploads/"},
		{http.MethodPost, "/api/v1/registry/v2/acme/prod/shop/web/blobs/uploads/?mount=sha256:" + hex64 + "&from=moostack-system/server"},
		{http.MethodPost, "/api/v1/registry/v2/acme/prod/shop/web/blobs/uploads/?mount=sha256:" + hex64 + "&from=acme/prod/shop/web&from=moostack-system/server"},
		{http.MethodPost, "/api/v1/registry/v2/acme/prod/shop/web/blobs/uploads/?mount=sha256:" + hex64 + ";from=moostack-system/server"},
		{http.MethodPost, "/api/v1/registry/v2/acme/prod/shop/web/blobs/uploads/%2e%2e"},
		{http.MethodGet, "/api/v1/registry/v2/acme/prod/shop/web/manifests/%2e%00"},
		{http.MethodGet, "/api/v1/registry/v2/acme/prod/shop/tags/list"},
	}
	for _, tc := range forbidden {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, ts.URL+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden && resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s %s status = %d, want 403/400", tc.method, tc.path, resp.StatusCode)
		}
	}
	if upstreamHits.Load() != beforeForbidden {
		t.Errorf("forbidden requests reached upstream (%d extra hits)", upstreamHits.Load()-beforeForbidden)
	}
}

func FuzzOCIPushProxyRejectsUntrustedPaths(f *testing.F) {
	f.Add("GET", "/api/v1/registry/v2/_catalog")
	f.Add("POST", "/api/v1/registry/v2/moostack-system/prod/app/web/blobs/uploads/")
	f.Add("PUT", "/api/v1/registry/v2/acme/prod/shop/web/manifests/live")
	f.Add("POST", "/api/v1/registry/v2/acme/prod/shop/web/blobs/uploads/?from=acme/prod/shop/web&from=moostack-system/server")
	f.Add("DELETE", "/api/v1/registry/v2/acme/prod/shop/web/manifests/sha256:"+strings.Repeat("a", 64))
	f.Fuzz(func(t *testing.T, method, rawPath string) {
		switch method {
		case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPatch, http.MethodPut, http.MethodDelete:
		default:
			return
		}
		if strings.ContainsAny(rawPath, "\r\n\x00 ") || !strings.HasPrefix(rawPath, "/api/v1/registry/") {
			return
		}
		_, _, reg, ts, tok := newAppTestServer(t)
		reg.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		req, err := http.NewRequestWithContext(t.Context(), method, ts.URL+rawPath, nil)
		if err != nil {
			return
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := ts.Client().Do(req)
		if err != nil {
			return
		}
		resp.Body.Close()
		if method == http.MethodDelete && resp.StatusCode < 400 {
			t.Fatalf("DELETE %q succeeded with %d", rawPath, resp.StatusCode)
		}
	})
}

func TestOCIProxyReservedMarkerNamesInRepoSegments(t *testing.T) {
	t.Parallel()
	var lastPath atomic.Value
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastPath.Store(r.URL.Path)
		if r.Body != nil {
			if _, err := io.Copy(io.Discard, r.Body); err != nil {
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	})

	_, _, reg, srv, ts, builderSrv, tok := newGitDeployTestServer(t)
	reg.handler = upstream

	hex64 := strings.Repeat("b", 64)
	digest := "sha256:" + hex64
	markers := []string{"blobs", "manifests", "uploads", "cron"}

	var repos []string
	for _, m := range markers {
		repos = append(repos,
			m+"/prod/shop/web",
			"acme/"+m+"/shop/web",
			"acme/prod/"+m+"/web",
			"acme/prod/shop/"+m,
			"acme/prod/shop/cron/"+m,
			m+"/"+m+"/"+m+"/"+m,
			m+"/"+m+"/"+m+"/cron/"+m,
		)
	}

	for _, repo := range repos {
		paths := []struct {
			method string
			suffix string
		}{
			{http.MethodPost, "/blobs/uploads/"},
			{http.MethodPost, "/blobs/uploads"},
			{http.MethodPatch, "/blobs/uploads/uuid-1"},
			{http.MethodPut, "/blobs/uploads/uuid-1"},
			{http.MethodHead, "/blobs/" + digest},
			{http.MethodPut, "/manifests/" + digest},
			{http.MethodPut, "/manifests/" + hex64},
			{http.MethodHead, "/manifests/" + digest},
		}
		for _, tc := range paths {
			req, err := http.NewRequestWithContext(t.Context(), tc.method, ts.URL+"/api/v1/registry/v2/"+repo+tc.suffix, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+tok)
			resp, err := ts.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("OCI proxy %s /v2/%s%s = %d, want 200", tc.method, repo, tc.suffix, resp.StatusCode)
			}
		}

		bTok, revoke := srv.BuilderTokens().Mint("bld-"+strings.ReplaceAll(repo, "/", "-"), []string{repo}, "", time.Minute)
		for _, tc := range []struct {
			method string
			suffix string
		}{
			{http.MethodPost, "/blobs/uploads/"},
			{http.MethodPut, "/blobs/uploads/uuid-1"},
			{http.MethodPut, "/manifests/" + digest},
		} {
			req, err := http.NewRequestWithContext(t.Context(), tc.method, builderSrv.URL+"/v2/"+repo+tc.suffix, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+bTok)
			resp, err := builderSrv.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				revoke()
				t.Fatalf("builder proxy %s /v2/%s%s = %d, want 200", tc.method, repo, tc.suffix, resp.StatusCode)
			}
		}
		revoke()
	}

	oversized := bytes.Repeat([]byte("a"), (16<<20)+1024)
	blobReq, err := http.NewRequestWithContext(t.Context(), http.MethodPut, ts.URL+"/api/v1/registry/v2/acme/prod/manifests/web/blobs/uploads/uuid-big", bytes.NewReader(oversized))
	if err != nil {
		t.Fatal(err)
	}
	blobReq.Header.Set("Authorization", "Bearer "+tok)
	blobResp, err := ts.Client().Do(blobReq)
	if err != nil {
		t.Fatal(err)
	}
	blobResp.Body.Close()
	if blobResp.StatusCode != http.StatusOK {
		t.Fatalf("large blob upload under manifests repo = %d, want 200 (must not apply manifest size cap)", blobResp.StatusCode)
	}

	mountReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		ts.URL+"/api/v1/registry/v2/acme/prod/blobs/web/blobs/uploads/?mount="+digest+"&from=acme/prod/manifests/web", nil)
	if err != nil {
		t.Fatal(err)
	}
	mountReq.Header.Set("Authorization", "Bearer "+tok)
	mountResp, err := ts.Client().Do(mountReq)
	if err != nil {
		t.Fatal(err)
	}
	mountResp.Body.Close()
	if mountResp.StatusCode != http.StatusOK {
		t.Fatalf("cross-repo blob mount with marker segment names = %d, want 200", mountResp.StatusCode)
	}

	manReq, err := http.NewRequestWithContext(t.Context(), http.MethodPut, ts.URL+"/api/v1/registry/v2/acme/prod/manifests/web/manifests/"+digest, bytes.NewReader(oversized))
	if err != nil {
		t.Fatal(err)
	}
	manReq.Header.Set("Authorization", "Bearer "+tok)
	manResp, err := ts.Client().Do(manReq)
	if err != nil {
		t.Fatal(err)
	}
	manResp.Body.Close()
	if manResp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized manifest PUT = %d, want 413", manResp.StatusCode)
	}
}
