package server_test

import (
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/server"
)

func TestNewAndLoadRegistryClientValidationAndMTLS(t *testing.T) {
	t.Parallel()
	pki, err := registry.GeneratePKI(netip.MustParseAddr("127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}

	if reg, err := server.LoadRegistryClient(""); err != nil || reg != nil {
		t.Fatalf("LoadRegistryClient(empty) = (%v, %v), want (nil, nil)", reg, err)
	}
	if reg, err := server.LoadRegistryClient(filepath.Join(t.TempDir(), "missing")); err != nil || reg != nil {
		t.Fatalf("LoadRegistryClient(missing) = (%v, %v), want (nil, nil)", reg, err)
	}

	if _, err := server.NewRegistryClient("", pki.AdminTLS()); err == nil {
		t.Fatal("expected error for empty address")
	}
	if _, err := server.NewRegistryClient("https://127.0.0.1:5000", pki.AdminTLS()); err == nil {
		t.Fatal("expected error for address with scheme")
	}
	if _, err := server.NewRegistryClient("127.0.0.1:99999", pki.AdminTLS()); err == nil {
		t.Fatal("expected error for out-of-range port")
	}
	if _, err := server.NewRegistryClient("127.0.0.1:5000", pki.NodeTLS()); err == nil {
		t.Fatal("expected NewRegistryClient to reject CN=node cert")
	}

	srvCert, err := tls.X509KeyPair(pki.ServerCert, pki.ServerKey)
	if err != nil {
		t.Fatal(err)
	}
	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(pki.CACert)
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 || r.TLS.PeerCertificates[0].Subject.CommonName != "admin" {
			http.Error(w, "client cert required", http.StatusUnauthorized)
			return
		}
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			http.Error(w, "leaked auth headers", http.StatusBadRequest)
			return
		}
		w.Header().Set("Location", "https://127.0.0.1:5000/v2/acme/prod/shop/web/blobs/uploads/u1?state=ok")
		w.WriteHeader(http.StatusAccepted)
	}))
	upstream.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	upstream.StartTLS()
	t.Cleanup(upstream.Close)

	dir := t.TempDir()
	addr := upstream.Listener.Addr().String()
	for name, data := range map[string][]byte{
		"address":   []byte(addr + "\n"),
		"ca.crt":    pki.CACert,
		"admin.crt": pki.AdminCert,
		"admin.key": pki.AdminKey,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	client, err := server.LoadRegistryClient(dir)
	if err != nil {
		t.Fatalf("LoadRegistryClient: %v", err)
	}
	if closer, ok := client.(io.Closer); ok {
		t.Cleanup(func() { _ = closer.Close() })
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v2/acme/prod/shop/web/blobs/uploads/", nil)
	req.Header.Set("Authorization", "Bearer leak-me")
	req.Header.Set("Cookie", "moostack_session=leak-me")
	client.ProxyHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("proxy status = %d, want 202 (body=%s)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Location"); got != "/api/v1/registry/v2/acme/prod/shop/web/blobs/uploads/u1?state=ok" {
		t.Fatalf("rewritten Location = %q", got)
	}

	// Missing admin.key must fail closed.
	_ = os.Remove(filepath.Join(dir, "admin.key"))
	if _, err := server.LoadRegistryClient(dir); err == nil {
		t.Fatal("expected error when admin.key is missing")
	}
}
