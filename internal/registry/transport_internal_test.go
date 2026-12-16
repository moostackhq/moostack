package registry

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestHTTPSOnlyTransportRejectsNonHTTPSAndNilURL(t *testing.T) {
	t.Parallel()
	var dialed atomic.Int32
	tr := httpsOnlyTransport{
		base: &http.Transport{
			DialContext: func(context.Context, string, string) (net.Conn, error) {
				dialed.Add(1)
				return nil, errors.New("unexpected dial")
			},
		},
	}
	nilURLReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://10.0.1.2:5000/v2/", nil)
	if err != nil {
		t.Fatal(err)
	}
	nilURLReq.URL = nil
	if _, err := tr.RoundTrip(nilURLReq); err == nil || dialed.Load() != 0 {
		t.Errorf("nil URL: err=%v dialed=%d, want error without dialing", err, dialed.Load())
	}
	httpReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://10.0.1.2:5000/v2/", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.RoundTrip(httpReq); err == nil || dialed.Load() != 0 {
		t.Errorf("http URL: err=%v dialed=%d, want error without dialing", err, dialed.Load())
	}

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	okTr := httpsOnlyTransport{base: srv.Client().Transport.(*http.Transport)}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/v2/", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := okTr.RoundTrip(req)
	if err != nil {
		t.Fatalf("https URL failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("https status = %d, want 200", resp.StatusCode)
	}
}
