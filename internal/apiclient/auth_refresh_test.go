package apiclient_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/server"
)

func TestClientRefreshesExpiredTokenOn401AndCoalescesConcurrentRefreshes(t *testing.T) {
	t.Parallel()

	var (
		refreshes atomic.Int32
		current   atomic.Value
	)
	current.Store("tok-v1")

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := "Bearer " + current.Load().(string)
		if r.Header.Get("Authorization") != want {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":"unauthenticated","message":"token expired"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(server.ClusterStatusResponse{Meta: map[string]string{"cluster_ref": "acme/prod"}})
	}))
	defer ts.Close()

	client, err := apiclient.NewWithHTTPClient(ts.URL, "tok-v1", ts.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	client.SetTokenRefresherWithPeriod(func(ctx context.Context) (string, error) {
		n := refreshes.Add(1)
		time.Sleep(20 * time.Millisecond)
		if n == 1 {
			return "tok-v2", nil
		}
		return "tok-v3", nil
	}, 0)

	if _, err := client.ClusterStatus(t.Context()); err != nil {
		t.Fatalf("initial ClusterStatus: %v", err)
	}

	current.Store("tok-v2")

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, err := client.ClusterStatus(t.Context())
			if err != nil {
				errs <- err
				return
			}
			if st.Meta["cluster_ref"] != "acme/prod" {
				errs <- context.Canceled
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent ClusterStatus after expiry: %v", err)
	}
	if got := refreshes.Load(); got != 1 {
		t.Fatalf("refreshes = %d, want 1 coalesced refresh", got)
	}
}

func TestClientProactivelyRefreshesTokenBeforeTTL(t *testing.T) {
	t.Parallel()

	var (
		refreshes atomic.Int32
		seenAuth  atomic.Value
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuth.Store(r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(server.ClusterStatusResponse{Meta: map[string]string{"cluster_ref": "acme/prod"}})
	}))
	defer ts.Close()

	client, err := apiclient.NewWithHTTPClient(ts.URL, "tok-old", ts.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	client.SetTokenRefresherWithPeriod(func(ctx context.Context) (string, error) {
		refreshes.Add(1)
		return "tok-fresh", nil
	}, time.Millisecond)

	time.Sleep(5 * time.Millisecond)
	if _, err := client.ClusterStatus(t.Context()); err != nil {
		t.Fatalf("ClusterStatus: %v", err)
	}
	if refreshes.Load() != 1 {
		t.Fatalf("proactive refreshes = %d, want 1", refreshes.Load())
	}
	if got := seenAuth.Load().(string); !strings.Contains(got, "tok-fresh") {
		t.Fatalf("Authorization = %q, want tok-fresh", got)
	}
}

func TestClientDoesNotOverwritePerRequestJoinSecretAuthorization(t *testing.T) {
	t.Parallel()

	var seenAuth atomic.Value
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuth.Store(r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"join_token_id":"jt-1","k3s_token":"K10::abc"}`))
	}))
	defer ts.Close()

	client, err := apiclient.NewWithHTTPClient(ts.URL, "api-tok-1", ts.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	client.SetTokenRefresherWithPeriod(func(ctx context.Context) (string, error) {
		return "api-tok-2", nil
	}, time.Millisecond)

	time.Sleep(5 * time.Millisecond)
	if _, err := client.PrepareNodeJoin(t.Context(), "jt-1", "join-secret-xyz", server.PrepareNodeJoinRequest{
		Name:           "node2",
		PrivateAddress: "10.0.0.2",
	}); err != nil {
		t.Fatalf("PrepareNodeJoin: %v", err)
	}
	if got := seenAuth.Load().(string); got != "Bearer join-secret-xyz" {
		t.Fatalf("PrepareNodeJoin Authorization = %q, want Bearer join-secret-xyz", got)
	}
}
