package server_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/store/sqlite"
)

func TestOperationsEndpointsAuthListDetailAndSSEReplayReconnect(t *testing.T) {
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops-server.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer st.Close()

	svc := server.NewServiceWithBootID(sampleCluster(), st, "boot-srv-1")
	t.Cleanup(func() { svc.Shutdown(context.Background()) })
	authSvc := auth.New(st)
	tok, _, err := authSvc.CreateAPIToken(ctx, "test", 0)
	if err != nil {
		t.Fatalf("CreateAPIToken: %v", err)
	}

	ts := httptest.NewServer(server.New(svc, authSvc))
	defer ts.Close()

	for _, path := range []string{"/api/v1/operations", "/api/v1/operations/op-none", "/api/v1/operations/op-none/events"} {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("unauthenticated GET %s status = %d, want 401", path, resp.StatusCode)
		}
	}

	firstSent := make(chan struct{})
	gate := make(chan struct{})
	op, _, err := svc.Operations().Start(ctx, operations.StartRequest{
		Kind:           "cluster.apply",
		IdempotencyKey: "srv-idem-1",
	}, func(opCtx context.Context, h *operations.Handle) error {
		if err := h.Emit(opCtx, "progress", map[string]string{"step": "one"}); err != nil {
			return err
		}
		close(firstSent)
		<-gate
		if err := h.Emit(opCtx, "progress", map[string]string{"step": "two"}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	<-firstSent

	reqCtx1, cancel1 := context.WithCancel(ctx)
	req1, _ := http.NewRequestWithContext(reqCtx1, http.MethodGet, ts.URL+"/api/v1/operations/"+op.ID+"/events", nil)
	req1.Header.Set("Authorization", "Bearer "+tok)
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatalf("SSE connect 1: %v", err)
	}
	if resp1.StatusCode != http.StatusOK || !strings.HasPrefix(resp1.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("SSE 1 status=%d ct=%q", resp1.StatusCode, resp1.Header.Get("Content-Type"))
	}
	scanner1 := bufio.NewScanner(resp1.Body)
	var firstID string
	for scanner1.Scan() {
		line := scanner1.Text()
		if id, ok := strings.CutPrefix(line, "id: "); ok {
			firstID = strings.TrimSpace(id)
		}
		if line == "" && firstID != "" {
			break
		}
	}
	cancel1()
	resp1.Body.Close()
	if firstID == "" {
		t.Fatal("SSE 1 did not receive an event id")
	}

	close(gate)

	req2, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/v1/operations/"+op.ID+"/events", nil)
	req2.Header.Set("Authorization", "Bearer "+tok)
	req2.Header.Set("Last-Event-ID", firstID)
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("SSE connect 2: %v", err)
	}
	defer resp2.Body.Close()

	var events []string
	var ids []string
	scanner2 := bufio.NewScanner(resp2.Body)
	for scanner2.Scan() {
		line := scanner2.Text()
		if id, ok := strings.CutPrefix(line, "id: "); ok {
			ids = append(ids, strings.TrimSpace(id))
		}
		if ev, ok := strings.CutPrefix(line, "event: "); ok {
			events = append(events, strings.TrimSpace(ev))
		}
	}
	for _, id := range ids {
		if id == firstID {
			t.Errorf("SSE reconnect repeated Last-Event-ID %s", firstID)
		}
	}
	if len(events) < 2 || events[len(events)-1] != "done" {
		t.Fatalf("SSE reconnect events = %v, want progress + done", events)
	}

	listReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/v1/operations", nil)
	listReq.Header.Set("Authorization", "Bearer "+tok)
	listResp, err := http.DefaultClient.Do(listReq)
	if err != nil {
		t.Fatal(err)
	}
	defer listResp.Body.Close()
	var list []store.Operation
	if err := json.NewDecoder(listResp.Body).Decode(&list); err != nil {
		t.Fatalf("decoding operations list: %v", err)
	}
	if len(list) != 1 || list[0].ID != op.ID || list[0].Status != store.OpSucceeded {
		t.Fatalf("operations list = %+v, want [%s succeeded]", list, op.ID)
	}

	detailReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/v1/operations/"+op.ID, nil)
	detailReq.Header.Set("Authorization", "Bearer "+tok)
	detailResp, err := http.DefaultClient.Do(detailReq)
	if err != nil {
		t.Fatal(err)
	}
	defer detailResp.Body.Close()
	var detail store.Operation
	if err := json.NewDecoder(detailResp.Body).Decode(&detail); err != nil {
		t.Fatalf("decoding operation detail: %v", err)
	}
	if detail.ID != op.ID || detail.Status != store.OpSucceeded || detail.IdempotencyKey != "srv-idem-1" {
		t.Fatalf("operation detail = %+v", detail)
	}

	notFoundReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/v1/operations/op_missing", nil)
	notFoundReq.Header.Set("Authorization", "Bearer "+tok)
	nfResp, err := http.DefaultClient.Do(notFoundReq)
	if err != nil {
		t.Fatal(err)
	}
	nfResp.Body.Close()
	if nfResp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown operation status = %d, want 404", nfResp.StatusCode)
	}
}

func TestServerOperationEventsEnforcesSubscriberCapWith429(t *testing.T) {
	ctx := t.Context()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ops-cap.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer st.Close()

	svc := server.NewServiceWithBootID(sampleCluster(), st, "srv-cap-boot")
	t.Cleanup(func() { svc.Shutdown(context.Background()) })
	authSvc := auth.New(st)
	tok, _, err := authSvc.CreateAPIToken(ctx, "cap-token", 0)
	if err != nil {
		t.Fatalf("CreateAPIToken: %v", err)
	}

	ts := httptest.NewServer(server.New(svc, authSvc))
	defer ts.Close()

	release := make(chan struct{})
	defer close(release)

	op, _, err := svc.Operations().Start(ctx, operations.StartRequest{
		Kind:           "cluster.apply",
		IdempotencyKey: "srv-cap-1",
	}, func(opCtx context.Context, _ *operations.Handle) error {
		select {
		case <-release:
		case <-opCtx.Done():
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	subCtx, cancelSubs := context.WithCancel(ctx)
	defer cancelSubs()
	for i := 0; i < 64; i++ {
		if _, _, err := svc.Operations().Subscribe(subCtx, op.ID, 0); err != nil {
			t.Fatalf("Subscribe(%d): %v", i, err)
		}
	}

	if _, _, err := svc.Operations().Subscribe(subCtx, op.ID, 0); err != operations.ErrTooManySubscribers {
		t.Fatalf("Subscribe(65th) err = %v, want ErrTooManySubscribers", err)
	}

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/v1/operations/"+op.ID+"/events", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET events over cap: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("GET events over cap status = %d, want 429", resp.StatusCode)
	}
}
