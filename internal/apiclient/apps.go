package apiclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
)

const (
	maxSSEReconnects     = 10
	sseReconnectInterval = 250 * time.Millisecond
	sseSilenceTimeout    = 45 * time.Second
	maxExportBytes       = 4 << 20
	gitPlanTimeout       = 5 * time.Minute
)

func (c *Client) PlanApp(ctx context.Context, req server.AppPlanRequest) (server.AppPlanResponse, error) {
	var resp server.AppPlanResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/apps/plan", req, &resp)
	return resp, err
}

func (c *Client) ApplyApp(ctx context.Context, req server.AppApplyRequest) (store.Operation, bool, error) {
	return c.doMutationJSON(ctx, http.MethodPost, "/api/v1/apps/apply", req)
}

func (c *Client) PlanGitDeploy(ctx context.Context, req server.GitDeployPlanRequest) (server.GitDeployPlanResponse, error) {
	var resp server.GitDeployPlanResponse
	err := c.doJSONWithTimeout(ctx, gitPlanTimeout, http.MethodPost, "/api/v1/apps/git/plan", req, &resp)
	return resp, err
}

func (c *Client) GitDeploy(ctx context.Context, req server.GitDeployRequest) (store.Operation, bool, error) {
	return c.doMutationJSON(ctx, http.MethodPost, "/api/v1/apps/git/deploy", req)
}

func (c *Client) RebuildApp(ctx context.Context, ref model.AppRef, req server.RebuildAppRequest) (store.Operation, bool, error) {
	p := fmt.Sprintf("/api/v1/apps/%s/%s/%s/rebuild",
		url.PathEscape(ref.Project), url.PathEscape(ref.Environment), url.PathEscape(ref.Name))
	return c.doMutationJSON(ctx, http.MethodPost, p, req)
}

func (c *Client) PlanRemoveApp(ctx context.Context, ref model.AppRef) (server.AppRemovePlanResponse, error) {
	var resp server.AppRemovePlanResponse
	path := fmt.Sprintf("/api/v1/apps/%s/%s/%s/remove/plan",
		url.PathEscape(ref.Project), url.PathEscape(ref.Environment), url.PathEscape(ref.Name))
	err := c.doJSON(ctx, http.MethodPost, path, nil, &resp)
	if se, ok := errors.AsType[*StatusError](err); ok && se.StatusCode == http.StatusNotFound && se.Code == "no_app" {
		return server.AppRemovePlanResponse{}, orchestrator.ErrNoApp
	}
	return resp, err
}

func (c *Client) RemoveApp(ctx context.Context, ref model.AppRef, req server.AppRemoveRequest) (store.Operation, bool, error) {
	path := fmt.Sprintf("/api/v1/apps/%s/%s/%s",
		url.PathEscape(ref.Project), url.PathEscape(ref.Environment), url.PathEscape(ref.Name))
	return c.doMutationJSON(ctx, http.MethodDelete, path, req)
}

func (c *Client) ExportApp(ctx context.Context, ref model.AppRef) ([]byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, unaryTimeout)
	defer cancel()
	path := fmt.Sprintf("/api/v1/apps/%s/%s/%s/export",
		url.PathEscape(ref.Project), url.PathEscape(ref.Environment), url.PathEscape(ref.Name))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return nil, err
	}
	c.applyAuth(req)
	res, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		apiErr := decodeAPIError(res)
		if se, ok := errors.AsType[*StatusError](apiErr); ok && se.StatusCode == http.StatusNotFound && se.Code == "no_app" {
			return nil, orchestrator.ErrNoApp
		}
		return nil, apiErr
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxExportBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxExportBytes {
		return nil, fmt.Errorf("exported app.yaml exceeds maximum size of %d bytes", maxExportBytes)
	}
	return data, nil
}

func (c *Client) GetOperation(ctx context.Context, id string) (store.Operation, error) {
	var op store.Operation
	path := "/api/v1/operations/" + url.PathEscape(id)
	err := c.doJSON(ctx, http.MethodGet, path, nil, &op)
	return op, err
}

func (c *Client) doMutationJSON(ctx context.Context, method, path string, reqBody any) (store.Operation, bool, error) {
	reqCtx, cancel := context.WithTimeout(ctx, unaryTimeout)
	defer cancel()
	var body io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return store.Operation{}, false, err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(reqCtx, method, c.baseURL+path, body)
	if err != nil {
		return store.Operation{}, false, err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	c.applyAuth(req)
	res, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return store.Operation{}, false, context.Cause(ctx)
		}
		return store.Operation{}, false, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusAccepted && res.StatusCode != http.StatusOK {
		return store.Operation{}, false, decodeAPIError(res)
	}
	var op store.Operation
	if err := json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&op); err != nil {
		return store.Operation{}, false, err
	}
	return op, res.StatusCode == http.StatusOK, nil
}

func (c *Client) StreamOperationEvents(ctx context.Context, opID string, afterSeq int64, onEvent func(store.OperationEvent) error) error {
	lastSeq := afterSeq
	path := "/api/v1/operations/" + url.PathEscape(opID) + "/events"

	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Accept", "text/event-stream")
		if lastSeq > 0 {
			req.Header.Set("Last-Event-ID", strconv.FormatInt(lastSeq, 10))
		}
		c.applyAuth(req)

		res, err := c.http.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			if attempt >= maxSSEReconnects {
				return err
			}
			if err := sleepContext(ctx, sseReconnectInterval); err != nil {
				return err
			}
			continue
		}

		if res.StatusCode != http.StatusOK {
			apiErr := decodeAPIError(res)
			res.Body.Close()
			if isRetryableSSEStatus(res.StatusCode) && attempt < maxSSEReconnects {
				if err := sleepContext(ctx, sseReconnectInterval); err != nil {
					return err
				}
				continue
			}
			return apiErr
		}

		var timedOut atomic.Bool
		silenceTimer := time.AfterFunc(sseSilenceTimeout, func() {
			timedOut.Store(true)
			_ = res.Body.Close()
		})
		gotEvent, terminal, streamErr := readSSEEvents(res.Body, opID, &lastSeq, func() {
			silenceTimer.Reset(sseSilenceTimeout)
		}, onEvent)
		silenceTimer.Stop()
		res.Body.Close()
		if terminal {
			return nil
		}
		if timedOut.Load() {
			streamErr = errors.New("operation event stream stalled waiting for server keepalive")
		}
		if cbErr, ok := errors.AsType[sseCallbackError](streamErr); ok {
			return cbErr.err
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if gotEvent {
			attempt = 0
		}
		if attempt >= maxSSEReconnects {
			if streamErr != nil && !errors.Is(streamErr, io.EOF) {
				return streamErr
			}
			return errors.New("operation event stream ended before completion")
		}
		if err := sleepContext(ctx, sseReconnectInterval); err != nil {
			return err
		}
	}
}

func isRetryableSSEStatus(code int) bool {
	return code == http.StatusTooManyRequests || code == http.StatusBadGateway || code == http.StatusServiceUnavailable || code == http.StatusGatewayTimeout
}

type sseCallbackError struct{ err error }

func (e sseCallbackError) Error() string { return e.err.Error() }
func (e sseCallbackError) Unwrap() error { return e.err }

func readSSEEvents(r io.Reader, opID string, lastSeq *int64, onActivity func(), onEvent func(store.OperationEvent) error) (bool, bool, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64<<10), 4<<20)

	var (
		evID     string
		evType   string
		data     []string
		gotEvent bool
	)
	dispatch := func() (bool, error) {
		if evID == "" && evType == "" && len(data) == 0 {
			return false, nil
		}
		var seq int64
		hasID := false
		if evID != "" {
			if parsed, err := strconv.ParseInt(evID, 10, 64); err == nil {
				seq = parsed
				hasID = true
			}
		}
		payload := strings.Join(data, "\n")
		kind := evType
		evID, evType, data = "", "", nil

		if hasID && seq > 0 && seq <= *lastSeq {
			return isTerminalEventType(kind), nil
		}
		if hasID && seq > *lastSeq {
			*lastSeq = seq
		}
		gotEvent = true
		ev := store.OperationEvent{
			Seq:         seq,
			OperationID: opID,
			Type:        kind,
			PayloadJSON: payload,
		}
		if onEvent != nil {
			if err := onEvent(ev); err != nil {
				return false, sseCallbackError{err: err}
			}
		}
		return isTerminalEventType(kind), nil
	}

	for scanner.Scan() {
		if onActivity != nil {
			onActivity()
		}
		line := strings.TrimSuffix(scanner.Text(), "\r")
		if line == "" {
			done, err := dispatch()
			if err != nil {
				return gotEvent, false, err
			}
			if done {
				return gotEvent, true, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, val, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		val = strings.TrimPrefix(val, " ")
		switch field {
		case "id":
			evID = val
		case "event":
			evType = val
		case "data":
			data = append(data, val)
		}
	}
	if err := scanner.Err(); err != nil {
		return gotEvent, false, err
	}
	return gotEvent, false, nil
}

func isTerminalEventType(kind string) bool {
	return kind == "done" || kind == "error" || kind == "interrupted"
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-t.C:
		return nil
	}
}

func (c *Client) PushImage(ctx context.Context, repo string, layouts map[string]string, progress func(complete, total int64)) (string, error) {
	base, err := url.Parse(c.baseURL)
	if err != nil {
		return "", err
	}
	tr := c.http.Transport
	if tr == nil {
		tr = http.DefaultTransport
	}
	proxyTr := &ociProxyTransport{
		base:   base,
		client: c,
		rt:     tr,
	}
	return registry.PushWithTransport(ctx, layouts, registry.Name, repo, proxyTr, progress)
}

type ociProxyTransport struct {
	base   *url.URL
	client *Client
	rt     http.RoundTripper
}

func (t *ociProxyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL == nil {
		return nil, errors.New("missing request URL")
	}
	if req.URL.Host != "" && req.URL.Host != registry.Name && req.URL.Host != t.base.Host {
		return nil, fmt.Errorf("refusing unexpected registry redirect host %q", req.URL.Host)
	}
	out := req.Clone(req.Context())
	outURL := *req.URL
	outURL.Scheme = t.base.Scheme
	outURL.Host = t.base.Host
	switch {
	case outURL.Path == "/api/v1/registry/v2" || strings.HasPrefix(outURL.Path, "/api/v1/registry/v2/"):
	case outURL.Path == "/v2" || strings.HasPrefix(outURL.Path, "/v2/"):
		outURL.Path = "/api/v1/registry" + outURL.Path
		if outURL.RawPath != "" {
			outURL.RawPath = "/api/v1/registry" + outURL.RawPath
		}
	default:
		return nil, fmt.Errorf("refusing unexpected registry path %q", outURL.Path)
	}
	cleaned := path.Clean(outURL.Path)
	if cleaned != "/api/v1/registry/v2" && !strings.HasPrefix(cleaned, "/api/v1/registry/v2/") {
		return nil, fmt.Errorf("refusing unexpected registry path %q", outURL.Path)
	}
	if strings.Contains(strings.ToLower(outURL.RawPath), "%2e") || strings.Contains(strings.ToLower(outURL.RawPath), "%2f") {
		return nil, fmt.Errorf("refusing ambiguous registry path %q", outURL.RawPath)
	}
	out.URL = &outURL
	out.Host = t.base.Host
	if t.client != nil {
		out = out.WithContext(withClientAuth(out.Context()))
		if !t.client.hasTokenRefresher() {
			t.client.tokenMu.RLock()
			tok := t.client.token
			t.client.tokenMu.RUnlock()
			if tok != "" {
				out.Header.Set("Authorization", "Bearer "+tok)
			}
		}
	}
	return t.rt.RoundTrip(out)
}
