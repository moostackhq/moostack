package apiclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
)

func (c *Client) NodesOverview(ctx context.Context) (server.NodesOverviewResponse, error) {
	var resp server.NodesOverviewResponse
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/nodes", nil, &resp)
	return resp, err
}

func (c *Client) CreateJoinToken(ctx context.Context, req server.CreateJoinTokenRequest) (server.CreateJoinTokenResponse, error) {
	var resp server.CreateJoinTokenResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/nodes/join-tokens", req, &resp)
	return resp, err
}

func (c *Client) ListJoinTokens(ctx context.Context) ([]server.JoinTokenView, error) {
	var resp []server.JoinTokenView
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/nodes/join-tokens", nil, &resp)
	return resp, err
}

func (c *Client) RevokeJoinToken(ctx context.Context, id string) error {
	return c.doJSON(ctx, http.MethodDelete, "/api/v1/nodes/join-tokens/"+url.PathEscape(id), nil, nil)
}

func (c *Client) doJoinCallbackJSON(ctx context.Context, timeout time.Duration, method, path, joinSecret string, body, out any) error {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var r *bytes.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(raw)
	} else {
		r = bytes.NewReader(nil)
	}
	req, err := http.NewRequestWithContext(reqCtx, method, c.baseURL+path, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+joinSecret)
	res, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return decodeAPIError(res)
	}
	if out != nil {
		return json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(out)
	}
	return nil
}

func (c *Client) PrepareNodeJoin(ctx context.Context, id, joinSecret string, req server.PrepareNodeJoinRequest) (server.PrepareNodeJoinResponse, error) {
	var resp server.PrepareNodeJoinResponse
	err := c.doJoinCallbackJSON(ctx, 2*time.Minute, http.MethodPost, "/api/v1/nodes/join/"+url.PathEscape(id)+"/prepare", joinSecret, req, &resp)
	return resp, err
}

func (c *Client) CompleteNodeJoin(ctx context.Context, id, joinSecret string) (store.NodeRecord, error) {
	var rec store.NodeRecord
	err := c.doJoinCallbackJSON(ctx, 11*time.Minute, http.MethodPost, "/api/v1/nodes/join/"+url.PathEscape(id)+"/complete", joinSecret, nil, &rec)
	return rec, err
}

func (c *Client) CompleteNodeJoinStream(ctx context.Context, id, joinSecret string, onProgress func(orchestrator.Progress)) (store.NodeRecord, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 11*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, c.baseURL+"/api/v1/nodes/join/"+url.PathEscape(id)+"/complete", bytes.NewReader(nil))
	if err != nil {
		return store.NodeRecord{}, err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Authorization", "Bearer "+joinSecret)
	res, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return store.NodeRecord{}, context.Cause(ctx)
		}
		return store.NodeRecord{}, err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return store.NodeRecord{}, decodeAPIError(res)
	}
	if !strings.Contains(res.Header.Get("Content-Type"), "text/event-stream") {
		var rec store.NodeRecord
		if err := json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&rec); err != nil {
			return store.NodeRecord{}, err
		}
		return rec, nil
	}
	sc := bufio.NewScanner(res.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var (
		evType string
		data   strings.Builder
		rec    store.NodeRecord
		gotRec bool
	)
	dispatch := func() error {
		if evType == "" && data.Len() == 0 {
			return nil
		}
		payload := strings.TrimSpace(data.String())
		kind := evType
		evType = ""
		data.Reset()
		switch kind {
		case "progress":
			if onProgress != nil && payload != "" {
				var p server.ProgressEventPayload
				if json.Unmarshal([]byte(payload), &p) == nil {
					onProgress(orchestrator.Progress{
						Step:    p.Step,
						Item:    p.Item,
						State:   p.State,
						Outcome: p.Outcome,
					})
				}
			}
		case "done":
			if payload != "" {
				if err := json.Unmarshal([]byte(payload), &rec); err != nil {
					return err
				}
				gotRec = true
			}
		case "error":
			var e struct {
				Code  string `json:"code"`
				Error string `json:"error"`
			}
			_ = json.Unmarshal([]byte(payload), &e)
			msg := e.Error
			if msg == "" {
				msg = "node join failed"
			}
			if e.Code != "" {
				status := http.StatusInternalServerError
				switch e.Code {
				case "invalid_token":
					status = http.StatusUnauthorized
				case "invalid_request":
					status = http.StatusBadRequest
				case "join_failed", "conflict", "lock_held", "join_token_used":
					status = http.StatusConflict
				case "server_shutting_down":
					status = http.StatusServiceUnavailable
				}
				return &StatusError{StatusCode: status, Code: e.Code, Message: msg}
			}
			return errors.New(msg)
		}
		return nil
	}
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			if err := dispatch(); err != nil {
				return store.NodeRecord{}, err
			}
			continue
		}
		if v, ok := strings.CutPrefix(line, "event:"); ok {
			evType = strings.TrimSpace(v)
		} else if v, ok := strings.CutPrefix(line, "data:"); ok {
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.WriteString(strings.TrimSpace(v))
		}
	}
	if err := sc.Err(); err != nil {
		if gotRec {
			return rec, nil
		}
		if ctx.Err() != nil {
			return store.NodeRecord{}, context.Cause(ctx)
		}
		return store.NodeRecord{}, err
	}
	if err := dispatch(); err != nil {
		if gotRec {
			return rec, nil
		}
		return store.NodeRecord{}, err
	}
	if !gotRec {
		return store.NodeRecord{}, errors.New("join completion stream ended before result")
	}
	return rec, nil
}

func (c *Client) FailNodeJoin(ctx context.Context, id, joinSecret, reason string) error {
	return c.doJoinCallbackJSON(ctx, time.Minute, http.MethodPost, "/api/v1/nodes/join/"+url.PathEscape(id)+"/fail", joinSecret, server.FailNodeJoinRequest{Reason: reason}, nil)
}

func (c *Client) SyncNodeSSH(ctx context.Context, name string, req server.SyncNodeSSHRequest) error {
	return c.doJSON(ctx, http.MethodPut, "/api/v1/nodes/"+url.PathEscape(name)+"/ssh", req, nil)
}

func (c *Client) DrainNode(ctx context.Context, name string, req server.DrainNodeRequest) (store.Operation, bool, error) {
	return c.doMutationJSON(ctx, http.MethodPost, "/api/v1/nodes/"+url.PathEscape(name)+"/drain", req)
}

func (c *Client) BeginNodeUninstall(ctx context.Context, name string, req server.BeginNodeUninstallRequest) (server.BeginNodeUninstallResponse, error) {
	var resp server.BeginNodeUninstallResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/nodes/"+url.PathEscape(name)+"/begin-uninstall", req, &resp)
	return resp, err
}

func (c *Client) CancelNodeRemove(ctx context.Context, name string, req server.CancelNodeRemoveRequest) error {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/nodes/"+url.PathEscape(name)+"/cancel-remove", req, nil)
}

func (c *Client) RemoveNode(ctx context.Context, name string, req server.RemoveNodeRequest) (store.Operation, bool, error) {
	return c.doMutationJSON(ctx, http.MethodDelete, "/api/v1/nodes/"+url.PathEscape(name), req)
}
