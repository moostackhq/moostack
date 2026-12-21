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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
)

const clusterLockSilenceTimeout = 25 * time.Second

const (
	lockConfirmUnknown int32 = iota
	lockConfirmSupported
	lockConfirmUnsupported
)

type ClusterLock struct {
	client       *Client
	id           string
	cancel       context.CancelFunc
	body         io.ReadCloser
	done         chan struct{}
	lost         chan struct{}
	lostOnce     sync.Once
	confirmState atomic.Int32
	closed       atomic.Bool
	releasing    atomic.Bool
	closeOnce    sync.Once
	releaseOnce  sync.Once
}

func (l *ClusterLock) Lost() <-chan struct{} {
	if l == nil {
		return nil
	}
	return l.lost
}

func (l *ClusterLock) Confirm(ctx context.Context) error {
	if l == nil {
		return nil
	}
	select {
	case <-l.lost:
		return orchestrator.ErrLockLost
	case <-l.done:
		if !l.closed.Load() && !l.releasing.Load() {
			l.markLost()
		}
		return orchestrator.ErrLockLost
	default:
	}
	if l.closed.Load() || l.releasing.Load() || l.id == "" {
		return orchestrator.ErrLockLost
	}
	if l.confirmState.Load() == lockConfirmUnsupported {
		return nil
	}
	reqCtx, cancelReq := context.WithCancelCause(ctx)
	var streamLost atomic.Bool
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-l.lost:
			streamLost.Store(true)
			cancelReq(orchestrator.ErrLockLost)
		case <-l.done:
			streamLost.Store(true)
			cancelReq(orchestrator.ErrLockLost)
		case <-reqCtx.Done():
		}
	}()
	err := l.client.doJSON(reqCtx, http.MethodPost, "/api/v1/cluster/lock/"+url.PathEscape(l.id)+"/confirm", nil, nil)
	cancelReq(nil)
	<-watchDone
	if streamLost.Load() {
		if !l.closed.Load() && !l.releasing.Load() {
			l.markLost()
		}
		return orchestrator.ErrLockLost
	}
	if err != nil {
		if se, ok := errors.AsType[*StatusError](err); ok && se.Code == "lock_lost" {
			l.confirmState.Store(lockConfirmSupported)
			l.markLost()
			return orchestrator.ErrLockLost
		}
		select {
		case <-l.lost:
			return orchestrator.ErrLockLost
		case <-l.done:
			if !l.closed.Load() && !l.releasing.Load() {
				l.markLost()
			}
			return orchestrator.ErrLockLost
		default:
		}
		if orchestrator.IsLockLost(ctx, err) {
			return orchestrator.ErrLockLost
		}
		if se, ok := errors.AsType[*StatusError](err); ok && se.StatusCode == http.StatusNotFound && ctx.Err() == nil {
			if l.confirmState.CompareAndSwap(lockConfirmUnknown, lockConfirmUnsupported) {
				return nil
			}
		}
		return err
	}
	l.confirmState.Store(lockConfirmSupported)
	select {
	case <-l.lost:
		return orchestrator.ErrLockLost
	case <-l.done:
		if !l.closed.Load() && !l.releasing.Load() {
			l.markLost()
		}
		return orchestrator.ErrLockLost
	default:
	}
	if l.closed.Load() || l.releasing.Load() {
		return orchestrator.ErrLockLost
	}
	return nil
}

func (l *ClusterLock) markLost() {
	l.lostOnce.Do(func() {
		close(l.lost)
	})
}

func (l *ClusterLock) Close() {
	if l == nil {
		return
	}
	l.closeOnce.Do(func() {
		l.closed.Store(true)
		l.cancel()
		_ = l.body.Close()
		<-l.done
	})
}

func (l *ClusterLock) Release() {
	if l == nil {
		return
	}
	l.releaseOnce.Do(func() {
		l.releasing.Store(true)
		streamOpen := true
		select {
		case <-l.lost:
			streamOpen = false
		case <-l.done:
			streamOpen = false
		default:
		}
		if l.id != "" && !l.closed.Load() && streamOpen {
			relCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = l.client.doJSON(relCtx, http.MethodDelete, "/api/v1/cluster/lock/"+url.PathEscape(l.id), nil, nil)
			cancel()
		}
		l.Close()
	})
}

func (c *Client) AcquireClusterLock(ctx context.Context, kind string) (*ClusterLock, error) {
	bodyBytes, err := json.Marshal(server.ClusterLockRequest{Kind: kind})
	if err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	lockCtx, cancelLock := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(lockCtx, http.MethodPost, c.baseURL+"/api/v1/cluster/lock", bytes.NewReader(bodyBytes))
	if err != nil {
		cancelLock()
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	c.applyAuth(req)

	var (
		timerMu       sync.Mutex
		handshakeDone bool
		timedOut      bool
	)
	stopCallerCancel := context.AfterFunc(ctx, func() {
		timerMu.Lock()
		done := handshakeDone
		timerMu.Unlock()
		if !done {
			cancelLock()
		}
	})
	handshakeTimer := time.AfterFunc(unaryTimeout, func() {
		timerMu.Lock()
		if handshakeDone {
			timerMu.Unlock()
			return
		}
		timedOut = true
		timerMu.Unlock()
		cancelLock()
	})
	finishHandshake := func() bool {
		timerMu.Lock()
		handshakeDone = true
		wasTimedOut := timedOut
		timerMu.Unlock()
		stopCallerCancel()
		handshakeTimer.Stop()
		return wasTimedOut
	}

	res, err := c.http.Do(req)
	if err != nil {
		wasTimedOut := finishHandshake()
		cancelLock()
		if wasTimedOut {
			return nil, context.DeadlineExceeded
		}
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, err
	}
	if res.StatusCode != http.StatusOK {
		apiErr := decodeAPIError(res)
		wasTimedOut := finishHandshake()
		_ = res.Body.Close()
		cancelLock()
		if wasTimedOut {
			return nil, context.DeadlineExceeded
		}
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, apiErr
	}

	sc := bufio.NewScanner(res.Body)
	var (
		evType          string
		dataLine        string
		holdID          string
		confirmAdvert   bool
		acquired        bool
	)
	for sc.Scan() {
		line := strings.TrimSuffix(sc.Text(), "\r")
		if line == "" {
			if evType == "acquired" {
				var payload struct {
					ID      string `json:"id"`
					Confirm bool   `json:"confirm"`
				}
				if dataLine != "" && json.Unmarshal([]byte(dataLine), &payload) == nil && strings.TrimSpace(payload.ID) != "" {
					holdID = strings.TrimSpace(payload.ID)
					confirmAdvert = payload.Confirm
					acquired = true
				}
				break
			}
			evType = ""
			dataLine = ""
			continue
		}
		if v, ok := strings.CutPrefix(line, "event:"); ok {
			evType = strings.TrimSpace(strings.TrimPrefix(v, " "))
		} else if v, ok := strings.CutPrefix(line, "data:"); ok {
			dataLine = strings.TrimSpace(strings.TrimPrefix(v, " "))
		}
	}
	wasTimedOut := finishHandshake()
	if !acquired || holdID == "" || wasTimedOut || ctx.Err() != nil {
		_ = res.Body.Close()
		cancelLock()
		if wasTimedOut {
			return nil, context.DeadlineExceeded
		}
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		if serr := sc.Err(); serr != nil {
			return nil, serr
		}
		return nil, errors.New("cluster lock stream closed before lock was acquired")
	}

	silence := c.lockSilenceTimeout
	if silence <= 0 {
		silence = clusterLockSilenceTimeout
	}
	done := make(chan struct{})
	lock := &ClusterLock{
		client: c,
		id:     holdID,
		cancel: cancelLock,
		body:   res.Body,
		done:   done,
		lost:   make(chan struct{}),
	}
	if confirmAdvert {
		lock.confirmState.Store(lockConfirmSupported)
	}
	go func() {
		defer close(done)
		silenceTimer := time.AfterFunc(silence, func() {
			cancelLock()
			_ = res.Body.Close()
		})
		defer silenceTimer.Stop()
		buf := make([]byte, 256)
		for {
			n, rerr := res.Body.Read(buf)
			if n > 0 {
				silenceTimer.Reset(silence)
			}
			if rerr != nil {
				break
			}
		}
		if !lock.closed.Load() && !lock.releasing.Load() {
			lock.markLost()
		}
	}()
	return lock, nil
}

func (c *Client) BootstrapCluster(ctx context.Context, req server.BootstrapClusterRequest) error {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/cluster/bootstrap", req, nil)
}

func (c *Client) AcquireUpgradeLock(ctx context.Context, kind string, ttl time.Duration) (server.UpgradeLockResponse, error) {
	var resp server.UpgradeLockResponse
	req := server.UpgradeLockRequest{Kind: kind}
	if ttl > 0 {
		req.TTLSeconds = int(ttl.Seconds())
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/cluster/upgrade-lock", req, &resp)
	return resp, err
}

func (c *Client) RenewUpgradeLock(ctx context.Context, opID, token string, ttl time.Duration) (server.UpgradeLockResponse, error) {
	var resp server.UpgradeLockResponse
	req := server.UpgradeLockTokenRequest{Token: token}
	if ttl > 0 {
		req.TTLSeconds = int(ttl.Seconds())
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/cluster/upgrade-lock/"+url.PathEscape(opID)+"/renew", req, &resp)
	return resp, err
}

func (c *Client) ReleaseUpgradeLock(ctx context.Context, opID, token string, status store.OperationStatus, errMsg string) error {
	req := server.UpgradeLockReleaseRequest{
		Token:  token,
		Status: status,
		Error:  errMsg,
	}
	return c.doJSON(ctx, http.MethodDelete, "/api/v1/cluster/upgrade-lock/"+url.PathEscape(opID), req, nil)
}

func (c *Client) ClusterStateSnapshot(ctx context.Context) (server.ClusterStateSnapshotResponse, error) {
	var resp server.ClusterStateSnapshotResponse
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/cluster/state", nil, &resp)
	return resp, err
}

func (c *Client) PlanCluster(ctx context.Context, req server.ClusterPlanRequest) (server.ClusterPlanResponse, error) {
	var resp server.ClusterPlanResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/cluster/plan", req, &resp)
	return resp, err
}

func (c *Client) ApplyCluster(ctx context.Context, req server.ClusterApplyRequest) (store.Operation, bool, error) {
	return c.doMutationJSON(ctx, http.MethodPost, "/api/v1/cluster/apply", req)
}

func (c *Client) ReportDomainReady(ctx context.Context, opID string, req server.DomainReadyRequest) error {
	opID = strings.TrimSpace(opID)
	if opID == "" || opID == "." || opID == ".." || strings.ContainsAny(opID, "/\\") {
		return fmt.Errorf("invalid operation id %q", opID)
	}
	return c.doJSON(ctx, http.MethodPost, "/api/v1/operations/"+url.PathEscape(opID)+"/domain-ready", req, nil)
}

func (c *Client) ExportCluster(ctx context.Context) ([]byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, unaryTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, c.baseURL+"/api/v1/cluster/export", nil)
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
		return nil, decodeAPIError(res)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxExportBytes+1))
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if len(data) > maxExportBytes {
		return nil, fmt.Errorf("exported cluster.yaml exceeds maximum size of %d bytes", maxExportBytes)
	}
	return data, nil
}
