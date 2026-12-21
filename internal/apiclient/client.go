package apiclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/server"
)

const (
	unaryTimeout               = 30 * time.Second
	dialTimeout                = 5 * time.Second
	execClientPingPeriod       = 15 * time.Second
	execClientSilenceWait      = 45 * time.Second
	defaultTokenRefreshPeriod  = 10 * time.Minute
	defaultTokenRefreshTimeout = 30 * time.Second
)

func noRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

type StatusError struct {
	StatusCode int
	Code       string
	Message    string
	Volumes    []string
}

func (e *StatusError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("server returned HTTP %d", e.StatusCode)
}

type Client struct {
	baseURL            string
	tokenMu            sync.RWMutex
	token              string
	tokenGen           uint64
	tokenIssuedAt      time.Time
	refreshMu          sync.Mutex
	tokenRefresher     func(context.Context) (string, error)
	tokenRefreshPeriod time.Duration
	now                func() time.Time
	http               *http.Client
	wsDialer           *websocket.Dialer
	lockSilenceTimeout time.Duration
}

// SetTokenRefresher installs a callback used to mint a fresh bearer token
// proactively before the short-lived token TTL expires and reactively on HTTP 401.
func (c *Client) SetTokenRefresher(fn func(context.Context) (string, error)) {
	c.SetTokenRefresherWithPeriod(fn, defaultTokenRefreshPeriod)
}

// SetTokenRefresherWithPeriod installs a token refresher with a custom proactive
// refresh interval. A non-positive period disables proactive refresh while keeping
// reactive 401 refresh enabled.
func (c *Client) SetTokenRefresherWithPeriod(fn func(context.Context) (string, error), period time.Duration) {
	c.refreshMu.Lock()
	c.tokenMu.Lock()
	c.tokenRefresher = fn
	c.tokenRefreshPeriod = period
	if c.tokenIssuedAt.IsZero() {
		c.tokenIssuedAt = c.nowTime()
	}
	c.tokenMu.Unlock()
	c.refreshMu.Unlock()
}

func (c *Client) nowTime() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *Client) currentToken(ctx context.Context) (string, uint64) {
	c.tokenMu.RLock()
	tok := c.token
	gen := c.tokenGen
	issued := c.tokenIssuedAt
	refresher := c.tokenRefresher
	period := c.tokenRefreshPeriod
	c.tokenMu.RUnlock()

	if refresher != nil && period > 0 && !issued.IsZero() && c.nowTime().Sub(issued) >= period {
		if refreshed, newGen, err := c.refreshToken(ctx, gen); err == nil {
			return refreshed, newGen
		}
	}
	return tok, gen
}

func (c *Client) refreshToken(ctx context.Context, failedGen uint64) (string, uint64, error) {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()

	c.tokenMu.RLock()
	curTok := c.token
	curGen := c.tokenGen
	refresher := c.tokenRefresher
	c.tokenMu.RUnlock()

	if refresher == nil {
		return curTok, curGen, errors.New("no token refresher configured")
	}
	if curGen != failedGen {
		return curTok, curGen, nil
	}

	rctx, cancel := context.WithTimeout(ctx, defaultTokenRefreshTimeout)
	defer cancel()
	newTok, err := refresher(rctx)
	if err != nil {
		return "", curGen, err
	}
	newTok = strings.TrimSpace(newTok)
	if newTok == "" {
		return "", curGen, errors.New("token refresher returned empty token")
	}

	c.tokenMu.Lock()
	c.token = newTok
	c.tokenGen++
	c.tokenIssuedAt = c.nowTime()
	newGen := c.tokenGen
	c.tokenMu.Unlock()
	return newTok, newGen, nil
}

type clientAuthContextKey struct{}

func withClientAuth(ctx context.Context) context.Context {
	return context.WithValue(ctx, clientAuthContextKey{}, true)
}

func usesClientAuth(ctx context.Context) bool {
	v, _ := ctx.Value(clientAuthContextKey{}).(bool)
	return v
}

func (c *Client) hasTokenRefresher() bool {
	c.tokenMu.RLock()
	defer c.tokenMu.RUnlock()
	return c.tokenRefresher != nil
}

type authRefreshTransport struct {
	client *Client
	base   http.RoundTripper
}

func (t *authRefreshTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	if !usesClientAuth(req.Context()) && req.Header.Get("Authorization") != "" {
		return base.RoundTrip(req)
	}
	tok, gen := t.client.currentToken(req.Context())
	out := req.Clone(req.Context())
	if tok != "" {
		out.Header.Set("Authorization", "Bearer "+tok)
	}
	res, err := base.RoundTrip(out)
	if err != nil || res.StatusCode != http.StatusUnauthorized {
		return res, err
	}

	if !t.client.hasTokenRefresher() {
		return res, nil
	}
	if req.Body != nil && req.Body != http.NoBody && req.GetBody == nil {
		return res, nil
	}

	newTok, _, rerr := t.client.refreshToken(req.Context(), gen)
	if rerr != nil {
		return res, nil
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	_ = res.Body.Close()

	retryReq := req.Clone(req.Context())
	if req.Body != nil && req.Body != http.NoBody {
		body, berr := req.GetBody()
		if berr != nil {
			return nil, berr
		}
		retryReq.Body = body
	}
	retryReq.Header.Set("Authorization", "Bearer "+newTok)
	return base.RoundTrip(retryReq)
}

func NewDirect(baseURL, token, certPin string) (*Client, error) {
	norm, err := NormalizeURL(baseURL)
	if err != nil {
		return nil, err
	}
	var tlsCfg *tls.Config
	if certPin != "" {
		verify, err := VerifyPinnedCert(certPin)
		if err != nil {
			return nil, err
		}
		tlsCfg = &tls.Config{
			InsecureSkipVerify: true,
			VerifyConnection:   verify,
		}
	}
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		TLSClientConfig:     tlsCfg,
		TLSHandshakeTimeout: 10 * time.Second,
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	}
	return &Client{
		baseURL: norm,
		token:   token,
		http: &http.Client{
			Transport:     transport,
			CheckRedirect: noRedirect,
		},
		wsDialer: &websocket.Dialer{
			Proxy:            http.ProxyFromEnvironment,
			TLSClientConfig:  tlsCfg,
			HandshakeTimeout: 15 * time.Second,
			Subprotocols:     []string{server.ExecSubprotocol},
		},
	}, nil
}

type connTimeoutError struct{}

func (connTimeoutError) Error() string   { return "i/o timeout" }
func (connTimeoutError) Timeout() bool   { return true }
func (connTimeoutError) Temporary() bool { return true }

type deadlineConn struct {
	net.Conn
	mu            sync.Mutex
	readDeadline  time.Time
	writeDeadline time.Time
	inRead        bool
	inWrite       bool
	readTimer     *time.Timer
	writeTimer    *time.Timer
	readGen       uint64
	writeGen      uint64
	closed        bool
	timedOut      bool
}

func newDeadlineConn(c net.Conn) *deadlineConn {
	return &deadlineConn{Conn: c}
}

func (c *deadlineConn) expireRead(gen uint64) {
	c.mu.Lock()
	if c.closed || !c.inRead || c.readGen != gen {
		c.mu.Unlock()
		return
	}
	c.timedOut = true
	c.closed = true
	if c.writeTimer != nil {
		c.writeTimer.Stop()
		c.writeTimer = nil
	}
	c.mu.Unlock()
	_ = c.Conn.Close()
}

func (c *deadlineConn) expireWrite(gen uint64) {
	c.mu.Lock()
	if c.closed || !c.inWrite || c.writeGen != gen {
		c.mu.Unlock()
		return
	}
	c.timedOut = true
	c.closed = true
	if c.readTimer != nil {
		c.readTimer.Stop()
		c.readTimer = nil
	}
	c.mu.Unlock()
	_ = c.Conn.Close()
}

func (c *deadlineConn) armReadLocked() bool {
	if c.readTimer != nil {
		c.readTimer.Stop()
		c.readTimer = nil
	}
	c.readGen++
	if !c.inRead || c.readDeadline.IsZero() || c.closed {
		return false
	}
	d := time.Until(c.readDeadline)
	if d <= 0 {
		c.timedOut = true
		c.closed = true
		return true
	}
	gen := c.readGen
	c.readTimer = time.AfterFunc(d, func() { c.expireRead(gen) })
	return false
}

func (c *deadlineConn) armWriteLocked() bool {
	if c.writeTimer != nil {
		c.writeTimer.Stop()
		c.writeTimer = nil
	}
	c.writeGen++
	if !c.inWrite || c.writeDeadline.IsZero() || c.closed {
		return false
	}
	d := time.Until(c.writeDeadline)
	if d <= 0 {
		c.timedOut = true
		c.closed = true
		return true
	}
	gen := c.writeGen
	c.writeTimer = time.AfterFunc(d, func() { c.expireWrite(gen) })
	return false
}

func (c *deadlineConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.writeDeadline = t
	closeNow := c.armReadLocked() || c.armWriteLocked()
	c.mu.Unlock()
	if closeNow {
		_ = c.Conn.Close()
	}
	return nil
}

func (c *deadlineConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	closeNow := c.armReadLocked()
	c.mu.Unlock()
	if closeNow {
		_ = c.Conn.Close()
	}
	return nil
}

func (c *deadlineConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadline = t
	closeNow := c.armWriteLocked()
	c.mu.Unlock()
	if closeNow {
		_ = c.Conn.Close()
	}
	return nil
}

func (c *deadlineConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	if !c.readDeadline.IsZero() && !time.Now().Before(c.readDeadline) {
		c.mu.Unlock()
		return 0, connTimeoutError{}
	}
	c.inRead = true
	closeNow := c.armReadLocked()
	c.mu.Unlock()
	if closeNow {
		_ = c.Conn.Close()
		return 0, connTimeoutError{}
	}
	n, err := c.Conn.Read(p)
	c.mu.Lock()
	c.inRead = false
	c.readGen++
	if c.readTimer != nil {
		c.readTimer.Stop()
		c.readTimer = nil
	}
	to := c.timedOut
	c.mu.Unlock()
	if err != nil && to {
		return n, connTimeoutError{}
	}
	return n, err
}

func (c *deadlineConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	if !c.writeDeadline.IsZero() && !time.Now().Before(c.writeDeadline) {
		c.mu.Unlock()
		return 0, connTimeoutError{}
	}
	c.inWrite = true
	closeNow := c.armWriteLocked()
	c.mu.Unlock()
	if closeNow {
		_ = c.Conn.Close()
		return 0, connTimeoutError{}
	}
	n, err := c.Conn.Write(p)
	c.mu.Lock()
	c.inWrite = false
	c.writeGen++
	if c.writeTimer != nil {
		c.writeTimer.Stop()
		c.writeTimer = nil
	}
	to := c.timedOut
	c.mu.Unlock()
	if err != nil && to {
		return n, connTimeoutError{}
	}
	return n, err
}

func (c *deadlineConn) Close() error {
	c.mu.Lock()
	c.closed = true
	c.readGen++
	c.writeGen++
	if c.readTimer != nil {
		c.readTimer.Stop()
		c.readTimer = nil
	}
	if c.writeTimer != nil {
		c.writeTimer.Stop()
		c.writeTimer = nil
	}
	c.mu.Unlock()
	return c.Conn.Close()
}

func NewSSH(baseURL string, dialTCP func(ctx context.Context, addr string) (net.Conn, error), dialAddrs []netip.Addr, token string) (*Client, error) {
	norm, err := NormalizeURL(baseURL)
	if err != nil {
		return nil, err
	}
	if dialTCP == nil {
		return nil, errors.New("SSH dialer is nil")
	}
	tlsCfg := &tls.Config{InsecureSkipVerify: true}
	netDial := func(ctx context.Context, _, addr string) (net.Conn, error) {
		if len(dialAddrs) == 0 {
			conn, err := dialTCP(ctx, addr)
			if err != nil {
				return nil, err
			}
			return newDeadlineConn(conn), nil
		}
		var lastErr error
		for _, a := range dialAddrs {
			if !a.IsValid() {
				continue
			}
			dctx, cancel := context.WithTimeout(ctx, dialTimeout)
			conn, err := dialTCP(dctx, netip.AddrPortFrom(a, 443).String())
			cancel()
			if err == nil {
				return newDeadlineConn(conn), nil
			}
			lastErr = err
		}
		if lastErr == nil {
			return nil, errors.New("no control plane addresses available")
		}
		return nil, lastErr
	}
	transport := &http.Transport{
		DialContext:         netDial,
		TLSClientConfig:     tlsCfg,
		TLSHandshakeTimeout: 10 * time.Second,
		Proxy:               func(*http.Request) (*url.URL, error) { return nil, nil },
		DisableKeepAlives:   false,
	}
	c := &Client{
		baseURL:       norm,
		token:         token,
		tokenIssuedAt: time.Now(),
		wsDialer: &websocket.Dialer{
			NetDialContext:   netDial,
			TLSClientConfig:  tlsCfg,
			Proxy:            func(*http.Request) (*url.URL, error) { return nil, nil },
			HandshakeTimeout: 15 * time.Second,
			Subprotocols:     []string{server.ExecSubprotocol},
		},
	}
	c.http = &http.Client{
		Transport:     &authRefreshTransport{client: c, base: transport},
		CheckRedirect: noRedirect,
	}
	return c, nil
}

func NewWithHTTPClient(baseURL, token string, httpClient *http.Client, wsDialer *websocket.Dialer) (*Client, error) {
	norm, err := normalizeURL(baseURL, true)
	if err != nil {
		return nil, err
	}
	if httpClient == nil {
		httpClient = &http.Client{CheckRedirect: noRedirect}
	}
	if wsDialer == nil {
		wsDialer = &websocket.Dialer{
			HandshakeTimeout: 15 * time.Second,
			Subprotocols:     []string{server.ExecSubprotocol},
		}
	}
	c := &Client{
		baseURL:       norm,
		token:         token,
		tokenIssuedAt: time.Now(),
		wsDialer:      wsDialer,
	}
	cloned := *httpClient
	cloned.Transport = &authRefreshTransport{client: c, base: httpClient.Transport}
	c.http = &cloned
	return c, nil
}

func ProbeCertPin(ctx context.Context, baseURL string) (string, error) {
	norm, err := NormalizeURL(baseURL)
	if err != nil {
		return "", err
	}
	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	var pin string
	tr := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		TLSHandshakeTimeout: 10 * time.Second,
		DialContext: (&net.Dialer{
			Timeout: 10 * time.Second,
		}).DialContext,
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: true,
			VerifyConnection: func(state tls.ConnectionState) error {
				if len(state.PeerCertificates) == 0 {
					return errors.New("server presented no TLS certificate")
				}
				pin = CertFingerprint(state.PeerCertificates[0])
				return nil
			},
		},
	}
	defer tr.CloseIdleConnections()

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, norm+"/api/v1/healthz", nil)
	if err != nil {
		return "", err
	}
	res, err := (&http.Client{Transport: tr, CheckRedirect: noRedirect}).Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return "", context.Cause(ctx)
		}
		if pin != "" {
			return pin, nil
		}
		return "", fmt.Errorf("connecting to %s: %w", norm, err)
	}
	io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	res.Body.Close()
	if pin == "" {
		return "", errors.New("connection did not use TLS")
	}
	return pin, nil
}

func (c *Client) Login(ctx context.Context, req server.LoginRequest) (server.LoginResponse, error) {
	var resp server.LoginResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/auth/login", req, &resp)
	return resp, err
}

func (c *Client) ClusterStatus(ctx context.Context) (server.ClusterStatusResponse, error) {
	var resp server.ClusterStatusResponse
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/cluster/status", nil, &resp)
	return resp, err
}

func (c *Client) Nodes(ctx context.Context) ([]model.NodeState, error) {
	var resp []model.NodeState
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/cluster/nodes", nil, &resp)
	return resp, err
}

func (c *Client) Apps(ctx context.Context) ([]model.AppState, error) {
	var resp []model.AppState
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/apps", nil, &resp)
	return resp, err
}

func (c *Client) App(ctx context.Context, ref model.AppRef) (server.AppDetailResponse, error) {
	var resp server.AppDetailResponse
	path := fmt.Sprintf("/api/v1/apps/%s/%s/%s", url.PathEscape(ref.Project), url.PathEscape(ref.Environment), url.PathEscape(ref.Name))
	err := c.doJSON(ctx, http.MethodGet, path, nil, &resp)
	if se, ok := errors.AsType[*StatusError](err); ok && se.StatusCode == http.StatusNotFound && se.Code == "no_app" {
		return server.AppDetailResponse{}, orchestrator.ErrNoApp
	}
	return resp, err
}

func (c *Client) Logs(ctx context.Context, ref model.AppRef, o orchestrator.LogOptions, w io.Writer) error {
	q := url.Values{}
	q.Set("tail", strconv.Itoa(o.Tail))
	if o.Follow {
		q.Set("follow", "true")
	}
	path := fmt.Sprintf("/api/v1/apps/%s/%s/%s/logs?%s",
		url.PathEscape(ref.Project), url.PathEscape(ref.Environment), url.PathEscape(ref.Name), q.Encode())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return err
	}
	c.applyAuth(req)
	res, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		apiErr := decodeAPIError(res)
		if se, ok := errors.AsType[*StatusError](apiErr); ok {
			switch se.Code {
			case "no_app":
				return orchestrator.ErrNoApp
			case "no_replicas":
				return orchestrator.ErrNoReplicas
			}
		}
		return apiErr
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	buf := make([]byte, 32*1024)
	for {
		n, rerr := res.Body.Read(buf)
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return werr
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return nil
			}
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			return rerr
		}
	}
}

func dialWebSocket(ctx context.Context, base *websocket.Dialer, wsURL string, headers http.Header) (*websocket.Conn, *http.Response, error) {
	d := *base
	origDial := d.NetDialContext
	if origDial == nil {
		origDial = (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	}
	var (
		handshakeCtx    context.Context
		cancelHandshake context.CancelFunc
	)
	if d.HandshakeTimeout > 0 {
		handshakeCtx, cancelHandshake = context.WithTimeout(ctx, d.HandshakeTimeout)
	} else {
		handshakeCtx, cancelHandshake = context.WithCancel(ctx)
	}
	defer cancelHandshake()

	var (
		mu       sync.Mutex
		stopList []func() bool
	)
	d.NetDialContext = func(dctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := origDial(dctx, network, addr)
		if err != nil {
			return nil, err
		}
		stop := context.AfterFunc(handshakeCtx, func() { _ = conn.Close() })
		mu.Lock()
		stopList = append(stopList, stop)
		mu.Unlock()
		return conn, nil
	}
	conn, res, err := d.DialContext(handshakeCtx, wsURL, headers)
	mu.Lock()
	for _, stop := range stopList {
		stop()
	}
	mu.Unlock()
	return conn, res, err
}

func (c *Client) Exec(ctx context.Context, ref model.AppRef, o orchestrator.ExecOptions) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if len(o.Command) == 0 {
		return errors.New("exec requires a command")
	}
	q := url.Values{}
	for _, arg := range o.Command {
		q.Add("command", arg)
	}
	if o.Container != "" {
		q.Set("container", o.Container)
	}
	if o.Instance != "" {
		q.Set("instance", o.Instance)
	}
	if o.TTY {
		q.Set("tty", "true")
	}
	if o.Resize != nil {
		q.Set("resize", "true")
	} else {
		q.Set("resize", "false")
	}
	if o.Stdin == nil {
		q.Set("stdin", "false")
	}

	wsBase := c.baseURL
	switch {
	case strings.HasPrefix(wsBase, "https://"):
		wsBase = "wss://" + strings.TrimPrefix(wsBase, "https://")
	case strings.HasPrefix(wsBase, "http://"):
		wsBase = "ws://" + strings.TrimPrefix(wsBase, "http://")
	}
	wsURL := fmt.Sprintf("%s/api/v1/apps/%s/%s/%s/exec?%s",
		wsBase, url.PathEscape(ref.Project), url.PathEscape(ref.Environment), url.PathEscape(ref.Name), q.Encode())

	tok, gen := c.currentToken(ctx)
	headers := http.Header{}
	if tok != "" {
		headers.Set("Authorization", "Bearer "+tok)
	}
	conn, res, err := dialWebSocket(ctx, c.wsDialer, wsURL, headers)
	if err != nil && res != nil && res.StatusCode == http.StatusUnauthorized {
		if newTok, _, rerr := c.refreshToken(ctx, gen); rerr == nil {
			_ = res.Body.Close()
			headers.Set("Authorization", "Bearer "+newTok)
			conn, res, err = dialWebSocket(ctx, c.wsDialer, wsURL, headers)
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if res != nil {
			defer res.Body.Close()
			return decodeAPIError(res)
		}
		return err
	}
	defer conn.Close()

	sessionCtx, cancelSession := context.WithCancel(ctx)
	defer cancelSession()

	stopClose := context.AfterFunc(sessionCtx, func() {
		_ = conn.Close()
	})
	defer stopClose()

	var (
		writeMu  sync.Mutex
		timedOut atomic.Bool
	)
	writeFrame := func(channel byte, payload []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(15 * time.Second))
		msg := make([]byte, 1+len(payload))
		msg[0] = channel
		copy(msg[1:], payload)
		return conn.WriteMessage(websocket.BinaryMessage, msg)
	}

	activity := make(chan struct{}, 1)
	touchActivity := func() {
		select {
		case activity <- struct{}{}:
		default:
		}
	}
	conn.SetPingHandler(func(appData string) error {
		touchActivity()
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		return conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(10*time.Second))
	})
	conn.SetPongHandler(func(string) error {
		touchActivity()
		return nil
	})

	keepaliveDone := make(chan struct{})
	go func() {
		defer close(keepaliveDone)
		ping := time.NewTicker(execClientPingPeriod)
		defer ping.Stop()
		silence := time.NewTimer(execClientSilenceWait)
		defer silence.Stop()
		for {
			select {
			case <-sessionCtx.Done():
				return
			case <-activity:
				if !silence.Stop() {
					select {
					case <-silence.C:
					default:
					}
				}
				silence.Reset(execClientSilenceWait)
			case <-ping.C:
				writeMu.Lock()
				_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
				perr := conn.WriteMessage(websocket.PingMessage, nil)
				writeMu.Unlock()
				if perr != nil {
					if ne, ok := perr.(net.Error); ok && ne.Timeout() {
						timedOut.Store(true)
					}
					_ = conn.Close()
					cancelSession()
					return
				}
			case <-silence.C:
				timedOut.Store(true)
				_ = conn.Close()
				return
			}
		}
	}()

	var readyOnce sync.Once
	var readyErr error
	notifyReady := func() error {
		readyOnce.Do(func() {
			if o.Ready != nil {
				readyErr = o.Ready()
			}
		})
		return readyErr
	}

	var pumpStarted sync.Once
	var waitStdin = func() {}
	startPumps := func() {
		pumpStarted.Do(func() {
			if o.Resize != nil {
				for {
					select {
					case sz, ok := <-o.Resize:
						if !ok {
							goto doneInitialResize
						}
						if b, err := json.Marshal(server.ExecResizeFrame{Width: sz.Width, Height: sz.Height}); err == nil {
							_ = writeFrame(server.ExecChannelResize, b)
						}
					default:
						goto doneInitialResize
					}
				}
			doneInitialResize:
				go func() {
					for {
						select {
						case <-sessionCtx.Done():
							return
						case sz, ok := <-o.Resize:
							if !ok {
								return
							}
							b, err := json.Marshal(server.ExecResizeFrame{Width: sz.Width, Height: sz.Height})
							if err != nil {
								continue
							}
							if err := writeFrame(server.ExecChannelResize, b); err != nil {
								return
							}
						}
					}
				}()
			}
			if o.Stdin != nil {
				waitStdin = pumpExecStdin(
					sessionCtx,
					o.Stdin,
					func(p []byte) error { return writeFrame(server.ExecChannelStdin, p) },
					func() { _ = writeFrame(server.ExecChannelStdinEOF, nil) },
				)
			}
		})
	}
	defer func() {
		cancelSession()
		<-keepaliveDone
		waitStdin()
	}()

	var statusFrame *server.ExecStatusFrame
	for {
		mt, data, err := conn.ReadMessage()
		if err != nil {
			if statusFrame != nil {
				break
			}
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			if timedOut.Load() {
				return errors.New("connection timed out before the command finished")
			}
			return errors.New("connection ended before the command finished")
		}
		touchActivity()
		if mt != websocket.BinaryMessage || len(data) == 0 {
			continue
		}
		switch data[0] {
		case server.ExecChannelReady:
			if err := notifyReady(); err != nil {
				return err
			}
			startPumps()
			_ = writeFrame(server.ExecChannelReady, nil)
		case server.ExecChannelStdout:
			if err := notifyReady(); err != nil {
				return err
			}
			startPumps()
			if o.Stdout != nil && len(data) > 1 {
				if _, err := o.Stdout.Write(data[1:]); err != nil {
					return err
				}
			}
		case server.ExecChannelStderr:
			if err := notifyReady(); err != nil {
				return err
			}
			startPumps()
			if o.Stderr != nil && len(data) > 1 {
				if _, err := o.Stderr.Write(data[1:]); err != nil {
					return err
				}
			}
		case server.ExecChannelStatus:
			var sf server.ExecStatusFrame
			if err := json.Unmarshal(data[1:], &sf); err != nil {
				return fmt.Errorf("decoding exec status: %w", err)
			}
			statusFrame = &sf
		}
	}

	if statusFrame == nil {
		if timedOut.Load() {
			return errors.New("connection timed out before the command finished")
		}
		return errors.New("connection ended before the command finished")
	}
	return decodeExecStatus(*statusFrame)
}

func decodeExecStatus(sf server.ExecStatusFrame) error {
	if sf.Kind == "" {
		if sf.Code != 0 {
			return &orchestrator.ExitError{Code: sf.Code}
		}
		if sf.Error != "" {
			return errors.New(sf.Error)
		}
		return nil
	}
	switch sf.Kind {
	case "epipe":
		return syscall.EPIPE
	case "enospc":
		return syscall.ENOSPC
	case "no_app":
		return orchestrator.ErrNoApp
	case "no_containers":
		return orchestrator.ErrNoContainers
	case "no_container":
		return orchestrator.ErrNoContainer
	case "no_running_replicas":
		return &orchestrator.NoRunningReplicasError{Container: sf.Container}
	case "ambiguous_container":
		return &orchestrator.AmbiguousContainerError{Containers: sf.Containers}
	case "unknown_container":
		return &orchestrator.UnknownContainerError{Container: sf.Container, Containers: sf.Containers}
	case "instance_error":
		var reason orchestrator.InstanceErrorReason
		switch sf.Reason {
		case "not_found":
			reason = orchestrator.InstanceNotFound
		case "is_cron":
			reason = orchestrator.InstanceIsCron
		case "terminating":
			reason = orchestrator.InstanceTerminating
		case "not_running":
			reason = orchestrator.InstanceNotRunning
		case "container_mismatch":
			reason = orchestrator.InstanceContainerMismatch
		}
		return &orchestrator.InstanceError{
			Instance:        sf.Instance,
			Container:       sf.Container,
			ActualContainer: sf.ActualContainer,
			Reason:          reason,
		}
	default:
		if sf.Error != "" {
			return errors.New(sf.Error)
		}
		return errors.New("exec failed")
	}
}

func (c *Client) doJSON(ctx context.Context, method, path string, reqBody, respBody any) error {
	return c.doJSONWithTimeout(ctx, unaryTimeout, method, path, reqBody, respBody)
}

func (c *Client) doJSONWithTimeout(ctx context.Context, timeout time.Duration, method, path string, reqBody, respBody any) error {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var body io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(reqCtx, method, c.baseURL+path, body)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	c.applyAuth(req)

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
	if respBody == nil {
		return nil
	}
	return json.NewDecoder(io.LimitReader(res.Body, 16<<20)).Decode(respBody)
}

func (c *Client) applyAuth(req *http.Request) {
	*req = *req.WithContext(withClientAuth(req.Context()))
	if !c.hasTokenRefresher() {
		c.tokenMu.RLock()
		tok := c.token
		c.tokenMu.RUnlock()
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}
}

func decodeAPIError(res *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	var apiErr struct {
		Code    string   `json:"code"`
		Message string   `json:"message"`
		Volumes []string `json:"volumes,omitempty"`
	}
	if json.Unmarshal(raw, &apiErr) == nil && (apiErr.Code != "" || apiErr.Message != "") {
		return &StatusError{
			StatusCode: res.StatusCode,
			Code:       apiErr.Code,
			Message:    apiErr.Message,
			Volumes:    apiErr.Volumes,
		}
	}
	msg := strings.TrimSpace(string(raw))
	if msg == "" {
		msg = res.Status
	}
	return &StatusError{
		StatusCode: res.StatusCode,
		Message:    msg,
	}
}
