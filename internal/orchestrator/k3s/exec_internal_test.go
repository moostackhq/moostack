package k3s

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	"github.com/moostackhq/moostack/internal/orchestrator"
)

type noDeadlineConn struct{ net.Conn }

func (noDeadlineConn) SetDeadline(time.Time) error {
	return errors.New("ssh: tcpChan: deadline not supported")
}

func (noDeadlineConn) SetReadDeadline(time.Time) error {
	return errors.New("ssh: tcpChan: deadline not supported")
}

func (noDeadlineConn) SetWriteDeadline(time.Time) error {
	return errors.New("ssh: tcpChan: deadline not supported")
}

func testExecAPI(t *testing.T, handler http.Handler) (*api, *atomic.Bool) {
	t.Helper()
	srv := httptest.NewTLSServer(handler)
	t.Cleanup(srv.Close)

	cert, err := x509.ParseCertificate(srv.TLS.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
	var proxyCalled atomic.Bool
	cfg := &rest.Config{
		Host:        "https://127.0.0.1:6443",
		BearerToken: "super-secret-bearer-token-xyz",
		Timeout:     time.Minute,
		TLSClientConfig: rest.TLSClientConfig{
			CAData: ca,
		},
		Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, "tcp", srv.Listener.Addr().String())
			if err != nil {
				return nil, err
			}
			return noDeadlineConn{c}, nil
		},
		Proxy: func(*http.Request) (*url.URL, error) {
			proxyCalled.Store(true)
			return nil, nil
		},
	}
	a, err := newAPI(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return a, &proxyCalled
}

func upgradeV5(w http.ResponseWriter, r *http.Request) (*websocket.Conn, error) {
	up := websocket.Upgrader{Subprotocols: []string{execProtocol}}
	return up.Upgrade(w, r, nil)
}

func TestExecStreamV5NonTTYStreamsChunkedStdinAndHalfClose(t *testing.T) {
	t.Parallel()
	const payloadSize = 70 * 1024
	input := bytes.Repeat([]byte("a"), payloadSize)

	var (
		gotProto  string
		gotQuery  url.Values
		gotAuth   string
		gotChunks []int
		gotStdin  bytes.Buffer
		gotClose  bool
		mu        sync.Mutex
	)
	handlerDone := make(chan struct{})

	a, proxyCalled := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		mu.Lock()
		gotProto = r.Header.Get("Sec-WebSocket-Protocol")
		gotQuery = r.URL.Query()
		gotAuth = r.Header.Get("Authorization")
		mu.Unlock()

		conn, err := upgradeV5(w, r)
		if err != nil {
			return
		}
		defer conn.Close()

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if len(msg) == 2 && msg[0] == execClose && msg[1] == execStdin {
				mu.Lock()
				gotClose = true
				mu.Unlock()
				break
			}
			if len(msg) > 1 && msg[0] == execStdin {
				mu.Lock()
				gotChunks = append(gotChunks, len(msg)-1)
				gotStdin.Write(msg[1:])
				mu.Unlock()
			}
		}
		conn.WriteMessage(websocket.TextMessage, []byte("\x01ignored-text-frame"))
		conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStdout}, []byte("out-data")...))
		conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStderr}, []byte("err-data")...))
		conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStatus}, []byte(`{"status":"Success"}`)...))
		conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	}))

	var stdout, stderr bytes.Buffer
	resizeCh := make(chan orchestrator.TerminalSize, 1)
	resizeCh <- orchestrator.TerminalSize{Width: 100, Height: 30}
	err := a.execStream(context.Background(), execRequest{
		namespace: "app-ns",
		pod:       "web-1",
		container: "web",
		command:   []string{"cat"},
		stdin:     bytes.NewReader(input),
		stdout:    &stdout,
		stderr:    &stderr,
		resize:    resizeCh,
	})
	if err != nil {
		t.Fatalf("execStream: %v", err)
	}
	<-handlerDone

	mu.Lock()
	defer mu.Unlock()
	if !proxyCalled.Load() {
		t.Errorf("expected config.Proxy to be consulted")
	}
	if !strings.Contains(gotProto, execProtocol) {
		t.Errorf("Sec-WebSocket-Protocol = %q, want %q", gotProto, execProtocol)
	}
	if gotQuery.Has("timeout") {
		t.Errorf("URL unexpectedly included timeout query param: %v", gotQuery)
	}
	if gotAuth != "Bearer super-secret-bearer-token-xyz" {
		t.Errorf("Authorization = %q", gotAuth)
	}
	if !gotClose {
		t.Errorf("expected [255, 0] StreamClose frame on stdin EOF")
	}
	if !bytes.Equal(gotStdin.Bytes(), input) {
		t.Errorf("stdin length = %d, want %d", gotStdin.Len(), len(input))
	}
	if len(gotChunks) < 3 {
		t.Errorf("expected >= 3 chunks for 70 KiB stdin, got %v", gotChunks)
	}
	for _, n := range gotChunks {
		if n > execStdinChunk {
			t.Errorf("stdin chunk size %d > %d", n, execStdinChunk)
		}
	}
	if stdout.String() != "out-data" || stderr.String() != "err-data" {
		t.Errorf("stdout=%q stderr=%q, want out-data / err-data", stdout.String(), stderr.String())
	}
	if len(resizeCh) != 1 {
		t.Errorf("non-TTY mode consumed resize channel")
	}
}

func TestExecStreamNilWritersAndStdinReadError(t *testing.T) {
	t.Parallel()
	gotClose := make(chan struct{})
	a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgradeV5(w, r)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if len(msg) == 2 && msg[0] == execClose && msg[1] == execStdin {
				close(gotClose)
				break
			}
		}
		conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStdout}, []byte("discarded-out")...))
		conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStderr}, []byte("discarded-err")...))
		conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStatus}, []byte(`{"status":"Success"}`)...))
		conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	}))

	err := a.execStream(context.Background(), execRequest{
		namespace: "ns",
		pod:       "web-1",
		container: "web",
		command:   []string{"cat"},
		stdin:     errReader{err: errors.New("stdin broken")},
	})
	if err != nil {
		t.Fatalf("execStream: %v", err)
	}
	select {
	case <-gotClose:
	default:
		t.Fatalf("expected StreamClose on stdin read error")
	}
}

func TestExecStreamReadyHookOrderingAndAbort(t *testing.T) {
	t.Parallel()
	t.Run("ready runs after upgrade and before remote IO", func(t *testing.T) {
		t.Parallel()
		var order []string
		var mu sync.Mutex
		record := func(s string) {
			mu.Lock()
			order = append(order, s)
			mu.Unlock()
		}

		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgradeV5(w, r)
			if err != nil {
				return
			}
			defer conn.Close()
			conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStdout}, []byte("hi")...))
			conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStatus}, []byte(`{"status":"Success"}`)...))
			conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		}))

		w := writerFunc(func(p []byte) (int, error) {
			record("stdout")
			return len(p), nil
		})
		err := a.execStream(context.Background(), execRequest{
			namespace: "ns",
			pod:       "web-1",
			container: "web",
			command:   []string{"echo", "hi"},
			stdout:    w,
			ready: func() error {
				record("ready")
				return nil
			},
		})
		if err != nil {
			t.Fatalf("execStream: %v", err)
		}
		if len(order) != 2 || order[0] != "ready" || order[1] != "stdout" {
			t.Errorf("event order = %v, want [ready stdout]", order)
		}
	})

	t.Run("ready error closes connection and aborts", func(t *testing.T) {
		t.Parallel()
		closed := make(chan struct{})
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgradeV5(w, r)
			if err != nil {
				return
			}
			defer conn.Close()
			_, _, _ = conn.ReadMessage()
			close(closed)
		}))

		wantErr := errors.New("raw mode failed")
		var wrote atomic.Bool
		err := a.execStream(context.Background(), execRequest{
			namespace: "ns",
			pod:       "web-1",
			container: "web",
			command:   []string{"sh"},
			stdout: writerFunc(func(p []byte) (int, error) {
				wrote.Store(true)
				return len(p), nil
			}),
			ready: func() error { return wantErr },
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
		if wrote.Load() {
			t.Errorf("stdout should not receive bytes after Ready error")
		}
		select {
		case <-closed:
		case <-time.After(3 * time.Second):
			t.Errorf("server connection was not closed after Ready error")
		}
	})
}

func TestExecStreamTTYResizeConcurrentStdinAndStderrDisabled(t *testing.T) {
	t.Parallel()
	var (
		gotSizes   []orchestrator.TerminalSize
		gotQuery   url.Values
		gotStdin   bytes.Buffer
		gotClose   bool
		mu         sync.Mutex
	)
	handlerDone := make(chan struct{})

	a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		mu.Lock()
		gotQuery = r.URL.Query()
		mu.Unlock()
		conn, err := upgradeV5(w, r)
		if err != nil {
			return
		}
		defer conn.Close()

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if len(msg) == 2 && msg[0] == execClose && msg[1] == execStdin {
				mu.Lock()
				gotClose = true
				n := len(gotSizes)
				mu.Unlock()
				if n >= 2 {
					break
				}
				continue
			}
			if len(msg) > 1 && msg[0] == execStdin {
				mu.Lock()
				gotStdin.Write(msg[1:])
				mu.Unlock()
			}
			if len(msg) > 1 && msg[0] == execResize {
				var sz orchestrator.TerminalSize
				if err := json.Unmarshal(msg[1:], &sz); err == nil {
					mu.Lock()
					gotSizes = append(gotSizes, sz)
					done := len(gotSizes) >= 2 && gotClose
					mu.Unlock()
					if done {
						break
					}
				}
			}
		}
		conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStdout}, []byte("tty-out")...))
		conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStderr}, []byte("ignored-err")...))
		conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStatus}, []byte(`{"status":"Success"}`)...))
		conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	}))

	resizeCh := make(chan orchestrator.TerminalSize, 8)
	resizeCh <- orchestrator.TerminalSize{Width: 0, Height: 24}
	resizeCh <- orchestrator.TerminalSize{Width: 80, Height: 0}
	resizeCh <- orchestrator.TerminalSize{Width: 80, Height: 24}
	resizeCh <- orchestrator.TerminalSize{Width: 120, Height: 40}

	var stdout, stderr bytes.Buffer
	stdinData := bytes.Repeat([]byte("z"), 40*1024)
	err := a.execStream(context.Background(), execRequest{
		namespace: "ns",
		pod:       "web-1",
		container: "web",
		command:   []string{"sh"},
		stdin:     bytes.NewReader(stdinData),
		stdout:    &stdout,
		stderr:    &stderr,
		tty:       true,
		resize:    resizeCh,
	})
	if err != nil {
		t.Fatalf("execStream: %v", err)
	}
	<-handlerDone

	mu.Lock()
	defer mu.Unlock()
	if gotQuery.Get("tty") != "true" || (gotQuery.Get("stderr") != "" && gotQuery.Get("stderr") != "false") {
		t.Errorf("query = %v, want tty=true and stderr disabled", gotQuery)
	}
	if len(gotSizes) != 2 || gotSizes[0] != (orchestrator.TerminalSize{Width: 80, Height: 24}) || gotSizes[1] != (orchestrator.TerminalSize{Width: 120, Height: 40}) {
		t.Errorf("gotSizes = %+v", gotSizes)
	}
	if !bytes.Equal(gotStdin.Bytes(), stdinData) || !gotClose {
		t.Errorf("stdin bytes=%d close=%v", gotStdin.Len(), gotClose)
	}
	if stdout.String() != "tty-out" || stderr.Len() != 0 {
		t.Errorf("stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
}

func TestExecStreamEarlyExitDoesNotBlockOnStalledStdin(t *testing.T) {
	t.Parallel()
	a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgradeV5(w, r)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStatus}, []byte(`{"status":"Success"}`)...))
		conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	}))

	pr, pw := io.Pipe()
	t.Cleanup(func() { pw.Close() })

	done := make(chan error, 1)
	go func() {
		done <- a.execStream(context.Background(), execRequest{
			namespace: "ns",
			pod:       "web-1",
			container: "web",
			command:   []string{"true"},
			stdin:     pr,
		})
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("execStream: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("execStream blocked waiting for stalled Stdin.Read")
	}
}

func TestExecStreamPreDialAndMidDialCancellation(t *testing.T) {
	t.Parallel()
	t.Run("ended ctx skips dial and Ready", func(t *testing.T) {
		t.Parallel()
		var dialed, readyCalled atomic.Bool
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			dialed.Store(true)
		}))
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("already stopped")
		cancel(cause)

		err := a.execStream(ctx, execRequest{
			namespace: "ns",
			pod:       "web-1",
			container: "web",
			command:   []string{"true"},
			ready: func() error {
				readyCalled.Store(true)
				return nil
			},
		})
		if !errors.Is(err, cause) {
			t.Fatalf("err = %v, want %v", err, cause)
		}
		if dialed.Load() || readyCalled.Load() {
			t.Fatalf("dialed=%v readyCalled=%v, want false/false", dialed.Load(), readyCalled.Load())
		}
	})

	t.Run("mid-handshake cancel returns cause without calling Ready", func(t *testing.T) {
		t.Parallel()
		entered := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(entered)
			<-release
		}))
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("aborted during handshake")
		go func() {
			<-entered
			cancel(cause)
		}()
		var readyCalled atomic.Bool
		err := a.execStream(ctx, execRequest{
			namespace: "ns",
			pod:       "web-1",
			container: "web",
			command:   []string{"true"},
			ready: func() error {
				readyCalled.Store(true)
				return nil
			},
		})
		if !errors.Is(err, cause) {
			t.Fatalf("err = %v, want %v", err, cause)
		}
		if readyCalled.Load() {
			t.Fatalf("Ready should not be called on cancelled handshake")
		}
	})
}

func TestExecStreamStatusDecodingAndPreUpgradeErrors(t *testing.T) {
	t.Parallel()
	t.Run("non-zero exit code boundaries", func(t *testing.T) {
		t.Parallel()
		for _, want := range []int{1, 137, 255} {
			a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := upgradeV5(w, r)
				if err != nil {
					return
				}
				defer conn.Close()
				payload := fmt.Sprintf(`{"status":"Failure","reason":"NonZeroExitCode","message":"exited","details":{"causes":[{"reason":"ExitCode","message":"%d"}]}}`, want)
				conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStatus}, []byte(payload)...))
				conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			}))
			err := a.execStream(context.Background(), execRequest{namespace: "ns", pod: "web-1", container: "web", command: []string{"sh"}})
			var exitErr *orchestrator.ExitError
			if !errors.As(err, &exitErr) || exitErr.Code != want {
				t.Errorf("code %d: err = %v", want, err)
			}
		}
	})

	t.Run("generic StatusFailure returns plain status message", func(t *testing.T) {
		t.Parallel()
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgradeV5(w, r)
			if err != nil {
				return
			}
			defer conn.Close()
			conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStatus}, []byte(`{"status":"Failure","message":"exec failed: executable file not found in $PATH"}`)...))
			conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		}))
		err := a.execStream(context.Background(), execRequest{namespace: "ns", pod: "web-1", container: "web", command: []string{"nonexistent"}})
		var exitErr *orchestrator.ExitError
		if errors.As(err, &exitErr) {
			t.Fatalf("expected plain error, got ExitError %+v", exitErr)
		}
		if err == nil || err.Error() != "exec failed: executable file not found in $PATH" {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("pre-upgrade 404 and 400 map to ErrNoContainer", func(t *testing.T) {
		t.Parallel()
		for _, code := range []int{http.StatusNotFound, http.StatusBadRequest} {
			a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(code)
				w.Write([]byte(`{"status":"Failure","message":"container not found"}`))
			}))
			err := a.execStream(context.Background(), execRequest{namespace: "ns", pod: "web-1", container: "web", command: []string{"true"}})
			if !errors.Is(err, orchestrator.ErrNoContainer) {
				t.Errorf("HTTP %d: err = %v, want ErrNoContainer", code, err)
			}
		}
	})

	t.Run("pre-upgrade 403 does not leak kubeconfig token", func(t *testing.T) {
		t.Parallel()
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"status":"Failure","message":"forbidden"}`))
		}))
		err := a.execStream(context.Background(), execRequest{namespace: "ns", pod: "web-1", container: "web", command: []string{"true"}})
		if err == nil || !strings.Contains(err.Error(), "403 Forbidden: forbidden") {
			t.Fatalf("err = %v", err)
		}
		if strings.Contains(err.Error(), "super-secret-bearer-token-xyz") {
			t.Fatalf("error leaked bearer token: %v", err)
		}
	})

	t.Run("wrong subprotocol is refused", func(t *testing.T) {
		t.Parallel()
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := (&websocket.Upgrader{Subprotocols: []string{"v4.channel.k8s.io"}}).Upgrade(w, r, nil)
			if err != nil {
				return
			}
			conn.Close()
		}))
		err := a.execStream(context.Background(), execRequest{namespace: "ns", pod: "web-1", container: "web", command: []string{"true"}})
		if err == nil || !strings.Contains(err.Error(), "unexpected exec protocol") {
			t.Fatalf("err = %v, want unexpected exec protocol", err)
		}
	})

	t.Run("single oversized StreamErr frame is rejected cleanly", func(t *testing.T) {
		t.Parallel()
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgradeV5(w, r)
			if err != nil {
				return
			}
			defer conn.Close()
			big := append([]byte{execStatus}, bytes.Repeat([]byte("a"), execMaxStatusBytes+1024)...)
			conn.WriteMessage(websocket.BinaryMessage, big)
			conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		}))
		err := a.execStream(context.Background(), execRequest{namespace: "ns", pod: "web-1", container: "web", command: []string{"true"}})
		if err == nil || !strings.Contains(err.Error(), "exceeds size limit") {
			t.Fatalf("err = %v, want exceeds size limit", err)
		}
	})

	t.Run("abrupt disconnect returns domain-clean error without pod or close 1006", func(t *testing.T) {
		t.Parallel()
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgradeV5(w, r)
			if err != nil {
				return
			}
			conn.UnderlyingConn().Close()
		}))
		err := a.execStream(context.Background(), execRequest{namespace: "ns", pod: "web-abc", container: "web", command: []string{"sleep", "10"}})
		if err == nil || err.Error() != "connection to web-abc ended before the command finished" {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("default Dial fallback and BasicAuth and untrusted CA refusal", func(t *testing.T) {
		t.Parallel()
		var gotAuth atomic.Value
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth.Store(r.Header.Get("Authorization"))
			conn, err := upgradeV5(w, r)
			if err != nil {
				return
			}
			defer conn.Close()
			conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStatus}, []byte(`{"status":"Success"}`)...))
			conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		}))
		t.Cleanup(srv.Close)

		cert, err := x509.ParseCertificate(srv.TLS.Certificates[0].Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
		a, err := newAPI(&rest.Config{
			Host:            srv.URL,
			Username:        "admin",
			Password:        "secret-basic-pass",
			TLSClientConfig: rest.TLSClientConfig{CAData: ca},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := a.execStream(context.Background(), execRequest{namespace: "ns", pod: "web-1", container: "web", command: []string{"true"}}); err != nil {
			t.Fatalf("default Dial + BasicAuth: %v", err)
		}
		if v, _ := gotAuth.Load().(string); !strings.HasPrefix(v, "Basic ") {
			t.Errorf("Authorization = %q, want Basic", v)
		}

		untrusted, err := newAPI(&rest.Config{Host: srv.URL, Password: "secret-basic-pass"})
		if err != nil {
			t.Fatal(err)
		}
		err = untrusted.execStream(context.Background(), execRequest{namespace: "ns", pod: "web-1", container: "web", command: []string{"true"}})
		if err == nil {
			t.Fatal("expected TLS failure against untrusted CA")
		}
		if strings.Contains(err.Error(), "secret-basic-pass") {
			t.Fatalf("TLS error leaked password: %v", err)
		}
	})

	t.Run("oversized and invalid status frames fail cleanly", func(t *testing.T) {
		t.Parallel()
		oversized := bytes.Repeat([]byte("x"), execMaxStatusBytes+128)
		if err := decodeExecStatus(oversized, true); err == nil || !strings.Contains(err.Error(), "exceeds size limit") {
			t.Errorf("oversized status err = %v", err)
		}
		for _, raw := range []string{
			`{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"0"}]}}`,
			`{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"256"}]}}`,
			`{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"-1"}]}}`,
			`{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"abc"}]}}`,
			`{}`,
		} {
			err := decodeExecStatus([]byte(raw), false)
			var exitErr *orchestrator.ExitError
			if err == nil || errors.As(err, &exitErr) {
				t.Errorf("decodeExecStatus(%s) = %v, want non-ExitError failure", raw, err)
			}
		}
	})
}

func TestExecStreamWriteErrorAndContextCausePrecedence(t *testing.T) {
	t.Parallel()
	t.Run("EPIPE on stdout cancels session and returns EPIPE directly", func(t *testing.T) {
		t.Parallel()
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgradeV5(w, r)
			if err != nil {
				return
			}
			defer conn.Close()
			conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStdout}, []byte("chunk")...))
			_, _, _ = conn.ReadMessage()
		}))

		err := a.execStream(context.Background(), execRequest{
			namespace: "ns",
			pod:       "web-1",
			container: "web",
			command:   []string{"yes"},
			stdout: writerFunc(func(p []byte) (int, error) {
				return 0, syscall.EPIPE
			}),
		})
		if !errors.Is(err, syscall.EPIPE) {
			t.Fatalf("err = %v, want EPIPE", err)
		}
	})

	t.Run("non-EPIPE stderr write error returns write error directly", func(t *testing.T) {
		t.Parallel()
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgradeV5(w, r)
			if err != nil {
				return
			}
			defer conn.Close()
			conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStderr}, []byte("err-chunk")...))
			_, _, _ = conn.ReadMessage()
		}))

		err := a.execStream(context.Background(), execRequest{
			namespace: "ns",
			pod:       "web-1",
			container: "web",
			command:   []string{"sh"},
			stderr: writerFunc(func(p []byte) (int, error) {
				return 0, syscall.ENOSPC
			}),
		})
		if !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("err = %v, want ENOSPC", err)
		}
	})

	t.Run("caller context cause wins over write error", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("operator interrupted")
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgradeV5(w, r)
			if err != nil {
				return
			}
			defer conn.Close()
			conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStdout}, []byte("chunk")...))
			_, _, _ = conn.ReadMessage()
		}))

		err := a.execStream(ctx, execRequest{
			namespace: "ns",
			pod:       "web-1",
			container: "web",
			command:   []string{"yes"},
			stdout: writerFunc(func(p []byte) (int, error) {
				cancel(cause)
				return 0, syscall.EPIPE
			}),
		})
		if !errors.Is(err, cause) {
			t.Fatalf("err = %v, want %v", err, cause)
		}
	})
}

func TestExecStreamKeepaliveSilenceTimeout(t *testing.T) {
	oldPing, oldSilence := execPingInterval, execSilenceTimeout
	execPingInterval = 50 * time.Millisecond
	execSilenceTimeout = 200 * time.Millisecond
	t.Cleanup(func() {
		execPingInterval = oldPing
		execSilenceTimeout = oldSilence
	})

	t.Run("silent connection times out", func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgradeV5(w, r)
			if err != nil {
				return
			}
			defer conn.Close()
			<-release
		}))

		start := time.Now()
		err := a.execStream(context.Background(), execRequest{
			namespace: "ns",
			pod:       "web-silent",
			container: "web",
			command:   []string{"sleep", "60"},
		})
		elapsed := time.Since(start)
		if err == nil || err.Error() != "connection to web-silent timed out" {
			t.Fatalf("err = %v, want connection to web-silent timed out", err)
		}
		if elapsed < 150*time.Millisecond || elapsed > 3*time.Second {
			t.Errorf("timeout elapsed = %v, expected near 200ms", elapsed)
		}
	})

	t.Run("ponging connection stays alive past timeout", func(t *testing.T) {
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgradeV5(w, r)
			if err != nil {
				return
			}
			defer conn.Close()
			go func() {
				for {
					if _, _, err := conn.ReadMessage(); err != nil {
						return
					}
				}
			}()
			time.Sleep(350 * time.Millisecond)
			conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStatus}, []byte(`{"status":"Success"}`)...))
			conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		}))

		err := a.execStream(context.Background(), execRequest{
			namespace: "ns",
			pod:       "web-alive",
			container: "web",
			command:   []string{"sleep", "1"},
		})
		if err != nil {
			t.Fatalf("execStream failed while pongs were arriving: %v", err)
		}
	})

	t.Run("active data frames reset silence timer without Pongs", func(t *testing.T) {
		a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgradeV5(w, r)
			if err != nil {
				return
			}
			defer conn.Close()
			for range 6 {
				time.Sleep(60 * time.Millisecond)
				conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStdout}, []byte(".")...))
			}
			conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStatus}, []byte(`{"status":"Success"}`)...))
			conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		}))

		var stdout bytes.Buffer
		err := a.execStream(context.Background(), execRequest{
			namespace: "ns",
			pod:       "web-chatty",
			container: "web",
			command:   []string{"tail"},
			stdout:    &stdout,
		})
		if err != nil || stdout.String() != "......" {
			t.Fatalf("stdout=%q err=%v", stdout.String(), err)
		}
	})
}

func TestExecStreamTeardownLeavesNoGoroutinesWithOpenResizeOrCancel(t *testing.T) {
	oldPing, oldSilence := execPingInterval, execSilenceTimeout
	execPingInterval = 30 * time.Millisecond
	execSilenceTimeout = 100 * time.Millisecond
	t.Cleanup(func() {
		execPingInterval = oldPing
		execSilenceTimeout = oldSilence
	})

	var mode atomic.Int32
	a, _ := testExecAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgradeV5(w, r)
		if err != nil {
			return
		}
		defer conn.Close()
		switch mode.Load() {
		case 1:
			_, _, _ = conn.ReadMessage()
			return
		case 2:
			conn.SetPingHandler(func(string) error { return nil })
			_, _, _ = conn.ReadMessage()
			return
		}
		conn.WriteMessage(websocket.BinaryMessage, append([]byte{execStatus}, []byte(`{"status":"Success"}`)...))
		conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	}))
	runOnce := func(m int32) {
		mode.Store(m)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		resizeCh := make(chan orchestrator.TerminalSize)
		if m == 1 {
			time.AfterFunc(25*time.Millisecond, cancel)
		}
		_ = a.execStream(ctx, execRequest{
			namespace: "ns",
			pod:       "web-1",
			container: "web",
			command:   []string{"sh"},
			tty:       true,
			resize:    resizeCh,
		})
	}
	runOnce(0)
	time.Sleep(50 * time.Millisecond)
	before := runtime.NumGoroutine()
	for range 6 {
		runOnce(0)
		runOnce(1)
		runOnce(2)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("goroutine count grew from %d to %d after 18 exec sessions", before, runtime.NumGoroutine())
}

func TestExecDecodeAndDemuxProperties(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(42, 99))
	for code := -10; code <= 300; code++ {
		raw := fmt.Sprintf(`{"status":"Failure","reason":"NonZeroExitCode","message":"failed","details":{"causes":[{"reason":"ExitCode","message":"%d"}]}}`, code)
		err := decodeExecStatus([]byte(raw), false)
		var exitErr *orchestrator.ExitError
		isExit := errors.As(err, &exitErr)
		if code >= 1 && code <= 255 {
			if !isExit || exitErr.Code != code {
				t.Fatalf("code %d: got isExit=%v err=%v", code, isExit, err)
			}
		} else {
			if isExit || err == nil {
				t.Fatalf("out-of-range code %d: got isExit=%v err=%v", code, isExit, err)
			}
		}
	}

	for range 100 {
		outData := make([]byte, rng.IntN(512))
		errData := make([]byte, rng.IntN(512))
		for i := range outData {
			outData[i] = byte(rng.IntN(256))
		}
		for i := range errData {
			errData[i] = byte(rng.IntN(256))
		}
		statusJSON := []byte(`{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"7"}]}}`)

		var gotOut, gotErr bytes.Buffer
		d := execDemux{stdout: &gotOut, stderr: &gotErr}
		for pos := 0; pos < len(outData); {
			step := min(len(outData)-pos, 1+rng.IntN(32))
			if err := d.take(append([]byte{execStdout}, outData[pos:pos+step]...)); err != nil {
				t.Fatal(err)
			}
			pos += step
		}
		for pos := 0; pos < len(errData); {
			step := min(len(errData)-pos, 1+rng.IntN(32))
			if err := d.take(append([]byte{execStderr}, errData[pos:pos+step]...)); err != nil {
				t.Fatal(err)
			}
			pos += step
		}
		for pos := 0; pos < len(statusJSON); {
			step := min(len(statusJSON)-pos, 1+rng.IntN(16))
			if err := d.take(append([]byte{execStatus}, statusJSON[pos:pos+step]...)); err != nil {
				t.Fatal(err)
			}
			pos += step
		}
		if !bytes.Equal(gotOut.Bytes(), outData) || !bytes.Equal(gotErr.Bytes(), errData) {
			t.Fatal("demux split invariance failed")
		}
		var exitErr *orchestrator.ExitError
		if err := decodeExecStatus(d.statusBuf.Bytes(), d.statusTruncated); !errors.As(err, &exitErr) || exitErr.Code != 7 {
			t.Fatalf("fragmented status decode = %v, want ExitError{7}", err)
		}
	}
}

func FuzzDecodeExecStatus(f *testing.F) {
	f.Add([]byte(`{"status":"Success"}`), false)
	f.Add([]byte(`{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"42"}]}}`), false)
	f.Add([]byte(`{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"0"}]}}`), false)
	f.Add([]byte(`{"status":"Failure","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"999"}]}}`), false)
	f.Add([]byte(`{"status":"Failure","message":"oci runtime exec failed"}`), false)
	f.Add([]byte(`{`), false)
	f.Add([]byte(``), true)
	f.Fuzz(func(t *testing.T, data []byte, truncated bool) {
		err := decodeExecStatus(data, truncated)
		var exitErr *orchestrator.ExitError
		if errors.As(err, &exitErr) {
			if exitErr.Code < 1 || exitErr.Code > 255 {
				t.Fatalf("invalid ExitError code %d", exitErr.Code)
			}
		}
	})
}

func FuzzDecodePreUpgradeError(f *testing.F) {
	f.Add(404, "404 Not Found", []byte(`{"status":"Failure","message":"not found"}`))
	f.Add(400, "400 Bad Request", []byte(`{"status":"Failure","message":"bad request"}`))
	f.Add(403, "403 Forbidden", []byte(`pods/exec is forbidden`))
	f.Add(500, "", []byte(``))
	f.Add(500, "500 Internal Server Error", []byte(`{`))
	f.Fuzz(func(t *testing.T, code int, status string, body []byte) {
		err := decodePreUpgradeError(code, status, body)
		if err == nil || err.Error() == "" {
			t.Fatalf("decodePreUpgradeError(%d, %q) returned empty error: %v", code, status, err)
		}
		if (code == http.StatusNotFound || code == http.StatusBadRequest) && !errors.Is(err, orchestrator.ErrNoContainer) {
			t.Fatalf("HTTP %d did not return ErrNoContainer: %v", code, err)
		}
	})
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

func TestExecTargetsWorkloadsCronAndForeignPods(t *testing.T) {
	t.Parallel()
	now := metav1.Now()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "acme-main-shop"}}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "j1", Namespace: ns.Name, UID: "job-1", Labels: map[string]string{appLabel: "shop"}}}
	cycleA := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: ns.Name, UID: "uid-a", OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", UID: "uid-b", Controller: ptr.To(true)}}}}
	cycleB := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: ns.Name, UID: "uid-b", OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", UID: "uid-a", Controller: ptr.To(true)}}}}

	w := workloads{
		controllers: controllers{
			"job-1": job,
			"uid-a": cycleA,
			"uid-b": cycleB,
		},
		statefulSets: []appsv1.StatefulSet{{
			ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: ns.Name, Labels: map[string]string{appLabel: "shop"}},
			Spec: appsv1.StatefulSetSpec{Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "db"}}},
			}},
		}},
		daemonSets: []appsv1.DaemonSet{{
			ObjectMeta: metav1.ObjectMeta{Name: "agent", Namespace: ns.Name, Labels: map[string]string{appLabel: "shop", containerLabel: "agent"}},
			Spec: appsv1.DaemonSetSpec{Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "agent"}}},
			}},
		}},
	}
	pods := []corev1.Pod{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "db-0", Namespace: ns.Name, Labels: map[string]string{appLabel: "shop"}},
			Spec: corev1.PodSpec{
				Containers:          []corev1.Container{{Name: "db"}},
				EphemeralContainers: []corev1.EphemeralContainer{{EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "debug"}}},
			},
			Status: corev1.PodStatus{
				ContainerStatuses:          []corev1.ContainerStatus{{Name: "db", Ready: false, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}}}},
				EphemeralContainerStatuses: []corev1.ContainerStatus{{Name: "debug", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}}}},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "job-pod", Namespace: ns.Name, OwnerReferences: []metav1.OwnerReference{{Kind: "Job", UID: types.UID("job-1"), Controller: ptr.To(true)}}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "batch"}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "foreign-pod", Namespace: ns.Name, Labels: map[string]string{appLabel: "other"}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "other"}}},
		},
	}

	deployed, replicas := execTargets("shop", ns, w, pods)
	if len(deployed) != 2 || deployed[0] != "db" || deployed[1] != "agent" {
		t.Fatalf("deployed = %v, want [db agent]", deployed)
	}
	if len(replicas) != 2 {
		t.Fatalf("replicas = %+v, want 2 (db-0 + job-pod, excluding foreign-pod and ephemeral debug)", replicas)
	}
	if replicas[0].Instance != "db-0" || !replicas[0].Running || replicas[0].Ready || replicas[0].Cron {
		t.Errorf("db-0 replica = %+v, want Running=true Ready=false Cron=false", replicas[0])
	}
	if replicas[1].Instance != "job-pod" || !replicas[1].Cron {
		t.Errorf("job-pod replica = %+v, want Cron=true", replicas[1])
	}
	if isCronPod(w.controllers, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "cyc", Namespace: ns.Name, OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", UID: "uid-a", Controller: ptr.To(true)}}}}) {
		t.Errorf("cyclic owner chain reported as cron")
	}
}
