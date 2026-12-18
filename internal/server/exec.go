package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const (
	ExecSubprotocol = "moostack.exec.v1"

	ExecChannelStdin    byte = 0
	ExecChannelStdout   byte = 1
	ExecChannelStderr   byte = 2
	ExecChannelStatus   byte = 3
	ExecChannelResize   byte = 4
	ExecChannelStdinEOF byte = 5
	ExecChannelReady    byte = 6

	execPingInterval   = 15 * time.Second
	execSilenceTimeout = 45 * time.Second
	execReadyTimeout   = 10 * time.Second
	execStdinQueueSize = 32
)

type ExecResizeFrame struct {
	Width  uint16 `json:"width"`
	Height uint16 `json:"height"`
}

type ExecStatusFrame struct {
	Code            int      `json:"code"`
	Error           string   `json:"error,omitempty"`
	Kind            string   `json:"kind,omitempty"`
	Container       string   `json:"container,omitempty"`
	Containers      []string `json:"containers,omitempty"`
	Instance        string   `json:"instance,omitempty"`
	ActualContainer string   `json:"actual_container,omitempty"`
	Reason          string   `json:"reason,omitempty"`
}

// checkExecOrigin enforces explicit same-origin (scheme and host) validation
// on WebSocket exec upgrades. Cookie-authenticated requests must carry a
// matching Origin header; non-browser Bearer-token clients may omit Origin.
func checkExecOrigin(r *http.Request, principal auth.Principal) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return principal.Method != auth.MethodSession
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return false
	}
	wantScheme := "http"
	if r.TLS != nil || strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https") {
		wantScheme = "https"
	}
	if !strings.EqualFold(u.Scheme, wantScheme) {
		return false
	}
	return strings.EqualFold(u.Host, r.Host)
}

func (s *Server) handleAppExec(w http.ResponseWriter, r *http.Request, principal auth.Principal) {
	ref, ok := parseAppRef(w, r)
	if !ok {
		return
	}
	if !checkExecOrigin(r, principal) {
		writeAPIError(w, http.StatusForbidden, "origin_not_allowed", "cross-origin WebSocket exec requests are not permitted")
		return
	}
	q := r.URL.Query()
	command := q["command"]
	if len(command) == 0 {
		writeAPIError(w, http.StatusBadRequest, "command_required", "at least one command argument is required")
		return
	}
	tty := false
	if raw := q.Get("tty"); raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_tty", "tty must be true or false")
			return
		}
		tty = parsed
	}
	useStdin := true
	if raw := q.Get("stdin"); raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_stdin", "stdin must be true or false")
			return
		}
		useStdin = parsed
	}
	wantResize := tty
	if raw := q.Get("resize"); raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_resize", "resize must be true or false")
			return
		}
		wantResize = parsed
	}

	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Time{})
	_ = rc.SetWriteDeadline(time.Time{})

	s.activeExec.Add(1)
	defer s.activeExec.Done()

	upgrader := websocket.Upgrader{
		Subprotocols: []string{ExecSubprotocol},
		CheckOrigin:  func(r *http.Request) bool { return checkExecOrigin(r, principal) },
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	sessionCtx, cancelSession := context.WithCancel(r.Context())
	defer cancelSession()

	var writeMu sync.Mutex
	writeFrame := func(channel byte, payload []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(15 * time.Second))
		msg := make([]byte, 1+len(payload))
		msg[0] = channel
		copy(msg[1:], payload)
		return conn.WriteMessage(websocket.BinaryMessage, msg)
	}

	conn.SetReadLimit(1 << 20)
	_ = conn.SetReadDeadline(time.Now().Add(execSilenceTimeout))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(execSilenceTimeout))
		return nil
	})

	var (
		stdinReader io.Reader
		stdinWriter *io.PipeWriter
		stdinCh     chan []byte
		stdinDone   = make(chan struct{})
		stdinClosed bool
		closeStdin  = func() {
			if stdinCh != nil && !stdinClosed {
				stdinClosed = true
				close(stdinCh)
			}
		}
	)
	if useStdin {
		stdinReader, stdinWriter = io.Pipe()
		stdinCh = make(chan []byte, execStdinQueueSize)
		go func() {
			defer close(stdinDone)
			defer stdinWriter.Close()
			broken := false
			for chunk := range stdinCh {
				if broken {
					continue
				}
				if _, err := stdinWriter.Write(chunk); err != nil {
					broken = true
				}
			}
		}()
	} else {
		close(stdinDone)
	}

	var resizeCh chan orchestrator.TerminalSize
	if wantResize {
		resizeCh = make(chan orchestrator.TerminalSize, 4)
	}
	readyAck := make(chan struct{})
	var readyAckOnce sync.Once
	markReadyAck := func() { readyAckOnce.Do(func() { close(readyAck) }) }

	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		defer closeStdin()
		for {
			mt, data, err := conn.ReadMessage()
			if err != nil {
				cancelSession()
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(execSilenceTimeout))
			if mt != websocket.BinaryMessage || len(data) == 0 {
				continue
			}
			switch data[0] {
			case ExecChannelReady:
				markReadyAck()
			case ExecChannelStdin:
				markReadyAck()
				if stdinCh != nil && !stdinClosed && len(data) > 1 {
					payload := append([]byte(nil), data[1:]...)
					select {
					case stdinCh <- payload:
					case <-sessionCtx.Done():
						return
					}
				}
			case ExecChannelStdinEOF:
				markReadyAck()
				closeStdin()
			case ExecChannelResize:
				markReadyAck()
				if resizeCh != nil && len(data) > 1 {
					var sz ExecResizeFrame
					if json.Unmarshal(data[1:], &sz) == nil && sz.Width > 0 && sz.Height > 0 {
						select {
						case resizeCh <- orchestrator.TerminalSize{Width: sz.Width, Height: sz.Height}:
						default:
							select {
							case <-resizeCh:
							default:
							}
							select {
							case resizeCh <- orchestrator.TerminalSize{Width: sz.Width, Height: sz.Height}:
							default:
							}
						}
					}
				}
			}
		}
	}()

	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		ticker := time.NewTicker(execPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-sessionCtx.Done():
				return
			case <-ticker.C:
				writeMu.Lock()
				_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
				err := conn.WriteMessage(websocket.PingMessage, nil)
				writeMu.Unlock()
				if err != nil {
					cancelSession()
					return
				}
			}
		}
	}()

	stdoutW := &wsChannelWriter{ch: ExecChannelStdout, write: writeFrame}
	stderrW := &wsChannelWriter{ch: ExecChannelStderr, write: writeFrame}

	execErr := s.service.Exec(sessionCtx, ref, orchestrator.ExecOptions{
		Container: q.Get("container"),
		Instance:  q.Get("instance"),
		Command:   command,
		Stdin:     stdinReader,
		Stdout:    stdoutW,
		Stderr:    stderrW,
		TTY:       tty,
		Resize:    resizeCh,
		Ready: func() error {
			if err := writeFrame(ExecChannelReady, nil); err != nil {
				return err
			}
			timer := time.NewTimer(execReadyTimeout)
			defer timer.Stop()
			select {
			case <-readyAck:
				return nil
			case <-sessionCtx.Done():
				return context.Cause(sessionCtx)
			case <-timer.C:
				cancelSession()
				return context.DeadlineExceeded
			}
		},
	})

	status := encodeExecStatus(execErr)
	if b, err := json.Marshal(status); err == nil {
		_ = writeFrame(ExecChannelStatus, b)
	}
	writeMu.Lock()
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	writeMu.Unlock()
	cancelSession()
	if stdinWriter != nil {
		_ = stdinWriter.Close()
	}
	_ = conn.Close()
	<-pingDone
	<-readDone
	<-stdinDone
}

type wsChannelWriter struct {
	ch    byte
	write func(byte, []byte) error
}

func (w *wsChannelWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := w.write(w.ch, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func encodeExecStatus(err error) ExecStatusFrame {
	if err == nil {
		return ExecStatusFrame{Code: 0}
	}
	var exitErr *orchestrator.ExitError
	if errors.As(err, &exitErr) {
		return ExecStatusFrame{Code: exitErr.Code}
	}
	if errors.Is(err, syscall.EPIPE) {
		return ExecStatusFrame{Kind: "epipe", Error: err.Error()}
	}
	if errors.Is(err, syscall.ENOSPC) {
		return ExecStatusFrame{Kind: "enospc", Error: err.Error()}
	}
	if errors.Is(err, orchestrator.ErrNoApp) {
		return ExecStatusFrame{Kind: "no_app", Error: err.Error()}
	}
	if errors.Is(err, orchestrator.ErrNoContainers) {
		return ExecStatusFrame{Kind: "no_containers", Error: err.Error()}
	}
	if errors.Is(err, orchestrator.ErrNoContainer) {
		return ExecStatusFrame{Kind: "no_container", Error: err.Error()}
	}
	var noRep *orchestrator.NoRunningReplicasError
	if errors.As(err, &noRep) {
		return ExecStatusFrame{Kind: "no_running_replicas", Container: noRep.Container, Error: err.Error()}
	}
	var amb *orchestrator.AmbiguousContainerError
	if errors.As(err, &amb) {
		return ExecStatusFrame{Kind: "ambiguous_container", Containers: amb.Containers, Error: err.Error()}
	}
	var unk *orchestrator.UnknownContainerError
	if errors.As(err, &unk) {
		return ExecStatusFrame{Kind: "unknown_container", Container: unk.Container, Containers: unk.Containers, Error: err.Error()}
	}
	var ie *orchestrator.InstanceError
	if errors.As(err, &ie) {
		reason := ""
		switch ie.Reason {
		case orchestrator.InstanceNotFound:
			reason = "not_found"
		case orchestrator.InstanceIsCron:
			reason = "is_cron"
		case orchestrator.InstanceTerminating:
			reason = "terminating"
		case orchestrator.InstanceNotRunning:
			reason = "not_running"
		case orchestrator.InstanceContainerMismatch:
			reason = "container_mismatch"
		}
		return ExecStatusFrame{
			Kind:            "instance_error",
			Instance:        ie.Instance,
			Container:       ie.Container,
			ActualContainer: ie.ActualContainer,
			Reason:          reason,
			Error:           err.Error(),
		}
	}
	return ExecStatusFrame{Kind: "error", Error: err.Error()}
}
