package k3s

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const (
	execProtocol           = "v5.channel.k8s.io"
	execStdin              = 0
	execStdout             = 1
	execStderr             = 2
	execStatus             = 3
	execResize             = 4
	execClose              = 255
	execStdinChunk         = 32 * 1024
	execMaxStatusBytes     = 64 * 1024
	execMaxPlainErrorBytes = 1024
)

var (
	execPingInterval   = 15 * time.Second
	execSilenceTimeout = 45 * time.Second
)

var errExecConfigInvalid = errors.New("exec client configuration is invalid")

type execRequest struct {
	namespace string
	pod       string
	container string
	command   []string
	stdin     io.Reader
	stdout    io.Writer
	stderr    io.Writer
	tty       bool
	resize    <-chan orchestrator.TerminalSize
	ready     func() error
}

type execResizePayload struct {
	Width  uint16
	Height uint16
}

func (b *Backend) Exec(ctx context.Context, app model.AppRef, o orchestrator.ExecOptions) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if len(o.Command) == 0 {
		return errors.New("exec requires a command")
	}
	return causeIfEnded(ctx, b.execApp(ctx, app, o))
}

func (b *Backend) execApp(ctx context.Context, app model.AppRef, o orchestrator.ExecOptions) error {
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	ns, err := a.appNamespace(ctx, app)
	if err != nil {
		return err
	}
	w, err := a.workloads(ctx, ns.Name)
	if err != nil {
		return err
	}
	pods, err := a.client.CoreV1().Pods(ns.Name).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("listing pods: %w", err)
	}
	deployed, replicas := execTargets(app.Name, ns, w, pods.Items)
	target, err := orchestrator.SelectExecTarget(deployed, replicas, o.Container, o.Instance)
	if err != nil {
		return err
	}
	return a.execStream(ctx, execRequest{
		namespace: ns.Name,
		pod:       target.Instance,
		container: target.Container,
		command:   o.Command,
		stdin:     o.Stdin,
		stdout:    o.Stdout,
		stderr:    o.Stderr,
		tty:       o.TTY,
		resize:    o.Resize,
		ready:     o.Ready,
	})
}

func execTargets(appName string, ns *corev1.Namespace, w workloads, pods []corev1.Pod) ([]string, []orchestrator.ExecReplica) {
	belongs := func(o metav1.Object) bool {
		return appOf(w.controllers.top(o)) == appName
	}
	var deployed []string
	addWorkload := func(o metav1.Object, spec corev1.PodSpec) {
		if !belongs(o) {
			return
		}
		if name := o.GetLabels()[containerLabel]; name != "" {
			if !slices.Contains(deployed, name) {
				deployed = append(deployed, name)
			}
			return
		}
		for _, c := range spec.Containers {
			if !slices.Contains(deployed, c.Name) {
				deployed = append(deployed, c.Name)
			}
		}
	}
	for i := range w.deployments {
		addWorkload(&w.deployments[i], w.deployments[i].Spec.Template.Spec)
	}
	for i := range w.statefulSets {
		addWorkload(&w.statefulSets[i], w.statefulSets[i].Spec.Template.Spec)
	}
	for i := range w.daemonSets {
		addWorkload(&w.daemonSets[i], w.daemonSets[i].Spec.Template.Spec)
	}

	var replicas []orchestrator.ExecReplica
	nsTerminating := ns.DeletionTimestamp != nil
	for i := range pods {
		p := &pods[i]
		if !belongs(p) {
			continue
		}
		cron := isCronPod(w.controllers, p)
		terminating := nsTerminating || p.DeletionTimestamp != nil
		statuses := make(map[string]corev1.ContainerStatus, len(p.Status.ContainerStatuses))
		for _, st := range p.Status.ContainerStatuses {
			statuses[st.Name] = st
		}
		for _, c := range p.Spec.Containers {
			st, ok := statuses[c.Name]
			running := ok && st.State.Running != nil
			ready := ok && st.Ready
			var started time.Time
			if running {
				started = st.State.Running.StartedAt.Time
			}
			replicas = append(replicas, orchestrator.ExecReplica{
				Instance:    p.Name,
				Container:   c.Name,
				Running:     running,
				Ready:       ready,
				Terminating: terminating,
				Cron:        cron,
				Started:     started,
			})
		}
	}
	return deployed, replicas
}

func isCronPod(c controllers, pod *corev1.Pod) bool {
	if pod.Labels[cronLabel] != "" {
		return true
	}
	var seen map[types.UID]bool
	var cur metav1.Object = pod
	for {
		owner := metav1.GetControllerOf(cur)
		if owner == nil || owner.UID == "" {
			return false
		}
		if owner.Kind == "CronJob" || owner.Kind == "Job" {
			return true
		}
		above, ok := c[owner.UID]
		if !ok || above.GetNamespace() != cur.GetNamespace() {
			return false
		}
		switch above.(type) {
		case *batchv1.CronJob, *batchv1.Job:
			return true
		}
		if seen == nil {
			seen = map[types.UID]bool{}
		}
		if seen[above.GetUID()] {
			return false
		}
		seen[above.GetUID()] = true
		cur = above
	}
}

func (a *api) exec(ctx context.Context, namespace, pod, container string, command ...string) (string, error) {
	var stdout, stderr bytes.Buffer
	err := a.execStream(ctx, execRequest{
		namespace: namespace,
		pod:       pod,
		container: container,
		command:   command,
		stdout:    &stdout,
		stderr:    &stderr,
	})
	if err == nil {
		return stdout.String(), nil
	}
	if ctx.Err() != nil {
		return "", context.Cause(ctx)
	}
	if said := strings.TrimSpace(stderr.String()); said != "" {
		var exitErr *orchestrator.ExitError
		if errors.As(err, &exitErr) {
			return "", fmt.Errorf("running %s in %s: %s", strings.Join(command, " "), pod, said)
		}
	}
	return "", fmt.Errorf("running %s in %s: %w", strings.Join(command, " "), pod, err)
}

func (a *api) execStream(ctx context.Context, req execRequest) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	u := a.streams.CoreV1().RESTClient().Get().Resource("pods").Namespace(req.namespace).Name(req.pod).SubResource("exec").Timeout(0).
		VersionedParams(&corev1.PodExecOptions{
			Container: req.container,
			Command:   req.command,
			Stdin:     req.stdin != nil,
			Stdout:    true,
			Stderr:    !req.tty,
			TTY:       req.tty,
		}, scheme.ParameterCodec).URL()

	header, err := execHeaders(a.config, u.String())
	if err != nil {
		return err
	}
	if u.Scheme == "http" || u.Scheme == "ws" {
		u.Scheme = "ws"
	} else {
		u.Scheme = "wss"
	}
	tlsConfig, err := rest.TLSConfigFor(a.config)
	if err != nil {
		return errExecConfigInvalid
	}

	dial := a.config.Dial
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	sessionCtx, cancelSession := context.WithCancel(ctx)
	defer cancelSession()

	dialCtx, cancelDial := context.WithTimeout(sessionCtx, requestTimeout)
	var dialConnMu sync.Mutex
	var dialedConn net.Conn
	stopDial := context.AfterFunc(dialCtx, func() {
		dialConnMu.Lock()
		c := dialedConn
		dialConnMu.Unlock()
		if c != nil {
			c.Close()
		}
	})

	dialer := websocket.Dialer{
		TLSClientConfig: tlsConfig,
		Proxy:           a.config.Proxy,
		Subprotocols:    []string{execProtocol},
		NetDialContext: func(_ context.Context, network, addr string) (net.Conn, error) {
			conn, err := dial(dialCtx, network, addr)
			if err != nil {
				return nil, err
			}
			dialConnMu.Lock()
			dialedConn = conn
			ended := dialCtx.Err() != nil
			dialConnMu.Unlock()
			if ended {
				conn.Close()
				return nil, context.Cause(dialCtx)
			}
			return noDeadlines{conn}, nil
		},
	}

	conn, res, err := dialer.DialContext(dialCtx, u.String(), header)
	stopDial()
	cancelDial()
	if err != nil {
		var body []byte
		if res != nil {
			body, _ = io.ReadAll(io.LimitReader(res.Body, execMaxStatusBytes))
			res.Body.Close()
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if res != nil && res.StatusCode != http.StatusSwitchingProtocols {
			return decodePreUpgradeError(res.StatusCode, res.Status, body)
		}
		return err
	}
	defer conn.Close()

	if conn.Subprotocol() != execProtocol {
		conn.Close()
		return fmt.Errorf("unexpected exec protocol %q", conn.Subprotocol())
	}

	stopSession := context.AfterFunc(sessionCtx, func() { conn.Close() })
	defer stopSession()

	if req.ready != nil {
		if err := req.ready(); err != nil {
			conn.Close()
			return err
		}
	}

	sessionDone := make(chan struct{})
	activity := make(chan struct{}, 1)
	markActive := func() {
		select {
		case activity <- struct{}{}:
		default:
		}
	}
	conn.SetPongHandler(func(string) error {
		markActive()
		return nil
	})

	var (
		writeMu  sync.Mutex
		wg       sync.WaitGroup
		timedOut atomic.Bool
	)
	writeBinary := func(frame []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return conn.WriteMessage(websocket.BinaryMessage, frame)
	}

	pingInterval := execPingInterval
	silenceTimeout := execSilenceTimeout

	wg.Add(1)
	go func() {
		defer wg.Done()
		timer := time.NewTimer(silenceTimeout)
		defer timer.Stop()
		for {
			select {
			case <-sessionDone:
				return
			case <-activity:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(silenceTimeout)
			case <-timer.C:
				timedOut.Store(true)
				cancelSession()
				conn.Close()
				return
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(pingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-sessionDone:
				return
			case <-ticker.C:
				if err := conn.WriteControl(websocket.PingMessage, nil, time.Time{}); err != nil {
					return
				}
			}
		}
	}()

	if req.tty && req.resize != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-sessionDone:
					return
				case sz, ok := <-req.resize:
					if !ok {
						return
					}
					if sz.Width == 0 || sz.Height == 0 {
						continue
					}
					payload, err := json.Marshal(execResizePayload{Width: sz.Width, Height: sz.Height})
					if err != nil {
						continue
					}
					frame := make([]byte, 1+len(payload)+1)
					frame[0] = execResize
					copy(frame[1:], payload)
					frame[len(frame)-1] = '\n'
					if err := writeBinary(frame); err != nil {
						return
					}
				}
			}
		}()
	}

	if req.stdin != nil {
		go func() {
			buf := make([]byte, 1+execStdinChunk)
			buf[0] = execStdin
			for {
				n, readErr := req.stdin.Read(buf[1:])
				if n > 0 {
					if err := writeBinary(buf[:1+n]); err != nil {
						return
					}
				}
				if readErr != nil {
					_ = writeBinary([]byte{execClose, execStdin})
					return
				}
			}
		}()
	}

	stdout := req.stdout
	if stdout == nil {
		stdout = io.Discard
	}
	stderr := req.stderr
	if stderr == nil {
		stderr = io.Discard
	}

	demux := execDemux{
		stdout: stdout,
		stderr: stderr,
		tty:    req.tty,
	}
	readBuf := make([]byte, execStdinChunk)
	var writeErr error

	for {
		msgType, r, err := conn.NextReader()
		if err != nil {
			break
		}
		markActive()
		if msgType != websocket.BinaryMessage {
			_, _ = io.CopyBuffer(io.Discard, r, readBuf)
			continue
		}
		if err := demux.readFrame(r, readBuf); err != nil {
			writeErr = err
			cancelSession()
			conn.Close()
			break
		}
	}

	close(sessionDone)
	conn.Close()
	wg.Wait()

	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if writeErr != nil {
		return writeErr
	}
	if demux.gotStatus {
		return decodeExecStatus(demux.statusBuf.Bytes(), demux.statusTruncated)
	}
	if timedOut.Load() {
		return fmt.Errorf("connection to %s timed out", req.pod)
	}
	return fmt.Errorf("connection to %s ended before the command finished", req.pod)
}

type execDemux struct {
	stdout          io.Writer
	stderr          io.Writer
	tty             bool
	statusBuf       bytes.Buffer
	gotStatus       bool
	statusTruncated bool
}

func (d *execDemux) take(msg []byte) error {
	if len(msg) == 0 {
		return nil
	}
	return d.readFrame(bytes.NewReader(msg), nil)
}

func (d *execDemux) readFrame(r io.Reader, buf []byte) error {
	var ch [1]byte
	n, err := io.ReadFull(r, ch[:])
	if n == 0 {
		return nil
	}
	if err != nil && err != io.EOF {
		return nil
	}
	switch ch[0] {
	case execStdout:
		return copyStream(d.stdout, r, buf)
	case execStderr:
		if d.tty {
			_, _ = io.CopyBuffer(io.Discard, r, buf)
			return nil
		}
		return copyStream(d.stderr, r, buf)
	case execStatus:
		d.gotStatus = true
		rem := execMaxStatusBytes - d.statusBuf.Len()
		if rem > 0 {
			_, _ = io.Copy(&d.statusBuf, io.LimitReader(r, int64(rem)))
		}
		var extra [1]byte
		if n, _ := r.Read(extra[:]); n > 0 {
			d.statusTruncated = true
			_, _ = io.CopyBuffer(io.Discard, r, buf)
		}
		return nil
	default:
		_, _ = io.CopyBuffer(io.Discard, r, buf)
		return nil
	}
}

func copyStream(dst io.Writer, src io.Reader, buf []byte) error {
	if len(buf) == 0 {
		buf = make([]byte, execStdinChunk)
	}
	for {
		nr, rerr := src.Read(buf)
		if nr > 0 {
			nw, werr := dst.Write(buf[:nr])
			if werr != nil {
				return werr
			}
			if nw != nr {
				return io.ErrShortWrite
			}
		}
		if rerr != nil {
			return nil
		}
	}
}

type headerCapture struct {
	header http.Header
}

func (h *headerCapture) RoundTrip(req *http.Request) (*http.Response, error) {
	h.header = req.Header.Clone()
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
}

func execHeaders(cfg *rest.Config, rawURL string) (http.Header, error) {
	tcfg, err := cfg.TransportConfig()
	if err != nil {
		return nil, errExecConfigInvalid
	}
	capture := &headerCapture{}
	rt, err := transport.HTTPWrappersForConfig(tcfg, capture)
	if err != nil {
		return nil, errExecConfigInvalid
	}
	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, errExecConfigInvalid
	}
	if _, err := rt.RoundTrip(req); err != nil {
		return nil, errors.New("exec client authentication failed")
	}
	if capture.header == nil {
		return http.Header{}, nil
	}
	return capture.header, nil
}

func decodeExecStatus(data []byte, truncated bool) error {
	if truncated {
		return errors.New("its status can't be read: status exceeds size limit")
	}
	var status metav1.Status
	if err := json.Unmarshal(data, &status); err != nil {
		return fmt.Errorf("its status can't be read: %w", err)
	}
	if status.Status == metav1.StatusSuccess {
		return nil
	}
	if status.Status == metav1.StatusFailure && status.Reason == "NonZeroExitCode" && status.Details != nil {
		for _, c := range status.Details.Causes {
			if c.Type == "ExitCode" {
				code, err := strconv.ParseUint(c.Message, 10, 8)
				if err == nil && code >= 1 && code <= 255 {
					return &orchestrator.ExitError{Code: int(code)}
				}
			}
		}
	}
	if msg := strings.TrimSpace(status.Message); msg != "" {
		return errors.New(msg)
	}
	return errors.New("command failed")
}

func decodePreUpgradeError(statusCode int, statusText string, body []byte) error {
	if statusCode == http.StatusNotFound || statusCode == http.StatusBadRequest {
		return orchestrator.ErrNoContainer
	}
	statusText = strings.TrimSpace(statusText)
	if statusText == "" {
		statusText = http.StatusText(statusCode)
	}
	if statusText == "" {
		statusText = "exec handshake failed"
	}
	var status metav1.Status
	if json.Unmarshal(body, &status) == nil {
		if msg := strings.TrimSpace(status.Message); msg != "" {
			return fmt.Errorf("%s: %s", statusText, msg)
		}
	}
	plain := body
	if len(plain) > execMaxPlainErrorBytes {
		plain = plain[:execMaxPlainErrorBytes]
	}
	if msg := strings.TrimSpace(string(plain)); msg != "" {
		return fmt.Errorf("%s: %s", statusText, msg)
	}
	return errors.New(statusText)
}

type noDeadlines struct{ net.Conn }

func (noDeadlines) SetDeadline(time.Time) error      { return nil }
func (noDeadlines) SetReadDeadline(time.Time) error  { return nil }
func (noDeadlines) SetWriteDeadline(time.Time) error { return nil }
