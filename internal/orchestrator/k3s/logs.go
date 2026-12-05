package k3s

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const maxFollowed = 50

func (b *Backend) Logs(ctx context.Context, app model.AppRef, o orchestrator.LogOptions, w io.Writer) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.logs(ctx, app, o, w))
}

func (b *Backend) logs(ctx context.Context, app model.AppRef, o orchestrator.LogOptions, w io.Writer) error {
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	ns, _, err := a.find(ctx, app)
	if err != nil {
		return err
	}
	pods, err := a.podsOf(ctx, app)
	if err != nil {
		return err
	}
	if len(pods) == 0 {
		return orchestrator.ErrNoReplicas
	}
	var logs []containerLog
	for _, p := range pods {
		for _, c := range p.Spec.InitContainers {
			logs = append(logs, containerLog{ns, p.Name, c.Name})
		}
		for _, c := range p.Spec.Containers {
			logs = append(logs, containerLog{ns, p.Name, c.Name})
		}
		for _, c := range p.Spec.EphemeralContainers {
			logs = append(logs, containerLog{ns, p.Name, c.Name})
		}
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	out := &lines{w: w, failed: stop}
	if !o.Follow {
		for _, l := range logs {
			if ctx.Err() != nil {
				out.broke(context.Cause(ctx))
				break
			}
			a.copyLog(ctx, l, o, out)
		}
		return out.result()
	}
	if len(logs) > maxFollowed {
		return fmt.Errorf("%s has %d containers, and the logs of at most %d are followed at once", app.Name, len(logs), maxFollowed)
	}
	var wg sync.WaitGroup
	for _, l := range logs {
		wg.Go(func() { a.copyLog(ctx, l, o, out) })
	}
	wg.Wait()
	return out.result()
}

func (b *Backend) ContainerLogs(ctx context.Context, id string, o orchestrator.LogOptions, w io.Writer) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.containerLogs(ctx, id, o, w))
}

func (b *Backend) containerLogs(ctx context.Context, id string, o orchestrator.LogOptions, w io.Writer) error {
	part := strings.Split(id, "/")
	if len(part) != 3 || slices.Contains(part, "") {
		return orchestrator.ErrNoContainer
	}
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	opts := &corev1.PodLogOptions{Container: part[2], Follow: o.Follow}
	if o.Tail >= 0 {
		tail := int64(o.Tail)
		opts.TailLines = &tail
	}
	stream, err := a.streams.CoreV1().Pods(part[0]).GetLogs(part[1], opts).Stream(ctx)
	if apierrors.IsNotFound(err) || apierrors.IsBadRequest(err) {
		return orchestrator.ErrNoContainer
	}
	if err != nil {
		return fmt.Errorf("reading the log of %s: %w", id, err)
	}
	defer stream.Close()
	buf := make([]byte, 32<<10)
	for {
		n, err := stream.Read(buf)
		if n > 0 {
			if _, err := w.Write(buf[:n]); err != nil {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading the log of %s: %w", id, err)
		}
	}
}

type containerLog struct {
	namespace, pod, container string
}

func (a *api) copyLog(ctx context.Context, l containerLog, o orchestrator.LogOptions, out *lines) {
	opts := &corev1.PodLogOptions{Container: l.container, Follow: o.Follow}
	if o.Tail >= 0 {
		tail := int64(o.Tail)
		opts.TailLines = &tail
	}
	stream, err := a.streams.CoreV1().Pods(l.namespace).GetLogs(l.pod, opts).Stream(ctx)
	if err != nil {
		if ctx.Err() != nil {
			out.broke(context.Cause(ctx))
			return
		}
		out.write("", []byte("error: "+err.Error()))
		return
	}
	defer stream.Close()
	prefix := "[pod/" + l.pod + "/" + l.container + "] "
	r := bufio.NewReader(stream)
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 && !out.write(prefix, line) {
			return
		}
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			out.broke(fmt.Errorf("reading the log of %s's %s: %w", l.pod, l.container, err))
			return
		}
	}
}

type lines struct {
	w      io.Writer
	failed func()

	mu               sync.Mutex
	writeErr, broken error
}

func (l *lines) write(prefix string, line []byte) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.writeErr != nil {
		return false
	}
	text := append([]byte(prefix), line...)
	if text[len(text)-1] != '\n' {
		text = append(text, '\n')
	}
	if _, err := l.w.Write(text); err != nil {
		l.writeErr = err
		l.failed()
		return false
	}
	return true
}

func (l *lines) broke(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.broken == nil {
		l.broken = err
	}
}

func (l *lines) result() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.writeErr != nil {
		return l.writeErr
	}
	return l.broken
}
