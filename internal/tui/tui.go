package tui

import (
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/term"
)

type Options struct {
	Terminal bool
	Color    bool
	Size     func() (width, height int)
	Window   int
}

const outputWindow = 5

func Detect(f *os.File, getenv func(string) string) Options {
	fd := int(f.Fd())
	o := Options{Terminal: term.IsTerminal(fd) && redraws(f, getenv), Window: outputWindow}
	o.Color = o.Terminal && getenv("NO_COLOR") == ""
	o.Size = func() (int, int) {
		w, h, err := term.GetSize(fd)
		if err != nil || w <= 0 || h <= 0 {
			return 80, 24
		}
		return w, h
	}
	return o
}

type Report struct {
	mu      sync.Mutex
	out     io.Writer
	o       Options
	step    *Step
	drawn   []int
	closed  bool
	midLine bool
}

func New(out io.Writer, o Options) *Report {
	if o.Size == nil {
		o.Size = func() (int, int) { return 80, 24 }
	}
	return &Report{out: out, o: o}
}

func (r *Report) Say(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.print(Clean(fmt.Sprintf(format, args...)))
}

func (r *Report) Warn(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.print(r.color(yellow, "Warning:") + " " + Clean(fmt.Sprintf(format, args...)))
}

func (r *Report) Close() {
	r.mu.Lock()
	s := r.step
	r.closed = true
	if !r.o.Terminal {
		r.endLine()
	}
	r.mu.Unlock()
	if s != nil {
		s.end(false, false, false)
	}
}

func (r *Report) print(lines ...string) {
	if !r.o.Terminal {
		for _, l := range lines {
			r.plain(l)
		}
		return
	}
	r.draw(lines)
}

func (r *Report) plain(line string) {
	r.endLine()
	fmt.Fprintln(r.out, line)
}

func (r *Report) endLine() {
	if r.midLine {
		io.WriteString(r.out, "\n")
		r.midLine = false
	}
}

type Step struct {
	r               *Report
	label           string
	started         time.Time
	state           string
	items           []*Item
	complete, total int64
	output          []string
	partial         string
	ended           bool
	frame           int
	stop            chan struct{}
	stopped         chan struct{}
	over            chan struct{}
}

func (r *Report) Step(label string) *Step {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := &Step{r: r, label: Clean(label), started: time.Now(), stop: make(chan struct{}), stopped: make(chan struct{}), over: make(chan struct{})}
	if r.step != nil {
		panic("tui: a step is still running")
	}
	if r.closed {
		s.ended = true
		close(s.stopped)
		close(s.over)
		return s
	}
	if !r.o.Terminal {
		r.plain(s.label + "...")
		close(s.stopped)
		return s
	}
	r.step = s
	io.WriteString(r.out, hideCursor)
	r.draw(nil)
	go s.animate()
	return s
}

func (s *Step) animate() {
	defer close(s.stopped)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-tick.C:
			s.r.mu.Lock()
			if !s.ended {
				s.frame++
				s.r.draw(nil)
			}
			s.r.mu.Unlock()
		}
	}
}

func (s *Step) State(format string, args ...any) {
	text := Clean(fmt.Sprintf(format, args...))
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	if s.ended || s.r.closed || s.state == text {
		return
	}
	s.state = text
	if !s.r.o.Terminal {
		s.r.plain("  " + text)
	}
}

func (s *Step) Progress(complete, total int64) {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	s.complete, s.total = max(0, min(complete, total)), total
}

func (s *Step) Output() io.Writer { return stepOutput{s} }

type stepOutput struct{ s *Step }

func (w stepOutput) Write(p []byte) (int, error) {
	s, r := w.s, w.s.r
	r.mu.Lock()
	defer r.mu.Unlock()
	if s.ended || r.closed {
		return len(p), nil
	}
	if !r.o.Terminal {
		if len(p) > 0 {
			r.midLine = p[len(p)-1] != '\n'
		}
		return r.out.Write(p)
	}
	lines := strings.Split(s.partial+string(p), "\n")
	s.partial = lines[len(lines)-1]
	lines = lines[:len(lines)-1]
	for i, l := range lines {
		lines[i] = Clean(strings.TrimSuffix(l, "\r"))
	}
	if r.o.Window > 0 {
		s.output = append(s.output, lines...)
	} else if len(lines) > 0 {
		r.draw(lines)
	}
	return len(p), nil
}

func (s *Step) Done() { s.end(true, false, false) }

func (s *Step) Fail() { s.end(false, true, false) }

func (s *Step) Interrupt() { s.end(false, false, false) }

func (s *Step) Clear() { s.end(true, false, true) }

func (s *Step) end(ok, output, clear bool) {
	r := s.r
	r.mu.Lock()
	if s.ended {
		r.mu.Unlock()
		<-s.over
		return
	}
	s.ended = true
	if !r.o.Terminal && !clear {
		r.endLine()
	}
	r.mu.Unlock()
	defer close(s.over)
	if !r.o.Terminal {
		return
	}
	close(s.stop)
	<-s.stopped

	r.mu.Lock()
	defer r.mu.Unlock()
	var above []string
	if !clear {
		if partial := Clean(s.partial); partial != "" {
			s.output = append(s.output, partial)
			if r.o.Window == 0 {
				above = append(above, partial)
			}
		}
		if output && r.o.Window > 0 {
			above = append(above, s.output...)
		}
		width, _ := r.o.Size()
		above = append(above, r.render(s.line(ok), width))
		if !ok {
			for _, it := range s.items {
				above = append(above, r.render(it.line(s, true, width), math.MaxInt))
			}
		}
	}
	r.step = nil
	r.draw(above)
	io.WriteString(r.out, showCursor)
}

type Item struct {
	s     *Step
	name  string
	state string
	end   itemEnd
}

type itemEnd int

const (
	waiting itemEnd = iota
	done
	failed
)

func (s *Step) Item(name string) *Item {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	it := &Item{s: s, name: Clean(name)}
	s.items = append(s.items, it)
	return it
}

func (it *Item) State(format string, args ...any) { it.set(waiting, fmt.Sprintf(format, args...)) }

func (it *Item) Done(format string, args ...any) { it.set(done, fmt.Sprintf(format, args...)) }

func (it *Item) Fail(format string, args ...any) { it.set(failed, fmt.Sprintf(format, args...)) }

func (it *Item) set(end itemEnd, text string) {
	text = Clean(text)
	r := it.s.r
	r.mu.Lock()
	defer r.mu.Unlock()
	if it.s.ended || r.closed {
		return
	}
	same := it.state == text
	it.end, it.state = end, text
	if !r.o.Terminal && !same {
		r.plain("  " + it.name + ": " + text)
	}
}
