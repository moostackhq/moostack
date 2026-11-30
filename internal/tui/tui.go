package tui

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/term"
)

// Options say what a Report is written to.
type Options struct {
	// Terminal: lines can be redrawn in place.
	Terminal bool
	// Color: marks and secondary text are colored.
	Color bool
	// Size is the terminal's width and height now.
	Size func() (width, height int)
	// Window is how many of the last lines of a step's output a terminal
	// shows while the step runs. 0 prints every line as it comes.
	Window int
}

// outputWindow is how many lines of a step's output Detect has a
// terminal show.
const outputWindow = 5

// Detect is the Options for f: a terminal if f is one that redraws
// lines and shows UTF-8, colored unless NO_COLOR is set.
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

// Report is what the terminal shows of one operation. One step runs at
// a time.
type Report struct {
	mu   sync.Mutex
	out  io.Writer
	o    Options
	step *Step
	// drawn is the width of each line of the running step on the
	// terminal, above the cursor.
	drawn []int
}

// New is a Report written to out.
func New(out io.Writer, o Options) *Report {
	if o.Size == nil {
		o.Size = func() (int, int) { return 80, 24 }
	}
	return &Report{out: out, o: o}
}

// Say reports a line that stays.
func (r *Report) Say(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.print(fmt.Sprintf(format, args...))
}

// Warn reports a warning, above the running step.
func (r *Report) Warn(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.print(r.color(yellow, "Warning:") + " " + fmt.Sprintf(format, args...))
}

// Close ends the report. A step still running was interrupted: it ends
// as one that failed, without the output of its command.
func (r *Report) Close() {
	r.mu.Lock()
	s := r.step
	r.mu.Unlock()
	if s != nil {
		s.end(false, false)
	}
}

// print writes lines that stay, above the running step.
func (r *Report) print(lines ...string) {
	if !r.o.Terminal {
		for _, l := range lines {
			fmt.Fprintln(r.out, l)
		}
		return
	}
	r.draw(lines)
}

// Step is a step of the operation, from Report.Step until Done or Fail.
type Step struct {
	r       *Report
	label   string
	started time.Time
	// state is what a step that waits for one thing waits for now.
	state string
	items []*Item
	// complete and total are the bytes of a transfer.
	complete, total int64
	// output is the lines a command printed, and partial its last line
	// so far.
	output  []string
	partial string
	ended   bool
	frame   int
	stop    chan struct{}
	stopped chan struct{}
}

// Step starts a step. label says what is being done, as "Pushing web".
func (r *Report) Step(label string) *Step {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.step != nil {
		panic("tui: a step is still running")
	}
	s := &Step{r: r, label: label, started: time.Now(), stop: make(chan struct{}), stopped: make(chan struct{})}
	if !r.o.Terminal {
		fmt.Fprintln(r.out, label+"...")
		close(s.stopped)
		return s
	}
	r.step = s
	io.WriteString(r.out, hideCursor)
	r.draw(nil)
	go s.animate()
	return s
}

// animate redraws the step until it ends.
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

// State says what the step waits for now, when it waits for one thing.
// The same text again reports nothing.
func (s *Step) State(format string, args ...any) {
	text := fmt.Sprintf(format, args...)
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	if s.ended || s.state == text {
		return
	}
	s.state = text
	if !s.r.o.Terminal {
		fmt.Fprintln(s.r.out, "  "+text)
	}
}

// Progress says that complete of total bytes are transferred.
func (s *Step) Progress(complete, total int64) {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	s.complete, s.total = max(0, min(complete, total)), total
}

// Output is where a command the step runs writes what it prints.
func (s *Step) Output() io.Writer { return stepOutput{s} }

type stepOutput struct{ s *Step }

func (w stepOutput) Write(p []byte) (int, error) {
	s, r := w.s, w.s.r
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.o.Terminal {
		return r.out.Write(p)
	}
	if s.ended {
		return len(p), nil
	}
	lines := strings.Split(s.partial+string(p), "\n")
	s.partial = lines[len(lines)-1]
	lines = lines[:len(lines)-1]
	for i, l := range lines {
		lines[i] = strings.TrimSuffix(l, "\r")
	}
	if r.o.Window > 0 {
		s.output = append(s.output, lines...)
	} else if len(lines) > 0 {
		r.draw(lines)
	}
	return len(p), nil
}

// Done ends the step: it did what it says.
func (s *Step) Done() { s.end(true, false) }

// Fail ends the step: it failed. A terminal that showed the last lines
// of its command's output gets all of it. The error is the command's to
// print.
func (s *Step) Fail() { s.end(false, true) }

// Interrupt ends the step: it was interrupted. It ends as one that
// failed, without the output of its command.
func (s *Step) Interrupt() { s.end(false, false) }

func (s *Step) end(ok, output bool) {
	r := s.r
	r.mu.Lock()
	if s.ended {
		r.mu.Unlock()
		return
	}
	s.ended = true
	r.mu.Unlock()
	if !r.o.Terminal {
		return
	}
	close(s.stop)
	<-s.stopped

	r.mu.Lock()
	defer r.mu.Unlock()
	var above []string
	if s.partial != "" {
		s.output = append(s.output, s.partial)
		if r.o.Window == 0 {
			above = append(above, s.partial)
		}
	}
	if output && r.o.Window > 0 {
		above = append(above, s.output...)
	}
	width, _ := r.o.Size()
	above = append(above, r.render(s.line(ok), width))
	if !ok {
		for _, it := range s.items {
			above = append(above, r.render(it.line(s, true), width))
		}
	}
	r.step = nil
	r.draw(above)
	io.WriteString(r.out, showCursor)
}

// Item is one of the things a step waits for.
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

// Item adds a thing the step waits for.
func (s *Step) Item(name string) *Item {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	it := &Item{s: s, name: name}
	s.items = append(s.items, it)
	return it
}

// State says where the thing is now. The same text again reports
// nothing.
func (it *Item) State(format string, args ...any) { it.set(waiting, fmt.Sprintf(format, args...)) }

// Done says that the thing is there, as text says.
func (it *Item) Done(format string, args ...any) { it.set(done, fmt.Sprintf(format, args...)) }

// Fail says that the thing failed, as text says.
func (it *Item) Fail(format string, args ...any) { it.set(failed, fmt.Sprintf(format, args...)) }

func (it *Item) set(end itemEnd, text string) {
	r := it.s.r
	r.mu.Lock()
	defer r.mu.Unlock()
	if it.s.ended || it.end == end && it.state == text {
		return
	}
	it.end, it.state = end, text
	if !r.o.Terminal {
		fmt.Fprintf(r.out, "  %s: %s\n", it.name, text)
	}
}
