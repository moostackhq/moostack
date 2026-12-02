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
	drawn  []int
	closed bool
	// midLine says the last line a command's output wrote through a
	// pipe has no line break.
	midLine bool
}

// New is a Report written to out.
func New(out io.Writer, o Options) *Report {
	if o.Size == nil {
		o.Size = func() (int, int) { return 80, 24 }
	}
	return &Report{out: out, o: o}
}

// Say reports a line that stays, as clean has it.
func (r *Report) Say(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.print(clean(fmt.Sprintf(format, args...)))
}

// Warn reports a warning, above the running step, as clean has it.
func (r *Report) Warn(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.print(r.color(yellow, "Warning:") + " " + clean(fmt.Sprintf(format, args...)))
}

// Close ends the report. A step still running was interrupted: it ends
// as one that failed, without the output of its command, and Close
// returns once it has. A step reports nothing from then on.
func (r *Report) Close() {
	r.mu.Lock()
	s := r.step
	r.closed = true
	if !r.o.Terminal {
		r.endLine()
	}
	r.mu.Unlock()
	if s != nil {
		s.end(false, false)
	}
}

// print writes lines that stay, above the running step.
func (r *Report) print(lines ...string) {
	if !r.o.Terminal {
		for _, l := range lines {
			r.plain(l)
		}
		return
	}
	r.draw(lines)
}

// plain writes line through a pipe, on a line of its own.
func (r *Report) plain(line string) {
	r.endLine()
	fmt.Fprintln(r.out, line)
}

// endLine ends the line a command's output left without its line
// break through a pipe.
func (r *Report) endLine() {
	if r.midLine {
		io.WriteString(r.out, "\n")
		r.midLine = false
	}
}

// Step is a step of the operation, from Report.Step until Done or Fail.
type Step struct {
	r       *Report
	label   string
	started time.Time
	// state is what a step without items waits for now.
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
	// over is closed once the step's end is drawn.
	over chan struct{}
}

// Step starts a step. label says what is being done, as "Pushing web",
// and is shown as clean has it.
func (r *Report) Step(label string) *Step {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := &Step{r: r, label: clean(label), started: time.Now(), stop: make(chan struct{}), stopped: make(chan struct{}), over: make(chan struct{})}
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

// State says what the step waits for now, when it has no items.
// The same text again reports nothing. The text is shown as clean has
// it.
func (s *Step) State(format string, args ...any) {
	text := clean(fmt.Sprintf(format, args...))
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

// Progress says that complete of total bytes are transferred.
func (s *Step) Progress(complete, total int64) {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	s.complete, s.total = max(0, min(complete, total)), total
}

// Output is where a command the step runs writes what it prints. A
// terminal shows each line as clean has it.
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
		lines[i] = clean(strings.TrimSuffix(l, "\r"))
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
// of its command's output gets all of it.
func (s *Step) Fail() { s.end(false, true) }

// Interrupt ends the step: it was interrupted. It ends as one that
// failed, without the output of its command.
func (s *Step) Interrupt() { s.end(false, false) }

func (s *Step) end(ok, output bool) {
	r := s.r
	r.mu.Lock()
	if s.ended {
		r.mu.Unlock()
		<-s.over
		return
	}
	s.ended = true
	if !r.o.Terminal {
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
	if partial := clean(s.partial); partial != "" {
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
	r.step = nil
	r.draw(above)
	io.WriteString(r.out, showCursor)
}

// Item is one of what a step waits for.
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

// Item adds an item the step waits for. Its name and its states are
// shown as clean has them.
func (s *Step) Item(name string) *Item {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	it := &Item{s: s, name: clean(name)}
	s.items = append(s.items, it)
	return it
}

// State says where the item is now. The same text again reports
// nothing.
func (it *Item) State(format string, args ...any) { it.set(waiting, fmt.Sprintf(format, args...)) }

// Done says that the item is there, as text says.
func (it *Item) Done(format string, args ...any) { it.set(done, fmt.Sprintf(format, args...)) }

// Fail says that the item failed, as text says.
func (it *Item) Fail(format string, args ...any) { it.set(failed, fmt.Sprintf(format, args...)) }

func (it *Item) set(end itemEnd, text string) {
	text = clean(text)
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
