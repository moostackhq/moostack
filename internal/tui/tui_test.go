package tui

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/tonistiigi/vt100"
)

var update = flag.Bool("update", false, "write the golden files")

func golden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if *update {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("%s:\n got:\n%s\nwant:\n%s", name, got, want)
	}
}

type terminal struct {
	mu            sync.Mutex
	v             *vt100.VT100
	width, height int
	written       bytes.Buffer
}

func newTerminal(width, height int) *terminal {
	return &terminal{v: vt100.NewVT100(height, width), width: width, height: height}
}

func (t *terminal) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.written.Write(p)
	return t.v.Write(p)
}

func (t *terminal) report() *Report {
	return New(t, Options{Terminal: true, Color: true, Window: 5, Size: func() (int, int) {
		t.mu.Lock()
		defer t.mu.Unlock()
		return t.width, t.height
	}})
}

func (t *terminal) redrawn(tb testing.TB) {
	tb.Helper()
	t.mu.Lock()
	before := t.written.Len()
	t.mu.Unlock()
	for range 200 {
		time.Sleep(5 * time.Millisecond)
		t.mu.Lock()
		now := t.written.Len()
		t.mu.Unlock()
		if now != before {
			return
		}
	}
	tb.Fatal("the running step wasn't drawn again within a second")
}

func (t *terminal) screen() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var rows []string
	for _, row := range t.v.Content {
		rows = append(rows, strings.TrimRight(string(row), " "))
	}
	for len(rows) > 0 && rows[len(rows)-1] == "" {
		rows = rows[:len(rows)-1]
	}
	text := strings.Join(rows, "\n") + "\n"
	for _, frame := range spinner {
		text = strings.ReplaceAll(text, frame, "*")
	}
	return text
}

func (t *terminal) cursorShown() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	written := t.written.String()
	return strings.LastIndex(written, showCursor) >= strings.LastIndex(written, hideCursor)
}

func deploy(r *Report) (waiting *Step, web, worker *Item) {
	r.Say("Deploying shop to prod")
	s := r.Step("Building web for linux/amd64")
	for _, line := range []string{"#1 load build definition", "#2 load metadata", "#3 FROM golang", "#4 COPY go.mod", "#5 RUN go mod download", "#6 RUN go build", "#7 exporting"} {
		s.Output().Write([]byte(line + "\n"))
	}
	s.Done()
	s = r.Step("Pushing web")
	s.Progress(48_000_000, 48_000_000)
	s.Done()
	r.Step("Applying shop").Done()
	waiting = r.Step("Waiting for shop to be ready")
	web, worker = waiting.Item("web"), waiting.Item("worker")
	web.State("1 of 2 running: waiting for its health check")
	worker.Done("1 of 1 running")
	return waiting, web, worker
}

func TestAStepIsRedrawnWhileItRunsAndIsOneLineOnceItEnds(t *testing.T) {
	term := newTerminal(80, 24)
	r := term.report()
	waiting, web, _ := deploy(r)
	term.redrawn(t)
	golden(t, "waiting.screen.golden", term.screen())
	if term.cursorShown() {
		t.Error("the cursor is shown while a step runs")
	}

	r.Warn("web has no health check; it counts as ready once it starts.")
	golden(t, "warned.screen.golden", term.screen())

	web.Done("2 of 2 running")
	waiting.Done()
	r.Close()
	golden(t, "deployed.screen.golden", term.screen())
	if !term.cursorShown() {
		t.Error("the cursor is hidden after the last step ended")
	}
}

func TestAStepThatFailsKeepsItsItemsAndAllOfItsOutput(t *testing.T) {
	term := newTerminal(80, 24)
	r := term.report()
	waiting, _, worker := deploy(r)
	worker.Fail("0 of 1 running: exited with code 1, restarted 3 times")
	waiting.Fail()
	golden(t, "never-ready.screen.golden", term.screen())

	term = newTerminal(80, 24)
	r = term.report()
	r.Say("Deploying shop to prod")
	s := r.Step("Building web for linux/amd64")
	for _, line := range []string{"#1 load build definition", "#2 load metadata", "#3 FROM golang", "#4 COPY go.mod", "#5 RUN go mod download", "#6 RUN go build"} {
		s.Output().Write([]byte(line + "\n"))
	}
	s.Output().Write([]byte("#6 ERROR: exit code: 1"))
	term.redrawn(t)
	golden(t, "building.screen.golden", term.screen())
	s.Fail()
	golden(t, "build-fails.screen.golden", term.screen())
	if !term.cursorShown() {
		t.Error("the cursor is hidden after a step failed")
	}
}

func TestClosingAReportEndsItsRunningStepAsFailedWithoutItsOutput(t *testing.T) {
	term := newTerminal(80, 24)
	r := term.report()
	r.Say("Deploying shop to prod")
	s := r.Step("Building web for linux/amd64")
	s.Output().Write([]byte("#1 load build definition\n#2 load metadata\n"))
	r.Close()
	golden(t, "interrupted.screen.golden", term.screen())
	if !term.cursorShown() {
		t.Error("the cursor is hidden after the report was closed")
	}
	s.Done()
	r.Close()
	golden(t, "interrupted.screen.golden", term.screen())

	term = newTerminal(80, 24)
	r = term.report()
	r.Say("Deploying shop to prod")
	s = r.Step("Building web for linux/amd64")
	s.Output().Write([]byte("#1 load build definition\n#2 load metadata\n"))
	s.Interrupt()
	golden(t, "interrupted.screen.golden", term.screen())
	if !term.cursorShown() {
		t.Error("the cursor is hidden after a step was interrupted")
	}
}

func TestAStepShowsItsStateAndATransferItsBar(t *testing.T) {
	term := newTerminal(80, 24)
	r := term.report()
	s := r.Step("Installing k3s")
	s.State("downloading k3s v1.37.2+k3s1")
	s.State("downloading k3s v1.37.2+k3s1")
	term.redrawn(t)
	golden(t, "state.screen.golden", term.screen())
	s.Done()

	s = r.Step("Pushing web")
	s.Progress(500_000, 900_000)
	term.redrawn(t)
	golden(t, "transfer-small.screen.golden", term.screen())
	s.Progress(6_000_000, 48_000_000)
	term.redrawn(t)
	golden(t, "transfer.screen.golden", term.screen())
	s.Progress(48_000_000, 48_000_000)
	s.Done()
	r.Close()
	golden(t, "transferred.screen.golden", term.screen())
}

func TestNoRedrawnLineIsWiderOrTheStepTallerThanTheTerminal(t *testing.T) {
	term := newTerminal(34, 24)
	deploy(term.report())
	term.redrawn(t)
	golden(t, "narrow.screen.golden", term.screen())

	term = newTerminal(80, 10)
	r := term.report()
	s := r.Step("Waiting for 30 apps to be ready")
	for i := range 30 {
		it := s.Item("app-" + string(rune('a'+i%26)) + string(rune('a'+i/26)))
		if i < 19 {
			it.Done("1 of 1 running")
		} else {
			it.State("0 of 1 running: starting")
		}
	}
	term.redrawn(t)
	golden(t, "many.screen.golden", term.screen())
	r.Close()
}

func TestATerminalMadeNarrowerHasItsStepDrawnOverTheRowsItsLinesWrapInto(t *testing.T) {
	term := newTerminal(80, 24)
	r := term.report()
	s := r.Step("Building web for linux/amd64")
	s.Output().Write([]byte(strings.Repeat("x", 60) + "\n" + strings.Repeat("y", 30) + "\n"))
	term.redrawn(t)
	term.mu.Lock()
	term.written.Reset()
	term.width = 40
	term.mu.Unlock()
	term.redrawn(t)
	term.mu.Lock()
	written := term.written.String()
	term.mu.Unlock()
	r.Close()
	if !strings.HasPrefix(written, "\x1b[4A") {
		t.Errorf("the redraw after the terminal went from 80 to 40 columns starts with %q, want the cursor moved up 4 rows", written[:min(len(written), 12)])
	}
}

func TestThroughAPipeEveryStepAndChangeOfAStateIsALineWrittenOnce(t *testing.T) {
	var out bytes.Buffer
	r := New(&out, Options{})
	waiting, web, worker := deploy(r)
	web.State("1 of 2 running: waiting for its health check")
	r.Warn("web has no health check; it counts as ready once it starts.")
	worker.Done("1 of 1 running")
	web.Done("2 of 2 running")
	waiting.Done()
	s := r.Step("Installing k3s")
	s.State("downloading k3s")
	s.State("downloading k3s")
	s.State("starting k3s")
	s.Fail()
	r.Close()
	golden(t, "piped.golden", out.String())
	if strings.Contains(out.String(), "\x1b") {
		t.Error("the piped form has an escape sequence")
	}
}

func TestATimeIsWholeSecondsAndNothingUnderOne(t *testing.T) {
	for d, want := range map[time.Duration]string{
		0:                               "",
		999 * time.Millisecond:          "",
		time.Second:                     "1s",
		8900 * time.Millisecond:         "8s",
		59 * time.Second:                "59s",
		time.Minute:                     "1m00s",
		65 * time.Second:                "1m05s",
		59*time.Minute + 59*time.Second: "59m59s",
		time.Hour:                       "1h00m",
		62 * time.Minute:                "1h02m",
		25 * time.Hour:                  "25h00m",
	} {
		if got := elapsed(d); got != want {
			t.Errorf("elapsed(%v) = %q, want %q", d, got, want)
		}
	}
}

func TestABarFillsWithTheTransfer(t *testing.T) {
	for _, c := range []struct {
		complete, total int64
		want            string
	}{
		{0, 218_400_000, "[--------------------] 0/218 MB"},
		{98_000_000, 218_400_000, "[########------------] 98/218 MB"},
		{218_399_999, 218_400_000, "[###################-] 218/218 MB"},
		{218_400_000, 218_400_000, "[####################] 218/218 MB"},
	} {
		if got := bar(c.complete, c.total); got != c.want {
			t.Errorf("bar(%d, %d) = %q, want %q", c.complete, c.total, got, c.want)
		}
	}
}

func FuzzACommandsLineIsShownWithoutEscapeSequencesAndControlCharacters(f *testing.F) {
	for _, seed := range []string{"plain", "\x1b[31mred\x1b[0m", "a\tb", "\x1b]0;title\x07", "\x1b[2J\x1b[H", "bell\x07", "\x1b", "\x1b[", "é\u009b31m"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, line string) {
		for _, c := range Clean(line) {
			if c < 0x20 || c >= 0x7f && c < 0xa0 {
				t.Fatalf("Clean(%q) = %q, with the control character %q", line, Clean(line), c)
			}
		}
		plain := !strings.ContainsFunc(line, func(c rune) bool { return c < 0x20 || c >= 0x7f && c < 0xa0 || c == utf8.RuneError })
		if plain && Clean(line) != line {
			t.Fatalf("Clean(%q) = %q, want a line without control characters as it is", line, Clean(line))
		}
	})
}

func TestThroughAPipeAnItemThatEndsInTheStateItWaitedInIsWrittenOnce(t *testing.T) {
	var out bytes.Buffer
	r := New(&out, Options{})
	s := r.Step("Waiting for shop to be ready")
	web, worker := s.Item("web"), s.Item("worker")
	web.State("1 of 1 running")
	web.Done("1 of 1 running")
	worker.State("0 of 1 running: starting")
	worker.Fail("0 of 1 running: starting")
	s.Fail()
	if want := "Waiting for shop to be ready...\n  web: 1 of 1 running\n  worker: 0 of 1 running: starting\n"; out.String() != want {
		t.Errorf("the piped form is:\n%s\nwant:\n%s", out.String(), want)
	}
}

func TestAnItemsNameAndStateAreShownWithoutEscapeSequences(t *testing.T) {
	const attack = "\x1b[2J\x1b[H\x07"
	term := newTerminal(80, 24)
	r := term.report()
	s := r.Step("Waiting for shop to be ready")
	s.State("pulling" + attack)
	s.Item("we" + attack + "b").Fail("0 of 1 running: " + attack + "can't pull the image")
	s.Fail()
	if want := "✗ Waiting for shop to be ready  pulling\n    ✗ web  0 of 1 running: can't pull the image\n"; term.screen() != want {
		t.Errorf("the terminal shows:\n%s\nwant:\n%s", term.screen(), want)
	}
	if written := term.written.String(); strings.Contains(written, "\x1b[2J") || strings.Contains(written, "\x07") {
		t.Errorf("the terminal was written %q, with the sequences of a state", written)
	}
}

func FuzzAnItemsNameAndStateAreWrittenThroughAPipeWithoutControlCharacters(f *testing.F) {
	for _, seed := range []string{"plain", "\x1b[31mred\x1b[0m", "a\tb", "\x1b]0;title\x07", "two\nlines", "bell\x07", "\x1b", "é\u009b31m"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, text string) {
		var out bytes.Buffer
		r := New(&out, Options{})
		r.Say("%s", text)
		r.Warn("%s", text)
		r.Step(text).Done()
		s := r.Step("Waiting")
		s.State("%s", text)
		s.Item(text).State("%s", text)
		s.Item("done").Done("%s", text)
		s.Item("failed").Fail("%s", text)
		s.Fail()
		if lines := strings.Count(out.String(), "\n"); lines > 8 {
			t.Fatalf("%q was written as %d lines: %q", text, lines, out.String())
		}
		for _, c := range out.String() {
			if c != '\n' && (c < 0x20 || c >= 0x7f && c < 0xa0) {
				t.Fatalf("%q was written as %q, with the control character %q", text, out.String(), c)
			}
		}
	})
}

func TestALongNameLeavesEveryItemItsStateWhileTheStepRunsAndAllOfItOnceItFailed(t *testing.T) {
	const name = "the-container-whose-name-is-as-long-as-a-name-can-get-to-be"
	for width, want := range map[int]struct{ running, failed string }{
		80: {
			running: "* Waiting for shop to be ready\n" +
				"    * " + name + "  0 of 1 runn…\n" +
				"    * web                 0 of 1 running: can't pull the image\n" +
				"    * worker-of-the-shop  0 of 1 running: starting\n",
			failed: "✗ Waiting for shop to be ready\n" +
				"    ✗ " + name + "  0 of 1 runnin\ng: starting\n" +
				"    ✗ web                 0 of 1 running: can't pull the image\n" +
				"    - worker-of-the-shop  0 of 1 running: starting\n",
		},
		40: {
			running: "* Waiting for shop to be ready\n" +
				"    * the-container-whose-name-is-as-l…\n" +
				"    * web  0 of 1 running: can't pull …\n" +
				"    * worker-of-the-shop  0 of 1 runni…\n",
			failed: "✗ Waiting for shop to be ready\n" +
				"    ✗ the-container-whose-name-is-as-lon\ng-as-a-name-can-get-to-be  0 of 1 runnin\ng: starting\n" +
				"    ✗ web  0 of 1 running: can't pull th\ne image\n" +
				"    - worker-of-the-shop  0 of 1 running\n: starting\n",
		},
	} {
		term := newTerminal(width, 24)
		r := term.report()
		s := r.Step("Waiting for shop to be ready")
		long, web, worker := s.Item(name), s.Item("web"), s.Item("worker-of-the-shop")
		long.State("0 of 1 running: starting")
		web.State("0 of 1 running: can't pull the image")
		worker.State("0 of 1 running: starting")
		term.redrawn(t)
		if got := term.screen(); got != want.running {
			t.Errorf("at %d columns the running step shows:\n%s\nwant:\n%s", width, got, want.running)
		}
		long.Fail("0 of 1 running: starting")
		web.Fail("0 of 1 running: can't pull the image")
		s.Fail()
		if got := term.screen(); got != want.failed {
			t.Errorf("at %d columns the failed step shows:\n%s\nwant:\n%s", width, got, want.failed)
		}
	}
}

func TestOnATerminalAnItemWhoseOutcomeChangesAndWhoseTextDoesntChangesItsMark(t *testing.T) {
	term := newTerminal(80, 24)
	r := term.report()
	s := r.Step("Waiting for shop to be ready")
	web, worker := s.Item("web"), s.Item("worker")
	web.State("1 of 1 running")
	web.Done("1 of 1 running")
	worker.State("0 of 1 running: starting")
	worker.Fail("0 of 1 running: starting")
	s.Fail()
	if want := "✗ Waiting for shop to be ready\n    ✓ web     1 of 1 running\n    ✗ worker  0 of 1 running: starting\n"; term.screen() != want {
		t.Errorf("the terminal shows:\n%s\nwant:\n%s", term.screen(), want)
	}
}

func TestATitleAWarningAndALabelAreShownWithoutEscapeSequences(t *testing.T) {
	const attack = "\x1b[2J\x1b[H\x07"
	term := newTerminal(80, 24)
	r := term.report()
	r.Say("Deploying %s", "shop"+attack)
	s := r.Step("Waiting for " + attack + "shop")
	r.Warn("shop.example.com has no certificate yet: %s", "the order"+attack+" is pending")
	s.Fail()
	if want := "Deploying shop\nWarning: shop.example.com has no certificate yet: the order is pending\n✗ Waiting for shop\n"; term.screen() != want {
		t.Errorf("the terminal shows:\n%s\nwant:\n%s", term.screen(), want)
	}
	if written := term.written.String(); strings.Contains(written, "\x1b[2J") || strings.Contains(written, "\x07") {
		t.Errorf("the terminal was written %q, with the sequences of a text", written)
	}
}

func TestAStepStartedOnceTheReportIsClosedReportsNothing(t *testing.T) {
	term := newTerminal(80, 24)
	r := term.report()
	r.Step("Applying shop")
	r.Close()
	before := term.written.Len()
	s := r.Step("Waiting for shop to be ready")
	s.State("pulling")
	s.Item("web").Fail("0 of 1 running")
	s.Output().Write([]byte("a line\n"))
	s.Fail()
	r.Close()
	if after := term.written.String()[before:]; after != "" || !term.cursorShown() {
		t.Errorf("a step started after the report was closed wrote %q, and the cursor is shown: %t", after, term.cursorShown())
	}
	var out bytes.Buffer
	r = New(&out, Options{})
	r.Close()
	s = r.Step("Applying shop")
	s.State("pulling")
	s.Item("web").Fail("0 of 1 running")
	s.Output().Write([]byte("a line\n"))
	s.Done()
	s.Fail()
	if out.Len() != 0 {
		t.Errorf("through a pipe a step started after the report was closed wrote %q", out.String())
	}
}

func TestAReportClosedWhileItsStepEndsAndTheNextStartsLeavesTheCursorShown(t *testing.T) {
	for range 2000 {
		term := newTerminal(80, 24)
		r := term.report()
		s := r.Step("Applying shop")
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.Done()
			r.Step("Waiting for shop to be ready").Done()
		}()
		r.Close()
		if !term.cursorShown() {
			t.Fatal("the report was closed, and the cursor is hidden")
		}
		<-done
		if !term.cursorShown() {
			t.Fatal("a step that started as the report was closed left the cursor hidden")
		}
	}
}

func TestTheStatesStartAfterTheLongestNameOfAThirdOfTheWidthAtMost(t *testing.T) {
	term := newTerminal(30, 24)
	r := term.report()
	s := r.Step("Waiting")
	s.Item("web").State("starting")
	s.Item("tencharsss").State("starting")
	s.Item("elevenchars").State("starting")
	term.redrawn(t)
	if want := "* Waiting\n    * web         starting\n    * tencharsss  starting\n    * elevenchars  starting\n"; term.screen() != want {
		t.Errorf("at 30 columns the terminal shows:\n%s\nwant:\n%s", term.screen(), want)
	}
	s.Done()
}

func TestATextOfTwoLinesIsShownAsOneWithItsWordsApart(t *testing.T) {
	for _, between := range []string{"\n", "\r", "\v", "\f", "\t"} {
		var out bytes.Buffer
		r := New(&out, Options{})
		r.Warn("shop.example.com has no certificate yet: %s", "the order failed"+between+"rate limited")
		if want := "Warning: shop.example.com has no certificate yet: the order failed rate limited\n"; out.String() != want {
			t.Errorf("the warning with %q in it is written as %q, want %q", between, out.String(), want)
		}
	}
}

func TestThroughAPipeAStepThatRunsAsTheReportIsClosedReportsNothingMoreAndEndsTwice(t *testing.T) {
	var out bytes.Buffer
	r := New(&out, Options{})
	s := r.Step("Building web")
	web := s.Item("web")
	r.Close()
	s.State("pulling")
	web.State("0 of 1 running")
	s.Output().Write([]byte("a line\n"))
	s.Done()
	s.Fail()
	if want := "Building web...\n"; out.String() != want {
		t.Errorf("the pipe got %q, want %q", out.String(), want)
	}
}

func TestAFailedStepsOutputIsShownWithoutEscapeSequences(t *testing.T) {
	for _, window := range []int{5, 0} {
		term := newTerminal(80, 24)
		r := New(term, Options{Terminal: true, Window: window, Size: func() (int, int) { return 80, 24 }})
		s := r.Step("Building web")
		s.Output().Write([]byte("#5 RUN make\x1b[2J\x1b[H\x07\n#6 ERROR\x1b[2J"))
		s.Fail()
		if want := "#5 RUN make\n#6 ERROR\n✗ Building web\n"; term.screen() != want {
			t.Errorf("with a window of %d lines the terminal shows:\n%s\nwant:\n%s", window, term.screen(), want)
		}
		if written := term.written.String(); strings.Contains(written, "\x1b[2J") || strings.Contains(written, "\x07") {
			t.Errorf("with a window of %d lines the terminal was written %q, with the sequences of the output", window, written)
		}
	}
}

func TestThroughAPipeWhatFollowsOutputWithoutALineBreakIsOnALineOfItsOwn(t *testing.T) {
	const built = "Building web...\n#1 a line\n#2 no line break"
	for name, c := range map[string]struct {
		next func(r *Report, s *Step)
		want string
	}{
		"the next step": {func(r *Report, s *Step) {
			s.Done()
			r.Step("Pushing web").Done()
		}, built + "\nPushing web...\n"},
		"a state":              {func(_ *Report, s *Step) { s.State("linking") }, built + "\n  linking\n"},
		"an item":              {func(_ *Report, s *Step) { s.Item("web").State("linking") }, built + "\n  web: linking\n"},
		"a warning":            {func(r *Report, _ *Step) { r.Warn("web is large") }, built + "\nWarning: web is large\n"},
		"a line":               {func(r *Report, _ *Step) { r.Say("Built web") }, built + "\nBuilt web\n"},
		"more output":          {func(_ *Report, s *Step) { s.Output().Write([]byte(" and more\n")) }, built + " and more\n"},
		"the step done":        {func(_ *Report, s *Step) { s.Done() }, built + "\n"},
		"the step failed":      {func(_ *Report, s *Step) { s.Fail() }, built + "\n"},
		"the step interrupted": {func(_ *Report, s *Step) { s.Interrupt() }, built + "\n"},
		"the report's end":     {func(r *Report, _ *Step) { r.Close() }, built + "\n"},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			r := New(&out, Options{})
			s := r.Step("Building web")
			s.Output().Write([]byte("#1 a line\n#2 no line break"))
			c.next(r, s)
			if out.String() != c.want {
				t.Errorf("the report wrote %q, want %q", out.String(), c.want)
			}
		})
	}
}

func TestStepClearErasesSpinnerRestoresCursorAndIsIdempotent(t *testing.T) {
	term := newTerminal(80, 24)
	r := term.report()
	defer r.Close()

	r.Say("Header line")
	s := r.Step("Connecting to prod")
	term.redrawn(t)
	if got := term.screen(); !strings.Contains(got, "Connecting to prod") {
		t.Fatalf("spinner not drawn: %q", got)
	}
	if term.cursorShown() {
		t.Error("cursor should be hidden while step runs")
	}

	s.Clear()
	s.Clear()
	s.Done()
	s.Fail()
	s.Interrupt()

	if got := term.screen(); got != "Header line\n" {
		t.Errorf("screen after Clear = %q, want Header line only", got)
	}
	if !term.cursorShown() {
		t.Error("cursor not restored after Clear")
	}

	var plain bytes.Buffer
	pr := New(&plain, Options{})
	ps := pr.Step("Connecting to prod")
	before := plain.String()
	ps.Clear()
	if plain.String() != before {
		t.Errorf("non-terminal Clear wrote %q", plain.String()[len(before):])
	}

	raced := newTerminal(80, 24)
	rr := raced.report()
	rs := rr.Step("Connecting to prod")
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); rs.Clear() }()
	go func() { defer wg.Done(); rs.Interrupt() }()
	go func() { defer wg.Done(); rr.Close() }()
	wg.Wait()
	if !raced.cursorShown() {
		t.Error("cursor not restored after concurrent Clear/Interrupt/Close")
	}
}
