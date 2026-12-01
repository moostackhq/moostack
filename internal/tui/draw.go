package tui

import (
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	hideCursor = "\x1b[?25l"
	showCursor = "\x1b[?25h"
	// eraseLine erases from the cursor to the end of the line, and
	// eraseBelow from the cursor to the end of the screen.
	eraseLine  = "\x1b[K"
	eraseBelow = "\x1b[J"

	green  = "32"
	red    = "31"
	yellow = "33"
	dim    = "2"

	markDone    = "✓"
	markFailed  = "✗"
	markStopped = "-"
	ellipsis    = "…"

	megabyte = 1000 * 1000
	barWidth = 20
)

var spinner = []string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}

// seg is a piece of a line in one style.
type seg struct{ style, text string }

// draw writes above, lines that stay, then the running step over what
// of it is on the terminal. The cursor rests on the line below it.
func (r *Report) draw(above []string) {
	var b strings.Builder
	if up := r.rows(); up > 0 {
		fmt.Fprintf(&b, "\x1b[%dA", up)
	}
	b.WriteString("\r")
	if len(above) > 0 {
		b.WriteString(eraseBelow)
		for _, l := range above {
			b.WriteString(l + "\n")
		}
	}
	lines := r.live()
	for _, l := range lines {
		b.WriteString(l + eraseLine + "\n")
	}
	b.WriteString(eraseBelow)
	r.drawn = r.drawn[:0]
	for _, l := range lines {
		r.drawn = append(r.drawn, utf8.RuneCountInString(escape.ReplaceAllString(l, "")))
	}
	io.WriteString(r.out, b.String())
}

// rows is how many rows the lines drawn last take on the terminal now.
// A terminal made narrower has wrapped the ones wider than it.
func (r *Report) rows() int {
	width, _ := r.o.Size()
	rows := 0
	for _, w := range r.drawn {
		rows += max(1, (w+width-1)/width)
	}
	return rows
}

// live is the lines of the running step, each narrower than the
// terminal, and fewer than it has rows.
func (r *Report) live() []string {
	s := r.step
	if s == nil {
		return nil
	}
	width, height := r.o.Size()
	rows := max(0, height-2)
	lines := []string{r.render(s.line(true), width)}

	tail := s.output[max(0, len(s.output)-min(r.o.Window, rows)):]
	for _, l := range tail {
		lines = append(lines, r.render([]seg{{dim, "    " + l}}, width))
	}
	rows -= len(tail)

	shown := s.items
	if len(shown) > rows {
		// The items still waited for go first, and the rest fold into
		// a count.
		shown = nil
		for _, it := range s.items {
			if it.end != done && len(shown) < rows-1 {
				shown = append(shown, it)
			}
		}
	}
	for _, it := range shown {
		lines = append(lines, r.render(it.line(s, false, width), width))
	}
	if more := len(s.items) - len(shown); more > 0 && rows > 0 {
		ready := 0
		for _, it := range s.items {
			if it.end == done {
				ready++
			}
		}
		lines = append(lines, r.render([]seg{{dim, fmt.Sprintf("    and %d more, %d of %d done", more, ready, len(s.items))}}, width))
	}
	return lines
}

// line is the step's line: its mark, its label, how long it has taken,
// and its state or its transfer. ok is false for a step that failed.
func (s *Step) line(ok bool) []seg {
	mark := seg{"", spinner[s.frame%len(spinner)]}
	switch {
	case s.ended && ok:
		mark = seg{green, markDone}
	case s.ended:
		mark = seg{red, markFailed}
	}
	line := []seg{mark, {"", " " + s.label}}
	if d := elapsed(time.Since(s.started)); d != "" {
		line = append(line, seg{dim, "  " + d})
	}
	switch {
	case s.total >= megabyte && s.ended && ok:
		line = append(line, seg{dim, fmt.Sprintf("  %d MB", megabytes(s.total))})
	case s.total >= megabyte:
		line = append(line, seg{"", "  " + bar(s.complete, s.total)})
	case s.state != "" && !(s.ended && ok):
		line = append(line, seg{dim, "  " + s.state})
	}
	return line
}

// line is the item's line under its step s, on a terminal of width
// columns. final is true once the step has ended. The states start in
// one column, after the longest name that takes a third of the width
// at most; a longer name has its state after it.
func (it *Item) line(s *Step, final bool, width int) []seg {
	mark := seg{"", spinner[s.frame%len(spinner)]}
	switch {
	case it.end == done:
		mark = seg{green, markDone}
	case it.end == failed:
		mark = seg{red, markFailed}
	case final:
		mark = seg{dim, markStopped}
	}
	name := 0
	for _, o := range s.items {
		if n := utf8.RuneCountInString(o.name); n <= width/3 {
			name = max(name, n)
		}
	}
	return []seg{{"", "    "}, mark, {"", fmt.Sprintf(" %-*s", name, it.name)}, {dim, "  " + it.state}}
}

// render is line as text narrower than width, cut with an ellipsis if
// it is longer.
func (r *Report) render(line []seg, width int) string {
	room := max(1, width-1)
	total := 0
	for _, s := range line {
		total += utf8.RuneCountInString(s.text)
	}
	cut := total > room
	if cut {
		room--
	}
	var b strings.Builder
	for _, s := range line {
		text := []rune(s.text)
		if len(text) > room {
			text = text[:room]
		}
		room -= len(text)
		if len(text) > 0 {
			b.WriteString(r.color(s.style, string(text)))
		}
	}
	if cut {
		b.WriteString(ellipsis)
	}
	return b.String()
}

func (r *Report) color(style, text string) string {
	if !r.o.Color || style == "" {
		return text
	}
	return "\x1b[" + style + "m" + text + "\x1b[0m"
}

// elapsed is d in whole seconds, as 8s, 1m05s or 1h02m, or nothing
// under a second.
func elapsed(d time.Duration) string {
	sec := int(d / time.Second)
	switch {
	case sec < 1:
		return ""
	case sec < 60:
		return fmt.Sprintf("%ds", sec)
	case sec < 3600:
		return fmt.Sprintf("%dm%02ds", sec/60, sec%60)
	}
	return fmt.Sprintf("%dh%02dm", sec/3600, sec%3600/60)
}

func megabytes(n int64) int64 { return (n + megabyte/2) / megabyte }

// bar is a bar of complete out of total bytes, with both in megabytes.
func bar(complete, total int64) string {
	filled := int(complete * barWidth / total)
	return fmt.Sprintf("[%s%s] %d/%d MB", strings.Repeat("#", filled), strings.Repeat("-", barWidth-filled), megabytes(complete), megabytes(total))
}

var escape = regexp.MustCompile(`\x1b\[[0-?]*[ -/]*[@-~]|\x1b.`)

// clean is line without escape sequences and control characters, each
// tab, line break and other space among them as a space.
func clean(line string) string {
	line = escape.ReplaceAllString(line, "")
	return strings.Map(func(c rune) rune {
		switch {
		case c == '\t', c == '\n', c == '\r', c == '\v', c == '\f':
			return ' '
		case c < 0x20 || c >= 0x7f && c < 0xa0:
			return -1
		}
		return c
	}, line)
}
