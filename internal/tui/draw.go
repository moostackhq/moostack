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
	eraseLine  = "\x1b[K"
	eraseBelow = "\x1b[J"

	bold   = "1"
	dim    = "2"
	red    = "31"
	green  = "32"
	yellow = "33"

	markDone    = "✓"
	markFailed  = "✗"
	markStopped = "-"
	ellipsis    = "…"

	megabyte = 1000 * 1000
	barWidth = 20
)

var spinner = []string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}

type seg struct{ style, text string }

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

func (r *Report) rows() int {
	width, _ := r.o.Size()
	rows := 0
	for _, w := range r.drawn {
		rows += max(1, (w+width-1)/width)
	}
	return rows
}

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

func bar(complete, total int64) string {
	filled := int(complete * barWidth / total)
	return fmt.Sprintf("[%s%s] %d/%d MB", strings.Repeat("#", filled), strings.Repeat("-", barWidth-filled), megabytes(complete), megabytes(total))
}

var escape = regexp.MustCompile(`\x1b\[[0-?]*[ -/]*[@-~]|\x1b.`)

func Clean(line string) string {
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
