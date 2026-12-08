package tui

import (
	"io"
	"os"
)

type Style struct {
	utf8  bool
	color bool
}

type TreeChars struct {
	Tee   string
	End   string
	Bar   string
	Space string
}

func NewStyle(o Options) Style {
	return Style{utf8: o.Terminal, color: o.Color}
}

func StyleFor(out io.Writer) Style {
	f, ok := out.(*os.File)
	if !ok || f == nil {
		return Style{}
	}
	return NewStyle(Detect(f, os.Getenv))
}

func (s Style) wrap(code, text string) string {
	if !s.color || code == "" || text == "" {
		return text
	}
	return "\x1b[" + code + "m" + text + "\x1b[0m"
}

func (s Style) Bold(text string) string   { return s.wrap(bold, text) }
func (s Style) Dim(text string) string    { return s.wrap(dim, text) }
func (s Style) Green(text string) string  { return s.wrap(green, text) }
func (s Style) Red(text string) string    { return s.wrap(red, text) }
func (s Style) Yellow(text string) string { return s.wrap(yellow, text) }

func (s Style) OK() string {
	if s.utf8 {
		return s.Green(markDone)
	}
	return s.Green("+")
}

func (s Style) Bad() string {
	if s.utf8 {
		return s.Red(markFailed)
	}
	return s.Red("!")
}

func (s Style) Idle() string { return s.Dim(markStopped) }

func (s Style) Tree() TreeChars {
	if s.utf8 {
		return TreeChars{Tee: "├─ ", End: "└─ ", Bar: "│  ", Space: "   "}
	}
	return TreeChars{Tee: "|- ", End: "`- ", Bar: "|  ", Space: "   "}
}
