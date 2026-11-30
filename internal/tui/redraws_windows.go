package tui

import (
	"os"

	"golang.org/x/sys/windows"
)

// redraws reports whether the console f takes the escape sequences
// lines are redrawn with, turning them on if they are off.
func redraws(f *os.File, getenv func(string) string) bool {
	h := windows.Handle(f.Fd())
	var mode uint32
	if windows.GetConsoleMode(h, &mode) != nil {
		return false
	}
	return windows.SetConsoleMode(h, mode|windows.ENABLE_VIRTUAL_TERMINAL_PROCESSING) == nil
}
