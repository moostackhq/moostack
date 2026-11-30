//go:build !windows

package tui

import (
	"os"
	"strings"
)

// redraws reports whether the terminal f takes the escape sequences
// lines are redrawn with, and the locale is UTF-8.
func redraws(f *os.File, getenv func(string) string) bool {
	if t := getenv("TERM"); t == "" || t == "dumb" {
		return false
	}
	locale := getenv("LC_ALL")
	if locale == "" {
		locale = getenv("LC_CTYPE")
	}
	if locale == "" {
		locale = getenv("LANG")
	}
	locale = strings.ToLower(locale)
	return strings.Contains(locale, "utf-8") || strings.Contains(locale, "utf8")
}
