//go:build !windows

package tui

import (
	"os"
	"strings"
)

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
