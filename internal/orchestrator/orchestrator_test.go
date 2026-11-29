package orchestrator_test

import (
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/orchestrator"
)

func TestCheckHostTakesHostNamesUpTo253Characters(t *testing.T) {
	longest := strings.Repeat(strings.Repeat("a", 49)+".", 5) + "com"
	if len(longest) != 253 {
		t.Fatalf("the test's longest host has %d characters", len(longest))
	}
	for _, host := range []string{"console.c1.example.com", "a", "a-1.b", "1a.2b", strings.Repeat("a", 63) + ".example.com", longest} {
		if err := orchestrator.CheckHost(host); err != nil {
			t.Errorf("CheckHost(%q): %v", host, err)
		}
	}
	for name, host := range map[string]string{
		"254 characters":           "a" + longest,
		"a label of 64":            strings.Repeat("a", 64) + ".example.com",
		"empty":                    "",
		"capitals":                 "Console.example.com",
		"an underscore":            "con_sole.example.com",
		"a space":                  "console .example.com",
		"a label ending in hyphen": "console-.example.com",
		"a label starting with it": "-console.example.com",
		"an empty label":           "console..example.com",
		"a dot at its end":         "console.example.com.",
		"a wildcard":               "*.example.com",
		"a port":                   "console.example.com:443",
		"a path":                   "console.example.com/console",
		"a backtick":               "console.example.com`)",
		"a quote":                  "console.example.com\"",
		"a line break":             "console.example.com\n---",
		"a letter beyond ASCII":    "consol\u00e9.example.com",
	} {
		if err := orchestrator.CheckHost(host); err == nil || !strings.Contains(err.Error(), "isn't a host name") {
			t.Errorf("CheckHost of %s: %v, want a refusal", name, err)
		}
	}
	if err := orchestrator.CheckHost(strings.Repeat("\x1b[31m", 1<<17)); err == nil || len(err.Error()) > 1400 || strings.Contains(err.Error(), "\x1b") {
		t.Errorf("CheckHost of a megabyte of escapes: an error of %d bytes, want a short one without them", len(err.Error()))
	}
}

// A host that is taken is lowercase letters, digits, hyphens and dots.
func FuzzCheckHost(f *testing.F) {
	for _, host := range []string{"console.c1.example.com", "a", "A", "a_b", "a..b", "-a", "a-", "a.b.", "a b", "a`b", "a\nb", ""} {
		f.Add(host)
	}
	f.Fuzz(func(t *testing.T, host string) {
		if orchestrator.CheckHost(host) != nil {
			return
		}
		if host == "" || len(host) > 253 {
			t.Fatalf("a host of %d characters is taken", len(host))
		}
		for _, label := range strings.Split(host, ".") {
			if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' || strings.Trim(label, "abcdefghijklmnopqrstuvwxyz0123456789-") != "" {
				t.Fatalf("%q is taken with the label %q", host, label)
			}
		}
	})
}
