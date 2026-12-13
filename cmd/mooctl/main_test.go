package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"testing"

	"github.com/moostackhq/moostack/internal/cli"
)

func TestExitForSubprocessPropagation(t *testing.T) {
	if mode := os.Getenv("MOOCTL_TEST_EXIT_MODE"); mode != "" {
		switch mode {
		case "ok":
			os.Exit(exitFor(nil, os.Stderr))
		case "plain":
			os.Exit(exitFor(errors.New("cluster prod has no nodes"), os.Stderr))
		default:
			code, err := strconv.Atoi(mode)
			if err != nil {
				t.Fatal(err)
			}
			os.Exit(exitFor(&cli.ExitError{Code: code}, os.Stderr))
		}
	}

	t.Parallel()
	cases := []struct {
		mode       string
		wantCode   int
		wantStderr string
	}{
		{"ok", 0, ""},
		{"42", 42, ""},
		{"130", 130, ""},
		{"141", 141, ""},
		{"plain", 1, "mooctl: cluster prod has no nodes\n"},
	}
	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			t.Parallel()
			cmd := exec.Command(os.Args[0], "-test.run=^TestExitForSubprocessPropagation$")
			cmd.Env = append(os.Environ(), "MOOCTL_TEST_EXIT_MODE="+tc.mode)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			err := cmd.Run()
			gotCode := 0
			if err != nil {
				var ee *exec.ExitError
				if !errors.As(err, &ee) {
					t.Fatalf("unexpected error: %v", err)
				}
				gotCode = ee.ExitCode()
			}
			if gotCode != tc.wantCode {
				t.Errorf("exit code = %d, want %d", gotCode, tc.wantCode)
			}
			if stderr.String() != tc.wantStderr {
				t.Errorf("stderr = %q, want %q", stderr.String(), tc.wantStderr)
			}
		})
	}
}
