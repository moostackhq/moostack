// Command mooctl operates a Moostack cluster on k3s.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/moostackhq/moostack/internal/cli"
)

func main() {
	env, err := cli.OSEnv()
	if err == nil {
		err = cli.New(env).Run(context.Background(), os.Args)
	}
	if code := exitFor(err, os.Stderr); code != 0 {
		os.Exit(code)
	}
}

func exitFor(err error, stderr io.Writer) int {
	if err == nil {
		return 0
	}
	var exitErr *cli.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.Code
	}
	fmt.Fprintf(stderr, "mooctl: %v\n", err)
	return 1
}
