package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/urfave/cli/v3"
	"golang.org/x/term"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/tui"
)

func loginCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:      "login",
		Usage:     "authenticate directly with a Moostack server over HTTPS and save an API token locally",
		ArgsUsage: "<url>",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "token", Usage: "one-time login token from mooctl console"},
			&cli.StringFlag{Name: "bootstrap-token", Usage: "bootstrap one-time token for initial admin password setup"},
			&cli.StringFlag{Name: "password", Usage: "Console admin password"},
			&cli.StringFlag{Name: "name", Usage: "name for the issued API token"},
			&cli.StringFlag{Name: "pin-cert", Usage: "pin the server's TLS certificate SHA-256 fingerprint (or \"auto\" to probe and pin)"},
		},
		Action: func(ctx context.Context, cmd *cli.Command) error { return runLogin(ctx, env, cmd) },
	}
}

func (e Env) moostackConfigDir() (string, error) {
	if e.ConfigDir != "" {
		return e.ConfigDir, nil
	}
	if e.Root != "" {
		return filepath.Dir(e.Root), nil
	}
	return apiclient.DefaultConfigDir()
}

func runLogin(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 1); err != nil {
		return err
	}
	rawURL := cmd.Args().First()
	normURL, err := apiclient.NormalizeURL(rawURL)
	if err != nil {
		return err
	}

	token := strings.TrimSpace(cmd.String("token"))
	bootToken := strings.TrimSpace(cmd.String("bootstrap-token"))
	password := cmd.String("password")

	if token != "" && (bootToken != "" || password != "") {
		return errors.New("--token cannot be combined with --bootstrap-token or --password")
	}

	rawPin := strings.TrimSpace(cmd.String("pin-cert"))
	if cmd.IsSet("pin-cert") && rawPin == "" {
		return errors.New("--pin-cert is empty; give a SHA-256 fingerprint or \"auto\"")
	}
	var certPin string
	autoPin := strings.EqualFold(rawPin, "auto")
	if !autoPin && rawPin != "" {
		normPin, err := apiclient.NormalizeCertPin(rawPin)
		if err != nil {
			return err
		}
		certPin = normPin
	}

	if token == "" && bootToken == "" && password == "" {
		p, err := promptSecret(env, "Password: ")
		if err != nil {
			return err
		}
		password = p
	}
	if bootToken != "" && password == "" {
		p, err := promptSecret(env, "New admin password: ")
		if err != nil {
			return err
		}
		password = p
	}

	name := strings.TrimSpace(cmd.String("name"))
	if name == "" {
		if host, err := os.Hostname(); err == nil && host != "" {
			name = "mooctl-" + host
		} else {
			name = "mooctl"
		}
	}

	r := newReport(env)
	defer r.Close()
	exit := env.Exit
	if exit == nil {
		exit = func(int) {}
	}
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		exit(code)
	})
	defer stop()

	if autoPin {
		probeStep := r.Step("Probing TLS certificate of " + normURL)
		probed, err := apiclient.ProbeCertPin(ctx, normURL)
		if err != nil {
			if code, ok := interruptedCode(ctx); ok {
				probeStep.Interrupt()
				return &ExitError{Code: code}
			}
			probeStep.Fail()
			return fmt.Errorf("probing server TLS certificate: %w", err)
		}
		probeStep.Done()
		certPin = probed
	}

	client, err := apiclient.NewDirect(normURL, "", certPin)
	if err != nil {
		return err
	}
	loginStep := r.Step("Logging in to " + normURL)
	resp, err := client.Login(ctx, server.LoginRequest{
		BootstrapToken: bootToken,
		Token:          token,
		Password:       password,
		TokenName:      name,
	})
	if err != nil {
		if code, ok := interruptedCode(ctx); ok {
			loginStep.Interrupt()
			return &ExitError{Code: code}
		}
		loginStep.Fail()
		return fmt.Errorf("logging in to %s: %w", normURL, err)
	}
	loginStep.Done()

	cfgDir, err := env.moostackConfigDir()
	if err != nil {
		return err
	}
	if err := apiclient.UpdateCredentials(cfgDir, func(creds *apiclient.Credentials) error {
		creds.Set(apiclient.ServerAuth{
			URL:     normURL,
			Token:   resp.Token,
			TokenID: resp.TokenID,
			CertPin: certPin,
		})
		return nil
	}); err != nil {
		return err
	}
	fmt.Fprintf(env.Stdout, "Logged in to %s (token %s).\n", normURL, tui.Clean(resp.TokenID))
	if certPin != "" {
		fmt.Fprintf(env.Stdout, "Pinned certificate SHA-256: %s\n", certPin)
	}
	return nil
}

func promptSecret(env Env, prompt string) (string, error) {
	if env.Stderr != nil {
		_, _ = io.WriteString(env.Stderr, prompt)
	}
	if f, ok := env.Stdin.(*os.File); ok && f != nil && term.IsTerminal(int(f.Fd())) {
		b, err := term.ReadPassword(int(f.Fd()))
		if env.Stderr != nil {
			_, _ = io.WriteString(env.Stderr, "\n")
		}
		if err != nil {
			return "", err
		}
		if len(b) == 0 {
			return "", errors.New("password is empty")
		}
		return string(b), nil
	}
	if env.Stdin == nil {
		return "", errors.New("password required; pass --password or --token")
	}
	line, err := bufio.NewReader(env.Stdin).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	secret := strings.TrimRight(line, "\r\n")
	if secret == "" {
		return "", errors.New("password is empty")
	}
	return secret, nil
}
