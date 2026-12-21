package cli

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	neturl "net/url"
	"os/exec"
	"runtime"
	"strings"
	"time"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/interrupt"
)

func consoleCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:   "console",
		Usage:  "print a login token of the cluster's console and open its login page in the browser",
		Action: func(ctx context.Context, cmd *cli.Command) error { return console(ctx, env, cmd) },
	}
}

const dialTimeout = 3 * time.Second

const consoleTimeout = 2 * time.Minute

func console(ctx context.Context, env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()
	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	cp, ok, err := resolveControlPlaneSSH(ctx, env, d, true)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl -c %s cluster node-add", d.Cluster.Ref, d.Cluster.Ref)
	}
	step := r.Step("Connecting to " + d.Cluster.Ref)
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		step.Fail()
		return err
	}
	defer cpClient.Close()
	orch, err := orchestratorThrough(env, d.Cluster, cpClient)
	if err != nil {
		step.Fail()
		return err
	}
	address := cp.PrivateAddress
	if cp.PublicAddress.IsValid() {
		address = cp.PublicAddress
	}
	if !address.IsValid() {
		if nodes, nerr := orch.Nodes(ctx); nerr == nil {
			for _, n := range nodes {
				if n.Name == cp.Name || n.ControlPlane {
					if a, aerr := netip.ParseAddr(strings.TrimSpace(n.PublicAddress)); aerr == nil {
						address = a.Unmap()
						break
					}
					if a, aerr := netip.ParseAddr(strings.TrimSpace(n.Address)); aerr == nil {
						address = a.Unmap()
						break
					}
				}
			}
		}
	}
	url := consoleURL(address)
	if d.Cluster.Domain != "" {
		url = consoleURLAt(clusterdir.ConsoleHost(d.Cluster.Domain))
	}
	waiting := false
	err = awaitLoginPage(ctx, ingressClient(cpClient, []netip.Addr{address}, false), url, func(err error) {
		if !waiting {
			step.Done()
			step = r.Step("Waiting for the console")
			waiting = true
		}
		step.State("%s", err)
	})
	if err != nil {
		step.Fail()
		return err
	}
	step.Done()
	step = r.Step("Getting a login token")
	token, err := orch.ConsoleToken(ctx)
	if err != nil {
		step.Fail()
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("getting a login token: %w", err)
	}
	step.Done()
	fmt.Fprintf(env.Stdout, "URL: %s\nToken: %s\n", url, token)
	if env.Browser != nil {
		env.Browser(url)
	}
	return nil
}

func consoleURL(address netip.Addr) string {
	host := address.String()
	if address.Is6() {
		host = "[" + host + "]"
	}
	return consoleURLAt(host)
}

func consoleURLAt(host string) string {
	return "https://" + host + "/console/login"
}

func ingressClient(cp remote, addresses []netip.Addr, named bool) *http.Client {
	config := &tls.Config{InsecureSkipVerify: true}
	if named {
		config.VerifyConnection = func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) == 0 || state.PeerCertificates[0].VerifyHostname(state.ServerName) != nil {
				return fmt.Errorf("the certificate served doesn't name %s", state.ServerName)
			}
			if now, leaf := time.Now(), state.PeerCertificates[0]; now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
				return fmt.Errorf("the certificate served for %s is of %s to %s", state.ServerName, leaf.NotBefore.Format(time.DateOnly), leaf.NotAfter.Format(time.DateOnly))
			}
			return nil
		}
	}
	return &http.Client{
		Timeout: 10*time.Second + time.Duration(len(addresses))*dialTimeout,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (conn net.Conn, err error) {
				for _, a := range addresses {
					dialing, cancel := context.WithTimeout(ctx, dialTimeout)
					conn, err = cp.DialTCP(dialing, netip.AddrPortFrom(a, 443).String())
					cancel()
					if err == nil {
						return conn, nil
					}
				}
				return nil, err
			},
			TLSClientConfig:   config,
			DisableKeepAlives: true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func awaitLoginPage(ctx context.Context, client *http.Client, url string, waiting func(error)) error {
	waitCtx, cancel := context.WithTimeout(ctx, consoleTimeout)
	defer cancel()
	for last := error(nil); ; {
		err := loginPageAnswers(waitCtx, client, url)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if waitCtx.Err() == nil {
			last = err
			waiting(err)
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-waitCtx.Done():
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			return fmt.Errorf("the console doesn't answer at %s: %w", url, cmp.Or(last, err))
		case <-time.After(2 * time.Second):
		}
	}
}

func loginPageAnswers(ctx context.Context, client *http.Client, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		var failed *neturl.Error
		if errors.As(err, &failed) {
			return failed.Err
		}
		return err
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("it answered %d", res.StatusCode)
	}
	return nil
}

func openBrowser(url string) error {
	opener := "xdg-open"
	if runtime.GOOS == "darwin" {
		opener = "open"
	}
	return exec.Command(opener, url).Start()
}
