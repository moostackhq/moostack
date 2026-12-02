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

// dialTimeout is how long one address gets to take a connection for the
// console's login page.
const dialTimeout = 3 * time.Second

// consoleTimeout is how long the console's login page gets to answer.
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
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster %s has no nodes yet; add one with mooctl cluster node-add", d.Cluster.Ref)
	}
	step := r.Step("Connecting to " + d.Cluster.Ref)
	cpClient, err := dialNode(ctx, env, cp)
	if err != nil {
		step.Fail()
		return err
	}
	defer cpClient.Close()
	address := cp.PrivateAddress
	if cp.PublicAddress.IsValid() {
		address = cp.PublicAddress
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
	token, err := orchestratorThrough(env, cpClient).ConsoleToken(ctx)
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

// consoleURL is the URL of the console's login page at address, one of
// the control plane node's.
func consoleURL(address netip.Addr) string {
	host := address.String()
	if address.Is6() {
		host = "[" + host + "]"
	}
	return consoleURLAt(host)
}

// consoleURLAt is the URL of the console's login page at host.
func consoleURLAt(host string) string {
	return "https://" + host + "/console/login"
}

// ingressClient asks the cluster's ingress for pages through cp, the
// connection to the control plane. Whatever host a URL names, it
// connects to the first of addresses that takes the connection. If
// named, it refuses a certificate that doesn't name the URL's host or
// isn't in date; who signed the certificate it never checks. Each
// address gets dialTimeout to take the connection, and a request 10
// seconds beyond that. It follows no redirect.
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

// awaitLoginPage asks client for the console's login page at url, and
// again every 2 seconds, until it answers, for consoleTimeout at most.
// It calls waiting with each failure it waits after. If ctx ends, it
// fails with ctx's cause.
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

// loginPageAnswers asks for the console's login page at url, and fails
// unless the answer is 200. The error of a request that fails is
// without the request's method and URL.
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

// openBrowser opens url in the browser of the operator's desktop.
func openBrowser(url string) error {
	opener := "xdg-open"
	if runtime.GOOS == "darwin" {
		opener = "open"
	}
	return exec.Command(opener, url).Start()
}
