package cli

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/sshclient"
)

type stubRemote struct {
	remote
	result  sshclient.Result
	err     error
	asked   []string
	stopped []string
	conn    net.Conn
}

func (r *stubRemote) Run(_ context.Context, cmd string, stdin io.Reader) (sshclient.Result, error) {
	in := ""
	if stdin != nil {
		data, _ := io.ReadAll(stdin)
		in = " < " + string(data)
	}
	r.asked = append(r.asked, cmd+in)
	return r.result, r.err
}

func (r *stubRemote) RunStoppable(_ context.Context, cmd string) (sshclient.Result, error) {
	r.stopped = append(r.stopped, cmd)
	return r.result, r.err
}

func (r *stubRemote) Upload(_ context.Context, file string, content io.Reader, mode fs.FileMode, owner string) error {
	data, _ := io.ReadAll(content)
	r.asked = append(r.asked, "upload "+file+" "+mode.String()+" "+owner+" "+string(data))
	return nil
}

func (r *stubRemote) DialTCP(_ context.Context, addr string) (net.Conn, error) {
	r.asked = append(r.asked, "dial "+addr)
	return r.conn, nil
}

func TestTheOrchestratorActsOnTheControlPlaneThroughItsConnection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	near, far := net.Pipe()
	defer near.Close()
	defer far.Close()
	cp := &stubRemote{result: sshclient.Result{Stdout: []byte("out\n"), Stderr: []byte("a warning\n")}, conn: near}
	var host orchestrator.Host
	env := Env{Orchestrator: func(h orchestrator.Host) orchestrator.Orchestrator {
		host = h
		return &orchestratortest.Fake{}
	}}
	if _, err := orchestratorThrough(env, clusterdir.Cluster{Engine: defaultEngine()}, cp); err != nil {
		t.Fatalf("orchestratorThrough: %v", err)
	}
	if host == nil {
		t.Fatal("the orchestrator was built without the control plane")
	}
	if out, err := host.Run(ctx, "cat file", strings.NewReader("input")); out != "out\n" || err != nil {
		t.Errorf("Run: %q, %v, want the command's stdout", out, err)
	}
	if out, err := host.RunStoppable(ctx, "wait"); out != "out\n" || err != nil {
		t.Errorf("RunStoppable: %q, %v, want the command's stdout", out, err)
	}
	if err := host.Upload(ctx, "/etc/file", strings.NewReader("content"), 0o600); err != nil {
		t.Errorf("Upload: %v", err)
	}
	if conn, err := host.DialTCP(ctx, "127.0.0.1:6443"); conn != near || err != nil {
		t.Errorf("DialTCP: %v, %v, want the control plane's connection", conn, err)
	}
	want := []string{"cat file < input", "upload /etc/file -rw------- root:root content", "dial 127.0.0.1:6443"}
	if strings.Join(cp.asked, "|") != strings.Join(want, "|") || strings.Join(cp.stopped, "|") != "wait" {
		t.Errorf("the control plane was asked %q and, to stop with the context, %q, want %q and wait", cp.asked, cp.stopped, want)
	}

	cp.result = sshclient.Result{ExitCode: 3, Stdout: []byte("out\n"), Stderr: []byte("no such file\n")}
	for name, run := range map[string]func() (string, error){
		"Run":          func() (string, error) { return host.Run(ctx, "cat file", nil) },
		"RunStoppable": func() (string, error) { return host.RunStoppable(ctx, "wait") },
	} {
		if out, err := run(); out != "" || err == nil || err.Error() != "exit 3: no such file" {
			t.Errorf("%s of a command that fails: %q, %v, want its exit code and stderr", name, out, err)
		}
	}
}

func TestTheErrorOfACommandThatFailsOnTheControlPlaneHoldsNothingItPrintedOnStdout(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cp := &stubRemote{result: sshclient.Result{ExitCode: 143, Stdout: []byte("client-key-data: SECRETKEY\n")}}
	host := orchestratorHost{cp}
	for name, run := range map[string]func() (string, error){
		"Run":          func() (string, error) { return host.Run(ctx, "cat file", nil) },
		"RunStoppable": func() (string, error) { return host.RunStoppable(ctx, "cat file") },
	} {
		if out, err := run(); out != "" || err == nil || err.Error() != "exit 143" {
			t.Errorf("%s of a command that fails with nothing on stderr: %q, %v, want its exit code alone", name, out, err)
		}
	}
}

func TestACommandOnTheControlPlaneWhoseContextEndsFailsWithTheCause(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("the operation lock is lost")
	cancel(cause)
	host := orchestratorHost{&stubRemote{err: errors.New("the session is closed")}}
	for name, run := range map[string]func() (string, error){
		"Run":          func() (string, error) { return host.Run(ctx, "cat file", nil) },
		"RunStoppable": func() (string, error) { return host.RunStoppable(ctx, "cat file") },
	} {
		if _, err := run(); !errors.Is(err, cause) {
			t.Errorf("%s on an ended context: %v, want its cause", name, err)
		}
	}
	if _, err := host.Run(context.Background(), "cat file", nil); err == nil || err.Error() != "the session is closed" {
		t.Errorf("Run over a connection that fails: %v, want the connection's error", err)
	}
}

func TestWithoutAControlPlaneTheOrchestratorHasNoHost(t *testing.T) {
	t.Parallel()
	built := false
	env := Env{Orchestrator: func(h orchestrator.Host) orchestrator.Orchestrator {
		built = true
		if h != nil {
			t.Errorf("the orchestrator was built with the host %v, want none", h)
		}
		return &orchestratortest.Fake{}
	}}
	if _, err := orchestratorThrough(env, clusterdir.Cluster{Engine: defaultEngine()}, nil); err != nil {
		t.Fatalf("orchestratorThrough: %v", err)
	}
	if !built {
		t.Error("the orchestrator wasn't built")
	}
}

func TestTheOrchestratorOfAnEnvThatBuildsNoneChecksAnAppAndReachesNoClusterWithoutAControlPlane(t *testing.T) {
	t.Parallel()
	o := orchestratorForCheck(Env{})
	app := model.App{Project: "acme", Environment: "main", Name: "shop", Containers: []model.Container{{Name: "web", Image: "example.test/web:1", Replicas: 1}}}
	if err := o.Check(app); err != nil {
		t.Errorf("Check: %v", err)
	}
	app.Project, app.Environment = "kube", "system"
	if err := o.Check(app); err == nil {
		t.Error("Check accepted an app of kube's environment system")
	}
	app.Project, app.Environment = "acme", "main"
	if err := o.Deploy(context.Background(), app, func(orchestrator.Progress) {}); err == nil || err.Error() != "the cluster has no control plane to reach it through" {
		t.Errorf("Deploy: %v, want no control plane to reach the cluster through", err)
	}
}

func TestTheOrchestratorOfAClusterIsToldItsVersionEmailRegistryAndControlPlane(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := clusterdir.Cluster{
		Ref:    "prod",
		Engine: defaultEngine(),
		ACME: clusterdir.ACME{
			Email:  "ops@example.com",
			Server: "https://192.0.2.2:14000/dir",
			CA:     "an authority\n",
		},
	}
	pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.0.2"))
	if err != nil {
		t.Fatal(err)
	}
	nodeTLS := pki.NodeTLS()
	host := &stubRemote{result: sshclient.Result{Stdout: []byte("not a kubeconfig\n")}}
	n := model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		Interface:      "ens10",
		PublicAddress:  netip.MustParseAddr("192.0.2.10"),
		Architecture:   "amd64",
		MemoryMiB:      1974,
		RegistryTLS: &model.RegistryTLS{
			CACert:     nodeTLS.CACert,
			ClientCert: nodeTLS.ClientCert,
			ClientKey:  nodeTLS.ClientKey,
		},
	}
	orch, err := orchestratorOf(Env{}, cluster, netip.Addr{}, nil)
	if err != nil {
		t.Fatalf("orchestratorOf: %v", err)
	}
	if err := orch.AddNode(ctx, orchestratorHost{host}, n, func(orchestrator.Progress) {}); err == nil {
		t.Fatal("AddNode on a host without a kubeconfig succeeded")
	}
	written := strings.Join(host.asked, "\n")
	for _, want := range []string{
		"upload /etc/rancher/k3s/registry-ca.crt -rw------- root:root " + string(nodeTLS.CACert),
		"upload /etc/rancher/k3s/registry-client.crt -rw------- root:root " + string(nodeTLS.ClientCert),
		"upload /etc/rancher/k3s/registry-client.key -rw------- root:root " + string(nodeTLS.ClientKey),
		"upload /etc/rancher/k3s/registries.yaml -rw------- root:root configs:\n    10.0.0.2:5000:\n        tls:\n            ca_file: /etc/rancher/k3s/registry-ca.crt\n            cert_file: /etc/rancher/k3s/registry-client.crt\n            key_file: /etc/rancher/k3s/registry-client.key\nmirrors:\n    " + registry.Name + ":\n        endpoint:\n            - https://10.0.0.2:5000\n",
	} {
		if !strings.Contains(written, want) {
			t.Errorf("the host wasn't written %q:\n%s", want, written)
		}
	}
	cfg := orch.(*k3s.Backend).ClusterConfig()
	if cfg.Email != "ops@example.com" || cfg.ACMEServer != "https://192.0.2.2:14000/dir" || cfg.ACMECA != "an authority\n" {
		t.Errorf("forwarded cluster ACME config = %+v, want email/server/ca", cfg)
	}
	if !slices.ContainsFunc(host.stopped, func(cmd string) bool { return strings.Contains(cmd, "INSTALL_K3S_VERSION='"+k3s.DefaultVersion+"'") }) {
		t.Errorf("the host wasn't asked to install k3s %s: %q", k3s.DefaultVersion, host.stopped)
	}

	joining := &stubRemote{result: sshclient.Result{Stdout: []byte("arch=x86_64\nmem_kib=2013456\nsystemd=yes\nhas=curl\nhas=flock\nhas=ip\naddr=ens10 10.0.0.3/32\n")}}
	cp := &stubRemote{result: sshclient.Result{Stdout: []byte("not a kubeconfig\n")}}
	orchJoin, err := orchestratorOf(Env{}, cluster, netip.MustParseAddr("10.0.0.2"), cp)
	if err != nil {
		t.Fatalf("orchestratorOf join: %v", err)
	}
	orchJoin.Preflight(ctx, orchestratorHost{joining}, orchestrator.NodeRequest{Name: "node2"})
	if !slices.ContainsFunc(joining.asked, func(cmd string) bool { return strings.Contains(cmd, "https://10.0.0.2:6443/ping") }) {
		t.Errorf("the host that joins wasn't asked to reach the control plane at 10.0.0.2: %q", joining.asked)
	}

	custom := clusterdir.Cluster{Ref: "prod", Engine: clusterdir.Engine{Type: "k3s", Version: "v1.38.0+k3s1"}}
	orchCustom, err := orchestratorOf(Env{}, custom, netip.Addr{}, nil)
	if err != nil {
		t.Fatalf("orchestratorOf custom version: %v", err)
	}
	otherHost := &stubRemote{result: sshclient.Result{Stdout: []byte("not a kubeconfig\n")}}
	if err := orchCustom.AddNode(ctx, orchestratorHost{otherHost}, n, func(orchestrator.Progress) {}); err == nil {
		t.Fatal("AddNode on a host without a kubeconfig succeeded")
	}
	if !slices.ContainsFunc(otherHost.stopped, func(cmd string) bool {
		return strings.Contains(cmd, "INSTALL_K3S_VERSION='v1.38.0+k3s1'") &&
			strings.Contains(cmd, "https://raw.githubusercontent.com/k3s-io/k3s/v1.38.0%2Bk3s1/install.sh")
	}) {
		t.Errorf("the host wasn't asked to install custom k3s v1.38.0+k3s1: %q", otherHost.stopped)
	}
}

type joiningConn struct {
	*fakeConn
	api, kubeconfig string
	asked           *[]string
}

func (j joiningConn) Run(ctx context.Context, cmd string, stdin io.Reader) (sshclient.Result, error) {
	if cmd == AppliedCommitScript {
		return j.fakeConn.Run(ctx, cmd, stdin)
	}
	*j.asked = append(*j.asked, j.n.target+": "+cmd)
	switch {
	case strings.HasPrefix(cmd, `echo "arch=`):
		return sshclient.Result{Stdout: []byte("arch=x86_64\nmem_kib=2013456\nsystemd=yes\nhas=curl\nhas=flock\nhas=ip\naddr=ens10 10.0.0.3/32\n")}, nil
	case cmd == "cat /etc/rancher/k3s/k3s.yaml":
		return sshclient.Result{Stdout: []byte(j.kubeconfig)}, nil
	case strings.HasPrefix(cmd, "cat "+registry.ZotDir+"/"):
		return j.fakeConn.Run(ctx, cmd, stdin)
	case strings.Contains(cmd, "INSTALL_K3S_EXEC="):
		return sshclient.Result{ExitCode: 1, Stderr: []byte("no network")}, nil
	}
	return sshclient.Result{Stdout: []byte("token\n")}, nil
}

func (j joiningConn) RunStoppable(ctx context.Context, cmd string) (sshclient.Result, error) {
	return j.Run(ctx, cmd, nil)
}

func (j joiningConn) DialTCP(ctx context.Context, _ string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", j.api)
}

func TestNodeAddBuildsItsOrchestratorFromTheClustersFileAndItsControlPlane(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")
	var (
		apiMu                  sync.Mutex
		createdBootstrapSecret string
		deletedBootstrapSecret string
		caPEM                  string
	)
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/version":
			fmt.Fprintf(w, `{"gitVersion":%q}`, k3s.DefaultVersion)
		case r.URL.Path == "/api/v1/nodes":
			io.WriteString(w, `{"apiVersion":"v1","kind":"NodeList","items":[{"metadata":{"name":"node1","labels":{"node-role.kubernetes.io/control-plane":"true"}},"status":{"addresses":[{"type":"InternalIP","address":"10.0.0.2"}],"conditions":[{"type":"Ready","status":"True"}]}}]}`)
		case r.URL.Path == "/api/v1/namespaces":
			io.WriteString(w, `{"apiVersion":"v1","kind":"NamespaceList","items":[]}`)
		case r.URL.Path == "/api/v1/persistentvolumeclaims":
			io.WriteString(w, `{"apiVersion":"v1","kind":"PersistentVolumeClaimList","items":[]}`)
		case r.URL.Path == "/api/v1/persistentvolumes":
			io.WriteString(w, `{"apiVersion":"v1","kind":"PersistentVolumeList","items":[]}`)
		case r.URL.Path == "/apis/storage.k8s.io/v1/storageclasses":
			io.WriteString(w, `{"apiVersion":"storage.k8s.io/v1","kind":"StorageClassList","items":[]}`)
		case r.URL.Path == "/apis/storage.k8s.io/v1/volumeattachments":
			io.WriteString(w, `{"apiVersion":"storage.k8s.io/v1","kind":"VolumeAttachmentList","items":[]}`)
		case r.URL.Path == "/apis/networking.k8s.io/v1/networkpolicies":
			io.WriteString(w, `{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicyList","items":[]}`)
		case r.URL.Path == "/api/v1/namespaces/kube-system/configmaps/kube-root-ca.crt":
			apiMu.Lock()
			pemStr := caPEM
			apiMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "v1",
				"kind":       "ConfigMap",
				"metadata":   map[string]any{"name": "kube-root-ca.crt", "namespace": "kube-system"},
				"data":       map[string]string{"ca.crt": pemStr},
			})
		case r.URL.Path == "/api/v1/namespaces/moostack-system/configmaps/server-tls-ca":
			apiMu.Lock()
			pemStr := caPEM
			apiMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "v1",
				"kind":       "ConfigMap",
				"metadata":   map[string]any{"name": "server-tls-ca", "namespace": "moostack-system"},
				"data":       map[string]string{"ca.crt": pemStr},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/kube-system/secrets":
			body, _ := io.ReadAll(r.Body)
			secName := "bootstrap-token-test01"
			if idx := bytes.Index(body, []byte("bootstrap-token-")); idx >= 0 && idx+len("bootstrap-token-")+6 <= len(body) {
				secName = string(body[idx : idx+len("bootstrap-token-")+6])
			}
			apiMu.Lock()
			createdBootstrapSecret = secName
			apiMu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "v1",
				"kind":       "Secret",
				"metadata":   map[string]any{"name": secName, "namespace": "kube-system"},
				"type":       "bootstrap.kubernetes.io/token",
			})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/kube-system/secrets/bootstrap-token-"):
			apiMu.Lock()
			deletedBootstrapSecret = strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/kube-system/secrets/")
			apiMu.Unlock()
			io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Success"}`)
		case r.URL.Path == "/apis/apps/v1/namespaces/moostack-system/deployments/server":
			io.WriteString(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"server","namespace":"moostack-system","generation":1,"labels":{"app.kubernetes.io/managed-by":"moostack","app.kubernetes.io/part-of":"moostack","app.kubernetes.io/name":"server","app.kubernetes.io/version":"dev"}},"spec":{"template":{"spec":{"containers":[{"name":"server","image":"moostack.local/moostack-system/server@sha256:0000000000000000000000000000000000000000000000000000000000000000"}]}}},"status":{"observedGeneration":1,"replicas":1,"updatedReplicas":1,"availableReplicas":1}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`)
		}
	}))
	defer api.Close()
	apiMu.Lock()
	caPEM = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: api.Certificate().Raw}))
	apiMu.Unlock()
	ca := base64.StdEncoding.EncodeToString([]byte(caPEM))
	kubeconfig := "apiVersion: v1\nkind: Config\ncurrent-context: x\nclusters: [{name: c, cluster: {server: \"https://127.0.0.1:6443\", certificate-authority-data: " + ca + "}}]\nusers: [{name: u, user: {token: t}}]\ncontexts: [{name: x, context: {cluster: c, user: u}}]\n"
	var out bytes.Buffer
	var asked []string
	env := fakeEnvFor(c, home, &out)
	env.Orchestrator = nil
	env.Connect = func(ctx context.Context, target string, key ssh.PublicKey) (remote, ssh.PublicKey, error) {
		r, k, err := c.connect(ctx, target, key)
		if err != nil {
			return r, k, err
		}
		return joiningConn{r.(*fakeConn), api.Listener.Addr().String(), kubeconfig, &asked}, k, nil
	}
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-add", "-y", "root@h2"})
	if err == nil || err.Error() != "installing k3s: exit 1: no network" {
		t.Fatalf("node-add through the k3s backend, of a host whose install fails: %v\n%s", err, out.String())
	}
	fp2 := ssh.FingerprintSHA256(c.hosts["root@h2"].key)
	wantWire := "Connecting to root@h2 for prod...\nPlan for cluster prod:\n  Nodes:\n    + node2 (node)  root@h2\n      Host: amd64, 1966 MiB RAM, 10.0.0.3 (ens10), public none\n      Host key: " + fp2 + "\n      Engine: k3s " + k3s.DefaultVersion + " (join node1)\nChecking prod...\nAdding node2 to prod (node, amd64, 1966 MiB, 10.0.0.3)\nInstalling k3s...\n  downloading k3s " + k3s.DefaultVersion + "\nUninstalling...\n"
	if out.String() != wantWire {
		t.Errorf("output:\n%s\nwant:\n%s", out.String(), wantWire)
	}
	all := strings.Join(asked, "\n")
	for what, want := range map[string]string{
		"the host that joins asked to reach the control plane at its address": "root@h2: curl -sk --max-time 10 -o /dev/null https://10.0.0.2:6443/ping",
		"the cluster's version of k3s installed":                              "INSTALL_K3S_VERSION='" + k3s.DefaultVersion + "' INSTALL_K3S_EXEC=agent",
	} {
		if !strings.Contains(all, want) {
			t.Errorf("not %s: the hosts were asked\n%s", what, all)
		}
	}
	if strings.Contains(all, "agent-token") {
		t.Errorf("worker join read static agent-token from CP host:\n%s", all)
	}
	apiMu.Lock()
	created, deleted := createdBootstrapSecret, deletedBootstrapSecret
	apiMu.Unlock()
	if !strings.HasPrefix(created, "bootstrap-token-") {
		t.Errorf("expected bootstrap token secret creation via API, got %q", created)
	}
	if deleted != created {
		t.Errorf("expected failed join rollback to delete bootstrap token secret %q, deleted %q", created, deleted)
	}
}

func TestTheCommandsFakeConnectionRunsNothingOnAnEndedContext(t *testing.T) {
	t.Parallel()
	c, _ := fakeProd(t)
	conn, _, err := c.connect(t.Context(), "root@h1", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if again, _, err := c.connect(ctx, "root@h1", nil); !errors.Is(err, context.Canceled) || again != nil {
		t.Errorf("a connection on an ended context: %v, want none", err)
	}
	if _, err := conn.Run(ctx, ownUninstallScript, nil); !errors.Is(err, context.Canceled) || len(c.runs) != 0 {
		t.Errorf("a script on an ended context: %v, with %d scripts run", err, len(c.runs))
	}
	if err := conn.Upload(ctx, AppliedCommitFile, strings.NewReader("x"), 0o644, "root"); !errors.Is(err, context.Canceled) || len(c.hosts["root@h1"].files) != 0 {
		t.Errorf("an upload on an ended context: %v, with the files %v written", err, c.hosts["root@h1"].files)
	}
}

func TestEngineDispatchAndWiringBoundaries(t *testing.T) {
	t.Parallel()

	t.Run("defaultEngine returns k3s and k3s.DefaultVersion", func(t *testing.T) {
		got := defaultEngine()
		want := clusterdir.Engine{Type: "k3s", Version: k3s.DefaultVersion}
		if got != want {
			t.Errorf("defaultEngine() = %+v, want %+v", got, want)
		}
	})

	t.Run("orchestratorOf dispatches k3s and refuses unknown engines", func(t *testing.T) {
		orch, err := orchestratorOf(Env{}, clusterdir.Cluster{Engine: defaultEngine()}, netip.Addr{}, nil)
		if err != nil {
			t.Fatalf("orchestratorOf(k3s): %v", err)
		}
		if _, ok := orch.(*k3s.Backend); !ok {
			t.Errorf("orchestratorOf(k3s) returned %T, want *k3s.Backend", orch)
		}
		for _, bad := range []string{"", "docker", "nomad"} {
			for _, env := range []Env{
				{},
				{Orchestrator: func(orchestrator.Host) orchestrator.Orchestrator { return &orchestratortest.Fake{} }},
			} {
				_, err := orchestratorOf(env, clusterdir.Cluster{Engine: clusterdir.Engine{Type: bad, Version: "1.0"}}, netip.Addr{}, nil)
				if err == nil || !strings.Contains(err.Error(), "unsupported cluster engine") || !strings.Contains(err.Error(), "k3s") {
					t.Errorf("orchestratorOf(%q) = %v, want actionable unsupported engine error", bad, err)
				}
			}
		}
	})

	t.Run("status header and node-add plan render engine type and version dynamically", func(t *testing.T) {
		eng := clusterdir.Engine{Type: "custom", Version: "2.3.4"}
		var buf bytes.Buffer
		(statusPrinter{out: &buf}).header("prod", eng, "1 node")
		if want := "Cluster prod  custom 2.3.4  1 node\n"; buf.String() != want {
			t.Errorf("status header = %q, want %q", buf.String(), want)
		}
		plan := formatClusterPlan(&cluster.Plan{
			Ref:    "prod",
			Engine: eng,
			AddCP: &cluster.PlannedNodeAdd{
				Node: clusterdir.Node{
					Name:           "node1",
					Target:         "root@h1",
					ControlPlane:   true,
					PrivateAddress: netip.MustParseAddr("10.0.0.2"),
					Architecture:   "amd64",
					MemoryMiB:      2048,
				},
			},
		})
		if !strings.Contains(plan, "      Engine: custom 2.3.4 (install control plane)\n") {
			t.Errorf("node-add plan did not render engine dynamically:\n%s", plan)
		}
		if strings.Contains(plan, "k3s") {
			t.Errorf("node-add plan hardcoded k3s:\n%s", plan)
		}
	})

	t.Run("only wire.go imports an orchestrator backend in cli", func(t *testing.T) {
		entries, err := os.ReadDir(".")
		if err != nil {
			t.Fatal(err)
		}
		fset := token.NewFileSet()
		for _, e := range entries {
			name := e.Name()
			if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatalf("parse %s: %v", name, err)
			}
			for _, imp := range f.Imports {
				path := strings.Trim(imp.Path.Value, `"`)
				if strings.HasPrefix(path, "github.com/moostackhq/moostack/internal/orchestrator/") && name != "wire.go" {
					t.Errorf("%s imports orchestrator backend %s; only wire.go may import a backend", name, path)
				}
			}
		}
	})

	t.Run("clusterOrchestratorFactory propagates engine and cert-manager versions into k3s backend", func(t *testing.T) {
		spec := cluster.OrchestratorSpec{
			Engine: clusterdir.Engine{
				Type:    "k3s",
				Version: "v1.37.2+k3s1",
			},
			CertManagerVersion: "v1.21.9",
		}
		orch, err := clusterOrchestratorFactory(Env{})(nil, spec)
		if err != nil {
			t.Fatalf("clusterOrchestratorFactory: %v", err)
		}
		pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.0.2"))
		if err != nil {
			t.Fatal(err)
		}
		nodeTLS := pki.NodeTLS()
		host := &stubRemote{result: sshclient.Result{Stdout: []byte("not a kubeconfig\n")}}
		n := model.Node{
			Name:           "node1",
			ControlPlane:   true,
			PrivateAddress: netip.MustParseAddr("10.0.0.2"),
			Interface:      "ens10",
			Architecture:   "amd64",
			MemoryMiB:      2048,
			RegistryTLS: &model.RegistryTLS{
				CACert:     nodeTLS.CACert,
				ClientCert: nodeTLS.ClientCert,
				ClientKey:  nodeTLS.ClientKey,
			},
		}
		addErr := orch.AddNode(context.Background(), orchestratorHost{host}, n, func(orchestrator.Progress) {})
		written := strings.Join(host.asked, "\n")
		stopped := strings.Join(host.stopped, "\n")
		for _, want := range []string{"chart: oci://quay.io/jetstack/charts/cert-manager", `version: "v1.21.9"`, "app.kubernetes.io/version: v1.21.9"} {
			if !strings.Contains(written, want) {
				t.Errorf("k3s uploads missing cert-manager config %q (AddNode err=%v)", want, addErr)
			}
		}
		for _, want := range []string{"https://raw.githubusercontent.com/k3s-io/k3s/v1.37.2%2Bk3s1/install.sh", "INSTALL_K3S_VERSION='v1.37.2+k3s1'"} {
			if !strings.Contains(stopped, want) {
				t.Errorf("k3s install script missing %q (AddNode err=%v)", want, addErr)
			}
		}
	})
}

func TestClusterOrchestratorFactoryForwardsAllSpecFields(t *testing.T) {
	t.Parallel()
	if _, err := clusterOrchestratorFactory(Env{})(nil, cluster.OrchestratorSpec{
		Engine: clusterdir.Engine{Type: "nomad", Version: "1.0.0"},
	}); err == nil {
		t.Fatal("unsupported engine type succeeded, want error")
	}

	var gotHost orchestrator.Host
	stubOrch := &orchestratortest.Fake{}
	stubHost := orchestratorHost{&stubRemote{}}
	overridden, err := clusterOrchestratorFactory(Env{
		Orchestrator: func(cp orchestrator.Host) orchestrator.Orchestrator {
			gotHost = cp
			return stubOrch
		},
	})(stubHost, cluster.OrchestratorSpec{Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"}})
	if err != nil {
		t.Fatalf("override factory: %v", err)
	}
	if overridden != stubOrch || gotHost != stubHost {
		t.Fatalf("override factory returned (%v, host=%v), want (%v, %v)", overridden, gotHost, stubOrch, stubHost)
	}

	pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.0.2"))
	if err != nil {
		t.Fatal(err)
	}
	nodeTLS := pki.NodeTLS()
	caPEM := string(nodeTLS.CACert)
	spec := cluster.OrchestratorSpec{
		Engine:       clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		ControlPlane: netip.MustParseAddr("10.0.0.2"),
		ACME: clusterdir.ACME{
			Email:  "ops@example.com",
			Server: "https://acme.example.test/directory",
			CA:     caPEM,
		},
	}
	orch, err := clusterOrchestratorFactory(Env{})(nil, spec)
	if err != nil {
		t.Fatalf("clusterOrchestratorFactory: %v", err)
	}
	host := &stubRemote{result: sshclient.Result{Stdout: []byte("not a kubeconfig\n")}}
	n := model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		PublicAddress:  netip.MustParseAddr("203.0.113.10"),
		Interface:      "ens10",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		RegistryTLS: &model.RegistryTLS{
			CACert:     nodeTLS.CACert,
			ClientCert: nodeTLS.ClientCert,
			ClientKey:  nodeTLS.ClientKey,
		},
	}
	addErr := orch.AddNode(context.Background(), orchestratorHost{host}, n, func(orchestrator.Progress) {})
	written := strings.Join(host.asked, "\n")
	for _, want := range []string{
		defaults.Load().Components.CertManager,
		registry.Name,
		"10.0.0.2:5000",
		"BEGIN CERTIFICATE",
	} {
		if !strings.Contains(written, want) {
			t.Errorf("k3s uploads missing forwarded spec field %q (AddNode err=%v)", want, addErr)
		}
	}
	clusterCfg := orch.(*k3s.Backend).ClusterConfig()
	if clusterCfg.Email != "ops@example.com" || clusterCfg.ACMEServer != "https://acme.example.test/directory" || clusterCfg.ACMECA != caPEM {
		t.Errorf("clusterOrchestratorFactory ACME = %+v, want forwarded spec", clusterCfg)
	}
}

func TestDeployOrchestratorFactoryForwardsAllSpecFields(t *testing.T) {
	t.Parallel()
	checkOrch, err := deployOrchestratorFactory(Env{})(nil, deploy.OrchestratorSpec{})
	if err != nil {
		t.Fatalf("check-mode factory: %v", err)
	}
	if _, ok := checkOrch.(*k3s.Backend); !ok {
		t.Fatalf("check-mode factory returned %T, want *k3s.Backend", checkOrch)
	}

	if _, err := deployOrchestratorFactory(Env{})(nil, deploy.OrchestratorSpec{
		Engine: clusterdir.Engine{Type: "", Version: "v1.35.0+k3s1"},
	}); err == nil {
		t.Fatal("partial empty engine type succeeded, want error")
	}

	if _, err := deployOrchestratorFactory(Env{})(nil, deploy.OrchestratorSpec{
		Engine: clusterdir.Engine{Type: "nomad", Version: "1.0.0"},
	}); err == nil {
		t.Fatal("unsupported engine type succeeded, want error")
	}

	var gotHost orchestrator.Host
	stubOrch := &orchestratortest.Fake{}
	stubHost := orchestratorHost{&stubRemote{}}
	overridden, err := deployOrchestratorFactory(Env{
		Orchestrator: func(cp orchestrator.Host) orchestrator.Orchestrator {
			gotHost = cp
			return stubOrch
		},
	})(stubHost, deploy.OrchestratorSpec{Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"}})
	if err != nil {
		t.Fatalf("override factory: %v", err)
	}
	if overridden != stubOrch || gotHost != stubHost {
		t.Fatalf("override factory returned (%v, host=%v), want (%v, %v)", overridden, gotHost, stubOrch, stubHost)
	}

	pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.0.2"))
	if err != nil {
		t.Fatal(err)
	}
	nodeTLS := pki.NodeTLS()
	spec := deploy.OrchestratorSpec{
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		ACME: clusterdir.ACME{
			Email:  "deploy-ops@example.com",
			Server: "https://acme-deploy.example.test/directory",
			CA:     string(nodeTLS.CACert),
		},
	}
	orch, err := deployOrchestratorFactory(Env{})(nil, spec)
	if err != nil {
		t.Fatalf("deployOrchestratorFactory: %v", err)
	}
	backend, ok := orch.(*k3s.Backend)
	if !ok {
		t.Fatalf("deployOrchestratorFactory returned %T, want *k3s.Backend", orch)
	}
	host := &stubRemote{result: sshclient.Result{Stdout: []byte("not a kubeconfig\n")}}
	n := model.Node{
		Name:           "node1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		PublicAddress:  netip.MustParseAddr("203.0.113.10"),
		Interface:      "ens10",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		RegistryTLS: &model.RegistryTLS{
			CACert:     nodeTLS.CACert,
			ClientCert: nodeTLS.ClientCert,
			ClientKey:  nodeTLS.ClientKey,
		},
	}
	addErr := backend.AddNode(context.Background(), orchestratorHost{host}, n, func(orchestrator.Progress) {})
	written := strings.Join(host.asked, "\n")
	stopped := strings.Join(host.stopped, "\n")
	if !strings.Contains(stopped, "v1.37.2+k3s1") {
		t.Errorf("k3s install command missing forwarded engine version v1.37.2+k3s1 (stopped=%q, err=%v)", stopped, addErr)
	}
	for _, want := range []string{
		defaults.Load().Components.CertManager,
		registry.Name,
		":5000",
		"BEGIN CERTIFICATE",
	} {
		if !strings.Contains(written, want) {
			t.Errorf("k3s uploads missing forwarded deploy spec field %q (AddNode err=%v)", want, addErr)
		}
	}
	deployCfg := backend.ClusterConfig()
	if deployCfg.Email != "deploy-ops@example.com" || deployCfg.ACMEServer != "https://acme-deploy.example.test/directory" || deployCfg.ACMECA != string(nodeTLS.CACert) {
		t.Errorf("deployOrchestratorFactory ACME = %+v, want forwarded spec", deployCfg)
	}

	explicitSpec := spec
	explicitSpec.CertManagerVersion = "v1.19.9"
	explicitOrch, err := deployOrchestratorFactory(Env{})(nil, explicitSpec)
	if err != nil {
		t.Fatalf("deployOrchestratorFactory(explicit cert-manager): %v", err)
	}
	host2 := &stubRemote{result: sshclient.Result{Stdout: []byte("not a kubeconfig\n")}}
	_ = explicitOrch.(*k3s.Backend).AddNode(context.Background(), orchestratorHost{host2}, n, func(orchestrator.Progress) {})
	if !strings.Contains(strings.Join(host2.asked, "\n"), "v1.19.9") {
		t.Errorf("k3s uploads missing explicit CertManagerVersion v1.19.9")
	}
}
