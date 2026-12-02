package k3s_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os/exec"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
)

// serverHost is the container the test cluster's k3s server runs in, as
// a host: commands run in it, files are written in it, and connections
// reach its API.
type serverHost struct{}

func (serverHost) Run(ctx context.Context, cmd string, stdin io.Reader) (string, error) {
	c := exec.CommandContext(ctx, "docker", "exec", "-i", server, "sh", "-c", cmd)
	c.Stdin = stdin
	var stderr bytes.Buffer
	c.Stderr = &stderr
	out, err := c.Output()
	if err != nil {
		return "", fmt.Errorf("%v: %s", err, strings.TrimSpace(stderr.String()))
	}
	return string(out), nil
}

func (h serverHost) RunStoppable(ctx context.Context, cmd string) (string, error) {
	return h.Run(ctx, cmd, nil)
}

func (h serverHost) Upload(ctx context.Context, file string, r io.Reader, _ fs.FileMode) error {
	_, err := h.Run(ctx, "cat > "+file, r)
	return err
}

func (serverHost) DialTCP(ctx context.Context, _ string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", strings.TrimPrefix(adminConfig.Host, "https://"))
}

const consoleManifest = "/var/lib/rancher/k3s/server/manifests/moostack-console.yaml"

// noConsole removes the console from the test cluster, now and when the
// test ends, and has the cluster know the kind of its route.
func noConsole(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	route := definition("traefik.io", "IngressRoute", "ingressroutes", "Namespaced")
	route.Object["spec"].(map[string]any)["versions"].([]any)[0].(map[string]any)["name"] = "v1alpha1"
	if _, err := objects.Resource(crds).Create(ctx, route, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	remove := func() {
		serverHost{}.Run(ctx, "rm -f "+consoleManifest, nil)
		deployments := admin.AppsV1().Deployments("kube-system")
		deployments.Delete(ctx, "moostack-console", metav1.DeleteOptions{})
		gone, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		retry(gone, func() error {
			if _, err := deployments.Get(ctx, "moostack-console", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				return fmt.Errorf("the console's deployment is still there: %v", err)
			}
			return nil
		})
	}
	remove()
	t.Cleanup(remove)
}

// consoleRuns makes the console's pods run and be ready, as they come,
// until the test ends.
func consoleRuns(t *testing.T) {
	keep(t, func(ctx context.Context) error { return setPods(ctx, "kube-system", "app=moostack-console", isReady) })
}

// consoles are the cluster's own running containers called console.
func consoles(t *testing.T, b *k3s.Backend) []model.Running {
	t.Helper()
	all, err := b.Running(within(t, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	return slices.DeleteFunc(all, func(r model.Running) bool { return r.App != "" || r.Container != "console" })
}

func TestRunConsoleWritesItsObjectsWhereK3sAppliesThemAndReturnsOnceItRuns(t *testing.T) {
	noConsole(t)
	consoleRuns(t)
	b := k3s.Through(serverHost{}, theCluster())
	addresses := []netip.Addr{netip.MustParseAddr("192.0.2.10"), netip.MustParseAddr("10.0.0.2")}
	for _, image := range []string{"example.test/console@sha256:1111", "example.test/console@sha256:2222"} {
		if err := b.RunConsole(within(t, 2*time.Minute), image, addresses, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("RunConsole of %s: %v", image, err)
		}
		written, err := serverHost{}.Run(context.Background(), "cat "+consoleManifest, nil)
		if err != nil || written != k3s.ConsoleObjects(image, addresses) {
			t.Errorf("the console's objects on the control plane (%v):\n%s\nwant those of %s on the two addresses", err, written, image)
		}
		running := consoles(t, b)
		if len(running) != 1 || running[0].Image != image {
			t.Errorf("once RunConsole returned the consoles running were %+v, want one, from %s", running, image)
		}
	}
}

func TestRunConsoleTellsThatTheClusterHasntStartedTheConsoleThenHowFarItsReplicaIs(t *testing.T) {
	noConsole(t)
	b := k3s.Through(serverHost{}, theCluster())
	const selector = "app=moostack-console"
	image := "example.test/console@sha256:" + unique("abcd")
	// stage is what the console's pods are made: 0 as the cluster has
	// them, 1 being created, 2 started, 3 ready.
	var stage atomic.Int32
	keep(t, func(ctx context.Context) error {
		return setPods(ctx, "kube-system", selector, func(p *corev1.Pod) bool {
			before := p.Status.DeepCopy()
			switch stage.Load() {
			case 0:
				return false
			case 1:
				waits("ContainerCreating")(p)
			case 2:
				started(p)
			default:
				return isReady(p)
			}
			return !reflect.DeepEqual(before, &p.Status)
		})
	})
	var steps told
	done := make(chan error, 1)
	go func() {
		done <- b.RunConsole(within(t, 2*time.Minute), image, []netip.Addr{netip.MustParseAddr("10.0.0.2")}, steps.step)
	}()
	state := func(text string) orchestrator.Progress {
		return orchestrator.Progress{Step: orchestrator.WaitingForConsole, State: text}
	}
	// reaches waits until the last state told is want.
	reaches := func(want string) {
		t.Helper()
		deadline := time.Now().Add(time.Minute)
		for {
			steps.mu.Lock()
			states := slices.Clone(steps.states)
			steps.mu.Unlock()
			if len(states) > 0 && states[len(states)-1] == state(want) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("the states told were %+v, want %q last", states, want)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	stage.Store(1)
	reaches("starting")
	event(t, "kube-system", "Pulling", time.Now())
	reaches("pulling the image")
	stage.Store(2)
	reaches("waiting for its health check")
	stage.Store(3)
	if err := returned(t, done); err != nil {
		t.Fatalf("RunConsole: %v", err)
	}
	if got := steps.all(); !slices.Equal(got, []orchestrator.Step{orchestrator.WaitingForConsole}) {
		t.Errorf("the steps were %v, want WaitingForConsole alone", got)
	}
	steps.said(t, state("waiting for the cluster to start it"), state("starting"), state("pulling the image"), state("waiting for its health check"))

	// A console of another image runs: the cluster hasn't started this
	// one until its Deployment asks for the image.
	var again told
	if err := b.RunConsole(within(t, 2*time.Minute), "example.test/console@sha256:"+unique("abcd"), nil, again.step); err != nil {
		t.Fatalf("RunConsole of another image: %v", err)
	}
	if len(again.states) == 0 || again.states[0] != state("waiting for the cluster to start it") || len(again.early) > 0 || len(again.items) > 0 {
		t.Errorf("RunConsole of another image than the one that runs told %+v, want that the cluster hasn't started it first", again.states)
	}
}

// consoleReads is an API that has the console's Deployment: applied at
// its first read, rolling out for the next rolling reads, and ready
// from then on. Its ReplicaSets hang, fail or are none, as sets says,
// or, if replica is set, the one of the Deployment as applied, with a
// replica that is "creating" or "started".
type consoleReads struct {
	image   string
	rolling int
	sets    string
	replica string
	mu      sync.Mutex
	reads   map[string]int
}

const (
	consoleDeployment = "/apis/apps/v1/namespaces/kube-system/deployments/moostack-console"
	consoleSets       = "/apis/apps/v1/namespaces/kube-system/replicasets"
	consolePods       = "/api/v1/namespaces/kube-system/pods"
	consoleEvents     = "/api/v1/namespaces/kube-system/events"
)

func (a *consoleReads) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	if a.reads == nil {
		a.reads = map[string]int{}
	}
	a.reads[r.URL.Path]++
	n := a.reads[r.URL.Path]
	a.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case consoleDeployment:
		updated := 1
		if n > 1 && n <= 1+a.rolling {
			updated = 0
		}
		fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"moostack-console","namespace":"kube-system","generation":1,"uid":"d1"},
		"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"console","image":%q}]}}},
		"status":{"observedGeneration":1,"replicas":%[2]d,"updatedReplicas":%[2]d,"availableReplicas":%[2]d}}`, a.image, updated)
	case consoleSets:
		switch a.sets {
		case "hang":
			<-r.Context().Done()
		case "fail":
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"etcdserver: request timed out","code":500}`)
		default:
			items := ""
			if a.replica != "" {
				items = fmt.Sprintf(`{"metadata":{"name":"moostack-console-1","namespace":"kube-system","uid":"s1","ownerReferences":[{"apiVersion":"apps/v1","kind":"Deployment","name":"moostack-console","uid":"d1","controller":true}]},
				"spec":{"template":{"spec":{"containers":[{"name":"console","image":%q}]}}}}`, a.image)
			}
			fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"ReplicaSetList","items":[%s]}`, items)
		}
	case consolePods:
		items := ""
		if a.replica != "" {
			state := `{"waiting":{"reason":"ContainerCreating"}}`
			if a.replica == "started" {
				state = `{"running":{}}`
			}
			items = fmt.Sprintf(`{"metadata":{"name":"moostack-console-1-1","namespace":"kube-system","uid":"p1","ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"moostack-console-1","uid":"s1","controller":true}]},
			"spec":{"containers":[{"name":"console","image":%q}]},"status":{"phase":"Pending","containerStatuses":[{"name":"console","ready":false,"state":%s}]}}`, a.image, state)
		}
		fmt.Fprintf(w, `{"apiVersion":"v1","kind":"PodList","items":[%s]}`, items)
	case consoleEvents:
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"EventList","items":[]}`)
	default:
		http.NotFound(w, r)
	}
}

func (a *consoleReads) count(path string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.reads[path]
}

// through is a backend whose cluster's API is a.
func (a *consoleReads) through(t *testing.T) *k3s.Backend {
	server := httptest.NewTLSServer(a)
	t.Cleanup(server.CloseClientConnections)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	config := clientcmdapi.NewConfig()
	config.Clusters["c"] = &clientcmdapi.Cluster{Server: "https://127.0.0.1:6443", CertificateAuthorityData: ca}
	config.AuthInfos["u"] = &clientcmdapi.AuthInfo{Token: "t"}
	config.Contexts["x"] = &clientcmdapi.Context{Cluster: "c", AuthInfo: "u"}
	config.CurrentContext = "x"
	text, err := clientcmd.Write(*config)
	if err != nil {
		t.Fatal(err)
	}
	return k3s.Through(apiHost{aHost(t, "10.0.0.2"), string(text), server.Listener.Addr().String()}, theCluster())
}

func TestRunConsoleWhoseReadForItsStateHangsReturnsWithinSecondsOfTheConsoleBeingReady(t *testing.T) {
	api := &consoleReads{image: "example.test/console@sha256:9999", rolling: 1, sets: "hang"}
	began := time.Now()
	if err := api.through(t).RunConsole(within(t, 3*time.Minute), api.image, nil, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("RunConsole: %v", err)
	}
	if took := time.Since(began); took < 5500*time.Millisecond || took > 7*time.Second {
		t.Errorf("RunConsole took %s with the console ready at its third read and the read of its ReplicaSets hanging, want the 5 seconds the read gets after the second before it, and less than a second more", took)
	}
}

func TestRunConsoleWhoseReadForItsStateFailsTellsNothingOfItAndReturnsOnceTheConsoleIsReady(t *testing.T) {
	api := &consoleReads{image: "example.test/console@sha256:9999", rolling: 2, sets: "fail"}
	var steps told
	if err := api.through(t).RunConsole(within(t, time.Minute), api.image, nil, steps.step); err != nil {
		t.Errorf("RunConsole: %v", err)
	}
	steps.said(t)
	if got := api.count(consoleSets); got != 2 {
		t.Errorf("the ReplicaSets were read %d times, want 2, once for each read of a Deployment that rolls out", got)
	}
}

func TestAPollOfAConsoleThatIsntReadyReadsItsReplicaSetsAndItsPodsOnceAndTheEventsOnlyWhileItsReplicaIsCreated(t *testing.T) {
	for replica, c := range map[string]struct {
		state  string
		events int
	}{
		"":         {"starting", 0},
		"creating": {"starting", 3},
		"started":  {"waiting for its health check", 0},
	} {
		t.Run("a replica "+replica, func(t *testing.T) {
			api := &consoleReads{image: "example.test/console@sha256:9999", rolling: 3, replica: replica}
			var steps told
			if err := api.through(t).RunConsole(within(t, time.Minute), api.image, nil, steps.step); err != nil {
				t.Errorf("RunConsole: %v", err)
			}
			steps.said(t, orchestrator.Progress{Step: orchestrator.WaitingForConsole, State: c.state})
			for path, want := range map[string]int{consoleDeployment: 5, consoleSets: 3, consolePods: 3, consoleEvents: c.events} {
				if got := api.count(path); got != want {
					t.Errorf("%s was read %d times, want %d", path, got, want)
				}
			}
		})
	}
}

func TestRunConsoleFailsInTimeForAConsoleThatDoesntGetReadyWithItsPods(t *testing.T) {
	noConsole(t)
	b := k3s.Through(serverHost{}, theCluster())
	err := b.RunConsole(within(t, 20*time.Second), "example.test/console@sha256:3333", []netip.Addr{netip.MustParseAddr("10.0.0.2")}, func(orchestrator.Progress) {})
	if err == nil || !strings.HasPrefix(err.Error(), "the console isn't ready: deployment moostack-console: 0 of 1 replicas are updated and available\n") || !strings.Contains(err.Error(), "pod moostack-console-") {
		t.Errorf("RunConsole of a console that doesn't get ready: %v\nwant how far its deployment is, and its pods", err)
	}
}

func TestRunConsoleFailsWhenItsObjectsArentWrittenOrArentApplied(t *testing.T) {
	noConsole(t)
	nowhere := aHost(t, "10.0.0.2")
	err := k3s.Through(nowhere, theCluster()).RunConsole(within(t, 5*time.Second), "example.test/console@sha256:4444", nil, func(orchestrator.Progress) {})
	if want := `the console's objects weren't applied: deployments.apps "moostack-console" not found`; err == nil || err.Error() != want {
		t.Errorf("RunConsole on a control plane that applies nothing: %v\nwant %s", err, want)
	}
	if _, written := nowhere.files[consoleManifest]; !written {
		t.Errorf("the console's objects weren't written to %s: the host has %q", consoleManifest, nowhere.left())
	}

	// Another console's objects are there, and these never take.
	consoleRuns(t)
	if err := k3s.Through(serverHost{}, theCluster()).RunConsole(within(t, 2*time.Minute), "example.test/console@sha256:5555", nil, func(orchestrator.Progress) {}); err != nil {
		t.Fatal(err)
	}
	err = k3s.Through(aHost(t, "10.0.0.2"), theCluster()).RunConsole(within(t, 5*time.Second), "example.test/console@sha256:6666", nil, func(orchestrator.Progress) {})
	if want := "the console's objects weren't applied: the console runs example.test/console@sha256:5555"; err == nil || err.Error() != want {
		t.Errorf("RunConsole whose objects never take: %v\nwant %s", err, want)
	}

	unwritable := aHost(t, "10.0.0.2")
	unwritable.failAt = "write 1"
	err = k3s.Through(unwritable, theCluster()).RunConsole(within(t, time.Minute), "example.test/console@sha256:7777", nil, func(orchestrator.Progress) {})
	if want := "writing the console's objects: exit 1: write 1 failed"; err == nil || err.Error() != want {
		t.Errorf("RunConsole on a control plane that takes no file: %v\nwant %s", err, want)
	}
	if err := k3s.Through(nil, theCluster()).RunConsole(within(t, time.Minute), "example.test/console@sha256:8888", nil, func(orchestrator.Progress) {}); err == nil || err.Error() != "the cluster has no control plane to reach it through" {
		t.Errorf("RunConsole without a control plane: %v", err)
	}
}

// consoleAPI is an API that lists pods as the console's and runs the
// command asked for in them, as exec says.
type consoleAPI struct {
	// pods are the pods listed, by name: true for one being deleted.
	pods map[string]bool
	// refuses makes the API answer a command with 403, and silent makes
	// it never answer one, until the channel is closed.
	refuses bool
	silent  chan struct{}
	// exec sends what the command prints and how it ended.
	exec func(conn *websocket.Conn)

	mu sync.Mutex
	// lists and runs are the queries of the lists and of the commands
	// asked for, and tokens the Authorization of each command.
	lists, runs, tokens []string
}

func (a *consoleAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	const pods = "/api/v1/namespaces/kube-system/pods"
	switch {
	case r.URL.Path == pods:
		a.lists = append(a.lists, r.URL.RawQuery)
		var items []map[string]any
		for _, name := range slices.Sorted(maps.Keys(a.pods)) {
			meta := map[string]any{"name": name, "namespace": "kube-system"}
			if a.pods[name] {
				meta["deletionTimestamp"] = "2026-11-24T10:00:00Z"
			}
			items = append(items, map[string]any{"metadata": meta})
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "PodList", "items": items})
	case strings.HasPrefix(r.URL.Path, pods+"/") && strings.HasSuffix(r.URL.Path, "/exec"):
		a.runs = append(a.runs, strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, pods+"/"), "/exec")+"?"+r.URL.RawQuery)
		a.tokens = append(a.tokens, r.Header.Get("Authorization"))
		if a.silent != nil {
			a.mu.Unlock()
			<-a.silent
			a.mu.Lock()
			return
		}
		if a.refuses {
			http.Error(w, "pods/exec is forbidden", http.StatusForbidden)
			return
		}
		conn, err := (&websocket.Upgrader{Subprotocols: []string{"v4.channel.k8s.io"}}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		a.exec(conn)
	default:
		http.NotFound(w, r)
	}
}

// through is a backend that reaches api through a control plane, as the
// user of the token t.
func (a *consoleAPI) through(t *testing.T) *k3s.Backend {
	t.Helper()
	server := httptest.NewTLSServer(a)
	t.Cleanup(server.Close)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	config := clientcmdapi.NewConfig()
	config.Clusters["c"] = &clientcmdapi.Cluster{Server: "https://127.0.0.1:6443", CertificateAuthorityData: ca}
	config.AuthInfos["u"] = &clientcmdapi.AuthInfo{Token: "t"}
	config.Contexts["x"] = &clientcmdapi.Context{Cluster: "c", AuthInfo: "u"}
	config.CurrentContext = "x"
	text, err := clientcmd.Write(*config)
	if err != nil {
		t.Fatal(err)
	}
	return k3s.Through(tunnel{&controlPlane{kubeconfig: string(text)}, server.Listener.Addr().String()}, k3s.Cluster{})
}

// tunnel is a control plane whose connections reach address and take no
// deadline, as those through SSH take none.
type tunnel struct {
	*controlPlane
	address string
}

func (h tunnel) DialTCP(ctx context.Context, _ string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", h.address)
	if err != nil {
		return nil, err
	}
	return undated{conn}, nil
}

type undated struct{ net.Conn }

func (undated) SetDeadline(time.Time) error {
	return errors.New("ssh: tcpChan: deadline not supported")
}
func (undated) SetReadDeadline(time.Time) error {
	return errors.New("ssh: tcpChan: deadline not supported")
}
func (undated) SetWriteDeadline(time.Time) error {
	return errors.New("ssh: tcpChan: deadline not supported")
}

// frames sends each frame on its stream: 1 is the command's output, 2
// its error output and 3 how it ended.
func frames(frames ...string) func(conn *websocket.Conn) {
	return func(conn *websocket.Conn) {
		for _, f := range frames {
			conn.WriteMessage(websocket.BinaryMessage, []byte(f))
		}
		conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	}
}

func TestConsoleTokenRunsTheConsolesTokenCommandInAPodOfItsThatRuns(t *testing.T) {
	api := &consoleAPI{
		pods: map[string]bool{"moostack-console-a": true, "moostack-console-b": false},
		exec: frames("", "\x01AAAAAAAAAAAA", "\x01BBBB\n", "\x02a warning\n", "\x03"+`{"metadata":{},"status":"Success"}`),
	}
	token, err := api.through(t).ConsoleToken(within(t, time.Minute))
	if err != nil || token != "AAAAAAAAAAAABBBB" {
		t.Errorf("ConsoleToken: %q, %v, want what the command printed", token, err)
	}
	if want := []string{"fieldSelector=status.phase%3DRunning&labelSelector=app%3Dmoostack-console"}; !slices.Equal(api.lists, want) {
		t.Errorf("the pods were listed with %q, want the console's that run", api.lists)
	}
	if want := []string{"moostack-console-b?command=console&command=token&container=console&stderr=true&stdout=true"}; !slices.Equal(api.runs, want) {
		t.Errorf("the commands run were %q, want %q", api.runs, want)
	}
	if !slices.Equal(api.tokens, []string{"Bearer t"}) {
		t.Errorf("the command was asked for as %q, want the kubeconfig's user", api.tokens)
	}
}

func TestConsoleTokenFailsAsTheCommandOrTheClusterDoes(t *testing.T) {
	for name, tc := range map[string]struct {
		api  *consoleAPI
		want string
	}{
		"a command that fails": {
			&consoleAPI{exec: frames("\x01partial", "\x02the socket isn't there\n", "\x03"+`{"status":"Failure","message":"command terminated with non-zero exit code","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"1"}]}}`)},
			"running console token in moostack-console-b: the socket isn't there",
		},
		"a command that fails and prints nothing": {
			&consoleAPI{exec: frames("\x03" + `{"status":"Failure","message":"container not found (\"console\")"}`)},
			`running console token in moostack-console-b: container not found ("console")`,
		},
		"a connection that ends before the command": {
			&consoleAPI{exec: frames("\x01AAAA")},
			"running console token in moostack-console-b: the connection ended before the command did",
		},
		"a status that can't be read": {
			&consoleAPI{exec: frames("\x03{")},
			"running console token in moostack-console-b: its status can't be read: unexpected end of JSON input",
		},
		"a cluster that refuses the command": {
			&consoleAPI{refuses: true},
			"running console token in moostack-console-b: 403 Forbidden: pods/exec is forbidden",
		},
		"no pod of the console that runs": {
			&consoleAPI{pods: map[string]bool{"moostack-console-a": true}},
			"the console isn't running",
		},
	} {
		t.Run(name, func(t *testing.T) {
			if tc.api.pods == nil {
				tc.api.pods = map[string]bool{"moostack-console-b": false}
			}
			token, err := tc.api.through(t).ConsoleToken(within(t, time.Minute))
			if err == nil || err.Error() != tc.want || token != "" {
				t.Errorf("ConsoleToken: %q, %v\nwant %s", token, err, tc.want)
			}
		})
	}
}

func TestConsoleTokenEndsWithItsContextWhateverTheClusterIsDoing(t *testing.T) {
	for name, api := range map[string]*consoleAPI{
		"a command that never ends":        {exec: func(conn *websocket.Conn) { conn.ReadMessage() }},
		"a request that is never answered": {silent: make(chan struct{})},
	} {
		api.pods = map[string]bool{"moostack-console-b": false}
		if api.silent != nil {
			defer close(api.silent)
		}
		b := api.through(t)
		start := time.Now()
		_, err := b.ConsoleToken(within(t, 2*time.Second))
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 20*time.Second {
			t.Errorf("%s: ConsoleToken: %v after %s, want that its time was up, once it was", name, err, time.Since(start))
		}
		ctx, cancel := context.WithCancelCause(context.Background())
		cause := errors.New("interrupted")
		time.AfterFunc(time.Second, func() { cancel(cause) })
		start = time.Now()
		_, err = api.through(t).ConsoleToken(ctx)
		if err == nil || err.Error() != "interrupted" || time.Since(start) > 20*time.Second {
			t.Errorf("%s: ConsoleToken interrupted: %v after %s, want the cause alone, at once", name, err, time.Since(start))
		}
	}
}

// consoleDeployments is an API that answers each read of the console's
// Deployment with the next of answers, and with the last from then on:
// "ready" for one that runs image as applied, anything else as an error
// of the API's.
type consoleDeployments struct {
	image   string
	answers []string
	mu      sync.Mutex
	reads   int
}

func (a *consoleDeployments) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/apis/apps/v1/namespaces/kube-system/deployments/moostack-console" {
		http.NotFound(w, r)
		return
	}
	a.mu.Lock()
	answer := a.answers[min(a.reads, len(a.answers)-1)]
	a.reads++
	a.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if answer != "ready" {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","message":%q,"code":500}`, answer)
		return
	}
	fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"moostack-console","namespace":"kube-system","generation":1},
		"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"console","image":%q}]}}},
		"status":{"observedGeneration":1,"replicas":1,"updatedReplicas":1,"availableReplicas":1}}`, a.image)
}

// apiHost is a control plane that takes files and whose connections
// reach address.
type apiHost struct {
	*host
	kubeconfig, address string
}

func (h apiHost) Run(ctx context.Context, cmd string, stdin io.Reader) (string, error) {
	if cmd == "cat /etc/rancher/k3s/k3s.yaml" {
		return h.kubeconfig, nil
	}
	return h.host.Run(ctx, cmd, stdin)
}

func (h apiHost) DialTCP(ctx context.Context, _ string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", h.address)
}

func TestRunConsoleOutlivesAReadOfItsDeploymentThatFailsWhileItWaits(t *testing.T) {
	api := &consoleDeployments{image: "example.test/console@sha256:9999", answers: []string{"ready", "etcdserver: request timed out", "ready"}}
	server := httptest.NewTLSServer(api)
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	config := clientcmdapi.NewConfig()
	config.Clusters["c"] = &clientcmdapi.Cluster{Server: "https://127.0.0.1:6443", CertificateAuthorityData: ca}
	config.AuthInfos["u"] = &clientcmdapi.AuthInfo{Token: "t"}
	config.Contexts["x"] = &clientcmdapi.Context{Cluster: "c", AuthInfo: "u"}
	config.CurrentContext = "x"
	text, err := clientcmd.Write(*config)
	if err != nil {
		t.Fatal(err)
	}
	b := k3s.Through(apiHost{aHost(t, "10.0.0.2"), string(text), server.Listener.Addr().String()}, theCluster())
	if err := b.RunConsole(within(t, time.Minute), api.image, nil, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("RunConsole with one read that fails while it waits: %v", err)
	}
	if api.reads != 3 {
		t.Errorf("the console's Deployment was read %d times, want 3: applied, the failure, ready", api.reads)
	}

	never := &consoleDeployments{image: api.image, answers: []string{"ready", "etcdserver: request timed out"}}
	failing := httptest.NewTLSServer(never)
	defer failing.Close()
	b = k3s.Through(apiHost{aHost(t, "10.0.0.2"), string(text), failing.Listener.Addr().String()}, theCluster())
	err = b.RunConsole(within(t, 4*time.Second), api.image, nil, func(orchestrator.Progress) {})
	if err == nil || !strings.HasPrefix(err.Error(), "the console isn't ready: its deployment can't be read: ") || !strings.Contains(err.Error(), "etcdserver: request timed out") {
		t.Errorf("RunConsole whose reads keep failing: %v\nwant that its deployment can't be read, and why", err)
	}
}

func TestABackendInsideTheClusterMakesNoHostANodeAndRunsNoConsole(t *testing.T) {
	b := deployer(t)
	ctx := within(t, time.Minute)
	if err := b.RunConsole(ctx, "example.test/console:1", nil, func(orchestrator.Progress) {}); err == nil || err.Error() != "the cluster has no control plane to reach it through" {
		t.Errorf("RunConsole: %v", err)
	}
	h := aHost(t, "10.0.0.3")
	if _, err := b.Preflight(ctx, h, orchestrator.NodeRequest{Name: "n"}); err == nil {
		t.Error("Preflight succeeded")
	}
	if err := b.AddNode(ctx, h, model.Node{Name: "n", PrivateAddress: netip.MustParseAddr("10.0.0.3")}, func(orchestrator.Progress) {}); err == nil {
		t.Error("AddNode succeeded")
	}
	if len(h.commands()) != 0 {
		t.Errorf("the host ran %q", h.commands())
	}
}

const consoleHostManifest = "/var/lib/rancher/k3s/server/manifests/moostack-console-host.yaml"

func TestTheConsolesObjectsAtAHost(t *testing.T) {
	got := k3s.ConsoleHostObjects("console.c1.example.com")
	golden(t, "console-host.golden.yaml", got)
	if got := k3s.ConsoleHostObjects(""); got != "" {
		t.Errorf("without a host the console has, beside its own objects:\n%s\nwant nothing", got)
	}
	if strings.Contains(k3s.ConsoleObjects("example.test/console@sha256:1111", []netip.Addr{netip.MustParseAddr("192.0.2.10")}), "console.c1.example.com") {
		t.Error("the console's own objects name a host")
	}
}

func TestServeConsoleAtWritesTheHostsObjectsWhereK3sAppliesThemAndNoneWithoutAHost(t *testing.T) {
	cp := aHost(t, "10.0.0.2")
	b := k3s.Through(cp, theCluster())
	if err := b.ServeConsoleAt(within(t, time.Minute), "console.c1.example.com"); err != nil {
		t.Fatal(err)
	}
	if got := cp.files[consoleHostManifest]; got != k3s.ConsoleHostObjects("console.c1.example.com") || got == "" {
		t.Errorf("%s holds\n%s\nwant the console's objects at console.c1.example.com", consoleHostManifest, got)
	}
	if err := b.ServeConsoleAt(within(t, time.Minute), "console.c2.example.com"); err != nil {
		t.Fatal(err)
	}
	if got := cp.files[consoleHostManifest]; strings.Contains(got, "c1.example.com") || got != k3s.ConsoleHostObjects("console.c2.example.com") {
		t.Errorf("served at another host, %s holds\n%s", consoleHostManifest, got)
	}
	if err := b.ServeConsoleAt(within(t, time.Minute), ""); err != nil {
		t.Fatal(err)
	}
	if got, written := cp.files[consoleHostManifest]; got != "" || !written {
		t.Errorf("without a host %s holds %q (written: %t), want an empty file", consoleHostManifest, got, written)
	}
}

func TestServeConsoleAtRefusesWhatIsNoHostNameAndWritesNothing(t *testing.T) {
	for _, host := range []string{
		"Console.example.com", "console.example.com`) || PathPrefix(`/", "console.example.com\n---\nkind: Secret", "console.example.com\"", "console..example.com",
		"-console.example.com", "console.example.com.", "*.example.com", "console.example.com/console", strings.Repeat("a", 64) + ".example.com", strings.Repeat("a.", 127) + "a",
	} {
		cp := aHost(t, "10.0.0.2")
		err := k3s.Through(cp, theCluster()).ServeConsoleAt(within(t, time.Minute), host)
		if err == nil || !strings.Contains(err.Error(), "isn't a host name") {
			t.Errorf("ServeConsoleAt(%q): %v, want a refusal", host, err)
		}
		if len(cp.files) != 0 || cp.left() != "" {
			t.Errorf("the refused host %q left %q on the control plane", host, cp.left())
		}
	}
}

func TestServeConsoleAtFailsWithoutAControlPlaneOnAnEndedContextAndWhenItCantWrite(t *testing.T) {
	if err := k3s.Through(nil, theCluster()).ServeConsoleAt(within(t, time.Minute), "console.c1.example.com"); err == nil {
		t.Error("ServeConsoleAt without a control plane: no error")
	}
	cp := aHost(t, "10.0.0.2")
	ended, cancel := context.WithCancelCause(context.Background())
	interrupted := errors.New("interrupted")
	cancel(interrupted)
	if err := k3s.Through(cp, theCluster()).ServeConsoleAt(ended, "console.c1.example.com"); !errors.Is(err, interrupted) || len(cp.files) != 0 {
		t.Errorf("ServeConsoleAt on an ended context: %v, with %d files written; want its cause and none", err, len(cp.files))
	}
	cp.failAt = "write 1"
	err := k3s.Through(cp, theCluster()).ServeConsoleAt(within(t, time.Minute), "console.c1.example.com")
	if err == nil || !strings.HasPrefix(err.Error(), "writing the console's objects at console.c1.example.com: ") {
		t.Errorf("ServeConsoleAt on a control plane that can't be written to: %v", err)
	}
	cp = aHost(t, "10.0.0.2")
	cp.failAt = "write 1"
	err = k3s.Through(cp, theCluster()).ServeConsoleAt(within(t, time.Minute), "")
	if err == nil || !strings.HasPrefix(err.Error(), "removing the console's objects at its host: ") {
		t.Errorf("ServeConsoleAt without a host on a control plane that can't be written to: %v", err)
	}
}

// Whatever host the port takes, the console's objects at it are YAML
// that names that host as the certificate's one name and in both of the
// route's rules, and nothing else of the host's.
func FuzzTheConsolesObjectsAtAHost(f *testing.F) {
	for _, host := range []string{"console.c1.example.com", "a", "0", "null", "true", "1e3", "0x1f.0o7", "a--b.c", strings.Repeat("a", 63) + ".b"} {
		f.Add(host)
	}
	f.Fuzz(func(t *testing.T, host string) {
		if orchestrator.CheckHost(host) != nil {
			return
		}
		text := k3s.ConsoleHostObjects(host)
		kinds := map[string]map[string]any{}
		documents := yaml.NewDecoder(strings.NewReader(text))
		for {
			var object map[string]any
			if err := documents.Decode(&object); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatalf("the objects at %q aren't YAML: %v\n%s", host, err, text)
			}
			kind, _ := object["kind"].(string)
			spec, _ := object["spec"].(map[string]any)
			if kinds[kind] != nil || spec == nil {
				t.Fatalf("the objects at %q hold a second %s, or one without a spec:\n%s", host, kind, text)
			}
			kinds[kind] = spec
		}
		if len(kinds) != 3 || kinds["Certificate"] == nil || kinds["IngressRoute"] == nil || kinds["Middleware"] == nil {
			t.Fatalf("the objects at %q are of %d kinds, want a Certificate, an IngressRoute and a Middleware:\n%s", host, len(kinds), text)
		}
		if names, _ := kinds["Certificate"]["dnsNames"].([]any); len(names) != 1 || names[0] != host {
			t.Fatalf("the certificate at %q names %v", host, kinds["Certificate"]["dnsNames"])
		}
		routes, _ := kinds["IngressRoute"]["routes"].([]any)
		if len(routes) != 2 {
			t.Fatalf("the route at %q has %d rules, want 2", host, len(routes))
		}
		for i, want := range []string{"Host(`" + host + "`) && (Path(`/console`) || PathPrefix(`/console/`))", "Host(`" + host + "`) && Path(`/`)"} {
			if match := routes[i].(map[string]any)["match"]; match != want {
				t.Fatalf("rule %d at %q matches %v, want %s", i, host, match, want)
			}
		}
	})
}

// k3s removes the objects of a manifest that is written again empty.
func TestTheConsolesObjectsAtAHostAreAppliedAndRemovedWithTheHost(t *testing.T) {
	noConsole(t)
	ctx := context.Background()
	middleware := definition("traefik.io", "Middleware", "middlewares", "Namespaced")
	middleware.Object["spec"].(map[string]any)["versions"].([]any)[0].(map[string]any)["name"] = "v1alpha1"
	for _, d := range []*unstructured.Unstructured{definition("cert-manager.io", "Certificate", "certificates", "Namespaced"), middleware} {
		if _, err := objects.Resource(crds).Create(ctx, d, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { serverHost{}.Run(ctx, "rm -f "+consoleHostManifest, nil) })
	routes := objects.Resource(schema.GroupVersionResource{Group: "traefik.io", Version: "v1alpha1", Resource: "ingressroutes"}).Namespace("kube-system")
	certificates := objects.Resource(schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "certificates"}).Namespace("kube-system")
	middlewares := objects.Resource(schema.GroupVersionResource{Group: "traefik.io", Version: "v1alpha1", Resource: "middlewares"}).Namespace("kube-system")
	has := func() (route, rest bool) {
		_, rerr := routes.Get(ctx, "moostack-console-host", metav1.GetOptions{})
		_, cerr := certificates.Get(ctx, "moostack-console-host", metav1.GetOptions{})
		_, merr := middlewares.Get(ctx, "moostack-console-host", metav1.GetOptions{})
		return rerr == nil, cerr == nil && merr == nil
	}
	b := k3s.Through(serverHost{}, theCluster())
	if err := b.ServeConsoleAt(within(t, time.Minute), "console.c1.example.com"); err != nil {
		t.Fatal(err)
	}
	applied, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if err := retry(applied, func() error {
		if route, rest := has(); !route || !rest {
			return fmt.Errorf("the route is there: %t, the certificate and the redirect: %t", route, rest)
		}
		return nil
	}); err != nil {
		t.Fatalf("the console's objects at a host weren't applied: %v", err)
	}
	route, err := routes.Get(ctx, "moostack-console-host", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if secret, _, _ := unstructured.NestedString(route.Object, "spec", "tls", "secretName"); secret != "moostack-console-host-tls" {
		t.Errorf("the applied route's certificate is in %q", secret)
	}
	redirect, err := middlewares.Get(ctx, "moostack-console-host", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("the root's redirect wasn't applied: %v", err)
	}
	regex, _, _ := unstructured.NestedString(redirect.Object, "spec", "redirectRegex", "regex")
	to, _, _ := unstructured.NestedString(redirect.Object, "spec", "redirectRegex", "replacement")
	for url, want := range map[string]string{
		"https://console.c1.example.com/":                                  "https://console.c1.example.com/console/",
		"https://console.c1.example.com/console":                           "https://console.c1.example.com/console",
		"https://console.c1.example.com/x/":                                "https://console.c1.example.com/x/",
		"https://console.c1.example.com/?next=//":                          "https://console.c1.example.com/console/",
		"https://console.c1.example.com/?":                                 "https://console.c1.example.com/console/",
		"https://console.c1.example.com:8443/":                             "https://console.c1.example.com:8443/console/",
		"https://console.c1.example.com/?next=https://evil.example/&a=b#c": "https://console.c1.example.com/console/",
		"https://console.c1.example.com//":                                 "https://console.c1.example.com//",
		"https://console.c1.example.com/x?y=/":                             "https://console.c1.example.com/x?y=/",
	} {
		if got := regexp.MustCompile(regex).ReplaceAllString(url, to); got != want {
			t.Errorf("the applied redirect sends %s to %s, want %s", url, got, want)
		}
	}
	if err := b.ServeConsoleAt(within(t, time.Minute), ""); err != nil {
		t.Fatal(err)
	}
	gone, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if err := retry(gone, func() error {
		_, cerr := certificates.Get(ctx, "moostack-console-host", metav1.GetOptions{})
		_, merr := middlewares.Get(ctx, "moostack-console-host", metav1.GetOptions{})
		if route, _ := has(); route || cerr == nil || merr == nil {
			return fmt.Errorf("the route is there: %t, the certificate: %t, the redirect: %t", route, cerr == nil, merr == nil)
		}
		return nil
	}); err != nil {
		t.Errorf("without a host the console's objects at it stay: %v", err)
	}
}
