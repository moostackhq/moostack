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
	"go.yaml.in/yaml/v3"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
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

func noConsole(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	route := definition("traefik.io", "IngressRoute", "ingressroutes", "Namespaced")
	route.Object["spec"].(map[string]any)["versions"].([]any)[0].(map[string]any)["name"] = "v1alpha1"
	if _, err := objects.Resource(crds).Create(ctx, route, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	remove := func() {
		deployments := admin.AppsV1().Deployments("moostack-system")
		deployments.Delete(ctx, "server", metav1.DeleteOptions{})
		gone, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		retry(gone, func() error {
			if _, err := deployments.Get(ctx, "server", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				return fmt.Errorf("the server's deployment is still there: %v", err)
			}
			return nil
		})
	}
	remove()
	t.Cleanup(remove)
}

func consoleRuns(t *testing.T) {
	keep(t, func(ctx context.Context) error { return setPods(ctx, "moostack-system", "app.kubernetes.io/name=server", isReady) })
}

func consoles(t *testing.T, b *k3s.Backend) []model.Running {
	t.Helper()
	all, err := b.Running(within(t, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	return slices.DeleteFunc(all, func(r model.Running) bool { return r.App != "" || r.Container != "server" })
}

func TestRunConsoleAppliesItsObjectsAndReturnsOnceItRuns(t *testing.T) {
	noConsole(t)
	consoleRuns(t)
	b := k3s.Through(serverHost{}, theCluster())
	addresses := []netip.Addr{netip.MustParseAddr("192.0.2.10"), netip.MustParseAddr("10.0.0.2")}
	for _, spec := range []model.ConsoleSpec{
		{Version: "v0.1.0", Image: "example.test/console@sha256:1111"},
		{Version: "v0.2.0", Image: "example.test/console@sha256:2222"},
	} {
		if err := b.RunConsole(within(t, 2*time.Minute), spec, addresses, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("RunConsole of %s: %v", spec.Image, err)
		}
		dep, err := admin.AppsV1().Deployments("moostack-system").Get(context.Background(), "server", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("getting console deployment: %v", err)
		}
		if got := dep.Spec.Template.Spec.Containers[0].Image; got != spec.Image {
			t.Errorf("console deployment image = %q, want %q", got, spec.Image)
		}
		if got := dep.Labels["app.kubernetes.io/version"]; got != spec.Version {
			t.Errorf("console deployment version label = %q, want %q", got, spec.Version)
		}
		running := consoles(t, b)
		if len(running) != 1 || running[0].Image != spec.Image {
			t.Errorf("once RunConsole returned the consoles running were %+v, want one, from %s", running, spec.Image)
		}
	}

	inCluster, err := k3s.New(adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	spec := model.ConsoleSpec{Version: "v0.3.0", Image: "example.test/console@sha256:3333"}
	if err := inCluster.RunConsole(within(t, 2*time.Minute), spec, addresses, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("zero-SSH RunConsole of %s: %v", spec.Image, err)
	}
	running := consoles(t, inCluster)
	if len(running) != 1 || running[0].Image != spec.Image {
		t.Errorf("after zero-SSH RunConsole the consoles running were %+v, want %s", running, spec.Image)
	}
}

func TestRunConsoleTellsThatTheClusterHasntStartedTheConsoleThenHowFarItsReplicaIs(t *testing.T) {
	noConsole(t)
	b := k3s.Through(serverHost{}, theCluster())
	const selector = "app.kubernetes.io/name=server"
	image := "example.test/console@sha256:" + unique("abcd")
	var stage atomic.Int32
	keep(t, func(ctx context.Context) error {
		return setPods(ctx, "moostack-system", selector, func(p *corev1.Pod) bool {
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
		done <- b.RunConsole(within(t, 2*time.Minute), model.ConsoleSpec{Version: "v0.1.0", Image: image}, []netip.Addr{netip.MustParseAddr("10.0.0.2")}, steps.step)
	}()
	state := func(text string) orchestrator.Progress {
		return orchestrator.Progress{Step: orchestrator.WaitingForConsole, State: text}
	}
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
	event(t, "moostack-system", "Pulling", time.Now())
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
	steps.said(t, state("starting"), state("pulling the image"), state("waiting for its health check"))

	var again told
	if err := b.RunConsole(within(t, 2*time.Minute), model.ConsoleSpec{Version: "v0.1.1", Image: "example.test/console@sha256:" + unique("abcd")}, nil, again.step); err != nil {
		t.Fatalf("RunConsole of another image: %v", err)
	}
	if len(again.early) > 0 || len(again.items) > 0 {
		t.Errorf("RunConsole of another image told early=%+v items=%+v", again.early, again.items)
	}
}

type consoleReads struct {
	image   string
	rolling int
	sets    string
	replica string
	mu        sync.Mutex
	applied   bool
	appliedAt time.Time
	reads     map[string]int
}

const (
	consoleDeployment = "/apis/apps/v1/namespaces/moostack-system/deployments/server"
	consoleSets       = "/apis/apps/v1/namespaces/moostack-system/replicasets"
	consolePods       = "/api/v1/namespaces/moostack-system/pods"
	consoleEvents     = "/api/v1/namespaces/moostack-system/events"
)

func serveConsoleDiscoveryAndApply(w http.ResponseWriter, r *http.Request) bool {
	switch r.URL.Path {
	case "/api":
		fmt.Fprint(w, `{"kind":"APIVersions","versions":["v1"]}`)
		return true
	case "/apis":
		fmt.Fprint(w, `{"kind":"APIGroupList","apiVersion":"v1","groups":[
			{"name":"apps","versions":[{"groupVersion":"apps/v1","version":"v1"}],"preferredVersion":{"groupVersion":"apps/v1","version":"v1"}},
			{"name":"rbac.authorization.k8s.io","versions":[{"groupVersion":"rbac.authorization.k8s.io/v1","version":"v1"}],"preferredVersion":{"groupVersion":"rbac.authorization.k8s.io/v1","version":"v1"}},
			{"name":"admissionregistration.k8s.io","versions":[{"groupVersion":"admissionregistration.k8s.io/v1","version":"v1"}],"preferredVersion":{"groupVersion":"admissionregistration.k8s.io/v1","version":"v1"}},
			{"name":"networking.k8s.io","versions":[{"groupVersion":"networking.k8s.io/v1","version":"v1"}],"preferredVersion":{"groupVersion":"networking.k8s.io/v1","version":"v1"}},
			{"name":"traefik.io","versions":[{"groupVersion":"traefik.io/v1alpha1","version":"v1alpha1"}],"preferredVersion":{"groupVersion":"traefik.io/v1alpha1","version":"v1alpha1"}}
		]}`)
		return true
	case "/api/v1":
		fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[
			{"name":"namespaces","namespaced":false,"kind":"Namespace"},
			{"name":"nodes","namespaced":false,"kind":"Node"},
			{"name":"configmaps","namespaced":true,"kind":"ConfigMap"},
			{"name":"secrets","namespaced":true,"kind":"Secret"},
			{"name":"serviceaccounts","namespaced":true,"kind":"ServiceAccount"},
			{"name":"persistentvolumeclaims","namespaced":true,"kind":"PersistentVolumeClaim"},
			{"name":"services","namespaced":true,"kind":"Service"}
		]}`)
		return true
	case "/api/v1/nodes":
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"NodeList","items":[]}`)
		return true
	case "/apis/apps/v1":
		fmt.Fprint(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"apps/v1","resources":[
			{"name":"deployments","namespaced":true,"kind":"Deployment"}
		]}`)
		return true
	case "/apis/rbac.authorization.k8s.io/v1":
		fmt.Fprint(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"rbac.authorization.k8s.io/v1","resources":[
			{"name":"clusterroles","namespaced":false,"kind":"ClusterRole"},
			{"name":"clusterrolebindings","namespaced":false,"kind":"ClusterRoleBinding"},
			{"name":"roles","namespaced":true,"kind":"Role"},
			{"name":"rolebindings","namespaced":true,"kind":"RoleBinding"}
		]}`)
		return true
	case "/apis/admissionregistration.k8s.io/v1":
		fmt.Fprint(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"admissionregistration.k8s.io/v1","resources":[
			{"name":"validatingadmissionpolicies","namespaced":false,"kind":"ValidatingAdmissionPolicy"},
			{"name":"validatingadmissionpolicybindings","namespaced":false,"kind":"ValidatingAdmissionPolicyBinding"}
		]}`)
		return true
	case "/apis/networking.k8s.io/v1":
		fmt.Fprint(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"networking.k8s.io/v1","resources":[
			{"name":"networkpolicies","namespaced":true,"kind":"NetworkPolicy"}
		]}`)
		return true
	case "/apis/traefik.io/v1alpha1":
		fmt.Fprint(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"traefik.io/v1alpha1","resources":[
			{"name":"ingressroutes","namespaced":true,"kind":"IngressRoute"},
			{"name":"tlsstores","namespaced":true,"kind":"TLSStore"}
		]}`)
		return true
	case "/api/v1/namespaces/moostack-system/serviceaccounts/server",
		"/api/v1/namespaces/moostack-system/persistentvolumeclaims/server-data",
		"/api/v1/namespaces/moostack-system/services/server",
		"/apis/networking.k8s.io/v1/namespaces/moostack-system/networkpolicies/server",
		"/apis/traefik.io/v1alpha1/namespaces/moostack-system/ingressroutes/server",
		"/apis/traefik.io/v1alpha1/namespaces/moostack-system/tlsstores/default":
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"Object","metadata":{"name":"server","uid":"u1","resourceVersion":"1"}}`)
		return true
	}
	if strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/moostack-system/secrets/") {
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"Secret","metadata":{"name":"tls-server-private","uid":"u1","resourceVersion":"1"}}`)
		return true
	}
	if strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/moostack-system/configmaps/") {
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"server-tls-ca","uid":"u1","resourceVersion":"1"}}`)
		return true
	}
	if strings.HasPrefix(r.URL.Path, "/apis/rbac.authorization.k8s.io/v1/") ||
		strings.HasPrefix(r.URL.Path, "/apis/admissionregistration.k8s.io/v1/") ||
		strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/moostack-builds") ||
		strings.HasPrefix(r.URL.Path, "/apis/networking.k8s.io/v1/namespaces/moostack-builds/") {
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"Object","metadata":{"name":"ok","uid":"u1","resourceVersion":"1"}}`)
		return true
	}
	return false
}

func (a *consoleReads) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if serveConsoleDiscoveryAndApply(w, r) {
		return
	}
	if r.URL.Path == consoleDeployment && r.Method != http.MethodGet {
		a.mu.Lock()
		a.applied = true
		a.appliedAt = time.Now()
		a.mu.Unlock()
		fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"server","namespace":"moostack-system","generation":1,"uid":"d1","resourceVersion":"2"},
		"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"server","image":%q}]}}}}`, a.image)
		return
	}
	a.mu.Lock()
	if r.URL.Path == consoleDeployment && !a.applied {
		a.mu.Unlock()
		fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"server","namespace":"moostack-system","generation":1,"uid":"d1","resourceVersion":"1"},
		"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"server","image":%q}]}}}}`, a.image)
		return
	}
	if a.reads == nil {
		a.reads = map[string]int{}
	}
	a.reads[r.URL.Path]++
	n := a.reads[r.URL.Path]
	a.mu.Unlock()
	switch r.URL.Path {
	case consoleDeployment:
		updated := 1
		if n <= a.rolling {
			updated = 0
		}
		fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"server","namespace":"moostack-system","generation":1,"uid":"d1"},
		"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"server","image":%q}]}}},
		"status":{"observedGeneration":1,"replicas":%[2]d,"updatedReplicas":%[2]d,"availableReplicas":%[2]d}}`, a.image, updated)
	case consoleSets:
		if got := r.URL.Query().Get("labelSelector"); got != "app.kubernetes.io/name=server" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch a.sets {
		case "hang":
			<-r.Context().Done()
		case "fail":
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"etcdserver: request timed out","code":500}`)
		default:
			items := ""
			if a.replica != "" {
				items = fmt.Sprintf(`{"metadata":{"name":"server-1","namespace":"moostack-system","uid":"s1","ownerReferences":[{"apiVersion":"apps/v1","kind":"Deployment","name":"server","uid":"d1","controller":true}]},
				"spec":{"template":{"spec":{"containers":[{"name":"server","image":%q}]}}}}`, a.image)
			}
			fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"ReplicaSetList","items":[%s]}`, items)
		}
	case consolePods:
		if got := r.URL.Query().Get("labelSelector"); got != "app.kubernetes.io/name=server" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		items := ""
		if a.replica != "" {
			state := `{"waiting":{"reason":"ContainerCreating"}}`
			if a.replica == "started" {
				state = `{"running":{}}`
			}
			items = fmt.Sprintf(`{"metadata":{"name":"server-1-1","namespace":"moostack-system","uid":"p1","ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"server-1","uid":"s1","controller":true}]},
			"spec":{"containers":[{"name":"server","image":%q}]},"status":{"phase":"Pending","containerStatuses":[{"name":"server","ready":false,"state":%s}]}}`, a.image, state)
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
	t.Parallel()
	api := &consoleReads{image: "example.test/console@sha256:9999", rolling: 1, sets: "hang"}
	if err := api.through(t).RunConsole(within(t, 3*time.Minute), model.ConsoleSpec{Image: api.image}, nil, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("RunConsole: %v", err)
	}
	api.mu.Lock()
	began := api.appliedAt
	api.mu.Unlock()
	if took := time.Since(began); took < 5*time.Second || took > 7*time.Second {
		t.Errorf("RunConsole waited %s after apply with the console ready at its third read and the read of its ReplicaSets hanging, want the 5 seconds the read gets after the second before it, and less than a second more", took)
	}
}

func TestRunConsoleWhoseReadForItsStateFailsTellsNothingOfItAndReturnsOnceTheConsoleIsReady(t *testing.T) {
	t.Parallel()
	api := &consoleReads{image: "example.test/console@sha256:9999", rolling: 2, sets: "fail"}
	var steps told
	if err := api.through(t).RunConsole(within(t, time.Minute), model.ConsoleSpec{Image: api.image}, nil, steps.step); err != nil {
		t.Errorf("RunConsole: %v", err)
	}
	steps.said(t)
	if got := api.count(consoleSets); got != 2 {
		t.Errorf("the ReplicaSets were read %d times, want 2, once for each read of a Deployment that rolls out", got)
	}
}

func TestAPollOfAConsoleThatIsntReadyReadsItsReplicaSetsAndItsPodsOnceAndTheEventsOnlyWhileItsReplicaIsCreated(t *testing.T) {
	t.Parallel()
	for replica, c := range map[string]struct {
		state  string
		events int
	}{
		"":         {"starting", 0},
		"creating": {"starting", 3},
		"started":  {"waiting for its health check", 0},
	} {
		t.Run("a replica "+replica, func(t *testing.T) {
			t.Parallel()
			api := &consoleReads{image: "example.test/console@sha256:9999", rolling: 3, replica: replica}
			var steps told
			if err := api.through(t).RunConsole(within(t, time.Minute), model.ConsoleSpec{Image: api.image}, nil, steps.step); err != nil {
				t.Errorf("RunConsole: %v", err)
			}
			steps.said(t, orchestrator.Progress{Step: orchestrator.WaitingForConsole, State: c.state})
			for path, want := range map[string]int{consoleDeployment: 4, consoleSets: 3, consolePods: 3, consoleEvents: c.events} {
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
	err := b.RunConsole(within(t, 20*time.Second), model.ConsoleSpec{Version: "v0.1.0", Image: "example.test/console@sha256:3333"}, []netip.Addr{netip.MustParseAddr("10.0.0.2")}, func(orchestrator.Progress) {})
	if err == nil || !strings.HasPrefix(err.Error(), "the console isn't ready: deployment server: 0 of 1 replicas are updated and available\n") || !strings.Contains(err.Error(), "pod server-") {
		t.Errorf("RunConsole of a console that doesn't get ready: %v\nwant how far its deployment is, and its pods", err)
	}
}

func TestRunConsoleFailsWhenItsObjectsCantBeAppliedOrWithoutAConnection(t *testing.T) {
	noConsole(t)
	if err := backend(t).RunConsole(within(t, time.Minute), model.ConsoleSpec{Image: "example.test/console@sha256:7777"}, nil, func(orchestrator.Progress) {}); err == nil || !strings.HasPrefix(err.Error(), "applying the console's objects: ") {
		t.Errorf("RunConsole when apply is forbidden: %v\nwant applying the console's objects error", err)
	}
	if err := k3s.Through(nil, theCluster()).RunConsole(within(t, time.Minute), model.ConsoleSpec{Image: "example.test/console@sha256:8888"}, nil, func(orchestrator.Progress) {}); err == nil || err.Error() != "the cluster has no control plane to reach it through" {
		t.Errorf("RunConsole without a control plane: %v", err)
	}
	if err := deployer(t).RunConsole(within(t, time.Minute), model.ConsoleSpec{Image: "bad image\nref"}, nil, func(orchestrator.Progress) {}); err == nil || !strings.Contains(err.Error(), "is invalid") {
		t.Errorf("RunConsole with invalid image: %v", err)
	}
}

type consoleAPI struct {
	pods    map[string]bool
	refuses bool
	silent  chan struct{}
	exec    func(conn *websocket.Conn)

	mu                  sync.Mutex
	lists, runs, tokens []string
}

func (a *consoleAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	const pods = "/api/v1/namespaces/moostack-system/pods"
	switch {
	case r.URL.Path == pods:
		a.lists = append(a.lists, r.URL.RawQuery)
		var items []map[string]any
		for _, name := range slices.Sorted(maps.Keys(a.pods)) {
			meta := map[string]any{"name": name, "namespace": "moostack-system"}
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
		conn, err := (&websocket.Upgrader{Subprotocols: []string{"v5.channel.k8s.io"}}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		a.exec(conn)
	default:
		http.NotFound(w, r)
	}
}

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

func frames(frames ...string) func(conn *websocket.Conn) {
	return func(conn *websocket.Conn) {
		for _, f := range frames {
			conn.WriteMessage(websocket.BinaryMessage, []byte(f))
		}
		conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	}
}

func TestConsoleTokenRunsTheConsolesTokenCommandInAPodOfItsThatRuns(t *testing.T) {
	t.Parallel()
	api := &consoleAPI{
		pods: map[string]bool{"console-a": true, "console-b": false},
		exec: frames("", "\x01AAAAAAAAAAAA", "\x01BBBB\n", "\x02a warning\n", "\x03"+`{"metadata":{},"status":"Success"}`),
	}
	token, err := api.through(t).ConsoleToken(within(t, time.Minute))
	if err != nil || token != "AAAAAAAAAAAABBBB" {
		t.Errorf("ConsoleToken: %q, %v, want what the command printed", token, err)
	}
	if want := []string{"fieldSelector=status.phase%3DRunning&labelSelector=app.kubernetes.io%2Fname%3Dserver"}; !slices.Equal(api.lists, want) {
		t.Errorf("the pods were listed with %q, want the server's that run", api.lists)
	}
	if want := []string{"console-b?command=server&command=token&container=server&stderr=true&stdout=true"}; !slices.Equal(api.runs, want) {
		t.Errorf("the commands run were %q, want %q", api.runs, want)
	}
	if !slices.Equal(api.tokens, []string{"Bearer t"}) {
		t.Errorf("the command was asked for as %q, want the kubeconfig's user", api.tokens)
	}
}

func TestConsoleTokenFailsAsTheCommandOrTheClusterDoes(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		api  *consoleAPI
		want string
	}{
		"a command that fails": {
			&consoleAPI{exec: frames("\x01partial", "\x02the socket isn't there\n", "\x03"+`{"status":"Failure","message":"command terminated with non-zero exit code","reason":"NonZeroExitCode","details":{"causes":[{"reason":"ExitCode","message":"1"}]}}`)},
			"running server token in console-b: the socket isn't there",
		},
		"a command that fails and prints nothing": {
			&consoleAPI{exec: frames("\x03" + `{"status":"Failure","message":"container not found (\"server\")"}`)},
			`running server token in console-b: container not found ("server")`,
		},
		"a connection that ends before the command": {
			&consoleAPI{exec: frames("\x01AAAA")},
			"running server token in console-b: connection to console-b ended before the command finished",
		},
		"a status that can't be read": {
			&consoleAPI{exec: frames("\x03{")},
			"running server token in console-b: its status can't be read: unexpected end of JSON input",
		},
		"a cluster that refuses the command": {
			&consoleAPI{refuses: true},
			"running server token in console-b: 403 Forbidden: pods/exec is forbidden",
		},
		"no pod of the console that runs": {
			&consoleAPI{pods: map[string]bool{"console-a": true}},
			"the server isn't running",
		},
	} {
		t.Run(name, func(t *testing.T) {
			if tc.api.pods == nil {
				tc.api.pods = map[string]bool{"console-b": false}
			}
			token, err := tc.api.through(t).ConsoleToken(within(t, time.Minute))
			if err == nil || err.Error() != tc.want || token != "" {
				t.Errorf("ConsoleToken: %q, %v\nwant %s", token, err, tc.want)
			}
		})
	}
}

func TestConsoleTokenEndsWithItsContextWhateverTheClusterIsDoing(t *testing.T) {
	t.Parallel()
	for name, api := range map[string]*consoleAPI{
		"a command that never ends":        {exec: func(conn *websocket.Conn) { conn.ReadMessage() }},
		"a request that is never answered": {silent: make(chan struct{})},
	} {
		api.pods = map[string]bool{"console-b": false}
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

type consoleDeployments struct {
	image   string
	answers []string
	mu      sync.Mutex
	applied bool
	reads   int
}

func (a *consoleDeployments) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if serveConsoleDiscoveryAndApply(w, r) {
		return
	}
	if r.URL.Path != "/apis/apps/v1/namespaces/moostack-system/deployments/server" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		a.mu.Lock()
		a.applied = true
		a.mu.Unlock()
		fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"server","namespace":"moostack-system","generation":1,"uid":"d1","resourceVersion":"2"},
		"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"server","image":%q}]}}}}`, a.image)
		return
	}
	a.mu.Lock()
	if !a.applied {
		a.mu.Unlock()
		fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"server","namespace":"moostack-system","generation":1,"uid":"d1","resourceVersion":"1"},
		"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"server","image":%q}]}}}}`, a.image)
		return
	}
	answer := a.answers[min(a.reads, len(a.answers)-1)]
	a.reads++
	a.mu.Unlock()
	if answer != "ready" {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","message":%q,"code":500}`, answer)
		return
	}
	fmt.Fprintf(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"server","namespace":"moostack-system","generation":1},
		"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"server","image":%q}]}}},
		"status":{"observedGeneration":1,"replicas":1,"updatedReplicas":1,"availableReplicas":1}}`, a.image)
}

type apiHost struct {
	*host
	kubeconfig, address string
}

func (h apiHost) Run(ctx context.Context, cmd string, stdin io.Reader) (string, error) {
	if cmd == "cat /etc/rancher/k3s/k3s.yaml" {
		return h.kubeconfig, nil
	}
	if strings.Contains(cmd, "moostack-permissions.yaml") {
		return k3s.PermissionObjects(), nil
	}
	return h.host.Run(ctx, cmd, stdin)
}

func (h apiHost) DialTCP(ctx context.Context, _ string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", h.address)
}

func TestRunConsoleOutlivesAReadOfItsDeploymentThatFailsWhileItWaits(t *testing.T) {
	t.Parallel()
	api := &consoleDeployments{image: "example.test/console@sha256:9999", answers: []string{"etcdserver: request timed out", "ready"}}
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
	if err := b.RunConsole(within(t, time.Minute), model.ConsoleSpec{Image: api.image}, nil, func(orchestrator.Progress) {}); err != nil {
		t.Errorf("RunConsole with one read that fails while it waits: %v", err)
	}
	if api.reads != 2 {
		t.Errorf("the console's Deployment was read %d times while waiting, want 2: the failure, ready", api.reads)
	}

	never := &consoleDeployments{image: api.image, answers: []string{"etcdserver: request timed out"}}
	failing := httptest.NewTLSServer(never)
	defer failing.Close()
	b = k3s.Through(apiHost{aHost(t, "10.0.0.2"), string(text), failing.Listener.Addr().String()}, theCluster())
	err = b.RunConsole(within(t, 4*time.Second), model.ConsoleSpec{Image: api.image}, nil, func(orchestrator.Progress) {})
	if err == nil || !strings.HasPrefix(err.Error(), "the console isn't ready: its deployment can't be read: ") || !strings.Contains(err.Error(), "etcdserver: request timed out") {
		t.Errorf("RunConsole whose reads keep failing: %v\nwant that its deployment can't be read, and why", err)
	}
}

func TestABackendInsideTheClusterMakesNoHostANode(t *testing.T) {
	t.Parallel()
	b := deployer(t)
	ctx := within(t, time.Minute)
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

func TestTheConsolesObjectsAtAHost(t *testing.T) {
	t.Parallel()
	got := marshalGoldenYAML(t, k3s.ConsoleHostObjects("console.c1.example.com")...)
	golden(t, "console-host.golden.yaml", got)
	if got := k3s.ConsoleHostObjects(""); len(got) != 0 {
		t.Errorf("without a host the console has %d host objects, want 0", len(got))
	}
	consoleYAML := marshalGoldenYAML(t, k3s.ConsoleObjects(model.ConsoleSpec{Version: "v0.1.0", Image: "example.test/console@sha256:1111"}, []netip.Addr{netip.MustParseAddr("192.0.2.10")})...)
	if strings.Contains(consoleYAML, "console.c1.example.com") {
		t.Error("the console's own objects name a host")
	}
}

func TestServeConsoleAtAppliesAndRemovesObjectsViaKubernetesAPI(t *testing.T) {
	noConsole(t)
	ctx := context.Background()
	routes := objects.Resource(schema.GroupVersionResource{Group: "traefik.io", Version: "v1alpha1", Resource: "ingressroutes"}).Namespace("moostack-system")
	certs := objects.Resource(schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "certificates"}).Namespace("moostack-system")
	mws := objects.Resource(schema.GroupVersionResource{Group: "traefik.io", Version: "v1alpha1", Resource: "middlewares"}).Namespace("moostack-system")
	t.Cleanup(func() {
		_ = routes.Delete(ctx, "console-host", metav1.DeleteOptions{})
		_ = certs.Delete(ctx, "console-host", metav1.DeleteOptions{})
		_ = mws.Delete(ctx, "console-host", metav1.DeleteOptions{})
	})

	b := k3s.Through(aHost(t, "10.0.0.2"), theCluster())
	if err := b.ServeConsoleAt(within(t, time.Minute), "console.c1.example.com"); err != nil {
		t.Fatal(err)
	}
	cert, err := certs.Get(ctx, "console-host", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Certificate/console-host missing: %v", err)
	}
	if dns, _, _ := unstructured.NestedStringSlice(cert.Object, "spec", "dnsNames"); !slices.Equal(dns, []string{"console.c1.example.com"}) {
		t.Errorf("Certificate dnsNames = %v, want [console.c1.example.com]", dns)
	}

	inCluster, err := k3s.New(adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	if err := inCluster.ServeConsoleAt(within(t, time.Minute), "console.c2.example.com"); err != nil {
		t.Fatal(err)
	}
	cert, err = certs.Get(ctx, "console-host", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Certificate/console-host missing after update: %v", err)
	}
	if dns, _, _ := unstructured.NestedStringSlice(cert.Object, "spec", "dnsNames"); !slices.Equal(dns, []string{"console.c2.example.com"}) {
		t.Errorf("Certificate dnsNames after update = %v, want [console.c2.example.com]", dns)
	}

	if err := inCluster.ServeConsoleAt(within(t, time.Minute), ""); err != nil {
		t.Fatal(err)
	}
	for kind, r := range map[string]interface {
		Get(context.Context, string, metav1.GetOptions, ...string) (*unstructured.Unstructured, error)
	}{"Certificate": certs, "IngressRoute": routes, "Middleware": mws} {
		if _, err := r.Get(ctx, "console-host", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("%s/console-host still present after ServeConsoleAt(\"\"): %v", kind, err)
		}
	}
	if err := inCluster.ServeConsoleAt(within(t, time.Minute), ""); err != nil {
		t.Fatalf("second ServeConsoleAt(\"\"): %v", err)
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
		if len(cp.files) != 0 || cp.left() != "" || len(cp.commands()) != 0 {
			t.Errorf("the refused host %q left %q / ran %q on the control plane", host, cp.left(), cp.commands())
		}
	}
}

func TestServeConsoleAtFailsWithoutAControlPlaneOnAnEndedContextAndWhenAPIFails(t *testing.T) {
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
	err := backend(t).ServeConsoleAt(within(t, time.Minute), "console.c1.example.com")
	if err == nil || !strings.HasPrefix(err.Error(), "applying the console's objects at console.c1.example.com: ") {
		t.Errorf("ServeConsoleAt when apply is forbidden: %v", err)
	}
	err = backend(t).ServeConsoleAt(within(t, time.Minute), "")
	if err == nil || !strings.HasPrefix(err.Error(), "removing the console's objects at its host: ") {
		t.Errorf("ServeConsoleAt without a host when delete is forbidden: %v", err)
	}
}

func FuzzTheConsolesObjectsAtAHost(f *testing.F) {
	for _, host := range []string{"console.c1.example.com", "a", "0", "null", "true", "1e3", "0x1f.0o7", "a--b.c", strings.Repeat("a", 63) + ".b"} {
		f.Add(host)
	}
	f.Fuzz(func(t *testing.T, host string) {
		if model.CheckHost(host) != nil {
			return
		}
		objs := k3s.ConsoleHostObjects(host)
		text := marshalGoldenYAML(t, objs...)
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
		for i, want := range []string{"Host(`" + host + "`) && (Path(`/console`) || PathPrefix(`/console/`) || PathPrefix(`/api/v1/`))", "Host(`" + host + "`) && Path(`/`)"} {
			if match := routes[i].(map[string]any)["match"]; match != want {
				t.Fatalf("rule %d at %q matches %v, want %s", i, host, match, want)
			}
		}
	})
}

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
	t.Cleanup(func() {
		_ = objects.Resource(schema.GroupVersionResource{Group: "traefik.io", Version: "v1alpha1", Resource: "ingressroutes"}).Namespace("moostack-system").Delete(ctx, "console-host", metav1.DeleteOptions{})
		_ = objects.Resource(schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "certificates"}).Namespace("moostack-system").Delete(ctx, "console-host", metav1.DeleteOptions{})
		_ = objects.Resource(schema.GroupVersionResource{Group: "traefik.io", Version: "v1alpha1", Resource: "middlewares"}).Namespace("moostack-system").Delete(ctx, "console-host", metav1.DeleteOptions{})
	})
	routes := objects.Resource(schema.GroupVersionResource{Group: "traefik.io", Version: "v1alpha1", Resource: "ingressroutes"}).Namespace("moostack-system")
	certificates := objects.Resource(schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "certificates"}).Namespace("moostack-system")
	middlewares := objects.Resource(schema.GroupVersionResource{Group: "traefik.io", Version: "v1alpha1", Resource: "middlewares"}).Namespace("moostack-system")
	has := func() (route, rest bool) {
		_, rerr := routes.Get(ctx, "console-host", metav1.GetOptions{})
		_, cerr := certificates.Get(ctx, "console-host", metav1.GetOptions{})
		_, merr := middlewares.Get(ctx, "console-host", metav1.GetOptions{})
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
	route, err := routes.Get(ctx, "console-host", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if secret, _, _ := unstructured.NestedString(route.Object, "spec", "tls", "secretName"); secret != "tls-console-host" {
		t.Errorf("the applied route's certificate is in %q", secret)
	}
	redirect, err := middlewares.Get(ctx, "console-host", metav1.GetOptions{})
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
		_, cerr := certificates.Get(ctx, "console-host", metav1.GetOptions{})
		_, merr := middlewares.Get(ctx, "console-host", metav1.GetOptions{})
		if route, _ := has(); route || cerr == nil || merr == nil {
			return fmt.Errorf("the route is there: %t, the certificate: %t, the redirect: %t", route, cerr == nil, merr == nil)
		}
		return nil
	}); err != nil {
		t.Errorf("without a host the console's objects at it stay: %v", err)
	}
}

func TestServerAPITokenRunsAPIFlagInServerPod(t *testing.T) {
	t.Parallel()
	api := &consoleAPI{
		pods: map[string]bool{"server-a": true, "server-b": false},
		exec: frames("\x01mst_ephemeral_token\n", "\x03"+`{"metadata":{},"status":"Success"}`),
	}
	token, err := api.through(t).ServerAPIToken(within(t, time.Minute))
	if err != nil || token != "mst_ephemeral_token" {
		t.Fatalf("ServerAPIToken = (%q, %v), want mst_ephemeral_token", token, err)
	}
	if want := []string{"server-b?command=server&command=token&command=-api&container=server&stderr=true&stdout=true"}; !slices.Equal(api.runs, want) {
		t.Errorf("exec runs = %q, want %q", api.runs, want)
	}
}

func TestBackfillAppExecAccessScopesPodsExecToAppNamespacesOnly(t *testing.T) {
	ctx := within(t, time.Minute)
	id := unique("backfill")
	appNS := "acme-prod-" + id
	otherNS := "other-" + id
	partialNS := "partial-" + id

	for _, nsObj := range []*corev1.Namespace{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: appNS,
				Labels: map[string]string{
					"app.kubernetes.io/managed-by": "moostack",
					"moostack.dev/project":         "acme",
					"moostack.dev/environment":     "prod",
					"moostack.dev/app":             id,
				},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: otherNS,
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: partialNS,
				Labels: map[string]string{
					"moostack.dev/app": "decoy",
				},
			},
		},
	} {
		if _, err := admin.CoreV1().Namespaces().Create(ctx, nsObj, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		cleared(t, nsObj.Name)
	}

	// Seed legacy RoleBinding/moostack-server-exec to verify migration to moostack-server.
	if _, err := admin.RbacV1().RoleBindings(appNS).Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "moostack-server-exec",
			Namespace: appNS,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "moostack",
				"moostack.dev/project":         "acme",
				"moostack.dev/environment":     "prod",
				"moostack.dev/app":             id,
			},
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: "rbac.authorization.k8s.io",
			Kind:     "ClusterRole",
			Name:     "moostack-app-exec",
		},
		Subjects: []rbacv1.Subject{{
			Kind:      "ServiceAccount",
			Name:      "server",
			Namespace: "moostack-system",
		}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("creating legacy RoleBinding/moostack-server-exec: %v", err)
	}

	b, err := k3s.New(adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	before, err := b.ClusterState(ctx)
	if err != nil {
		t.Fatalf("ClusterState before backfill: %v", err)
	}
	if !before.AppExecAccessIncomplete {
		t.Errorf("ClusterState before backfill AppExecAccessIncomplete = false, want true")
	}
	if err := b.BackfillAppExecAccess(ctx); err != nil {
		t.Fatalf("BackfillAppExecAccess: %v", err)
	}
	after, err := b.ClusterState(ctx)
	if err != nil {
		t.Fatalf("ClusterState after backfill: %v", err)
	}
	if after.AppExecAccessIncomplete {
		t.Errorf("ClusterState after backfill AppExecAccessIncomplete = true, want false")
	}

	rb, err := admin.RbacV1().RoleBindings(appNS).Get(ctx, "moostack-server", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("app RoleBinding/moostack-server missing: %v", err)
	}
	if rb.RoleRef.Kind != "ClusterRole" || rb.RoleRef.Name != "moostack-app-manager" {
		t.Errorf("RoleRef = %+v, want ClusterRole/moostack-app-manager", rb.RoleRef)
	}
	if len(rb.Subjects) != 1 || rb.Subjects[0].Kind != "ServiceAccount" || rb.Subjects[0].Name != "server" || rb.Subjects[0].Namespace != "moostack-system" {
		t.Errorf("Subjects = %+v, want ServiceAccount moostack-system/server", rb.Subjects)
	}
	if _, err := admin.RbacV1().RoleBindings(appNS).Get(ctx, "moostack-server-exec", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("legacy RoleBinding/moostack-server-exec was not removed after migration: %v", err)
	}
	for _, nonApp := range []string{otherNS, partialNS} {
		if _, err := admin.RbacV1().RoleBindings(nonApp).Get(ctx, "moostack-server", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("non-app namespace %s unexpectedly received RoleBinding: %v", nonApp, err)
		}
	}

	checkExec := func(ns string, want bool) {
		t.Helper()
		sar, err := admin.AuthorizationV1().SubjectAccessReviews().Create(ctx, &authorizationv1.SubjectAccessReview{
			Spec: authorizationv1.SubjectAccessReviewSpec{
				User: "system:serviceaccount:moostack-system:server",
				ResourceAttributes: &authorizationv1.ResourceAttributes{
					Namespace:   ns,
					Verb:        "create",
					Resource:    "pods",
					Subresource: "exec",
				},
			},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if sar.Status.Allowed != want {
			t.Errorf("server SA create pods/exec in namespace %q: allowed=%t, want %t", ns, sar.Status.Allowed, want)
		}
	}
	checkExec(appNS, true)
	checkExec("kube-system", false)
	checkExec("moostack-system", false)
	checkExec("cert-manager", false)
	checkExec(otherNS, false)
	checkExec("", false)
}
