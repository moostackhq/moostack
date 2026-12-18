package k3s

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func TestBridgeServiceAndSnapshotForRestorePartitions(t *testing.T) {
	t.Parallel()

	svc := func(ports ...int64) *unstructured.Unstructured {
		list := make([]any, 0, len(ports))
		for _, p := range ports {
			list = append(list, map[string]any{
				"name":       servicePortName(int(p)),
				"port":       p,
				"protocol":   "TCP",
				"targetPort": appPortName,
			})
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Service",
			"metadata":   map[string]any{"name": "web", "namespace": "acme-prod-shop", "labels": map[string]any{appLabel: "shop", containerLabel: "web"}},
			"spec": map[string]any{
				"clusterIP": "10.43.0.10",
				"selector":  map[string]any{appLabel: "shop", containerLabel: "web"},
				"ports":     list,
			},
		}}
	}

	if got, changed := bridgeService(svc(8080), svc(8080)); changed || !slices.Equal(servicePortsOf(got), []int64{8080}) {
		t.Errorf("same port bridge = (%v, %t), want ([8080], false)", servicePortsOf(got), changed)
	}
	if got, changed := bridgeService(svc(9090), svc(8080)); !changed || !slices.Equal(servicePortsOf(got), []int64{8080, 9090}) {
		t.Errorf("port change bridge = (%v, %t), want ([8080 9090], true)", servicePortsOf(got), changed)
	}
	if got, changed := bridgeService(svc(9090), svc(8080, 9090)); !changed || !slices.Equal(servicePortsOf(got), []int64{8080, 9090}) {
		t.Errorf("already bridged re-run = (%v, %t), want ([8080 9090], true)", servicePortsOf(got), changed)
	}

	restoredSvc, _ := snapshotForRestore(svc(8080))
	if _, found, _ := unstructured.NestedFieldNoCopy(restoredSvc.Object, "spec", "clusterIP"); found {
		t.Errorf("snapshotForRestore kept spec.clusterIP: %+v", restoredSvc.Object)
	}
	if !slices.Equal(servicePortsOf(restoredSvc), []int64{8080}) {
		t.Errorf("restored service ports = %v, want [8080]", servicePortsOf(restoredSvc))
	}

	readyDep := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": "web", "namespace": "acme-prod-shop", "labels": map[string]any{appLabel: "shop"}, "generation": int64(2), "uid": "u1", "resourceVersion": "5"},
		"spec": map[string]any{
			"replicas": int64(1),
			"strategy": map[string]any{"type": "Recreate", "rollingUpdate": nil},
			"template": map[string]any{
				"metadata": map[string]any{"creationTimestamp": nil, "labels": map[string]any{appLabel: "shop"}},
				"spec":     map[string]any{"containers": []any{map[string]any{"name": "web", "image": "v1"}}},
			},
		},
		"status": map[string]any{
			"observedGeneration": int64(2),
			"replicas":           int64(1),
			"updatedReplicas":    int64(1),
			"availableReplicas":  int64(1),
		},
	}}
	snapReady, wasReady := snapshotForRestore(readyDep)
	if !wasReady {
		t.Errorf("ready deployment snapshot wasReady = false, want true")
	}
	if snapReady.GetUID() != "" || snapReady.GetResourceVersion() != "" {
		t.Errorf("snapshot kept uid/rv: %q/%q", snapReady.GetUID(), snapReady.GetResourceVersion())
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(snapReady.Object, "status"); found {
		t.Errorf("snapshot kept status")
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(snapReady.Object, "spec", "template", "metadata", "creationTimestamp"); found {
		t.Errorf("snapshot kept template.metadata.creationTimestamp")
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(snapReady.Object, "spec", "strategy", "rollingUpdate"); found {
		t.Errorf("snapshot kept rollingUpdate under Recreate")
	}

	unreadyDep := readyDep.DeepCopy()
	_ = unstructured.SetNestedField(unreadyDep.Object, int64(0), "status", "availableReplicas")
	if _, wasReady := snapshotForRestore(unreadyDep); wasReady {
		t.Errorf("unhealthy deployment snapshot wasReady = true, want false")
	}
}

func TestFailFastTrackerTriggersAndClockSeam(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	workloads := []workload{{kind: deploymentKind, name: "web", container: "web", waiting: "waiting", want: 1}}

	podWith := func(uid types.UID, init, main []corev1.ContainerStatus) []replicas {
		return []replicas{{
			behind: []corev1.Pod{{
				ObjectMeta: metav1.ObjectMeta{Name: "web-new-1", UID: uid},
				Status: corev1.PodStatus{
					InitContainerStatuses: init,
					ContainerStatuses:     main,
				},
			}},
		}}
	}

	for _, reason := range immediateFailFastReasons {
		t.Run("immediate/"+reason, func(t *testing.T) {
			tracker := &failFastTracker{}
			err, _ := tracker.check(base, workloads, podWith("p1", nil, []corev1.ContainerStatus{
				{Name: "web", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: "bad\x1b[31m"}}},
			}))
			if err == nil || !strings.Contains(err.Error(), reason) || strings.Contains(err.Error(), "\x1b") {
				t.Fatalf("immediate %s = %v, want sanitized error containing reason", reason, err)
			}
		})
	}

	t.Run("ImagePullBackOff 15s sustained clock seam and recovery", func(t *testing.T) {
		tracker := &failFastTracker{}
		pullBackOff := podWith("p1", nil, []corev1.ContainerStatus{
			{Name: "web", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "not found"}}},
		})
		errImagePull := podWith("p1", nil, []corev1.ContainerStatus{
			{Name: "web", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull"}}},
		})
		creating := podWith("p1", nil, []corev1.ContainerStatus{
			{Name: "web", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}},
		})

		if err, _ := tracker.check(base, workloads, errImagePull); err != nil {
			t.Fatalf("pure ErrImagePull at t=0 failed: %v", err)
		}
		if err, _ := tracker.check(base.Add(30*time.Second), workloads, errImagePull); err != nil {
			t.Fatalf("pure ErrImagePull at t=30s failed: %v", err)
		}

		if err, _ := tracker.check(base, workloads, pullBackOff); err != nil {
			t.Fatalf("ImagePullBackOff at t=0 failed: %v", err)
		}
		if err, _ := tracker.check(base.Add(14*time.Second), workloads, pullBackOff); err != nil {
			t.Fatalf("ImagePullBackOff at t=14s failed: %v", err)
		}
		if err, _ := tracker.check(base.Add(14500*time.Millisecond), workloads, creating); err != nil {
			t.Fatalf("ContainerCreating recovery failed: %v", err)
		}

		t2 := base.Add(20 * time.Second)
		if err, _ := tracker.check(t2, workloads, pullBackOff); err != nil {
			t.Fatalf("second ImagePullBackOff at t2 failed: %v", err)
		}
		if err, _ := tracker.check(t2.Add(10*time.Second), workloads, errImagePull); err != nil {
			t.Fatalf("ErrImagePull retry at t2+10s failed: %v", err)
		}
		if err, _ := tracker.check(t2.Add(14999*time.Millisecond), workloads, pullBackOff); err != nil {
			t.Fatalf("ImagePullBackOff at 14.999s failed: %v", err)
		}
		if err, _ := tracker.check(t2.Add(15*time.Second), workloads, pullBackOff); err == nil || !strings.Contains(err.Error(), "ImagePullBackOff") {
			t.Fatalf("ImagePullBackOff at 15s = %v, want fail-fast error", err)
		}
	})

	t.Run("CrashLoopBackOff threshold on main and pre-start", func(t *testing.T) {
		tracker := &failFastTracker{}
		for _, restarts := range []int32{0, 1} {
			if err, _ := tracker.check(base, workloads, podWith("p1", nil, []corev1.ContainerStatus{
				{Name: "web", RestartCount: restarts, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}},
			})); err != nil {
				t.Errorf("CrashLoopBackOff with restartCount=%d failed fast: %v", restarts, err)
			}
		}
		if err, _ := tracker.check(base, workloads, podWith("p1", nil, []corev1.ContainerStatus{
			{Name: "web", RestartCount: 2, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}},
		})); err == nil || !strings.Contains(err.Error(), "CrashLoopBackOff") {
			t.Errorf("main CrashLoopBackOff restartCount=2 = %v, want fail-fast", err)
		}
		if err, _ := tracker.check(base, workloads, podWith("p2", []corev1.ContainerStatus{
			{Name: preStart, RestartCount: 2, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}},
		}, nil)); err == nil || !strings.Contains(err.Error(), preStart) {
			t.Errorf("pre-start CrashLoopBackOff restartCount=2 = %v, want fail-fast", err)
		}
		if err, _ := tracker.check(base, workloads, podWith("p3", []corev1.ContainerStatus{
			{Name: preStart, RestartCount: 1, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 42}}},
		}, nil)); err != nil {
			t.Errorf("pre-start terminated restartCount=1 failed fast: %v", err)
		}
		if err, _ := tracker.check(base, workloads, podWith("p3", []corev1.ContainerStatus{
			{Name: preStart, RestartCount: 2, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
		}, nil)); err != nil {
			t.Errorf("pre-start terminated exit=0 restartCount=2 failed fast: %v", err)
		}
		if err, _ := tracker.check(base, workloads, podWith("p3", []corev1.ContainerStatus{
			{Name: preStart, RestartCount: 2, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 42}}},
		}, nil)); err == nil || !strings.Contains(err.Error(), "CrashLoopBackOff") || !strings.Contains(err.Error(), "code 42") {
			t.Errorf("pre-start terminated exit=42 restartCount=2 = %v, want fail-fast", err)
		}
	})

	t.Run("never fail-fast on pending, pulling, running pre-start, or unready warmup", func(t *testing.T) {
		tracker := &failFastTracker{}
		cases := map[string][]replicas{
			"pending/unschedulable": podWith("p1", nil, nil),
			"container creating": podWith("p2", nil, []corev1.ContainerStatus{
				{Name: "web", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}},
			}),
			"running pre-start": podWith("p3", []corev1.ContainerStatus{
				{Name: preStart, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			}, nil),
			"running unready warmup": podWith("p4", nil, []corev1.ContainerStatus{
				{Name: "web", Ready: false, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			}),
		}
		for name, rs := range cases {
			for dt := time.Duration(0); dt <= 2*time.Minute; dt += 30 * time.Second {
				if err, _ := tracker.check(base.Add(dt), workloads, rs); err != nil {
					t.Errorf("%s at +%s failed fast: %v", name, dt, err)
				}
			}
		}
	})
}

func TestBoundLogTailBoundsLinesBytesAndSanitizes(t *testing.T) {
	t.Parallel()
	var lines []string
	for i := 1; i <= 50; i++ {
		lines = append(lines, fmt.Sprintf("\x1b[31mline-%02d\x07\x00\r", i))
	}
	got := boundLogTail(strings.Join(lines, "\n")+"\n", maxDiagnosticLogLines, maxDiagnosticLogBytes)
	gotLines := strings.Split(got, "\n")
	if len(gotLines) != 20 {
		t.Fatalf("boundLogTail line count = %d, want 20:\n%s", len(gotLines), got)
	}
	if !strings.Contains(gotLines[0], "line-31") || !strings.Contains(gotLines[19], "line-50") {
		t.Errorf("boundLogTail kept [%q .. %q], want line-31..line-50", gotLines[0], gotLines[19])
	}
	if strings.ContainsAny(got, "\x1b\x07\x00\r") {
		t.Errorf("boundLogTail left control characters: %q", got)
	}

	huge := strings.Repeat("é", 3000)
	capped := boundLogTail(huge, maxDiagnosticLogLines, maxDiagnosticLogBytes)
	if len(capped) > maxDiagnosticLogBytes || len(capped) < maxDiagnosticLogBytes-4 {
		t.Errorf("capped byte len = %d, want ~%d", len(capped), maxDiagnosticLogBytes)
	}
	if !utf8.ValidString(capped) {
		t.Errorf("capped UTF-8 string is invalid")
	}
}

type fakeClusterStore struct {
	mu      sync.Mutex
	objs    map[string]*unstructured.Unstructured
	pods    []corev1.Pod
	sets    []appsv1.ReplicaSet
	events  []corev1.Event
	logs    map[string]string
	rvSeq   int
	uidSeq  int
	writes  []string
	failOp  func(method, gvrKey, name string) (int, string)
	onWrite func(method, gvrKey, name string, obj *unstructured.Unstructured)
	autoReady bool
}

func newFakeRollbackAPI(t *testing.T) (*fakeClusterStore, *api) {
	t.Helper()
	st := &fakeClusterStore{
		objs:      map[string]*unstructured.Unstructured{},
		logs:      map[string]string{},
		autoReady: true,
	}
	writeJSON := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	keyOf := func(resource, ns, name string) string {
		if ns == "" {
			return resource + "//" + name
		}
		return resource + "/" + ns + "/" + name
	}
	kindMeta := map[string]struct{ apiVersion, kind string }{
		"namespaces":             {"v1", "Namespace"},
		"configmaps":             {"v1", "ConfigMap"},
		"secrets":                {"v1", "Secret"},
		"services":               {"v1", "Service"},
		"persistentvolumeclaims": {"v1", "PersistentVolumeClaim"},
		"deployments":            {"apps/v1", "Deployment"},
		"cronjobs":               {"batch/v1", "CronJob"},
		"ingresses":              {"networking.k8s.io/v1", "Ingress"},
		"networkpolicies":        {"networking.k8s.io/v1", "NetworkPolicy"},
		"rolebindings":           {"rbac.authorization.k8s.io/v1", "RoleBinding"},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews":
			writeJSON(w, 201, map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview", "status": map[string]any{"allowed": true}})
			return
		case "/api":
			writeJSON(w, 200, metav1.APIVersions{Versions: []string{"v1"}})
			return
		case "/api/v1":
			writeJSON(w, 200, metav1.APIResourceList{
				GroupVersion: "v1",
				APIResources: []metav1.APIResource{
					{Name: "namespaces", Namespaced: false, Kind: "Namespace"},
					{Name: "nodes", Namespaced: false, Kind: "Node"},
					{Name: "configmaps", Namespaced: true, Kind: "ConfigMap"},
					{Name: "secrets", Namespaced: true, Kind: "Secret"},
					{Name: "services", Namespaced: true, Kind: "Service"},
					{Name: "persistentvolumeclaims", Namespaced: true, Kind: "PersistentVolumeClaim"},
					{Name: "pods", Namespaced: true, Kind: "Pod"},
					{Name: "events", Namespaced: true, Kind: "Event"},
				},
			})
			return
		case "/apis":
			writeJSON(w, 200, metav1.APIGroupList{Groups: []metav1.APIGroup{
				{Name: "apps", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "apps/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "apps/v1", Version: "v1"}},
				{Name: "batch", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "batch/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "batch/v1", Version: "v1"}},
				{Name: "networking.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "networking.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "networking.k8s.io/v1", Version: "v1"}},
				{Name: "rbac.authorization.k8s.io", Versions: []metav1.GroupVersionForDiscovery{{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}}, PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "rbac.authorization.k8s.io/v1", Version: "v1"}},
			}})
			return
		case "/apis/apps/v1":
			writeJSON(w, 200, metav1.APIResourceList{
				GroupVersion: "apps/v1",
				APIResources: []metav1.APIResource{
					{Name: "deployments", Namespaced: true, Kind: "Deployment"},
					{Name: "replicasets", Namespaced: true, Kind: "ReplicaSet"},
				},
			})
			return
		case "/apis/batch/v1":
			writeJSON(w, 200, metav1.APIResourceList{
				GroupVersion: "batch/v1",
				APIResources: []metav1.APIResource{
					{Name: "cronjobs", Namespaced: true, Kind: "CronJob"},
				},
			})
			return
		case "/apis/networking.k8s.io/v1":
			writeJSON(w, 200, metav1.APIResourceList{
				GroupVersion: "networking.k8s.io/v1",
				APIResources: []metav1.APIResource{
					{Name: "ingresses", Namespaced: true, Kind: "Ingress"},
					{Name: "networkpolicies", Namespaced: true, Kind: "NetworkPolicy"},
				},
			})
			return
		case "/apis/rbac.authorization.k8s.io/v1":
			writeJSON(w, 200, metav1.APIResourceList{
				GroupVersion: "rbac.authorization.k8s.io/v1",
				APIResources: []metav1.APIResource{
					{Name: "rolebindings", Namespaced: true, Kind: "RoleBinding"},
				},
			})
			return
		}

		var restPath string
		if strings.HasPrefix(r.URL.Path, "/api/v1/") {
			restPath = strings.TrimPrefix(r.URL.Path, "/api/v1/")
		} else if strings.HasPrefix(r.URL.Path, "/apis/") {
			parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/apis/"), "/", 3)
			if len(parts) < 3 {
				writeJSON(w, 404, apierrors.NewNotFound(schema.GroupResource{}, r.URL.Path).Status())
				return
			}
			restPath = parts[2]
		} else {
			writeJSON(w, 404, apierrors.NewNotFound(schema.GroupResource{}, r.URL.Path).Status())
			return
		}

		segs := strings.Split(restPath, "/")
		var ns, resource, name, sub string
		if segs[0] == "namespaces" && len(segs) >= 3 {
			ns, resource = segs[1], segs[2]
			if len(segs) >= 4 {
				name = segs[3]
			}
			if len(segs) >= 5 {
				sub = segs[4]
			}
		} else {
			resource = segs[0]
			if len(segs) >= 2 {
				name = segs[1]
			}
		}

		st.mu.Lock()
		defer st.mu.Unlock()

		if st.failOp != nil {
			if code, msg := st.failOp(r.Method, resource, name); code != 0 {
				writeJSON(w, code, metav1.Status{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}, Status: metav1.StatusFailure, Code: int32(code), Message: msg, Reason: metav1.StatusReasonInternalError})
				return
			}
		}

		if resource == "pods" && sub == "log" {
			c := r.URL.Query().Get("container")
			prev := r.URL.Query().Get("previous") == "true"
			applyK8sLogOptions := func(txt string) string {
				if rawTail := r.URL.Query().Get("tailLines"); rawTail != "" {
					if n, err := strconv.Atoi(rawTail); err == nil && n > 0 {
						lines := strings.Split(strings.TrimSuffix(txt, "\n"), "\n")
						if len(lines) > n {
							lines = lines[len(lines)-n:]
						}
						txt = strings.Join(lines, "\n") + "\n"
					}
				}
				if rawLimit := r.URL.Query().Get("limitBytes"); rawLimit != "" {
					if n, err := strconv.Atoi(rawLimit); err == nil && n > 0 && len(txt) > n {
						txt = txt[:n]
					}
				}
				return txt
			}
			k := name + "/" + c
			if prev {
				if txt, ok := st.logs[k+"/prev"]; ok {
					w.Header().Set("Content-Type", "text/plain")
					w.WriteHeader(200)
					_, _ = io.WriteString(w, applyK8sLogOptions(txt))
					return
				}
				writeJSON(w, 400, metav1.Status{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}, Status: metav1.StatusFailure, Code: 400, Message: "previous terminated container not found"})
				return
			}
			if txt, ok := st.logs[k]; ok {
				w.Header().Set("Content-Type", "text/plain")
				w.WriteHeader(200)
				_, _ = io.WriteString(w, applyK8sLogOptions(txt))
				return
			}
			writeJSON(w, 400, metav1.Status{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}, Status: metav1.StatusFailure, Code: 400, Message: "no logs"})
			return
		}

		if resource == "pods" && name == "" && r.Method == http.MethodGet {
			var items []corev1.Pod
			for _, p := range st.pods {
				if ns == "" || p.Namespace == ns {
					items = append(items, p)
				}
			}
			writeJSON(w, 200, corev1.PodList{Items: items})
			return
		}
		if resource == "replicasets" && name == "" && r.Method == http.MethodGet {
			var items []appsv1.ReplicaSet
			for _, rs := range st.sets {
				if ns == "" || rs.Namespace == ns {
					items = append(items, rs)
				}
			}
			writeJSON(w, 200, appsv1.ReplicaSetList{Items: items})
			return
		}
		if resource == "events" && name == "" && r.Method == http.MethodGet {
			var items []corev1.Event
			for _, ev := range st.events {
				if ns == "" || ev.Namespace == ns {
					items = append(items, ev)
				}
			}
			writeJSON(w, 200, corev1.EventList{Items: items})
			return
		}
		if resource == "nodes" && name == "" && r.Method == http.MethodGet {
			writeJSON(w, 200, corev1.NodeList{})
			return
		}

		switch r.Method {
		case http.MethodGet:
			if name == "" {
				var items []map[string]any
				prefix := resource + "/"
				if ns != "" {
					prefix += ns + "/"
				}
				for k, obj := range st.objs {
					if strings.HasPrefix(k, prefix) {
						items = append(items, obj.DeepCopy().Object)
					}
				}
				slices.SortFunc(items, func(a, b map[string]any) int {
					na, _, _ := unstructured.NestedString(a, "metadata", "name")
					nb, _, _ := unstructured.NestedString(b, "metadata", "name")
					return cmp.Compare(na, nb)
				})
				metaInfo := kindMeta[resource]
				writeJSON(w, 200, map[string]any{
					"apiVersion": metaInfo.apiVersion,
					"kind":       metaInfo.kind + "List",
					"items":      items,
				})
				return
			}
			obj, ok := st.objs[keyOf(resource, ns, name)]
			if !ok {
				writeJSON(w, 404, metav1.Status{
					Status:  metav1.StatusFailure,
					Reason:  metav1.StatusReasonNotFound,
					Code:    404,
					Details: &metav1.StatusDetails{Kind: resource, Name: name},
					Message: resource + " " + name + " not found",
				})
				return
			}
			writeJSON(w, 200, obj.DeepCopy().Object)
		case http.MethodPost:
			body, _ := io.ReadAll(r.Body)
			var raw map[string]any
			_ = json.Unmarshal(body, &raw)
			obj := &unstructured.Unstructured{Object: raw}
			objName := obj.GetName()
			if ns != "" && obj.GetNamespace() == "" {
				obj.SetNamespace(ns)
			}
			k := keyOf(resource, ns, objName)
			if _, exists := st.objs[k]; exists {
				writeJSON(w, 409, metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonAlreadyExists, Code: 409})
				return
			}
			st.uidSeq++
			st.rvSeq++
			obj.SetUID(types.UID(fmt.Sprintf("uid-%d", st.uidSeq)))
			obj.SetResourceVersion(fmt.Sprintf("%d", st.rvSeq))
			if resource == "deployments" {
				obj.SetGeneration(1)
				st.syncDeploymentStatus(obj)
			}
			st.objs[k] = obj.DeepCopy()
			st.writes = append(st.writes, "CREATE "+resource+"/"+objName)
			if st.onWrite != nil {
				st.onWrite("CREATE", resource, objName, obj.DeepCopy())
			}
			writeJSON(w, 201, obj.Object)
		case http.MethodPatch:
			body, _ := io.ReadAll(r.Body)
			k := keyOf(resource, ns, name)
			existing, exists := st.objs[k]
			if !exists {
				writeJSON(w, 404, metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonNotFound, Code: 404})
				return
			}
			ct := r.Header.Get("Content-Type")
			if strings.Contains(ct, "json-patch+json") {
				var ops []map[string]any
				_ = json.Unmarshal(body, &ops)
				next := existing.DeepCopy()
				for _, op := range ops {
					if op["op"] == "replace" && op["path"] == "/spec/strategy" {
						_ = unstructured.SetNestedField(next.Object, op["value"], "spec", "strategy")
					}
				}
				st.rvSeq++
				next.SetResourceVersion(fmt.Sprintf("%d", st.rvSeq))
				st.objs[k] = next
				st.writes = append(st.writes, "JSONPATCH "+resource+"/"+name)
				writeJSON(w, 200, next.Object)
				return
			}
			var raw map[string]any
			_ = json.Unmarshal(body, &raw)
			applied := &unstructured.Unstructured{Object: raw}
			if resource == "deployments" {
				wantType, _, _ := unstructured.NestedString(applied.Object, "spec", "strategy", "type")
				liveRU, hasRU, _ := unstructured.NestedFieldNoCopy(existing.Object, "spec", "strategy", "rollingUpdate")
				if wantType == "Recreate" && hasRU && liveRU != nil {
					writeJSON(w, 422, metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonInvalid, Code: 422, Message: "rollingUpdate may not be specified when strategy type is Recreate"})
					return
				}
			}
			if applied.GetUID() != "" && applied.GetUID() != existing.GetUID() {
				writeJSON(w, 409, metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonConflict, Code: 409})
				return
			}
			applied.SetUID(existing.GetUID())
			if ns != "" && applied.GetNamespace() == "" {
				applied.SetNamespace(ns)
			}
			st.rvSeq++
			applied.SetResourceVersion(fmt.Sprintf("%d", st.rvSeq))
			if resource == "deployments" {
				applied.SetGeneration(existing.GetGeneration() + 1)
				st.syncDeploymentStatus(applied)
			}
			st.objs[k] = applied.DeepCopy()
			st.writes = append(st.writes, "APPLY "+resource+"/"+name)
			if st.onWrite != nil {
				st.onWrite("APPLY", resource, name, applied.DeepCopy())
			}
			writeJSON(w, 200, applied.Object)
		case http.MethodDelete:
			k := keyOf(resource, ns, name)
			existing, exists := st.objs[k]
			if !exists {
				writeJSON(w, 404, metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonNotFound, Code: 404})
				return
			}
			body, _ := io.ReadAll(r.Body)
			if len(body) > 0 {
				var opts metav1.DeleteOptions
				if json.Unmarshal(body, &opts) == nil && opts.Preconditions != nil && opts.Preconditions.UID != nil {
					if *opts.Preconditions.UID != existing.GetUID() {
						writeJSON(w, 409, metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonConflict, Code: 409})
						return
					}
				}
			}
			delete(st.objs, k)
			st.writes = append(st.writes, "DELETE "+resource+"/"+name)
			if st.onWrite != nil {
				st.onWrite("DELETE", resource, name, existing.DeepCopy())
			}
			writeJSON(w, 200, metav1.Status{Status: metav1.StatusSuccess, Code: 200})
		default:
			writeJSON(w, 405, metav1.Status{Status: metav1.StatusFailure, Code: 405})
		}
	}))
	t.Cleanup(srv.Close)

	a, err := newAPI(&rest.Config{Host: srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	a.pollInterval = 5 * time.Millisecond
	return st, a
}

func (st *fakeClusterStore) syncDeploymentStatus(obj *unstructured.Unstructured) {
	if !st.autoReady {
		_ = unstructured.SetNestedMap(obj.Object, map[string]any{
			"observedGeneration": obj.GetGeneration(),
			"replicas":           int64(1),
			"updatedReplicas":    int64(1),
			"availableReplicas":  int64(0),
		}, "status")
		return
	}
	want, _, _ := unstructured.NestedInt64(obj.Object, "spec", "replicas")
	if want == 0 {
		want = 1
	}
	_ = unstructured.SetNestedMap(obj.Object, map[string]any{
		"observedGeneration": obj.GetGeneration(),
		"replicas":           want,
		"updatedReplicas":    want,
		"availableReplicas":  want,
	}, "status")
}

func (st *fakeClusterStore) deploy(ctx context.Context, a *api, app model.App, tell func(orchestrator.Progress)) error {
	space, own, err := objectsOf(app)
	if err != nil {
		return err
	}
	p, err := a.plan(ctx, app, space, own, nil)
	if err != nil {
		return err
	}
	return a.deployPlanned(ctx, app, space, own, p, nil, tell)
}

func TestTwoPhaseOrderingDualPortBridgeAndPhase2NoRollback(t *testing.T) {
	t.Parallel()
	st, a := newFakeRollbackAPI(t)

	v1 := model.App{
		Project: "acme", Environment: "prod", Name: "shop", Domain: "c1.example.test",
		Containers: []model.Container{
			{Name: "web", Image: "img/web:1", Port: 8080, Replicas: 1, Env: map[string]model.Value{"KEY": {Value: "s1", Secret: true}}},
			{Name: "old", Image: "img/old:1", Replicas: 1, Volumes: []model.Volume{{Name: "keepvol", Path: "/data"}}},
		},
		Cron: []model.Cron{
			{Name: "nightly", Image: "img/cron:1", Schedule: "0 2 * * *", Env: map[string]model.Value{"CK": {Value: "c1", Secret: true}}},
		},
		Routes: []model.Route{
			{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
	if err := st.deploy(t.Context(), a, v1, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("v1 deploy: %v", err)
	}

	idxOf := func(sub string) int {
		return slices.IndexFunc(st.writes, func(s string) bool { return strings.Contains(s, sub) })
	}
	npIdx := idxOf("networkpolicies/app-default")
	pvcIdx := idxOf("persistentvolumeclaims/keepvol")
	secIdx := idxOf("secrets/env-container-web-")
	svcIdx := idxOf("services/web")
	depIdx := idxOf("deployments/web")
	ingIdx := idxOf("ingresses/site")
	cronIdx := idxOf("cronjobs/nightly")
	if !(npIdx < pvcIdx && pvcIdx < secIdx && secIdx < svcIdx && svcIdx < depIdx && depIdx < ingIdx && ingIdx < cronIdx) {
		t.Fatalf("wrong Phase 1/2 write order:\n%v", st.writes)
	}

	v2 := model.App{
		Project: "acme", Environment: "prod", Name: "shop", Domain: "c1.example.test",
		Containers: []model.Container{
			{Name: "web", Image: "img/web:2", Port: 9090, Replicas: 1, Env: map[string]model.Value{"KEY": {Value: "s2", Secret: true}}},
		},
		Cron: []model.Cron{
			{Name: "nightly", Image: "img/cron:2", Schedule: "0 3 * * *", Env: map[string]model.Value{"CK": {Value: "c2", Secret: true}}},
		},
		Routes: []model.Route{
			{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
		},
	}
	var observedBridgedPorts []int64
	var observedRecordDuringPhase1 string
	st.mu.Lock()
	st.writes = nil
	st.onWrite = func(method, resource, name string, obj *unstructured.Unstructured) {
		if method == "APPLY" && resource == "services" && name == "web" && len(observedBridgedPorts) == 0 {
			observedBridgedPorts = servicePortsOf(obj)
		}
		if method == "APPLY" && resource == "configmaps" && name == appStateName && observedRecordDuringPhase1 == "" {
			dh, _, _ := unstructured.NestedString(obj.Object, "data", "default-hosts")
			observedRecordDuringPhase1 = dh
		}
	}
	st.failOp = func(method, resource, name string) (int, string) {
		if method == http.MethodPatch && resource == "ingresses" {
			return 500, "phase 2 ingress boom"
		}
		return 0, ""
	}
	st.mu.Unlock()

	var p2Steps []orchestrator.Progress
	err := st.deploy(t.Context(), a, v2, func(p orchestrator.Progress) { p2Steps = append(p2Steps, p) })
	if err == nil || !strings.Contains(err.Error(), "phase 2 ingress boom") {
		t.Fatalf("Phase 2 failure = %v, want phase 2 ingress boom", err)
	}
	if slices.ContainsFunc(p2Steps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.RollingBack }) {
		t.Errorf("Phase 2 failure must NOT roll back: %+v", p2Steps)
	}
	if !slices.Equal(observedBridgedPorts, []int64{8080, 9090}) {
		t.Errorf("Phase 1 bridged service ports = %v, want [8080 9090]", observedBridgedPorts)
	}
	if !strings.Contains(observedRecordDuringPhase1, `"port":8080`) || strings.Contains(observedRecordDuringPhase1, `"port":9090`) {
		t.Errorf("Phase 1 default-hosts = %q, want preserved v1 port 8080", observedRecordDuringPhase1)
	}
	st.mu.Lock()
	webDep := st.objs["deployments/acme-prod-shop/web"]
	cmObj := st.objs["configmaps/acme-prod-shop/app-state"]
	st.mu.Unlock()
	containers, _, _ := unstructured.NestedSlice(webDep.Object, "spec", "template", "spec", "containers")
	if gotImg := containers[0].(map[string]any)["image"]; gotImg != "img/web:2" {
		t.Errorf("Phase 2 failure rolled back healthy Deployment image to %v, want img/web:2", gotImg)
	}
	recEntries, _, _ := unstructured.NestedString(cmObj.Object, "data", "objects")
	if !strings.Contains(recEntries, "Deployment.apps/old") || !strings.Contains(recEntries, "PersistentVolumeClaim/keepvol") {
		t.Errorf("Phase 2 failure record missing union entries:\n%s", recEntries)
	}

	st.mu.Lock()
	st.failOp = nil
	st.onWrite = nil
	st.mu.Unlock()
	if err := st.deploy(t.Context(), a, v2, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("idempotent re-run after Phase 2 failure: %v", err)
	}
	st.mu.Lock()
	finalSvc := st.objs["services/acme-prod-shop/web"]
	_, oldDepExists := st.objs["deployments/acme-prod-shop/old"]
	_, keepPVCExists := st.objs["persistentvolumeclaims/acme-prod-shop/keepvol"]
	finalCM := st.objs["configmaps/acme-prod-shop/app-state"]
	st.mu.Unlock()
	if got := servicePortsOf(finalSvc); !slices.Equal(got, []int64{9090}) {
		t.Errorf("final Service ports = %v, want [9090]", got)
	}
	if oldDepExists {
		t.Errorf("obsolete Deployment/old was not pruned in Phase 2")
	}
	if !keepPVCExists {
		t.Errorf("dropped PVC keepvol was deleted instead of preserved")
	}
	finalRec, _, _ := unstructured.NestedString(finalCM.Object, "data", "objects")
	finalDH, _, _ := unstructured.NestedString(finalCM.Object, "data", "default-hosts")
	if !strings.Contains(finalRec, "PersistentVolumeClaim/keepvol") || strings.Contains(finalRec, "Deployment.apps/old") {
		t.Errorf("final record = %q, want keepvol retained and old pruned", finalRec)
	}
	if !strings.Contains(finalDH, `"port":9090`) {
		t.Errorf("final default-hosts = %q, want port 9090", finalDH)
	}
}

func TestRollbackStrategyTransitionsPreRollbackLogsBudgetAndPartialFailure(t *testing.T) {
	t.Parallel()

	t.Run("Recreate to RollingUpdate rollback, pre-rollback logs, PVC preservation, and timeout seam", func(t *testing.T) {
		st, a := newFakeRollbackAPI(t)
		v1 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{
				{Name: "db", Image: "img/db:1", Port: 5432, Replicas: 1, Strategy: model.StrategyRecreate, Volumes: []model.Volume{{Name: "pgdata", Path: "/data"}}},
			},
			Routes: []model.Route{
				{Name: "site", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "db"}}},
			},
		}
		if err := st.deploy(t.Context(), a, v1, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("v1 deploy: %v", err)
		}

		v2 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{
				{Name: "db", Image: "img/db:2", Port: 5433, Replicas: 1, Strategy: model.StrategyRolling, Volumes: []model.Volume{{Name: "pgdata", Path: "/data"}, {Name: "extra", Path: "/extra"}}, Env: map[string]model.Value{"PW": {Value: "newsecret", Secret: true}}},
				{Name: "bad", Image: "img/bad:2", Replicas: 1},
			},
		}
		st.mu.Lock()
		st.autoReady = false
		st.onWrite = func(method, resource, name string, obj *unstructured.Unstructured) {
			if resource != "deployments" || name != "bad" {
				return
			}
			var dep appsv1.Deployment
			_ = runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &dep)
			rsUID := types.UID("rs-bad-1")
			rs := appsv1.ReplicaSet{
				ObjectMeta: metav1.ObjectMeta{
					Name: "bad-abc", Namespace: "acme-prod-shop", UID: rsUID,
					OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: "bad", UID: dep.UID, Controller: ptr.To(true)}},
				},
				Spec: appsv1.ReplicaSetSpec{Template: dep.Spec.Template},
			}
			pod := corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "bad-abc-1", Namespace: "acme-prod-shop", UID: "pod-bad-1",
					Labels:          map[string]string{appLabel: "shop", containerLabel: "bad"},
					OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "bad-abc", UID: rsUID, Controller: ptr.To(true)}},
				},
				Status: corev1.PodStatus{
					Phase: corev1.PodRunning,
					ContainerStatuses: []corev1.ContainerStatus{{
						Name: "bad", RestartCount: 2,
						State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
						LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
					}},
				},
			}
			st.sets = []appsv1.ReplicaSet{rs}
			st.pods = []corev1.Pod{pod}
			st.logs["bad-abc-1/bad/prev"] = "fatal: \x1b[31mboom from bad\x07\n"
		}
		prevWrite := st.onWrite
		st.onWrite = func(method, resource, name string, obj *unstructured.Unstructured) {
			prevWrite(method, resource, name, obj)
			if method == "APPLY" && resource == "deployments" && name == "db" {
				strat, _, _ := unstructured.NestedString(obj.Object, "spec", "strategy", "type")
				if strat == "Recreate" {
					st.autoReady = true
					st.syncDeploymentStatus(obj)
					st.objs["deployments/acme-prod-shop/db"] = obj.DeepCopy()
				}
			}
		}
		st.mu.Unlock()

		var steps []orchestrator.Progress
		err := st.deploy(t.Context(), a, v2, func(p orchestrator.Progress) { steps = append(steps, p) })
		if err == nil || !strings.Contains(err.Error(), "CrashLoopBackOff") {
			t.Fatalf("v2 deploy = %v, want CrashLoopBackOff", err)
		}
		if !strings.Contains(err.Error(), "logs pod/bad-abc-1/bad:\nfatal: [31mboom from bad") || strings.Contains(err.Error(), "\x1b") {
			t.Errorf("error missing sanitized pre-rollback log tail:\n%v", err)
		}
		if !slices.Contains(steps, orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Done}) {
			t.Errorf("steps missing RollingBack Done: %+v", steps)
		}
		st.mu.Lock()
		dbDep := st.objs["deployments/acme-prod-shop/db"]
		dbSvc := st.objs["services/acme-prod-shop/db"]
		_, badDepExists := st.objs["deployments/acme-prod-shop/bad"]
		_, extraPVCExists := st.objs["persistentvolumeclaims/acme-prod-shop/extra"]
		cmObj := st.objs["configmaps/acme-prod-shop/app-state"]
		var leftoverSecrets []string
		for k := range st.objs {
			if strings.HasPrefix(k, "secrets/") {
				leftoverSecrets = append(leftoverSecrets, k)
			}
		}
		st.mu.Unlock()
		strat, _, _ := unstructured.NestedString(dbDep.Object, "spec", "strategy", "type")
		if strat != "Recreate" {
			t.Errorf("restored db strategy = %q, want Recreate", strat)
		}
		if gotPorts := servicePortsOf(dbSvc); !slices.Equal(gotPorts, []int64{5432}) {
			t.Errorf("restored db service ports = %v, want [5432]", gotPorts)
		}
		if badDepExists {
			t.Errorf("created Deployment/bad was not deleted by rollback")
		}
		if len(leftoverSecrets) != 0 {
			t.Errorf("created uncommitted Secrets leaked after rollback: %v", leftoverSecrets)
		}
		if !extraPVCExists {
			t.Errorf("newly created PVC extra was deleted instead of preserved on rollback")
		}
		rec, _, _ := unstructured.NestedString(cmObj.Object, "data", "objects")
		if !strings.Contains(rec, "PersistentVolumeClaim/extra") || strings.Contains(rec, "Deployment.apps/bad") {
			t.Errorf("restored record = %q, want extra PVC retained and bad pruned", rec)
		}
	})

	t.Run("rollback timeout seam, partial delete error join, and skip unhealthy pre-deploy deployment", func(t *testing.T) {
		st, a := newFakeRollbackAPI(t)
		a.rollbackBudget = 60 * time.Millisecond

		v1 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{
				{Name: "web", Image: "img/web:1", Replicas: 1},
				{Name: "db", Image: "img/db:1", Replicas: 1},
			},
		}
		if err := st.deploy(t.Context(), a, v1, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("v1 deploy: %v", err)
		}

		st.mu.Lock()
		_ = unstructured.SetNestedField(st.objs["deployments/acme-prod-shop/db"].Object, int64(0), "status", "availableReplicas")
		st.failOp = func(method, resource, name string) (int, string) {
			if method == http.MethodPatch && resource == "deployments" && name == "db" {
				return 500, "db apply failed"
			}
			return 0, ""
		}
		st.mu.Unlock()
		v2 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{
				{Name: "web", Image: "img/web:2", Replicas: 1},
				{Name: "db", Image: "img/db:2", Replicas: 1},
			},
		}
		var steps []orchestrator.Progress
		calls := 0
		st.mu.Lock()
		st.failOp = func(method, resource, name string) (int, string) {
			if method == http.MethodPatch && resource == "deployments" && name == "db" {
				calls++
				if calls == 1 {
					return 500, "db apply failed"
				}
			}
			return 0, ""
		}
		st.onWrite = func(method, resource, name string, obj *unstructured.Unstructured) {
			if resource == "deployments" && name == "db" {
				_ = unstructured.SetNestedField(obj.Object, int64(0), "status", "availableReplicas")
				st.objs["deployments/acme-prod-shop/db"] = obj.DeepCopy()
			}
		}
		st.mu.Unlock()
		err := st.deploy(t.Context(), a, v2, func(p orchestrator.Progress) { steps = append(steps, p) })
		if err == nil || !strings.Contains(err.Error(), "db apply failed") || strings.Contains(err.Error(), "rolling back") {
			t.Fatalf("unhealthy-pre-deploy rollback = %v, want clean rollback without waiting on db", err)
		}
		if !slices.Contains(steps, orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Done}) {
			t.Errorf("expected RollingBack Done, got %+v", steps)
		}

		st.mu.Lock()
		st.autoReady = false
		st.onWrite = nil
		st.failOp = func(method, resource, name string) (int, string) {
			if method == http.MethodDelete && resource == "deployments" && name == "extra" {
				return 500, "delete extra forbidden"
			}
			return 0, ""
		}
		st.mu.Unlock()
		v3 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{
				{Name: "web", Image: "img/web:3", Replicas: 1},
				{Name: "extra", Image: "img/extra:3", Replicas: 1},
			},
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		var stepsB []orchestrator.Progress
		err = st.deploy(ctx, a, v3, func(p orchestrator.Progress) {
			stepsB = append(stepsB, p)
			if p.Step == orchestrator.WaitingForReady {
				cancel(errors.New("user ctrl-c"))
			}
		})
		if err == nil || !strings.Contains(err.Error(), "user ctrl-c") || !strings.Contains(err.Error(), "delete extra forbidden") || !strings.Contains(err.Error(), "waiting for restored workloads") {
			t.Fatalf("partial rollback failure = %v, want primary + delete error + timeout error joined", err)
		}
		if !slices.Contains(stepsB, orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Failed}) {
			t.Errorf("expected RollingBack Failed, got %+v", stepsB)
		}
		st.mu.Lock()
		rec, _, _ := unstructured.NestedString(st.objs["configmaps/acme-prod-shop/app-state"].Object, "data", "objects")
		st.mu.Unlock()
		if !strings.Contains(rec, "Deployment.apps/extra") {
			t.Errorf("undeleted object missing from restored record:\n%s", rec)
		}
	})

	t.Run("lost operation lock skips rollback and preserves union record", func(t *testing.T) {
		st, a := newFakeRollbackAPI(t)
		v1 := model.App{
			Project: "acme", Environment: "prod", Name: "shop", Domain: "c1.example.test",
			Containers: []model.Container{{Name: "web", Image: "img/web:1", Port: 8080, Replicas: 1}},
			Routes:     []model.Route{{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		if err := st.deploy(t.Context(), a, v1, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("v1 deploy: %v", err)
		}
		st.mu.Lock()
		st.autoReady = false
		st.mu.Unlock()
		v2 := model.App{
			Project: "acme", Environment: "prod", Name: "shop", Domain: "c1.example.test",
			Containers: []model.Container{
				{Name: "web", Image: "img/web:2", Port: 9090, Replicas: 1},
				{Name: "worker", Image: "img/worker:2", Replicas: 1},
			},
			Routes: []model.Route{{Name: "site", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		var steps []orchestrator.Progress
		err := st.deploy(ctx, a, v2, func(p orchestrator.Progress) {
			steps = append(steps, p)
			if p.Step == orchestrator.WaitingForReady {
				cancel(orchestrator.ErrLockLost)
			}
		})
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("lock-lost deploy = %v, want ErrLockLost", err)
		}
		if slices.ContainsFunc(steps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.RollingBack }) {
			t.Errorf("lock-lost deploy ran rollback: %+v", steps)
		}
		st.mu.Lock()
		cm := st.objs["configmaps/acme-prod-shop/app-state"]
		rec, _, _ := unstructured.NestedString(cm.Object, "data", "objects")
		dh, _, _ := unstructured.NestedString(cm.Object, "data", "default-hosts")
		st.mu.Unlock()
		if !strings.Contains(rec, "Deployment.apps/worker") {
			t.Errorf("lock-lost record lost union entry for worker:\n%s", rec)
		}
		if !strings.Contains(dh, `"port":8080`) {
			t.Errorf("lock-lost record did not preserve prior default-hosts: %q", dh)
		}
	})

	t.Run("removing a broken container succeeds and cron-only passes waitRollout immediately", func(t *testing.T) {
		st, a := newFakeRollbackAPI(t)
		st.mu.Lock()
		st.autoReady = false
		st.mu.Unlock()
		first := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "broken", Image: "img/broken:1", Replicas: 1}},
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		_ = st.deploy(ctx, a, first, func(p orchestrator.Progress) {
			if p.Step == orchestrator.WaitingForReady {
				cancel(errors.New("stop first"))
			}
		})
		cronOnly := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Cron: []model.Cron{{Name: "job", Image: "img/job:1", Schedule: "*/5 * * * *"}},
		}
		if err := st.deploy(t.Context(), a, cronOnly, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("deploy removing broken container for cron-only app failed: %v", err)
		}
		st.mu.Lock()
		_, brokenStillThere := st.objs["deployments/acme-prod-shop/broken"]
		_, jobThere := st.objs["cronjobs/acme-prod-shop/job"]
		st.mu.Unlock()
		if brokenStillThere || !jobThere {
			t.Errorf("brokenStillThere=%t jobThere=%t, want false true", brokenStillThere, jobThere)
		}
	})
}

func TestDeployLifecycleFollowsTheModel(t *testing.T) {
	t.Parallel()
	const ns = "acme-prod-shop"
	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}

	type appModel struct {
		exists       bool
		dirty        bool
		committed    model.App
		retainedPVCs map[string]bool
	}

	buildApp := func(rng *rand.Rand, rev int) model.App {
		app := model.App{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}
		if rng.IntN(2) == 0 {
			app.Domain = "c1.example.test"
		}
		wantWeb := rng.IntN(3) != 0
		wantWorker := rng.IntN(2) == 0
		wantCron := rng.IntN(2) == 0 || (!wantWeb && !wantWorker)
		if wantWeb {
			port := []int{8080, 9090, 8081}[rng.IntN(3)]
			strat := []model.DeployStrategy{model.StrategyDefault, model.StrategyRolling, model.StrategyRecreate}[rng.IntN(3)]
			c := model.Container{
				Name:     "web",
				Image:    fmt.Sprintf("img/web:%d", rev),
				Port:     port,
				Replicas: 1,
				Strategy: strat,
			}
			if rng.IntN(2) == 0 {
				c.Env = map[string]model.Value{"WEB_SECRET": {Value: fmt.Sprintf("ws-%d", rng.IntN(3)), Secret: true}}
			}
			if rng.IntN(2) == 0 {
				c.Volumes = []model.Volume{{Name: fmt.Sprintf("vol%d", rng.IntN(2)), Path: "/data"}}
			}
			app.Containers = append(app.Containers, c)
			if rng.IntN(2) == 0 {
				app.Routes = append(app.Routes, model.Route{
					Name:        "site",
					DefaultHost: true,
					Paths:       []model.RoutePath{{Path: "/", Container: "web"}},
				})
			} else {
				app.Routes = append(app.Routes, model.Route{
					Name:  "site",
					Host:  "shop.example.test",
					Paths: []model.RoutePath{{Path: "/", Container: "web"}},
				})
			}
		}
		if wantWorker {
			c := model.Container{
				Name:     "worker",
				Image:    fmt.Sprintf("img/worker:%d", rev),
				Replicas: 1,
				Strategy: []model.DeployStrategy{model.StrategyDefault, model.StrategyRecreate}[rng.IntN(2)],
			}
			if rng.IntN(2) == 0 {
				c.Env = map[string]model.Value{"WORK_SECRET": {Value: fmt.Sprintf("ks-%d", rng.IntN(3)), Secret: true}}
			}
			app.Containers = append(app.Containers, c)
		}
		if wantCron {
			cr := model.Cron{
				Name:     "nightly",
				Image:    fmt.Sprintf("img/cron:%d", rev),
				Schedule: "0 2 * * *",
			}
			if rng.IntN(2) == 0 {
				cr.Env = map[string]model.Value{"CRON_SECRET": {Value: fmt.Sprintf("cs-%d", rng.IntN(3)), Secret: true}}
			}
			app.Cron = append(app.Cron, cr)
		}
		return app
	}

	assertCleanState := func(t *testing.T, step string, st *fakeClusterStore, m *appModel) {
		t.Helper()
		st.mu.Lock()
		defer st.mu.Unlock()
		if !m.exists {
			if len(st.objs) != 0 {
				t.Fatalf("%s: expected empty cluster after remove, got %d objects", step, len(st.objs))
			}
			return
		}
		want := m.committed
		gotDeps := map[string]string{}
		gotStrategies := map[string]string{}
		gotSvcs := map[string][]int64{}
		gotSecrets := map[string]bool{}
		gotPVCs := map[string]bool{}
		gotCrons := map[string]bool{}
		gotIngresses := map[string]bool{}
		gotNetPols := map[string]bool{}
		for k, o := range st.objs {
			switch {
			case strings.HasPrefix(k, "deployments/"):
				cs, _, _ := unstructured.NestedSlice(o.Object, "spec", "template", "spec", "containers")
				gotDeps[o.GetName()] = cs[0].(map[string]any)["image"].(string)
				strat, _, _ := unstructured.NestedString(o.Object, "spec", "strategy", "type")
				gotStrategies[o.GetName()] = strat
			case strings.HasPrefix(k, "services/"):
				gotSvcs[o.GetName()] = servicePortsOf(o)
			case strings.HasPrefix(k, "secrets/"):
				gotSecrets[o.GetName()] = true
			case strings.HasPrefix(k, "persistentvolumeclaims/"):
				gotPVCs[o.GetName()] = true
			case strings.HasPrefix(k, "cronjobs/"):
				gotCrons[o.GetName()] = true
			case strings.HasPrefix(k, "ingresses/"):
				gotIngresses[o.GetName()] = true
			case strings.HasPrefix(k, "networkpolicies/"):
				gotNetPols[o.GetName()] = true
			}
		}
		wantDeps := map[string]string{}
		wantStrategies := map[string]string{}
		wantSvcs := map[string][]int64{}
		wantSecrets := map[string]bool{}
		wantIngresses := map[string]bool{}
		for _, c := range want.Containers {
			wantDeps[c.Name] = c.Image
			if c.Recreate() {
				wantStrategies[c.Name] = "Recreate"
			} else {
				wantStrategies[c.Name] = "RollingUpdate"
			}
			if c.Port != 0 {
				wantSvcs[c.Name] = []int64{int64(c.Port)}
			}
			if _, hash := workloadSecretData(c.Env); hash != "" {
				wantSecrets[containerSecretName(c.Name, hash)] = true
			}
		}
		wantCrons := map[string]bool{}
		for _, cr := range want.Cron {
			wantCrons[cr.Name] = true
			if _, hash := workloadSecretData(cr.Env); hash != "" {
				wantSecrets[cronSecretName(cr.Name, hash)] = true
			}
		}
		for _, r := range want.Routes {
			if r.DefaultHost {
				if want.Domain != "" {
					wantIngresses[r.Name] = true
				}
			} else if r.Host != "" {
				wantIngresses[r.Name] = true
			}
		}
		if fmt.Sprint(gotDeps) != fmt.Sprint(wantDeps) {
			t.Fatalf("%s: deployments = %v, want %v", step, gotDeps, wantDeps)
		}
		if fmt.Sprint(gotStrategies) != fmt.Sprint(wantStrategies) {
			t.Fatalf("%s: deployment strategies = %v, want %v", step, gotStrategies, wantStrategies)
		}
		if fmt.Sprint(gotSvcs) != fmt.Sprint(wantSvcs) {
			t.Fatalf("%s: services = %v, want %v", step, gotSvcs, wantSvcs)
		}
		if fmt.Sprint(gotSecrets) != fmt.Sprint(wantSecrets) {
			t.Fatalf("%s: secrets = %v, want %v", step, gotSecrets, wantSecrets)
		}
		if fmt.Sprint(gotCrons) != fmt.Sprint(wantCrons) {
			t.Fatalf("%s: cronjobs = %v, want %v", step, gotCrons, wantCrons)
		}
		if fmt.Sprint(gotIngresses) != fmt.Sprint(wantIngresses) {
			t.Fatalf("%s: ingresses = %v, want %v", step, gotIngresses, wantIngresses)
		}
		if !gotNetPols[appDefaultPolicyName] {
			t.Fatalf("%s: missing NetworkPolicy %s (got %v)", step, appDefaultPolicyName, gotNetPols)
		}
		for pvc := range m.retainedPVCs {
			if !gotPVCs[pvc] {
				t.Fatalf("%s: retained PVC %s missing from cluster (got %v)", step, pvc, gotPVCs)
			}
		}
		cm := st.objs["configmaps/"+ns+"/app-state"]
		if cm == nil {
			t.Fatalf("%s: missing app-state record", step)
		}
		gotDH, _, _ := unstructured.NestedString(cm.Object, "data", "default-hosts")
		wantDH := defaultHostsJSON(want)
		if gotDH != wantDH {
			t.Fatalf("%s: record default-hosts = %q, want %q", step, gotDH, wantDH)
		}
		hasLabel := cm.GetLabels()[defaultHostsLabel] == "true"
		if hasLabel != (wantDH != "") {
			t.Fatalf("%s: record default-hosts label = %t, want %t", step, hasLabel, wantDH != "")
		}
		gotObjsStr, _, _ := unstructured.NestedString(cm.Object, "data", "objects")
		gotRecSet := map[string]bool{}
		for _, line := range strings.Split(gotObjsStr, "\n") {
			if line != "" {
				gotRecSet[line] = true
			}
		}
		_, wantOwn, _ := objectsOf(want)
		wantRecSet := map[string]bool{}
		for _, o := range wantOwn {
			wantRecSet[objectEntryOf(o).scopedKey()] = true
		}
		for pvc := range m.retainedPVCs {
			wantRecSet[claimKind+"/"+pvc] = true
		}
		if fmt.Sprint(gotRecSet) != fmt.Sprint(wantRecSet) {
			t.Fatalf("%s: record objects = %v, want %v", step, gotRecSet, wantRecSet)
		}
	}

	const (
		modeSucceed = iota
		modeRolloutFail
		modePhase2Fail
		modeLockLost
	)

	for seed := uint64(1); seed <= 20; seed++ {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, seed*31+7))
			st, a := newFakeRollbackAPI(t)
			m := &appModel{retainedPVCs: map[string]bool{}}

			for step := 1; step <= 25; step++ {
				label := fmt.Sprintf("seed=%d step=%d", seed, step)
				if m.exists && rng.IntN(8) == 0 {
					st.mu.Lock()
					st.objs = map[string]*unstructured.Unstructured{}
					st.mu.Unlock()
					m.exists = false
					m.dirty = false
					m.committed = model.App{}
					m.retainedPVCs = map[string]bool{}
					assertCleanState(t, label+" remove", st, m)
					continue
				}

				nextApp := buildApp(rng, step)
				mode := rng.IntN(4)
				if m.dirty {
					if rng.IntN(2) == 0 {
						mode = modeSucceed
					}
				}
				if len(nextApp.Containers) == 0 && (mode == modeRolloutFail || mode == modeLockLost) {
					mode = modeSucceed
				}
				if mode == modePhase2Fail && len(nextApp.Hosts()) == 0 && len(nextApp.Cron) == 0 {
					mode = modeSucceed
				}

				st.mu.Lock()
				st.autoReady = true
				st.failOp = nil
				if mode == modeRolloutFail || mode == modeLockLost {
					st.autoReady = false
				}
				if mode == modePhase2Fail {
					st.failOp = func(method, resource, name string) (int, string) {
						if (method == http.MethodPost || method == http.MethodPatch) && (resource == "ingresses" || resource == "cronjobs") {
							return 500, "injected phase 2 failure"
						}
						return 0, ""
					}
				}
				st.mu.Unlock()

				ctx, cancel := context.WithCancelCause(t.Context())
				var steps []orchestrator.Progress
				err := st.deploy(ctx, a, nextApp, func(p orchestrator.Progress) {
					steps = append(steps, p)
					if p.Step == orchestrator.WaitingForReady {
						switch mode {
						case modeRolloutFail:
							st.mu.Lock()
							st.autoReady = true
							st.mu.Unlock()
							cancel(errors.New("ctrl-c"))
						case modeLockLost:
							cancel(orchestrator.ErrLockLost)
						}
					}
				})
				cancel(nil)
				st.mu.Lock()
				st.failOp = nil
				st.autoReady = true
				st.mu.Unlock()

				switch mode {
				case modeSucceed:
					if err != nil {
						t.Fatalf("%s clean deploy failed: %v", label, err)
					}
					if slices.ContainsFunc(steps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.RollingBack }) {
						t.Fatalf("%s clean deploy emitted RollingBack", label)
					}
					m.exists = true
					m.dirty = false
					m.committed = nextApp
					for _, vol := range nextApp.Volumes() {
						m.retainedPVCs[vol] = true
					}
					assertCleanState(t, label+" clean", st, m)
				case modeRolloutFail:
					if err == nil {
						t.Fatalf("%s interrupted deploy unexpectedly succeeded", label)
					}
					for _, vol := range nextApp.Volumes() {
						m.retainedPVCs[vol] = true
					}
					if !m.exists {
						if slices.ContainsFunc(steps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.RollingBack }) {
							t.Fatalf("%s failed first deploy emitted RollingBack", label)
						}
						st.mu.Lock()
						for k := range st.objs {
							if strings.HasPrefix(k, "ingresses/") || strings.HasPrefix(k, "cronjobs/") {
								t.Fatalf("%s failed first deploy committed %s", label, k)
							}
						}
						cm := st.objs["configmaps/"+ns+"/app-state"]
						if cm != nil {
							if dh, _, _ := unstructured.NestedString(cm.Object, "data", "default-hosts"); dh != "" {
								t.Fatalf("%s failed first deploy published default-hosts %q", label, dh)
							}
						}
						st.mu.Unlock()
						m.exists = true
						m.dirty = true
					} else {
						if !slices.Contains(steps, orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Done}) {
							t.Fatalf("%s failed update did not complete RollingBack: %+v", label, steps)
						}
						if !m.dirty {
							assertCleanState(t, label+" rollback", st, m)
						}
					}
				case modePhase2Fail:
					if err == nil {
						t.Fatalf("%s phase 2 failure unexpectedly succeeded", label)
					}
					if slices.ContainsFunc(steps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.RollingBack }) {
						t.Fatalf("%s phase 2 failure emitted RollingBack", label)
					}
					for _, vol := range nextApp.Volumes() {
						m.retainedPVCs[vol] = true
					}
					m.exists = true
					m.dirty = true
				case modeLockLost:
					if !errors.Is(err, orchestrator.ErrLockLost) {
						t.Fatalf("%s lock-lost deploy = %v, want ErrLockLost", label, err)
					}
					if slices.ContainsFunc(steps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.RollingBack }) {
						t.Fatalf("%s lock-lost deploy emitted RollingBack", label)
					}
					for _, vol := range nextApp.Volumes() {
						m.retainedPVCs[vol] = true
					}
					m.exists = true
					m.dirty = true
				}
			}
		})
	}
}

func TestRollbackIgnoresStaleProgressDeadlineExceededCondition(t *testing.T) {
	t.Parallel()
	st, a := newFakeRollbackAPI(t)
	v1 := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{Name: "web", Image: "img:v1", Replicas: 1, Port: 80}},
	}
	if err := st.deploy(t.Context(), a, v1, func(orchestrator.Progress) {}); err != nil {
		t.Fatalf("v1 deploy: %v", err)
	}

	v2 := model.App{
		Project: "acme", Environment: "prod", Name: "shop",
		Containers: []model.Container{{Name: "web", Image: "img:v2", Replicas: 1, Port: 80}},
	}
	ns := namespace(v1)
	depKey := "deployments/" + ns + "/web"
	st.mu.Lock()
	st.autoReady = false
	var sawRestore bool
	st.onWrite = func(method, resource, name string, obj *unstructured.Unstructured) {
		if resource != "deployments" || name != "web" {
			return
		}
		live := st.objs[depKey]
		if live == nil {
			return
		}
		containers, _, _ := unstructured.NestedSlice(live.Object, "spec", "template", "spec", "containers")
		if len(containers) == 0 {
			return
		}
		c0, _ := containers[0].(map[string]any)
		gen := live.GetGeneration()
		if c0["image"] == "img:v2" {
			live.Object["status"] = map[string]any{
				"observedGeneration": gen,
				"replicas":           int64(2),
				"updatedReplicas":    int64(1),
				"availableReplicas":  int64(0),
				"conditions": []any{map[string]any{
					"type":   string(appsv1.DeploymentProgressing),
					"status": string(corev1.ConditionFalse),
					"reason": "ProgressDeadlineExceeded",
				}},
			}
			return
		}
		if c0["image"] == "img:v1" {
			sawRestore = true
			live.Object["status"] = map[string]any{
				"observedGeneration": gen,
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"availableReplicas":  int64(1),
				"conditions": []any{map[string]any{
					"type":   string(appsv1.DeploymentProgressing),
					"status": string(corev1.ConditionFalse),
					"reason": "ProgressDeadlineExceeded",
				}},
			}
		}
	}
	st.mu.Unlock()

	var progress []orchestrator.Progress
	err := st.deploy(t.Context(), a, v2, func(p orchestrator.Progress) {
		progress = append(progress, p)
	})
	if err == nil || !strings.Contains(err.Error(), "exceeded its progress deadline") {
		t.Fatalf("v2 deploy err = %v, want progress deadline error", err)
	}
	if strings.Contains(err.Error(), "rolling back shop") {
		t.Fatalf("rollback failed on stale ProgressDeadlineExceeded: %v", err)
	}
	if !sawRestore {
		t.Fatal("v1 deployment was never restored")
	}
	if !slices.Contains(progress, orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Done}) {
		t.Errorf("progress missing RollingBack Done: %+v", progress)
	}
}

func TestRollbackEdgeDefectsAndPartitions(t *testing.T) {
	t.Parallel()
	const ns = "acme-prod-shop"

	t.Run("pre-existing unrecorded owned object is restored and not deleted by rollback", func(t *testing.T) {
		t.Parallel()
		st, a := newFakeRollbackAPI(t)
		v1 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:1", Replicas: 1}},
		}
		if err := st.deploy(t.Context(), a, v1, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("v1 deploy: %v", err)
		}
		st.mu.Lock()
		_ = unstructured.SetNestedField(st.objs["configmaps/"+ns+"/app-state"].Object, "", "data", "objects")
		st.autoReady = false
		st.mu.Unlock()

		v2 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:2", Replicas: 1}},
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		err := st.deploy(ctx, a, v2, func(p orchestrator.Progress) {
			if p.Step == orchestrator.WaitingForReady {
				st.mu.Lock()
				st.autoReady = true
				st.mu.Unlock()
				cancel(errors.New("ctrl-c"))
			}
		})
		if err == nil || strings.Contains(err.Error(), "rolling back") {
			t.Fatalf("rollback of unrecorded owned deployment failed: %v", err)
		}
		st.mu.Lock()
		_, webExists := st.objs["deployments/"+ns+"/web"]
		_, npExists := st.objs["networkpolicies/"+ns+"/app-default"]
		st.mu.Unlock()
		if !webExists || !npExists {
			t.Fatalf("rollback deleted pre-existing unrecorded objects: web=%t netpol=%t", webExists, npExists)
		}
	})

	t.Run("terminating object not in before is never deleted by rollback", func(t *testing.T) {
		t.Parallel()
		st, a := newFakeRollbackAPI(t)
		v1 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:1", Replicas: 1}},
		}
		if err := st.deploy(t.Context(), a, v1, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("v1 deploy: %v", err)
		}
		st.mu.Lock()
		now := metav1.Now()
		termDep := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "apps/v1", "kind": "Deployment",
			"metadata": map[string]any{
				"name": "worker", "namespace": ns, "uid": "uid-term",
				"labels":            map[string]any{appLabel: "shop"},
				"deletionTimestamp": now.Format(time.RFC3339),
			},
		}}
		st.objs["deployments/"+ns+"/worker"] = termDep
		var deletedWorker bool
		st.failOp = func(method, resource, name string) (int, string) {
			if method == http.MethodDelete && resource == "deployments" && name == "worker" {
				deletedWorker = true
			}
			return 0, ""
		}
		st.mu.Unlock()

		v2 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{
				{Name: "web", Image: "img/web:2", Replicas: 1},
				{Name: "worker", Image: "img/worker:2", Replicas: 1},
			},
		}
		err := st.deploy(t.Context(), a, v2, func(orchestrator.Progress) {})
		if err == nil || !strings.Contains(err.Error(), "being deleted") {
			t.Fatalf("deploy against terminating worker = %v, want being deleted", err)
		}
		if deletedWorker {
			t.Fatal("rollback issued DELETE on pre-existing terminating deployment")
		}
	})

	t.Run("failed deployment restore retains created secret and ctrl-c mid secret create cleans it up", func(t *testing.T) {
		t.Parallel()
		st, a := newFakeRollbackAPI(t)
		v1 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:1", Replicas: 1, Env: map[string]model.Value{"K": {Value: "s1", Secret: true}}}},
		}
		if err := st.deploy(t.Context(), a, v1, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("v1 deploy: %v", err)
		}
		v2 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:2", Replicas: 1, Env: map[string]model.Value{"K": {Value: "s2", Secret: true}}}},
		}
		_, hash2 := workloadSecretData(v2.Containers[0].Env)
		sec2Name := containerSecretName("web", hash2)

		st.mu.Lock()
		st.autoReady = false
		webPatches := 0
		st.failOp = func(method, resource, name string) (int, string) {
			if method == http.MethodPatch && resource == "deployments" && name == "web" {
				webPatches++
				if webPatches >= 2 {
					return 500, "restore web failed"
				}
			}
			return 0, ""
		}
		st.mu.Unlock()
		ctx, cancel := context.WithCancelCause(t.Context())
		err := st.deploy(ctx, a, v2, func(p orchestrator.Progress) {
			if p.Step == orchestrator.WaitingForReady {
				cancel(errors.New("ctrl-c"))
			}
		})
		if err == nil || !strings.Contains(err.Error(), "restore web failed") {
			t.Fatalf("deploy err = %v, want restore web failed", err)
		}
		st.mu.Lock()
		_, sec2Exists := st.objs["secrets/"+ns+"/"+sec2Name]
		rec, _, _ := unstructured.NestedString(st.objs["configmaps/"+ns+"/app-state"].Object, "data", "objects")
		st.mu.Unlock()
		if !sec2Exists || !strings.Contains(rec, "Secret/"+sec2Name) {
			t.Fatalf("rollback deleted Secret referenced by unrestored Deployment (exists=%t, rec=%q)", sec2Exists, rec)
		}

		st2, a2 := newFakeRollbackAPI(t)
		if err := st2.deploy(t.Context(), a2, v1, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("st2 v1 deploy: %v", err)
		}
		ctx2, cancel2 := context.WithCancelCause(t.Context())
		st2.mu.Lock()
		st2.onWrite = func(method, resource, name string, _ *unstructured.Unstructured) {
			if method == "CREATE" && resource == "secrets" && name == sec2Name {
				cancel2(errors.New("ctrl-c mid secret create"))
			}
		}
		st2.mu.Unlock()
		err = st2.deploy(ctx2, a2, v2, func(orchestrator.Progress) {})
		if err == nil {
			t.Fatal("ctrl-c mid secret create unexpectedly succeeded")
		}
		st2.mu.Lock()
		_, orphanSec := st2.objs["secrets/"+ns+"/"+sec2Name]
		st2.mu.Unlock()
		if orphanSec {
			t.Fatalf("ctrl-c right after Secret CREATE orphaned %s", sec2Name)
		}
	})

	t.Run("rollback wait timeout still restores app-state and drops deleted created objects", func(t *testing.T) {
		t.Parallel()
		st, a := newFakeRollbackAPI(t)
		a.rollbackBudget = 40 * time.Millisecond
		v1 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:1", Replicas: 1}},
		}
		if err := st.deploy(t.Context(), a, v1, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("v1 deploy: %v", err)
		}
		st.mu.Lock()
		st.autoReady = false
		st.mu.Unlock()
		v2 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{
				{Name: "web", Image: "img/web:2", Replicas: 1},
				{Name: "extra", Image: "img/extra:2", Port: 8080, Replicas: 1},
			},
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		var states []string
		err := st.deploy(ctx, a, v2, func(p orchestrator.Progress) {
			if p.Step == orchestrator.RollingBack && p.State != "" {
				states = append(states, p.State)
			}
			if p.Step == orchestrator.WaitingForReady {
				cancel(errors.New("ctrl-c"))
			}
		})
		if err == nil || !strings.Contains(err.Error(), "waiting for restored workloads") {
			t.Fatalf("timeout rollback = %v, want waiting for restored workloads", err)
		}
		if strings.Contains(err.Error(), "recording shop's objects") {
			t.Fatalf("record restore failed after rollback wait timeout: %v", err)
		}
		if len(states) == 0 {
			t.Error("RollingBack emitted no progress state while waiting for restored workloads")
		}
		st.mu.Lock()
		rec, _, _ := unstructured.NestedString(st.objs["configmaps/"+ns+"/app-state"].Object, "data", "objects")
		st.mu.Unlock()
		if strings.Contains(rec, "Deployment.apps/extra") || strings.Contains(rec, "Service/extra") {
			t.Errorf("deleted Phase 1 objects leaked into app-state after timeout:\n%s", rec)
		}
	})

	t.Run("missing planned deployment fails waitRollout and skips Phase 2", func(t *testing.T) {
		t.Parallel()
		st, a := newFakeRollbackAPI(t)
		st.mu.Lock()
		st.autoReady = false
		st.mu.Unlock()
		app := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:1", Port: 8080, Replicas: 1}},
			Routes:     []model.Route{{Name: "site", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		err := st.deploy(t.Context(), a, app, func(p orchestrator.Progress) {
			if p.Step == orchestrator.WaitingForReady && p.Item == "" {
				st.mu.Lock()
				delete(st.objs, "deployments/"+ns+"/web")
				st.mu.Unlock()
			}
		})
		if err == nil || !strings.Contains(err.Error(), "deployment web was removed while waiting for it to be ready") {
			t.Fatalf("missing planned deployment deploy = %v, want removal error", err)
		}
		st.mu.Lock()
		_, hasIngress := st.objs["ingresses/"+ns+"/site"]
		st.mu.Unlock()
		if hasIngress {
			t.Fatal("Phase 2 committed Ingress despite deleted planned Deployment")
		}
	})

	t.Run("diagnostics prioritize crashing pod, keep end of long tail, fallback from kubelet error, and work under cancelled ctx", func(t *testing.T) {
		t.Parallel()
		st, a := newFakeRollbackAPI(t)
		var longLines []string
		for i := 1; i <= 20; i++ {
			longLines = append(longLines, fmt.Sprintf("line-%02d %s", i, strings.Repeat("x", 280)))
		}
		longLines[19] = "FATAL_ROOT_CAUSE_AT_LINE_20"
		st.mu.Lock()
		st.logs["web-aaa/web"] = "warming up\n"
		st.logs["web-zzz/web/prev"] = "unable to retrieve container logs for containerd://deadbeef\n"
		st.logs["web-zzz/web"] = strings.Join(longLines, "\n") + "\n"
		st.logs["web-zzz/pre-start"] = "MIGRATION_FAILED\n"
		st.mu.Unlock()

		pods := []corev1.Pod{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "web-aaa", Namespace: ns, Labels: map[string]string{containerLabel: "web"}},
				Status: corev1.PodStatus{
					ContainerStatuses: []corev1.ContainerStatus{{Name: "web", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "web-zzz", Namespace: ns, Labels: map[string]string{containerLabel: "web"}},
				Status: corev1.PodStatus{
					InitContainerStatuses: []corev1.ContainerStatus{{
						Name: preStart, RestartCount: 2,
						State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 42}},
					}},
					ContainerStatuses: []corev1.ContainerStatus{{
						Name: "web", RestartCount: 2,
						State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
						LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
					}},
				},
			},
		}
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		diag := a.diagnosticsWithLogs(cancelled, ns, pods)
		if !strings.Contains(diag, "FATAL_ROOT_CAUSE_AT_LINE_20") {
			t.Errorf("diagnostics dropped trailing crash line or picked warming-up replica:\n%s", diag)
		}
		if strings.Contains(diag, kubeletMissingLogPrefix) {
			t.Errorf("diagnostics kept kubelet missing-log string instead of falling back:\n%s", diag)
		}
		if !strings.Contains(diag, "MIGRATION_FAILED") {
			t.Errorf("diagnostics missing pre-start init container logs:\n%s", diag)
		}
	})

	t.Run("old-revision crashing pods are ignored and api.now clock seam drives waitRollout", func(t *testing.T) {
		t.Parallel()
		st, a := newFakeRollbackAPI(t)
		now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
		var clockMu sync.Mutex
		a.now = func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			tCur := now
			now = now.Add(8 * time.Second)
			return tCur
		}
		v1 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:1", Replicas: 1}},
		}
		if err := st.deploy(t.Context(), a, v1, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("v1 deploy: %v", err)
		}
		v2 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:2", Replicas: 1}},
		}
		st.mu.Lock()
		st.autoReady = false
		st.onWrite = func(method, resource, name string, obj *unstructured.Unstructured) {
			if resource != "deployments" || name != "web" {
				return
			}
			var dep appsv1.Deployment
			_ = runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &dep)
			if dep.Spec.Template.Spec.Containers[0].Image == "img/web:1" {
				st.autoReady = true
				st.syncDeploymentStatus(obj)
				st.objs["deployments/"+ns+"/web"] = obj.DeepCopy()
				return
			}
			oldTmpl := dep.Spec.Template.DeepCopy()
			oldTmpl.Spec.Containers[0].Image = "img/web:1"
			st.sets = []appsv1.ReplicaSet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "web-old", Namespace: ns, UID: "rs-old",
						OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: "web", UID: dep.UID, Controller: ptr.To(true)}},
					},
					Spec: appsv1.ReplicaSetSpec{Template: *oldTmpl},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "web-new", Namespace: ns, UID: "rs-new",
						OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: "web", UID: dep.UID, Controller: ptr.To(true)}},
					},
					Spec: appsv1.ReplicaSetSpec{Template: dep.Spec.Template},
				},
			}
			st.pods = []corev1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "web-old-1", Namespace: ns, UID: "pod-old",
						OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "web-old", UID: "rs-old", Controller: ptr.To(true)}},
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						ContainerStatuses: []corev1.ContainerStatus{{
							Name: "web", RestartCount: 5,
							State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "InvalidImageName"}},
						}},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "web-new-1", Namespace: ns, UID: "pod-new",
						OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "web-new", UID: "rs-new", Controller: ptr.To(true)}},
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodPending,
						ContainerStatuses: []corev1.ContainerStatus{{
							Name: "web",
							State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
						}},
					},
				},
			}
		}
		st.mu.Unlock()
		err := st.deploy(t.Context(), a, v2, func(orchestrator.Progress) {})
		if err == nil {
			t.Fatal("deploy unexpectedly succeeded")
		}
		firstLine, _, _ := strings.Cut(err.Error(), "\n")
		if !strings.Contains(firstLine, "pod web-new-1") || !strings.Contains(firstLine, "ImagePullBackOff") || strings.Contains(firstLine, "InvalidImageName") {
			t.Fatalf("deploy primary reason = %q, want new-revision ImagePullBackOff (ignoring old-revision InvalidImageName)", firstLine)
		}
	})

	t.Run("snapshotForRestore stale deadline, restoreSnapshot replaced UID, rollbackContext double-cancel and mid-rollback lock loss, isConnectionLost and caller deadline partitions", func(t *testing.T) {
		t.Parallel()
		staleDep := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "apps/v1", "kind": "Deployment",
			"metadata": map[string]any{"name": "web", "namespace": ns, "generation": int64(2), "labels": map[string]any{appLabel: "shop"}},
			"spec":     map[string]any{"replicas": int64(1)},
			"status": map[string]any{
				"observedGeneration": int64(2), "replicas": int64(1), "updatedReplicas": int64(1), "availableReplicas": int64(1),
				"conditions": []any{map[string]any{"type": "Progressing", "status": "False", "reason": "ProgressDeadlineExceeded"}},
			},
		}}
		if _, wasReady := snapshotForRestore(staleDep); !wasReady {
			t.Fatal("snapshotForRestore returned wasReady=false for healthy deployment with stale ProgressDeadlineExceeded")
		}

		lostCh := make(chan struct{})
		rbCtx, cancel := rollbackContext(orchestrator.WithLock(t.Context(), lostCh), time.Minute)
		close(lostCh)
		select {
		case <-rbCtx.Done():
			if !errors.Is(context.Cause(rbCtx), orchestrator.ErrLockLost) {
				t.Fatalf("rollbackContext cause = %v, want ErrLockLost", context.Cause(rbCtx))
			}
		case <-time.After(2 * time.Second):
			t.Fatal("rollbackContext did not cancel when WithLock channel closed")
		}
		cancel()
		cancel()

		deadlineCtx, cancelDL := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancelDL()
		if shouldSkipRollback(deadlineCtx, &url.Error{Op: "Patch", URL: "https://k3s", Err: context.DeadlineExceeded}) {
			t.Fatal("shouldSkipRollback skipped rollback on caller context.DeadlineExceeded")
		}
		if isConnectionLost(nil) || isConnectionLost(errNotInTime) || isConnectionLost(context.Canceled) || isConnectionLost(context.DeadlineExceeded) {
			t.Fatal("isConnectionLost misclassified non-connection errors")
		}
		if isConnectionLost(apierrors.NewInternalError(errors.New("boom"))) {
			t.Fatal("isConnectionLost misclassified Kubernetes APIStatus as connection loss")
		}
		for _, connErr := range []error{io.EOF, io.ErrUnexpectedEOF, net.ErrClosed, syscall.ECONNRESET, syscall.EPIPE, syscall.ECONNREFUSED, syscall.ECONNABORTED} {
			if !isConnectionLost(connErr) {
				t.Errorf("isConnectionLost(%v) = false, want true", connErr)
			}
		}

		dropSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hj, ok := w.(http.Hijacker)
			if !ok {
				return
			}
			conn, _, err := hj.Hijack()
			if err == nil {
				_ = conn.Close()
			}
		}))
		defer dropSrv.Close()
		_, dropErr := dropSrv.Client().Get(dropSrv.URL)
		if !isConnectionLost(dropErr) {
			t.Errorf("real dropped HTTP connection error %v not classified as connection loss", dropErr)
		}

		st, a := newFakeRollbackAPI(t)
		a.rollbackBudget = 50 * time.Millisecond
		v1 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:1", Replicas: 1}},
		}
		if err := st.deploy(t.Context(), a, v1, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("v1 deploy: %v", err)
		}
		v2 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:2", Replicas: 1}},
		}
		st.mu.Lock()
		st.autoReady = false
		st.mu.Unlock()
		ctx2, cancel2 := context.WithCancelCause(t.Context())
		err := st.deploy(ctx2, a, v2, func(p orchestrator.Progress) {
			if p.Step == orchestrator.WaitingForReady {
				st.mu.Lock()
				st.objs["deployments/"+ns+"/web"].SetUID("uid-replaced-external")
				st.mu.Unlock()
				cancel2(errors.New("ctrl-c"))
			}
		})
		if err == nil || strings.Contains(err.Error(), "waiting for restored workloads") {
			t.Fatalf("replaced deployment should skip rollback readiness wait, got: %v", err)
		}
	})

	t.Run("ctrl-c during Phase 1 restores NetworkPolicy and ctrl-c during Phase 2 skips rollback", func(t *testing.T) {
		t.Parallel()
		st, a := newFakeRollbackAPI(t)
		v1 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:1", Port: 8080, Replicas: 1}},
			Routes:     []model.Route{{Name: "site", Host: "shop.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		if err := st.deploy(t.Context(), a, v1, func(orchestrator.Progress) {}); err != nil {
			t.Fatalf("v1 deploy: %v", err)
		}
		st.mu.Lock()
		_ = unstructured.SetNestedField(st.objs["networkpolicies/"+ns+"/app-default"].Object, "v1-sentinel", "spec", "sentinel")
		st.mu.Unlock()

		v2 := model.App{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "img/web:2", Port: 8080, Replicas: 1}},
			Routes:     []model.Route{{Name: "site", Host: "shop-v2.example.test", Paths: []model.RoutePath{{Path: "/", Container: "web"}}}},
		}
		ctx1, cancel1 := context.WithCancelCause(t.Context())
		st.mu.Lock()
		st.onWrite = func(method, resource, name string, _ *unstructured.Unstructured) {
			if resource == "networkpolicies" && name == appDefaultPolicyName {
				cancel1(errors.New("ctrl-c in phase 1"))
			}
		}
		st.mu.Unlock()
		var steps1 []orchestrator.Progress
		err := st.deploy(ctx1, a, v2, func(p orchestrator.Progress) { steps1 = append(steps1, p) })
		if err == nil || !slices.Contains(steps1, orchestrator.Progress{Step: orchestrator.RollingBack, Outcome: orchestrator.Done}) {
			t.Fatalf("phase 1 ctrl-c = %v, steps=%+v, want RollingBack Done", err, steps1)
		}
		st.mu.Lock()
		sentinel, _, _ := unstructured.NestedString(st.objs["networkpolicies/"+ns+"/app-default"].Object, "spec", "sentinel")
		st.onWrite = nil
		st.mu.Unlock()
		if sentinel != "v1-sentinel" {
			t.Fatalf("NetworkPolicy not restored by rollback: sentinel=%q", sentinel)
		}

		ctx2, cancel2 := context.WithCancelCause(t.Context())
		st.mu.Lock()
		st.onWrite = func(method, resource, name string, _ *unstructured.Unstructured) {
			if resource == "ingresses" && name == "site" {
				cancel2(errors.New("ctrl-c in phase 2"))
			}
		}
		st.mu.Unlock()
		var steps2 []orchestrator.Progress
		err = st.deploy(ctx2, a, v2, func(p orchestrator.Progress) { steps2 = append(steps2, p) })
		if err == nil {
			t.Fatal("phase 2 ctrl-c unexpectedly succeeded")
		}
		if slices.ContainsFunc(steps2, func(p orchestrator.Progress) bool { return p.Step == orchestrator.RollingBack }) {
			t.Fatalf("phase 2 ctrl-c emitted RollingBack: %+v", steps2)
		}
	})
}
