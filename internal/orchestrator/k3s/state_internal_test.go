package k3s

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func TestNodeStateOfMapsAllReadinessAndCordonedCombinations(t *testing.T) {
	status := func(conds []corev1.NodeCondition) corev1.NodeStatus {
		return corev1.NodeStatus{
			Capacity:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2021376Ki")},
			Conditions: conds,
			Addresses: []corev1.NodeAddress{
				{Type: corev1.NodeHostName, Address: "host"},
				{Type: corev1.NodeInternalIP, Address: "10.0.0.2"},
				{Type: corev1.NodeInternalIP, Address: "fd00::1"},
			},
			NodeInfo: corev1.NodeSystemInfo{Architecture: "amd64", KubeletVersion: "v1.37.2+k3s1"},
		}
	}

	for name, tc := range map[string]struct {
		node corev1.Node
		want model.NodeState
	}{
		"ready uncordoned control plane": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"node-role.kubernetes.io/control-plane": "true"}},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}),
			},
			want: model.NodeState{Name: "n1", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, ControlPlane: true, Readiness: model.NodeReady},
		},
		"ready cordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n2"},
				Spec:       corev1.NodeSpec{Unschedulable: true},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}),
			},
			want: model.NodeState{Name: "n2", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeReady, Cordoned: true},
		},
		"not ready false uncordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n3"},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}),
			},
			want: model.NodeState{Name: "n3", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady},
		},
		"not ready false cordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n4"},
				Spec:       corev1.NodeSpec{Unschedulable: true},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}}),
			},
			want: model.NodeState{Name: "n4", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady, Cordoned: true},
		},
		"not ready unknown condition uncordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n5"},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionUnknown}}),
			},
			want: model.NodeState{Name: "n5", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady},
		},
		"not ready unknown condition cordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n6"},
				Spec:       corev1.NodeSpec{Unschedulable: true},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionUnknown}}),
			},
			want: model.NodeState{Name: "n6", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady, Cordoned: true},
		},
		"no ready condition uncordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n7", Labels: map[string]string{"node-role.kubernetes.io/control-plane": "false"}},
				Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeMemoryPressure, Status: corev1.ConditionFalse}}},
			},
			want: model.NodeState{Name: "n7", Readiness: model.NodeReadinessUnknown},
		},
		"no ready condition cordoned": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n8"},
				Spec:       corev1.NodeSpec{Unschedulable: true},
			},
			want: model.NodeState{Name: "n8", Readiness: model.NodeReadinessUnknown, Cordoned: true},
		},
		"empty ready condition status fails closed": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n9"},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: ""}}),
			},
			want: model.NodeState{Name: "n9", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady},
		},
		"unexpected ready condition status fails closed": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n10"},
				Status:     status([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: "Other"}}),
			},
			want: model.NodeState{Name: "n10", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady},
		},
		"duplicate ready conditions match nodeReady first-match rule true then false": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n11"},
				Status: status([]corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
					{Type: corev1.NodeReady, Status: corev1.ConditionFalse},
				}),
			},
			want: model.NodeState{Name: "n11", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeReady},
		},
		"duplicate ready conditions match nodeReady first-match rule false then true": {
			node: corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n12"},
				Status: status([]corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionFalse},
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				}),
			},
			want: model.NodeState{Name: "n12", Address: "10.0.0.2", Architecture: "amd64", Version: "v1.37.2+k3s1", MemoryMiB: 1974, Readiness: model.NodeNotReady},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := nodeStateOf(tc.node)
			if got != tc.want {
				t.Errorf("nodeStateOf = %+v, want %+v", got, tc.want)
			}
			if (got.Readiness == model.NodeReady) != nodeReady(&tc.node) {
				t.Errorf("nodeStateOf.Readiness=%v disagrees with nodeReady=%t", got.Readiness, nodeReady(&tc.node))
			}
		})
	}
}

func TestAppendVolume(t *testing.T) {
	var vols []string
	appendVolume(&vols, "")
	appendVolume(&vols, "db-data")
	appendVolume(&vols, "db-data")
	appendVolume(&vols, "shop-data")
	appendVolume(&vols, "shared-cache")
	want := []string{"db-data", "shop-data", "shared-cache"}
	if !slices.Equal(vols, want) {
		t.Errorf("appendVolume = %q, want %q", vols, want)
	}
}

func writeK8sJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeK8sStatus(w http.ResponseWriter, status metav1.Status) {
	status.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}
	writeK8sJSON(w, int(status.Code), status)
}

func TestAppQueriesOnlyTargetNamespaceAndMatchesApps(t *testing.T) {
	t.Parallel()
	shopRef := model.AppRef{Project: "acme", Environment: "main", Name: "shop"}
	otherRef := model.AppRef{Project: "acme", Environment: "main", Name: "other"}
	shopNSName := namespaceOf(shopRef)
	otherNSName := namespaceOf(otherRef)

	shopNS := corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   shopNSName,
			Labels: appLabels(shopRef),
		},
	}
	otherNS := corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   otherNSName,
			Labels: appLabels(otherRef),
		},
	}
	shopRecord := corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      appStateName,
			Namespace: shopNSName,
			Labels:    appLabels(shopRef),
		},
		Data: map[string]string{
			"objects": "Deployment.apps/web\nPersistentVolumeClaim/retained\n",
		},
	}
	otherRecord := corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      appStateName,
			Namespace: otherNSName,
			Labels:    appLabels(otherRef),
		},
		Data: map[string]string{
			"objects": "Deployment.apps/api\n",
		},
	}
	shopDep := appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web",
			Namespace: shopNSName,
			UID:       types.UID("dep-shop-web"),
			Labels:    containerLabels(shopRef, "web"),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(2)),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{{Name: "pre-start", Image: "example.test/init:1"}},
					Containers:     []corev1.Container{{Name: "web", Image: "example.test/web:1"}},
					Volumes: []corev1.Volume{
						{Name: "v1", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}},
					},
				},
			},
		},
		Status: appsv1.DeploymentStatus{ReadyReplicas: 1},
	}
	otherDep := appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "api",
			Namespace: otherNSName,
			UID:       types.UID("dep-other-api"),
			Labels:    containerLabels(otherRef, "api"),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "api", Image: "example.test/api:1"}},
				},
			},
		},
		Status: appsv1.DeploymentStatus{ReadyReplicas: 1},
	}
	shopCron := batchv1.CronJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "nightly",
			Namespace: shopNSName,
			UID:       types.UID("cj-shop-nightly"),
			Labels:    cronLabels(shopRef, "nightly"),
		},
		Spec: batchv1.CronJobSpec{
			JobTemplate: batchv1.JobTemplateSpec{
				Spec: batchv1.JobSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{Name: "nightly", Image: "example.test/cron:1"}},
						},
					},
				},
			},
		},
	}
	shopIng := networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "site",
			Namespace: shopNSName,
			Labels:    appLabels(shopRef),
		},
		Spec: networkingv1.IngressSpec{
			Rules: []networkingv1.IngressRule{
				{Host: "shop.example.test"},
				{Host: "a.shop.example.test"},
			},
		},
	}
	otherIng := networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "api",
			Namespace: otherNSName,
			Labels:    appLabels(otherRef),
		},
		Spec: networkingv1.IngressSpec{
			Rules: []networkingv1.IngressRule{{Host: "other.example.test"}},
		},
	}
	dataPVC := corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "data",
			Namespace: shopNSName,
			Labels:    appLabels(shopRef),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: ptr.To("block-volumes"),
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
			},
		},
	}
	retainedPVC := corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "retained",
			Namespace: shopNSName,
			Labels:    appLabels(shopRef),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: ptr.To(localStorageClass),
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
	}
	now := metav1.Now()
	deletingPVC := corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "going",
			Namespace:         shopNSName,
			Labels:            appLabels(shopRef),
			DeletionTimestamp: &now,
		},
	}

	var mu sync.Mutex
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.Method+" "+r.URL.Path)
		mu.Unlock()

		switch r.URL.Path {
		case "/api/v1/namespaces":
			writeK8sJSON(w, http.StatusOK, corev1.NamespaceList{Items: []corev1.Namespace{shopNS, otherNS}})
		case "/api/v1/namespaces/" + shopNSName:
			writeK8sJSON(w, http.StatusOK, shopNS)
		case "/api/v1/configmaps":
			writeK8sJSON(w, http.StatusOK, corev1.ConfigMapList{Items: []corev1.ConfigMap{shopRecord, otherRecord}})
		case "/api/v1/namespaces/" + shopNSName + "/configmaps/" + appStateName:
			writeK8sJSON(w, http.StatusOK, shopRecord)
		case "/apis/apps/v1/deployments":
			writeK8sJSON(w, http.StatusOK, appsv1.DeploymentList{Items: []appsv1.Deployment{shopDep, otherDep}})
		case "/apis/apps/v1/namespaces/" + shopNSName + "/deployments":
			writeK8sJSON(w, http.StatusOK, appsv1.DeploymentList{Items: []appsv1.Deployment{shopDep}})
		case "/apis/apps/v1/replicasets", "/apis/apps/v1/namespaces/" + shopNSName + "/replicasets":
			writeK8sJSON(w, http.StatusOK, appsv1.ReplicaSetList{})
		case "/apis/apps/v1/statefulsets", "/apis/apps/v1/namespaces/" + shopNSName + "/statefulsets":
			writeK8sJSON(w, http.StatusOK, appsv1.StatefulSetList{})
		case "/apis/apps/v1/daemonsets", "/apis/apps/v1/namespaces/" + shopNSName + "/daemonsets":
			writeK8sJSON(w, http.StatusOK, appsv1.DaemonSetList{})
		case "/apis/batch/v1/cronjobs":
			writeK8sJSON(w, http.StatusOK, batchv1.CronJobList{Items: []batchv1.CronJob{shopCron}})
		case "/apis/batch/v1/namespaces/" + shopNSName + "/cronjobs":
			writeK8sJSON(w, http.StatusOK, batchv1.CronJobList{Items: []batchv1.CronJob{shopCron}})
		case "/apis/batch/v1/jobs", "/apis/batch/v1/namespaces/" + shopNSName + "/jobs":
			writeK8sJSON(w, http.StatusOK, batchv1.JobList{})
		case "/api/v1/replicationcontrollers", "/api/v1/namespaces/" + shopNSName + "/replicationcontrollers":
			writeK8sJSON(w, http.StatusOK, corev1.ReplicationControllerList{})
		case "/apis/networking.k8s.io/v1/ingresses":
			writeK8sJSON(w, http.StatusOK, networkingv1.IngressList{Items: []networkingv1.Ingress{shopIng, otherIng}})
		case "/apis/networking.k8s.io/v1/namespaces/" + shopNSName + "/ingresses":
			writeK8sJSON(w, http.StatusOK, networkingv1.IngressList{Items: []networkingv1.Ingress{shopIng}})
		case "/api/v1/persistentvolumeclaims":
			writeK8sJSON(w, http.StatusOK, corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{dataPVC, retainedPVC, deletingPVC}})
		case "/api/v1/namespaces/" + shopNSName + "/persistentvolumeclaims":
			writeK8sJSON(w, http.StatusOK, corev1.PersistentVolumeClaimList{Items: []corev1.PersistentVolumeClaim{dataPVC, retainedPVC, deletingPVC}})
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			writeK8sStatus(w, apierrors.NewNotFound(schema.GroupResource{}, "").Status())
		}
	}))
	defer srv.Close()

	b, err := New(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	got, err := b.App(t.Context(), shopRef)
	if err != nil {
		t.Fatalf("App: %v", err)
	}
	mu.Lock()
	appPaths := slices.Clone(paths)
	paths = nil
	mu.Unlock()

	for _, p := range appPaths {
		if strings.Contains(p, otherNSName) {
			t.Errorf("App touched unrelated namespace: %s", p)
		}
		if !strings.Contains(p, "/namespaces/"+shopNSName) {
			t.Errorf("App made non-namespace-scoped request: %s", p)
		}
	}

	all, err := b.Apps(t.Context())
	if err != nil {
		t.Fatalf("Apps: %v", err)
	}
	idx := slices.IndexFunc(all, func(a model.AppState) bool { return a.Ref() == shopRef })
	if idx < 0 {
		t.Fatalf("Apps missing %s: %+v", shopRef, all)
	}
	if !reflect.DeepEqual(got, all[idx]) {
		t.Errorf("App =\n%+v\nwant same as Apps:\n%+v", got, all[idx])
	}
	wantSpecs := []model.VolumeSpec{
		{Name: "data", Storage: "block-volumes", SizeRaw: "10Gi", SizeBytes: 10 << 30},
		{Name: "retained", Storage: "local", SizeRaw: "1Gi", SizeBytes: 1 << 30},
	}
	if !slices.Equal(got.VolumeSpecs, wantSpecs) {
		t.Errorf("VolumeSpecs = %+v, want %+v", got.VolumeSpecs, wantSpecs)
	}
	if !slices.Equal(got.Volumes, []string{"data", "retained"}) {
		t.Errorf("Volumes = %v, want [data retained]", got.Volumes)
	}
	if !slices.Equal(got.Hosts, []string{"a.shop.example.test", "shop.example.test"}) {
		t.Errorf("Hosts = %v", got.Hosts)
	}
}

func TestAppMissingMismatchedReservedOrMalformedMakesMinimalRequests(t *testing.T) {
	t.Parallel()
	collidingOwner := model.AppRef{Project: "acme-eu", Environment: "prod", Name: "web"}
	collidingQuery := model.AppRef{Project: "acme", Environment: "eu-prod", Name: "web"}
	collidingNS := namespaceOf(collidingOwner)

	var mu sync.Mutex
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.Method+" "+r.URL.Path)
		mu.Unlock()
		switch r.URL.Path {
		case "/api/v1/namespaces/" + collidingNS:
			writeK8sJSON(w, http.StatusOK, corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{
					Name:   collidingNS,
					Labels: appLabels(collidingOwner),
				},
			})
		default:
			writeK8sStatus(w, apierrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, "").Status())
		}
	}))
	defer srv.Close()

	b, err := New(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	reset := func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := slices.Clone(paths)
		paths = nil
		return out
	}

	for _, ref := range []model.AppRef{
		{},
		{Project: "", Environment: "prod", Name: "web"},
		{Project: "acme", Environment: "", Name: "web"},
		{Project: "acme", Environment: "prod", Name: ""},
		{Project: "moostack", Environment: "system", Name: "web"},
		{Project: "moostack-system", Environment: "prod", Name: "web"},
		{Project: "kube", Environment: "system", Name: "web"},
		{Project: "../kube", Environment: "system", Name: "web"},
		{Project: "acme", Environment: "prod", Name: "web%20"},
		{Project: "acme", Environment: "prod", Name: "web\n"},
		{Project: "acme", Environment: "prod", Name: "web\r\n"},
		{Project: "acme", Environment: "prod", Name: "web\x00"},
		{Project: "acme", Environment: "prod", Name: "web\x1b[31m"},
		{Project: "acme", Environment: "prod", Name: "web?watch=true"},
		{Project: "acme", Environment: "prod", Name: "web#frag"},
		{Project: "ACME", Environment: "prod", Name: "web"},
		{Project: ".", Environment: ".", Name: "."},
		{Project: "..", Environment: "..", Name: ".."},
		{Project: "acme", Environment: "prod", Name: "web 1"},
		{Project: "acme", Environment: "prod", Name: `web\1`},
		{Project: "-acme", Environment: "prod", Name: "web"},
		{Project: "acme", Environment: "prod", Name: "web-"},
		{Project: "acme", Environment: "prod", Name: strings.Repeat("a", 60)},
		{Project: "acme", Environment: "prod", Name: strings.Repeat("a", 10000)},
	} {
		if _, err := b.App(t.Context(), ref); !errors.Is(err, orchestrator.ErrNoApp) {
			t.Errorf("App(%+v) = %v, want ErrNoApp", ref, err)
		}
		if got := reset(); len(got) != 0 {
			t.Errorf("App(%+v) made requests %v, want 0", ref, got)
		}
	}

	if _, err := b.App(t.Context(), model.AppRef{Project: "acme", Environment: "main", Name: "absent"}); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Fatalf("App(absent) = %v, want ErrNoApp", err)
	}
	if got := reset(); !slices.Equal(got, []string{"GET /api/v1/namespaces/acme-main-absent"}) {
		t.Errorf("App(absent) requests = %v, want single namespace Get", got)
	}

	if _, err := b.App(t.Context(), collidingQuery); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Fatalf("App(colliding) = %v, want ErrNoApp", err)
	}
	if got := reset(); !slices.Equal(got, []string{"GET /api/v1/namespaces/" + collidingNS}) {
		t.Errorf("App(colliding) requests = %v, want single namespace Get", got)
	}
}

func TestAppHandlesMissingAppStateFailsClosedOnPVCForbiddenAndHonorsCancelCause(t *testing.T) {
	t.Parallel()
	appRef := model.AppRef{Project: "acme", Environment: "main", Name: "shop"}
	nsName := namespaceOf(appRef)
	now := metav1.Now()

	t.Run("missing app-state in terminating namespace succeeds", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v1/namespaces/" + nsName:
				writeK8sJSON(w, http.StatusOK, corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{
						Name:              nsName,
						Labels:            appLabels(appRef),
						DeletionTimestamp: &now,
					},
				})
			case "/api/v1/namespaces/" + nsName + "/configmaps/" + appStateName:
				writeK8sStatus(w, apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, appStateName).Status())
			default:
				writeK8sJSON(w, http.StatusOK, metav1.List{})
			}
		}))
		defer srv.Close()

		b, err := New(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		got, err := b.App(t.Context(), appRef)
		if err != nil {
			t.Fatalf("App(missing app-state): %v", err)
		}
		if got.Ref() != appRef {
			t.Errorf("App.Ref() = %s, want %s", got.Ref(), appRef)
		}
	})

	t.Run("fails closed on PVC forbidden and app-state error", func(t *testing.T) {
		t.Parallel()
		for name, failPath := range map[string]struct {
			path    string
			status  metav1.Status
			wantSub string
		}{
			"app-state internal error": {
				path:    "/api/v1/namespaces/" + nsName + "/configmaps/" + appStateName,
				status:  apierrors.NewInternalError(errors.New("boom")).Status(),
				wantSub: "reading shop's state",
			},
			"pvc forbidden": {
				path:    "/api/v1/namespaces/" + nsName + "/persistentvolumeclaims",
				status:  apierrors.NewForbidden(schema.GroupResource{Resource: "persistentvolumeclaims"}, "", errors.New("denied")).Status(),
				wantSub: "listing shop's volumes",
			},
			"ingress error": {
				path:    "/apis/networking.k8s.io/v1/namespaces/" + nsName + "/ingresses",
				status:  apierrors.NewInternalError(errors.New("boom")).Status(),
				wantSub: "listing shop's ingresses",
			},
		} {
			t.Run(name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == failPath.path {
						writeK8sStatus(w, failPath.status)
						return
					}
					switch r.URL.Path {
					case "/api/v1/namespaces/" + nsName:
						writeK8sJSON(w, http.StatusOK, corev1.Namespace{
							ObjectMeta: metav1.ObjectMeta{Name: nsName, Labels: appLabels(appRef)},
						})
					case "/api/v1/namespaces/" + nsName + "/configmaps/" + appStateName:
						writeK8sStatus(w, apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, appStateName).Status())
					default:
						writeK8sJSON(w, http.StatusOK, metav1.List{})
					}
				}))
				defer srv.Close()

				b, err := New(&rest.Config{Host: srv.URL})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := b.App(t.Context(), appRef); err == nil || !strings.Contains(err.Error(), failPath.wantSub) {
					t.Errorf("App = %v, want error containing %q", err, failPath.wantSub)
				}
			})
		}
	})

	t.Run("ended context before and mid-request fails with cause", func(t *testing.T) {
		t.Parallel()
		cause := errors.New("lock lost")
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(cause)

		b, err := New(&rest.Config{Host: "http://127.0.0.1:1"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.App(ctx, appRef); !errors.Is(err, cause) {
			t.Fatalf("App(ended ctx) = %v, want %v", err, cause)
		}

		ctx2, cancel2 := context.WithCancelCause(t.Context())
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/namespaces/"+nsName {
				writeK8sJSON(w, http.StatusOK, corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{Name: nsName, Labels: appLabels(appRef)},
				})
				cancel2(cause)
				return
			}
			writeK8sJSON(w, http.StatusOK, metav1.List{})
		}))
		defer srv.Close()

		b2, err := New(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b2.App(ctx2, appRef); !errors.Is(err, cause) {
			t.Fatalf("App(mid-request cancel) = %v, want %v", err, cause)
		}

		for cutAt := 1; cutAt <= 11; cutAt++ {
			var reqs int
			ctxN, cancelN := context.WithCancelCause(t.Context())
			srvN := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				reqs++
				if reqs == cutAt {
					cancelN(cause)
				}
				switch r.URL.Path {
				case "/api/v1/namespaces/" + nsName:
					writeK8sJSON(w, http.StatusOK, corev1.Namespace{
						ObjectMeta: metav1.ObjectMeta{Name: nsName, Labels: appLabels(appRef)},
					})
				case "/api/v1/namespaces/" + nsName + "/configmaps/" + appStateName:
					writeK8sJSON(w, http.StatusOK, corev1.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: nsName, Labels: appLabels(appRef)},
					})
				default:
					writeK8sJSON(w, http.StatusOK, metav1.List{})
				}
			}))
			bN, err := New(&rest.Config{Host: srvN.URL})
			if err != nil {
				srvN.Close()
				t.Fatal(err)
			}
			_, err = bN.App(ctxN, appRef)
			srvN.Close()
			if !errors.Is(err, cause) {
				t.Errorf("App cut at request %d = %v, want %v", cutAt, err, cause)
			}
		}

		deadlineCtx, cancelDL := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancelDL()
		if _, err := b.App(deadlineCtx, appRef); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("App(expired deadline) = %v, want DeadlineExceeded", err)
		}
	})

	t.Run("all workload error paths and nil host connect error fail cleanly", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			path    string
			wantSub string
		}{
			{"/apis/apps/v1/namespaces/" + nsName + "/deployments", "listing the deployments"},
			{"/apis/apps/v1/namespaces/" + nsName + "/replicasets", "listing the replicasets"},
			{"/apis/apps/v1/namespaces/" + nsName + "/statefulsets", "listing the statefulsets"},
			{"/apis/apps/v1/namespaces/" + nsName + "/daemonsets", "listing the daemonsets"},
			{"/apis/batch/v1/namespaces/" + nsName + "/cronjobs", "listing the cronjobs"},
			{"/apis/batch/v1/namespaces/" + nsName + "/jobs", "listing the jobs"},
			{"/api/v1/namespaces/" + nsName + "/replicationcontrollers", "listing the replicationcontrollers"},
		} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == tc.path {
					writeK8sStatus(w, apierrors.NewInternalError(errors.New("boom")).Status())
					return
				}
				switch r.URL.Path {
				case "/api/v1/namespaces/" + nsName:
					writeK8sJSON(w, http.StatusOK, corev1.Namespace{
						ObjectMeta: metav1.ObjectMeta{Name: nsName, Labels: appLabels(appRef)},
					})
				case "/api/v1/namespaces/" + nsName + "/configmaps/" + appStateName:
					writeK8sStatus(w, apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, appStateName).Status())
				default:
					writeK8sJSON(w, http.StatusOK, metav1.List{})
				}
			}))
			b, err := New(&rest.Config{Host: srv.URL})
			if err != nil {
				srv.Close()
				t.Fatal(err)
			}
			_, err = b.App(t.Context(), appRef)
			srv.Close()
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("App failing at %s = %v, want %q", tc.path, err, tc.wantSub)
			}
		}

		nilHostBackend := &Backend{}
		if _, err := nilHostBackend.App(t.Context(), appRef); err == nil {
			t.Error("App with nil host succeeded, want error")
		}
	})
}

func TestAssembleAppStatesBoundariesAndConcurrentAppReads(t *testing.T) {
	t.Parallel()
	if got := assembleAppStates(nil, nil, workloads{}, nil, nil); len(got) != 0 {
		t.Fatalf("assembleAppStates(empty) = %+v, want empty", got)
	}

	appRef := model.AppRef{Project: "acme", Environment: "main", Name: "shop"}
	nsName := namespaceOf(appRef)
	spaces := map[string]appSpace{nsName: {ref: appRef}}

	parentDepUID := types.UID("uid-dep")
	parentRSUID := types.UID("uid-rs")
	dep := appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: nsName, UID: parentDepUID, Labels: appLabels(appRef)},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "img/web:1"}}}},
		},
		Status: appsv1.DeploymentStatus{ReadyReplicas: 1},
	}
	foreignDep := appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "stranger", Namespace: nsName, UID: types.UID("uid-foreign")},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(3)),
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "stranger", Image: "img/stranger:1"}}}},
		},
		Status: appsv1.DeploymentStatus{ReadyReplicas: 3},
	}
	rs := appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "web-rs",
			Namespace:       nsName,
			UID:             parentRSUID,
			OwnerReferences: []metav1.OwnerReference{{UID: parentDepUID, Controller: ptr.To(true)}},
		},
	}
	sts := appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: nsName, UID: types.UID("uid-sts"), Labels: appLabels(appRef)},
		Spec: appsv1.StatefulSetSpec{
			Replicas:             ptr.To(int32(1)),
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{ObjectMeta: metav1.ObjectMeta{Name: "pgdata"}}},
			Template:             corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "db", Image: "img/db:1"}}}},
		},
		Status: appsv1.StatefulSetStatus{ReadyReplicas: 1},
	}
	ds := appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Name: "agent", Namespace: nsName, UID: types.UID("uid-ds"), Labels: appLabels(appRef)},
		Spec: appsv1.DaemonSetSpec{
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "agent", Image: "img/agent:1"}}}},
		},
		Status: appsv1.DaemonSetStatus{DesiredNumberScheduled: 2, NumberReady: 1},
	}
	w := workloads{
		controllers: controllers{
			parentDepUID: &dep,
			parentRSUID:  &rs,
			sts.UID:      &sts,
			ds.UID:       &ds,
		},
		deployments:  []appsv1.Deployment{dep, foreignDep},
		statefulSets: []appsv1.StatefulSet{sts},
		daemonSets:   []appsv1.DaemonSet{ds},
	}
	records := []corev1.ConfigMap{
		{ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: nsName, Labels: map[string]string{appLabel: "other"}}, Data: map[string]string{"objects": "PersistentVolumeClaim/wrong-label\n"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "not-app-state", Namespace: nsName, Labels: appLabels(appRef)}, Data: map[string]string{"objects": "PersistentVolumeClaim/wrong-name\n"}},
	}
	ingresses := []networkingv1.Ingress{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "chain",
				Namespace:       nsName,
				OwnerReferences: []metav1.OwnerReference{{UID: parentRSUID, Controller: ptr.To(true)}},
			},
			Spec: networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "chain.example.test"}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: nsName},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: "foreign.example.test"}}},
		},
	}
	pvcs := []corev1.PersistentVolumeClaim{
		{ObjectMeta: metav1.ObjectMeta{Name: "unowned", Namespace: nsName}},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "explicit-empty", Namespace: nsName, Labels: appLabels(appRef)},
			Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: ptr.To("")},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "beta-sc",
				Namespace:   nsName,
				Labels:      appLabels(appRef),
				Annotations: map[string]string{betaStorageClassAnnotation: "fast-ssd"},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("5Gi")},
				},
			},
		},
	}

	got := assembleAppStates(spaces, records, w, ingresses, pvcs)
	if len(got) != 1 {
		t.Fatalf("len(assembleAppStates) = %d, want 1", len(got))
	}
	s := got[0]
	if s.Want != 4 || s.Ready != 3 {
		t.Errorf("Want/Ready = %d/%d, want 4/3", s.Want, s.Ready)
	}
	if !slices.Equal(s.Containers, []string{"agent", "db", "web"}) {
		t.Errorf("Containers = %v, want [agent db web]", s.Containers)
	}
	if !slices.Equal(s.Hosts, []string{"chain.example.test"}) {
		t.Errorf("Hosts = %v, want [chain.example.test]", s.Hosts)
	}
	if !slices.Equal(s.Volumes, []string{"beta-sc", "explicit-empty", "pgdata"}) {
		t.Errorf("Volumes = %v, want [beta-sc explicit-empty pgdata]", s.Volumes)
	}
	wantSpecs := []model.VolumeSpec{
		{Name: "beta-sc", Storage: "fast-ssd", SizeRaw: "5Gi", SizeBytes: 5 << 30},
		{Name: "explicit-empty", Storage: ""},
	}
	if !slices.Equal(s.VolumeSpecs, wantSpecs) {
		t.Errorf("VolumeSpecs = %+v, want %+v", s.VolumeSpecs, wantSpecs)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/namespaces/" + nsName:
			writeK8sJSON(w, http.StatusOK, corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{Name: nsName, Labels: appLabels(appRef)},
			})
		case "/api/v1/namespaces/" + nsName + "/configmaps/" + appStateName:
			writeK8sStatus(w, apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, appStateName).Status())
		default:
			writeK8sJSON(w, http.StatusOK, metav1.List{})
		}
	}))
	defer srv.Close()

	b, err := New(&rest.Config{Host: srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 10 {
				if st, err := b.App(t.Context(), appRef); err != nil || st.Ref() != appRef {
					t.Errorf("concurrent App = %+v, %v", st, err)
				}
			}
		})
	}
	wg.Wait()
}

func BenchmarkAppVsApps100(b *testing.B) {
	const totalApps = 100
	nsList := make([]corev1.Namespace, totalApps)
	depList := make([]appsv1.Deployment, totalApps)
	ingList := make([]networkingv1.Ingress, totalApps)
	pvcList := make([]corev1.PersistentVolumeClaim, totalApps)
	cmList := make([]corev1.ConfigMap, totalApps)
	targetRef := model.AppRef{Project: "acme", Environment: "main", Name: "app-0"}
	targetNS := namespaceOf(targetRef)

	for i := range totalApps {
		ref := model.AppRef{Project: "acme", Environment: "main", Name: fmt.Sprintf("app-%d", i)}
		ns := namespaceOf(ref)
		nsList[i] = corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: appLabels(ref)}}
		cmList[i] = corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: appStateName, Namespace: ns, Labels: appLabels(ref)}, Data: map[string]string{"objects": "Deployment.apps/web\n"}}
		depList[i] = appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns, UID: types.UID(ns), Labels: containerLabels(ref, "web")},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr.To(int32(1)),
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "img/web:1"}}}},
			},
			Status: appsv1.DeploymentStatus{ReadyReplicas: 1},
		}
		ingList[i] = networkingv1.Ingress{
			ObjectMeta: metav1.ObjectMeta{Name: "site", Namespace: ns, Labels: appLabels(ref)},
			Spec:       networkingv1.IngressSpec{Rules: []networkingv1.IngressRule{{Host: ref.Name + ".example.test"}}},
		}
		pvcList[i] = corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: ns, Labels: appLabels(ref)},
			Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: ptr.To(localStorageClass)},
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/namespaces":
			writeK8sJSON(w, http.StatusOK, corev1.NamespaceList{Items: nsList})
		case "/api/v1/namespaces/" + targetNS:
			writeK8sJSON(w, http.StatusOK, nsList[0])
		case "/api/v1/configmaps":
			writeK8sJSON(w, http.StatusOK, corev1.ConfigMapList{Items: cmList})
		case "/api/v1/namespaces/" + targetNS + "/configmaps/" + appStateName:
			writeK8sJSON(w, http.StatusOK, cmList[0])
		case "/apis/apps/v1/deployments":
			writeK8sJSON(w, http.StatusOK, appsv1.DeploymentList{Items: depList})
		case "/apis/apps/v1/namespaces/" + targetNS + "/deployments":
			writeK8sJSON(w, http.StatusOK, appsv1.DeploymentList{Items: depList[:1]})
		case "/apis/networking.k8s.io/v1/ingresses":
			writeK8sJSON(w, http.StatusOK, networkingv1.IngressList{Items: ingList})
		case "/apis/networking.k8s.io/v1/namespaces/" + targetNS + "/ingresses":
			writeK8sJSON(w, http.StatusOK, networkingv1.IngressList{Items: ingList[:1]})
		case "/api/v1/persistentvolumeclaims":
			writeK8sJSON(w, http.StatusOK, corev1.PersistentVolumeClaimList{Items: pvcList})
		case "/api/v1/namespaces/" + targetNS + "/persistentvolumeclaims":
			writeK8sJSON(w, http.StatusOK, corev1.PersistentVolumeClaimList{Items: pvcList[:1]})
		default:
			writeK8sJSON(w, http.StatusOK, metav1.List{})
		}
	}))
	defer srv.Close()

	backend, err := New(&rest.Config{Host: srv.URL, QPS: -1})
	if err != nil {
		b.Fatal(err)
	}
	b.Run("App_single", func(b *testing.B) {
		for b.Loop() {
			if _, err := backend.App(b.Context(), targetRef); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Apps_all100", func(b *testing.B) {
		for b.Loop() {
			if _, err := backend.Apps(b.Context()); err != nil {
				b.Fatal(err)
			}
		}
	})
}
