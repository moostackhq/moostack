package k3s

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"io/fs"
	"math/big"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func resourceToListKind(resource string) string {
	switch resource {
	case "persistentvolumes":
		return "PersistentVolumeList"
	case "persistentvolumeclaims":
		return "PersistentVolumeClaimList"
	case "pods":
		return "PodList"
	case "secrets":
		return "SecretList"
	case "configmaps":
		return "ConfigMapList"
	case "deployments":
		return "DeploymentList"
	case "daemonsets":
		return "DaemonSetList"
	case "storageclasses":
		return "StorageClassList"
	case "csidrivers":
		return "CSIDriverList"
	case "volumeattachments":
		return "VolumeAttachmentList"
	default:
		return "List"
	}
}

func parseSimpleSelector(raw string) map[string]string {
	if raw == "" {
		return nil
	}
	out := map[string]string{}
	for _, part := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(part, "=")
		if ok && k != "" {
			out[k] = v
		}
	}
	return out
}

func matchesSimpleSelector(labels, sel map[string]string) bool {
	for k, v := range sel {
		if labels[k] != v {
			return false
		}
	}
	return true
}

func testStorageCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-hcloud-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func makeHCloudCSIReadyHook(s *fakeClusterServer) {
	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if obj == nil {
			return 0, nil, false
		}
		switch key {
		case fakeObjKey("apps", "deployments", hcloudCSINamespace, hcloudControllerName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration": cp.GetGeneration(),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"availableReplicas":  int64(1),
			}
			return 200, cp.Object, true
		case fakeObjKey("apps", "daemonsets", hcloudCSINamespace, hcloudNodeName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration":     cp.GetGeneration(),
				"desiredNumberScheduled": int64(2),
				"updatedNumberScheduled": int64(2),
				"numberReady":            int64(2),
			}
			return 200, cp.Object, true
		}
		return 0, nil, false
	}
}

func TestReconcileStorageHetznerEnableRotateUpdateAndClusterState(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	makeHCloudCSIReadyHook(s)

	const tok1 = "abc"
	const tok1HashLiteral = "ba7816bf8f01cfea"
	const tok2 = "hc_token_beta_secret_2222"
	hash2 := model.StorageSecretHash(tok2)
	caPEM := testStorageCA(t)

	var steps []orchestrator.Progress
	cfg := model.StorageConfig{
		Default: "hetzner",
		Backends: []model.StorageBackend{
			{Name: "local"},
			{
				Name:        "hetzner",
				FS:          "ext4",
				Endpoint:    "https://10.0.2.2:8443/v1",
				CA:          caPEM,
				Credentials: map[string]string{"token": tok1},
				Version:     testHCloudCSIVersion,
			},
		},
	}
	if err := b.ReconcileStorage(t.Context(), cfg, func(p orchestrator.Progress) {
		steps = append(steps, p)
	}); err != nil {
		t.Fatalf("ReconcileStorage(enable): %v", err)
	}

	if !slices.ContainsFunc(steps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.Applying }) {
		t.Errorf("missing Applying step: %+v", steps)
	}
	if !slices.ContainsFunc(steps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.WaitingForReady && p.Item == hcloudControllerName && p.Outcome == orchestrator.Done }) {
		t.Errorf("missing controller ready event: %+v", steps)
	}
	if !slices.ContainsFunc(steps, func(p orchestrator.Progress) bool { return p.Step == orchestrator.WaitingForReady && p.Item == hcloudNodeName && p.Outcome == orchestrator.Done }) {
		t.Errorf("missing node daemonset ready event: %+v", steps)
	}

	sc := s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", hcloudStorageClass))
	if sc == nil {
		t.Fatal("StorageClass/hcloud-volumes not created")
	}
	if _, hasDefault := sc.GetAnnotations()["storageclass.kubernetes.io/is-default-class"]; hasDefault {
		t.Errorf("StorageClass/hcloud-volumes must not set is-default-class: %v", sc.GetAnnotations())
	}
	if got, _, _ := unstructured.NestedString(sc.Object, "provisioner"); got != hcloudCSIDriverName {
		t.Errorf("provisioner = %q, want %q", got, hcloudCSIDriverName)
	}
	if got, _, _ := unstructured.NestedString(sc.Object, "volumeBindingMode"); got != "WaitForFirstConsumer" {
		t.Errorf("volumeBindingMode = %q, want WaitForFirstConsumer", got)
	}
	if got, _, _ := unstructured.NestedBool(sc.Object, "allowVolumeExpansion"); !got {
		t.Error("allowVolumeExpansion = false, want true")
	}
	if got, _, _ := unstructured.NestedString(sc.Object, "reclaimPolicy"); got != "Delete" {
		t.Errorf("reclaimPolicy = %q, want Delete", got)
	}
	if got, _, _ := unstructured.NestedString(sc.Object, "parameters", "fsType"); got != "ext4" {
		t.Errorf("fsType = %q, want ext4", got)
	}

	sec := s.get(fakeObjKey("", "secrets", hcloudCSINamespace, hcloudSecretName))
	if sec == nil {
		t.Fatal("Secret/hcloud-csi-token not created")
	}
	if sec.GetAnnotations()[secretHashAnnotation] != tok1HashLiteral {
		t.Errorf("Secret secret-hash = %q, want %q", sec.GetAnnotations()[secretHashAnnotation], tok1HashLiteral)
	}
	tokB64, _, _ := unstructured.NestedString(sec.Object, "data", "token")
	rawTok, err := base64.StdEncoding.DecodeString(tokB64)
	if err != nil || string(rawTok) != tok1 {
		t.Errorf("Secret token = %q (err=%v), want %q", rawTok, err, tok1)
	}

	dep := s.get(fakeObjKey("apps", "deployments", hcloudCSINamespace, hcloudControllerName))
	if dep == nil {
		t.Fatal("Deployment/hcloud-csi-controller not created")
	}
	depJSON, _ := json.Marshal(dep.Object)
	for _, wantImg := range []string{hcloudDriverImage(testHCloudCSIVersion), hcloudAttacherImage, hcloudResizerImage, hcloudProvisionerImage, hcloudLivenessProbeImage} {
		if !strings.Contains(string(depJSON), wantImg) {
			t.Errorf("controller deployment missing image %q", wantImg)
		}
	}
	if got, _, _ := unstructured.NestedString(dep.Object, "spec", "template", "metadata", "annotations", secretHashAnnotation); got != tok1HashLiteral {
		t.Errorf("controller pod template secret-hash = %q, want %q", got, tok1HashLiteral)
	}
	if !strings.Contains(string(depJSON), `"HCLOUD_ENDPOINT"`) || !strings.Contains(string(depJSON), `"SSL_CERT_FILE"`) {
		t.Errorf("controller deployment missing HCLOUD_ENDPOINT or SSL_CERT_FILE")
	}
	if s.get(fakeObjKey("", "configmaps", hcloudCSINamespace, hcloudCAConfigMapName)) == nil {
		t.Fatal("ConfigMap/hcloud-csi-ca not created")
	}

	ds := s.get(fakeObjKey("apps", "daemonsets", hcloudCSINamespace, hcloudNodeName))
	if ds == nil {
		t.Fatal("DaemonSet/hcloud-csi-node not created")
	}
	dsJSON, _ := json.Marshal(ds.Object)
	for _, wantImg := range []string{hcloudDriverImage(testHCloudCSIVersion), hcloudRegistrarImage, hcloudLivenessProbeImage} {
		if !strings.Contains(string(dsJSON), wantImg) {
			t.Errorf("node daemonset missing image %q", wantImg)
		}
	}

	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState: %v", err)
	}
	hi := slices.IndexFunc(st.Storage, func(x model.StorageState) bool { return x.Name == "hetzner" })
	if hi < 0 {
		t.Fatalf("ClusterState.Storage missing hetzner: %+v", st.Storage)
	}
	hs := st.Storage[hi]
	if !hs.Ready || hs.FS != "ext4" || hs.Endpoint != "https://10.0.2.2:8443/v1" || hs.CA != caPEM || hs.SecretHash != tok1HashLiteral || hs.Version != testHCloudCSIVersion {
		t.Errorf("ClusterState hetzner = %+v, want Ready=true FS=ext4 Endpoint=https://10.0.2.2:8443/v1 SecretHash=%s Version=%s", hs, tok1HashLiteral, testHCloudCSIVersion)
	}

	if err := b.ReconcileStorage(t.Context(), cfg, nil); err != nil {
		t.Fatalf("idempotent re-apply: %v", err)
	}
	if len(s.deletes()) != 0 {
		t.Errorf("idempotent re-apply deleted objects: %v", s.deletes())
	}

	cfg2 := model.StorageConfig{
		Default: "hetzner",
		Backends: []model.StorageBackend{
			{Name: "local"},
			{
				Name:        "hetzner",
				FS:          "xfs",
				Endpoint:    "https://10.0.2.2:8443/v1",
				SecretHash:  hash2,
				Credentials: map[string]string{"token": tok2},
				Version:     testHCloudCSIVersion,
			},
		},
	}
	if err := b.ReconcileStorage(t.Context(), cfg2, nil); err != nil {
		t.Fatalf("ReconcileStorage(rotate+xfs): %v", err)
	}
	sc2 := s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", hcloudStorageClass))
	if got, _, _ := unstructured.NestedString(sc2.Object, "parameters", "fsType"); got != "xfs" {
		t.Errorf("updated StorageClass fsType = %q, want xfs", got)
	}
	if s.get(fakeObjKey("", "configmaps", hcloudCSINamespace, hcloudCAConfigMapName)) != nil {
		t.Error("ConfigMap/hcloud-csi-ca was not pruned when CA was removed")
	}
	dep2 := s.get(fakeObjKey("apps", "deployments", hcloudCSINamespace, hcloudControllerName))
	if got, _, _ := unstructured.NestedString(dep2.Object, "spec", "template", "metadata", "annotations", secretHashAnnotation); got != hash2 {
		t.Errorf("rotated controller pod template secret-hash = %q, want %q", got, hash2)
	}
	st2, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState after rotation: %v", err)
	}
	hi2 := slices.IndexFunc(st2.Storage, func(x model.StorageState) bool { return x.Name == "hetzner" })
	if hi2 < 0 || !st2.Storage[hi2].Ready || st2.Storage[hi2].SecretHash != hash2 || st2.Storage[hi2].FS != "xfs" || st2.Storage[hi2].CA != "" {
		t.Errorf("ClusterState after rotation = %+v", st2.Storage)
	}
}

func TestReconcileStorageRefusesInvalidHCloudCSIVersion(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	for name, ver := range map[string]string{
		"empty": "",
		"plus":  "v2.25.0+bad",
		"shell": "v2.25.0;id",
	} {
		err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default: "local",
			Backends: []model.StorageBackend{
				{Name: "local"},
				{
					Name:        "hetzner",
					FS:          "ext4",
					Credentials: map[string]string{"token": "tok"},
					Version:     ver,
				},
			},
		}, nil)
		if err == nil {
			t.Errorf("%s: ReconcileStorage succeeded, want refusal for invalid version", name)
		}
	}
	if len(s.keys()) != 0 {
		t.Errorf("refused ReconcileStorage created objects: %v", s.keys())
	}
}

func TestReconcileStorageHetznerCrashLoopFailsFastWithoutTokenLeak(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	const secretTok = "hc_bad_revoked_token_99999"
	hash := model.StorageSecretHash(secretTok)

	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if obj != nil && key == fakeObjKey("apps", "deployments", hcloudCSINamespace, hcloudControllerName) {
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration": cp.GetGeneration(),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"availableReplicas":  int64(0),
			}
			return 200, cp.Object, true
		}
		return 0, nil, false
	}

	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":      "hcloud-csi-controller-bad",
			"namespace": hcloudCSINamespace,
			"labels":    storageLabels(partHCloudCSI, hcloudCSIStorageBackend, componentController),
			"annotations": map[string]any{
				secretHashAnnotation: hash,
			},
		},
		"status": map[string]any{
			"containerStatuses": []any{
				map[string]any{
					"name":         "hcloud-csi-driver",
					"restartCount": int64(2),
					"state": map[string]any{
						"waiting": map[string]any{
							"reason": "CrashLoopBackOff",
						},
					},
				},
			},
		},
	}})

	err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Backends: []model.StorageBackend{
			{
				Name:        "hetzner",
				FS:          "ext4",
				SecretHash:  hash,
				Credentials: map[string]string{"token": secretTok},
				Version:     testHCloudCSIVersion,
			},
		},
	}, nil)
	if err == nil {
		t.Fatal("ReconcileStorage succeeded when controller is crash-looping")
	}
	if !strings.Contains(err.Error(), "crash-looping") {
		t.Errorf("error = %q, want crash-looping message", err.Error())
	}
	if strings.Contains(err.Error(), secretTok) {
		t.Errorf("error leaked raw token: %q", err.Error())
	}
}

func TestReconcileStorageHetznerRemovalGuardsAndOrderedTeardown(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	makeHCloudCSIReadyHook(s)
	caPEM := testStorageCA(t)

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Backends: []model.StorageBackend{
			{
				Name:        "hetzner",
				FS:          "ext4",
				Endpoint:    "https://10.0.2.2:8443/v1",
				CA:          caPEM,
				Credentials: map[string]string{"token": "tok"},
				Version:     testHCloudCSIVersion,
			},
		},
	}, nil); err != nil {
		t.Fatalf("enable: %v", err)
	}

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:  "hetzner",
		Backends: []model.StorageBackend{{Name: "local"}},
	}, nil); err == nil || !strings.Contains(err.Error(), "default") {
		t.Fatalf("remove while default = %v, want default error", err)
	}

	pvcKey := fakeObjKey("", "persistentvolumeclaims", "acme-prod-web", "uploads")
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata": map[string]any{
			"name":      "uploads",
			"namespace": "acme-prod-web",
			"labels": map[string]any{
				projectLabel:     "acme",
				environmentLabel: "prod",
				appLabel:         "web",
			},
		},
		"spec": map[string]any{
			"storageClassName": hcloudStorageClass,
		},
	}})
	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState with PVC: %v", err)
	}
	hi := slices.IndexFunc(st.Storage, func(x model.StorageState) bool { return x.Name == "hetzner" })
	if hi < 0 || !slices.Equal(st.Storage[hi].InUseBy, []string{"acme/prod/web/uploads"}) {
		t.Fatalf("ClusterState InUseBy = %+v, want [acme/prod/web/uploads]", st.Storage)
	}

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:  "local",
		Backends: []model.StorageBackend{{Name: "local"}},
	}, nil); err == nil || !strings.Contains(err.Error(), "acme/prod/web/uploads") {
		t.Fatalf("remove while PVC in use = %v, want acme/prod/web/uploads error", err)
	}
	if len(s.deletes()) != 0 {
		t.Fatalf("refused removal deleted objects: %v", s.deletes())
	}

	s.mu.Lock()
	delete(s.objs, pvcKey)
	s.mu.Unlock()

	pvKey := fakeObjKey("", "persistentvolumes", "", "pvc-orphan")
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolume",
		"metadata":   map[string]any{"name": "pvc-orphan"},
		"spec": map[string]any{
			"csi": map[string]any{"driver": hcloudCSIDriverName, "volumeHandle": "12345"},
		},
	}})
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:  "local",
		Backends: []model.StorageBackend{{Name: "local"}},
	}, nil); err == nil || !strings.Contains(err.Error(), "pv/pvc-orphan") {
		t.Fatalf("remove while CSI PV exists = %v, want pv/pvc-orphan error", err)
	}
	s.mu.Lock()
	delete(s.objs, pvKey)
	s.mu.Unlock()

	ctrlPodKey := fakeObjKey("", "pods", hcloudCSINamespace, "hcloud-csi-controller-1")
	nodePodKey := fakeObjKey("", "pods", hcloudCSINamespace, "hcloud-csi-node-1")
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":      "hcloud-csi-controller-1",
			"namespace": hcloudCSINamespace,
			"labels":    storageLabels(partHCloudCSI, hcloudCSIStorageBackend, componentController),
		},
	}})
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":      "hcloud-csi-node-1",
			"namespace": hcloudCSINamespace,
			"labels":    storageLabels(partHCloudCSI, hcloudCSIStorageBackend, componentNode),
		},
	}})

	ctrlPolls := 0
	nodePolls := 0
	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == fakeObjKey("", "pods", hcloudCSINamespace, "") {
			if s.objs[fakeObjKey("apps", "deployments", hcloudCSINamespace, hcloudControllerName)] == nil && s.objs[ctrlPodKey] != nil {
				ctrlPolls++
				if ctrlPolls >= 2 {
					delete(s.objs, ctrlPodKey)
				}
			}
			if s.objs[fakeObjKey("apps", "daemonsets", hcloudCSINamespace, hcloudNodeName)] == nil && s.objs[nodePodKey] != nil {
				nodePolls++
				if nodePolls >= 2 {
					delete(s.objs, nodePodKey)
				}
			}
		}
		return 0, nil, false
	}
	s.onDelete = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == fakeObjKey("apps", "daemonsets", hcloudCSINamespace, hcloudNodeName) && s.objs[ctrlPodKey] != nil {
			t.Errorf("DaemonSet deleted while controller pod still existed")
		}
		if key == fakeObjKey("", "secrets", hcloudCSINamespace, hcloudSecretName) && s.objs[nodePodKey] != nil {
			t.Errorf("Secret deleted while node pod still existed")
		}
		return 0, nil, false
	}

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:  "local",
		Backends: []model.StorageBackend{{Name: "local"}},
	}, nil); err != nil {
		t.Fatalf("disable hetzner: %v", err)
	}
	if ctrlPolls < 2 || nodePolls < 2 {
		t.Errorf("expected >=2 pod polls each during teardown, got ctrl=%d node=%d", ctrlPolls, nodePolls)
	}

	dels := s.deletes()
	idx := func(k string) int {
		i := slices.Index(dels, k)
		if i < 0 {
			t.Fatalf("expected delete of %s, got %v", k, dels)
		}
		return i
	}
	scIdx := idx(fakeObjKey("storage.k8s.io", "storageclasses", "", hcloudStorageClass))
	drvIdx := idx(fakeObjKey("storage.k8s.io", "csidrivers", "", hcloudCSIDriverName))
	ctrlIdx := idx(fakeObjKey("apps", "deployments", hcloudCSINamespace, hcloudControllerName))
	nodeIdx := idx(fakeObjKey("apps", "daemonsets", hcloudCSINamespace, hcloudNodeName))
	secIdx := idx(fakeObjKey("", "secrets", hcloudCSINamespace, hcloudSecretName))
	caIdx := idx(fakeObjKey("", "configmaps", hcloudCSINamespace, hcloudCAConfigMapName))
	crbIdx := idx(fakeObjKey("rbac.authorization.k8s.io", "clusterrolebindings", "", hcloudControllerName))
	saIdx := idx(fakeObjKey("", "serviceaccounts", hcloudCSINamespace, hcloudControllerName))
	recIdx := idx(fakeObjKey("", "configmaps", systemNamespace, hcloudStorageStateName))

	if !(scIdx < ctrlIdx && drvIdx < ctrlIdx && ctrlIdx < nodeIdx && nodeIdx < secIdx && nodeIdx < caIdx && secIdx < crbIdx && crbIdx < saIdx && saIdx < recIdx) {
		t.Errorf("teardown order violated:\n%v", dels)
	}
	if len(s.keys()) != 0 {
		t.Errorf("leftover objects after teardown: %v", s.keys())
	}

	told := false
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:  "local",
		Backends: []model.StorageBackend{{Name: "local"}},
	}, func(orchestrator.Progress) { told = true }); err != nil || told {
		t.Errorf("idempotent second disable = %v (told=%t)", err, told)
	}
}

func TestReconcileStoragePartialTeardownRecoveryAndForeignOwnershipGuard(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	makeHCloudCSIReadyHook(s)

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:  "local",
		Backends: []model.StorageBackend{{Name: "hetzner", FS: "ext4", Credentials: map[string]string{"token": "tok"}, Version: testHCloudCSIVersion}},
	}, nil); err != nil {
		t.Fatalf("enable: %v", err)
	}

	failOnce := true
	s.onDelete = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if failOnce && key == fakeObjKey("", "secrets", hcloudCSINamespace, hcloudSecretName) {
			failOnce = false
			return http.StatusInternalServerError, map[string]any{"kind": "Status", "status": "Failure", "message": "injected failure"}, true
		}
		return 0, nil, false
	}
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:  "local",
		Backends: []model.StorageBackend{{Name: "local"}},
	}, nil); err == nil {
		t.Fatal("teardown succeeded despite injected delete failure")
	}

	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState after partial teardown: %v", err)
	}
	hi := slices.IndexFunc(st.Storage, func(x model.StorageState) bool { return x.Name == "hetzner" })
	if hi < 0 || st.Storage[hi].Ready {
		t.Fatalf("ClusterState after partial teardown = %+v, want present with Ready=false", st.Storage)
	}

	s.onDelete = nil
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:  "local",
		Backends: []model.StorageBackend{{Name: "local"}},
	}, nil); err != nil {
		t.Fatalf("retry teardown: %v", err)
	}
	if len(s.keys()) != 0 {
		t.Fatalf("leftover objects after recovery teardown: %v", s.keys())
	}

	s.put(storageRecordObject(nil))
	foreignSecret := fakeObjKey("", "secrets", hcloudCSINamespace, hcloudSecretName)
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name":      hcloudSecretName,
			"namespace": hcloudCSINamespace,
		},
		"data": map[string]any{"token": base64.StdEncoding.EncodeToString([]byte("foreign"))},
	}})
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:  "local",
		Backends: []model.StorageBackend{{Name: "local"}},
	}, nil); err != nil {
		t.Fatalf("disable with foreign Secret: %v", err)
	}
	if s.get(foreignSecret) == nil {
		t.Fatal("disableHetznerStorage deleted foreign unlabeled Secret/hcloud-csi-token")
	}
	if s.get(fakeObjKey("", "configmaps", systemNamespace, hcloudStorageStateName)) != nil {
		t.Fatal("disableHetznerStorage did not delete owned storage record")
	}

	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "storage.k8s.io/v1",
		"kind":       "StorageClass",
		"metadata":   map[string]any{"name": hcloudStorageClass},
		"provisioner": "other.csi.driver",
	}})
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:  "local",
		Backends: []model.StorageBackend{{Name: "hetzner", FS: "ext4", Credentials: map[string]string{"token": "tok"}, Version: testHCloudCSIVersion}},
	}, nil); err == nil || !strings.Contains(err.Error(), "not managed by moostack") {
		t.Fatalf("enable with foreign StorageClass = %v, want not managed error", err)
	}
}

func TestVolumesGuardMatchesHostnameInOnly(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolume",
		"metadata":   map[string]any{"name": "pv-local-fsn1"},
		"spec": map[string]any{
			"nodeAffinity": map[string]any{
				"required": map[string]any{
					"nodeSelectorTerms": []any{
						map[string]any{
							"matchExpressions": []any{
								map[string]any{
									"key":      "kubernetes.io/hostname",
									"operator": "In",
									"values":   []any{"fsn1"},
								},
							},
						},
					},
				},
			},
		},
	}})
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolume",
		"metadata":   map[string]any{"name": "pv-hetzner-fsn1"},
		"spec": map[string]any{
			"nodeAffinity": map[string]any{
				"required": map[string]any{
					"nodeSelectorTerms": []any{
						map[string]any{
							"matchExpressions": []any{
								map[string]any{
									"key":      "csi.hetzner.cloud/location",
									"operator": "In",
									"values":   []any{"fsn1"},
								},
							},
						},
					},
				},
			},
		},
	}})
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolume",
		"metadata":   map[string]any{"name": "pv-notin-fsn1"},
		"spec": map[string]any{
			"nodeAffinity": map[string]any{
				"required": map[string]any{
					"nodeSelectorTerms": []any{
						map[string]any{
							"matchExpressions": []any{
								map[string]any{
									"key":      "kubernetes.io/hostname",
									"operator": "NotIn",
									"values":   []any{"fsn1"},
								},
							},
						},
					},
				},
			},
		},
	}})
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolume",
		"metadata":   map[string]any{"name": "pv-field-name-fsn1"},
		"spec": map[string]any{
			"nodeAffinity": map[string]any{
				"required": map[string]any{
					"nodeSelectorTerms": []any{
						map[string]any{
							"matchFields": []any{
								map[string]any{
									"key":      "metadata.name",
									"operator": "In",
									"values":   []any{"fsn1"},
								},
							},
						},
					},
				},
			},
		},
	}})
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolume",
		"metadata":   map[string]any{"name": "pv-field-other-fsn1"},
		"spec": map[string]any{
			"nodeAffinity": map[string]any{
				"required": map[string]any{
					"nodeSelectorTerms": []any{
						map[string]any{
							"matchFields": []any{
								map[string]any{
									"key":      "spec.providerID",
									"operator": "In",
									"values":   []any{"fsn1"},
								},
							},
						},
					},
				},
			},
		},
	}})

	held, err := b.api.volumes(t.Context(), "fsn1")
	if err != nil {
		t.Fatalf("volumes(fsn1): %v", err)
	}
	slices.Sort(held)
	if !slices.Equal(held, []string{"pv-field-name-fsn1", "pv-local-fsn1"}) {
		t.Errorf("volumes(fsn1) = %v, want [pv-field-name-fsn1 pv-local-fsn1]", held)
	}
}

type dialHost struct{}

func (dialHost) Run(context.Context, string, io.Reader) (string, error)       { return "", nil }
func (dialHost) RunStoppable(context.Context, string) (string, error)         { return "", nil }
func (dialHost) Upload(context.Context, string, io.Reader, fs.FileMode) error { return nil }
func (dialHost) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
}

func TestReconcileStorageVerifiesHetznerTokenBeforeMutatingCluster(t *testing.T) {
	t.Parallel()
	const (
		validTok = "hc_unit_valid_token_1111"
		wrongTok = "hc_unit_wrong_token_9999"
	)

	mode := "normal"
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/locations" {
			http.NotFound(w, r)
			return
		}
		switch mode {
		case "redirect":
			http.Redirect(w, r, "https://attacker.example/steal", http.StatusFound)
			return
		case "500":
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+validTok {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":{"code":"unauthorized","message":"unable to authenticate"}}`)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"locations":[]}`)
	}))
	t.Cleanup(srv.Close)

	caPEM := string(pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: srv.Certificate().Raw,
	}))

	s, b := newFakeClusterServer(t)
	b.host = dialHost{}
	makeHCloudCSIReadyHook(s)

	var sawVerifyProgress bool
	err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Backends: []model.StorageBackend{{
			Name:        "hetzner",
			FS:          "ext4",
			Endpoint:    srv.URL + "/v1",
			CA:          caPEM,
			Credentials: map[string]string{"token": wrongTok},
			Version:     testHCloudCSIVersion,
		}},
	}, func(p orchestrator.Progress) {
		if strings.Contains(p.State, "verifying credentials") {
			sawVerifyProgress = true
		}
	})
	if err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("ReconcileStorage(wrong token) = %v, want HTTP 401 error", err)
	}
	if !sawVerifyProgress {
		t.Error("ReconcileStorage did not report progress before verifying credentials")
	}
	if strings.Contains(err.Error(), wrongTok) {
		t.Errorf("error leaked raw token: %q", err.Error())
	}
	if len(s.keys()) != 0 {
		t.Errorf("ReconcileStorage created objects despite rejected token: %v", s.keys())
	}

	err = b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Backends: []model.StorageBackend{{
			Name:        "hetzner",
			FS:          "ext4",
			Endpoint:    "https://user:secretpass@127.0.0.1:443/v1",
			Credentials: map[string]string{"token": validTok},
			Version:     testHCloudCSIVersion,
		}},
	}, nil)
	if err == nil || strings.Contains(err.Error(), "secretpass") {
		t.Fatalf("ReconcileStorage(userinfo endpoint) = %v, want refusal without leaking userinfo", err)
	}

	mode = "redirect"
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Backends: []model.StorageBackend{{
			Name:        "hetzner",
			FS:          "ext4",
			Endpoint:    srv.URL + "/v1",
			CA:          caPEM,
			Credentials: map[string]string{"token": validTok},
			Version:     testHCloudCSIVersion,
		}},
	}, nil); err == nil || !strings.Contains(err.Error(), "302") {
		t.Fatalf("ReconcileStorage(302 redirect) = %v, want HTTP 302 refusal", err)
	}

	mode = "500"
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Backends: []model.StorageBackend{{
			Name:        "hetzner",
			FS:          "ext4",
			Endpoint:    srv.URL + "/v1",
			CA:          caPEM,
			Credentials: map[string]string{"token": validTok},
			Version:     testHCloudCSIVersion,
		}},
	}, nil); err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("ReconcileStorage(500) = %v, want HTTP 500 refusal", err)
	}
	mode = "normal"

	err = b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Backends: []model.StorageBackend{{
			Name:        "hetzner",
			FS:          "ext4",
			Endpoint:    srv.URL + "/v1",
			Credentials: map[string]string{"token": validTok},
			Version:     testHCloudCSIVersion,
		}},
	}, nil)
	if err == nil {
		t.Fatal("ReconcileStorage without CA succeeded against self-signed TLS server")
	}
	if strings.Contains(err.Error(), validTok) {
		t.Errorf("TLS error leaked raw token: %q", err.Error())
	}

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Backends: []model.StorageBackend{{
			Name:        "hetzner",
			FS:          "ext4",
			Endpoint:    srv.URL + "/v1",
			CA:          caPEM,
			Credentials: map[string]string{"token": validTok},
			Version:     testHCloudCSIVersion,
		}},
	}, nil); err != nil {
		t.Fatalf("ReconcileStorage(valid token + CA): %v", err)
	}
	if s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", hcloudStorageClass)) == nil {
		t.Error("StorageClass/hcloud-volumes not created after token verification succeeded")
	}
}

func TestReconcileStorageWaitsForOldControllerPodToDrain(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	const tok = "hc_drain_test_token"
	newHash := model.StorageSecretHash(tok)
	oldPodKey := fakeObjKey("", "pods", hcloudCSINamespace, "hcloud-csi-controller-old")
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":              "hcloud-csi-controller-old",
			"namespace":         hcloudCSINamespace,
			"deletionTimestamp": "2026-12-15T20:00:00Z",
			"labels":            storageLabels(partHCloudCSI, hcloudCSIStorageBackend, componentController),
			"annotations":       map[string]any{secretHashAnnotation: "0000000000000000"},
		},
		"status": map[string]any{"phase": "Failed"},
	}})
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":        "hcloud-csi-controller-evicted",
			"namespace":   hcloudCSINamespace,
			"labels":      storageLabels(partHCloudCSI, hcloudCSIStorageBackend, componentController),
			"annotations": map[string]any{secretHashAnnotation: "0000000000000000"},
		},
		"status": map[string]any{"phase": "Failed"},
	}})

	podPolls := 0
	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == fakeObjKey("", "pods", hcloudCSINamespace, "") {
			podPolls++
			if podPolls >= 2 {
				delete(s.objs, oldPodKey)
			}
			return 0, nil, false
		}
		if obj == nil {
			return 0, nil, false
		}
		switch key {
		case fakeObjKey("apps", "deployments", hcloudCSINamespace, hcloudControllerName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration": cp.GetGeneration(),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"availableReplicas":  int64(1),
			}
			return 200, cp.Object, true
		case fakeObjKey("apps", "daemonsets", hcloudCSINamespace, hcloudNodeName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration":     cp.GetGeneration(),
				"desiredNumberScheduled": int64(1),
				"updatedNumberScheduled": int64(1),
				"numberReady":            int64(1),
			}
			return 200, cp.Object, true
		}
		return 0, nil, false
	}

	var sawDrain bool
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Backends: []model.StorageBackend{{
			Name:        "hetzner",
			FS:          "ext4",
			SecretHash:  newHash,
			Credentials: map[string]string{"token": tok},
			Version:     testHCloudCSIVersion,
		}},
	}, func(p orchestrator.Progress) {
		if strings.Contains(p.State, "old controller pod") {
			sawDrain = true
		}
	}); err != nil {
		t.Fatalf("ReconcileStorage: %v", err)
	}
	if !sawDrain {
		t.Error("ReconcileStorage did not wait for old-hash controller pod to terminate")
	}
}

func TestReadHetznerStorageDetectsSecretAndCAMismatch(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	makeHCloudCSIReadyHook(s)
	caPEM := testStorageCA(t)

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Backends: []model.StorageBackend{{
			Name:        "hetzner",
			FS:          "ext4",
			Endpoint:    "https://10.0.2.2:8443/v1",
			CA:          caPEM,
			Credentials: map[string]string{"token": "tok1"},
			Version:     testHCloudCSIVersion,
		}},
	}, nil); err != nil {
		t.Fatalf("enable: %v", err)
	}

	secKey := fakeObjKey("", "secrets", hcloudCSINamespace, hcloudSecretName)
	sec := s.get(secKey).DeepCopy()
	sec.Object["data"] = map[string]any{"token": base64.StdEncoding.EncodeToString([]byte("tampered"))}
	s.put(sec)

	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState: %v", err)
	}
	hi := slices.IndexFunc(st.Storage, func(x model.StorageState) bool { return x.Name == "hetzner" })
	if hi < 0 || st.Storage[hi].Ready || st.Storage[hi].SecretHash != "" {
		t.Errorf("ClusterState with tampered secret data = %+v, want Ready=false SecretHash=\"\"", st.Storage)
	}
}

func TestHCloudCSIForeignPodsAndPartialLabelsOwnershipGuards(t *testing.T) {
	t.Parallel()

	t.Run("foreign helm hcloud-csi pods do not block teardown or readiness", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		makeHCloudCSIReadyHook(s)

		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": map[string]any{
				"name":      "helm-hcloud-csi-controller-0",
				"namespace": hcloudCSINamespace,
				"labels": map[string]any{
					managedByLabel: "helm",
					nameLabel:      partHCloudCSI,
					componentLabel: componentController,
				},
			},
			"status": map[string]any{
				"phase": "Running",
				"containerStatuses": []any{
					map[string]any{
						"name":         "hcloud-csi-driver",
						"restartCount": int64(5),
						"state":        map[string]any{"waiting": map[string]any{"reason": "CrashLoopBackOff"}},
					},
				},
			},
		}})
		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": map[string]any{
				"name":      "helm-hcloud-csi-node-0",
				"namespace": hcloudCSINamespace,
				"labels": map[string]any{
					managedByLabel: "helm",
					nameLabel:      partHCloudCSI,
					componentLabel: componentNode,
				},
			},
			"status": map[string]any{"phase": "Running"},
		}})

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		cfg := model.StorageConfig{
			Default:  "local",
			Backends: []model.StorageBackend{{Name: "local"}, {Name: "hetzner", FS: "ext4", Credentials: map[string]string{"token": "tok1"}, Version: testHCloudCSIVersion}},
		}
		if err := b.ReconcileStorage(ctx, cfg, nil); err != nil {
			t.Fatalf("enable beside foreign helm pods: %v", err)
		}
		if err := b.ReconcileStorage(ctx, model.StorageConfig{
			Default:  "local",
			Backends: []model.StorageBackend{{Name: "local"}},
		}, nil); err != nil {
			t.Fatalf("disable beside foreign helm pods: %v", err)
		}
		if s.get(fakeObjKey("", "pods", hcloudCSINamespace, "helm-hcloud-csi-controller-0")) == nil {
			t.Error("foreign helm controller pod was unexpectedly deleted")
		}
	})

	t.Run("partial-label ownership partitions on disable, read, and enable refusal before mutation", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)

		missingManagedBy := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Secret",
			"metadata": map[string]any{
				"name":      hcloudSecretName,
				"namespace": hcloudCSINamespace,
				"labels":    map[string]any{storageLabel: hcloudCSIStorageBackend},
			},
		}}
		wrongBackend := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      hcloudCAConfigMapName,
				"namespace": hcloudCSINamespace,
				"labels":    map[string]any{managedByLabel: managedByValue, storageLabel: "other"},
			},
		}}
		unownedState := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      hcloudStorageStateName,
				"namespace": systemNamespace,
				"labels":    map[string]any{storageLabel: hcloudCSIStorageBackend},
			},
			"data": map[string]any{"objects": "Secret/kube-system/hcloud-csi-token"},
		}}
		ownedSA := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ServiceAccount",
			"metadata": map[string]any{
				"name":      hcloudNodeName,
				"namespace": hcloudCSINamespace,
				"labels":    storageLabels(partHCloudCSI, hcloudCSIStorageBackend, componentNode),
			},
		}}
		for _, o := range []*unstructured.Unstructured{missingManagedBy, wrongBackend, unownedState, ownedSA} {
			s.put(o)
		}

		if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default:  "local",
			Backends: []model.StorageBackend{{Name: "local"}},
		}, nil); err != nil {
			t.Fatalf("disable with partial-label objects: %v", err)
		}
		if s.get(objectPathKey(ownedSA)) != nil {
			t.Error("owned ServiceAccount was not deleted")
		}
		for name, o := range map[string]*unstructured.Unstructured{
			"Secret missing managed-by":      missingManagedBy,
			"ConfigMap with wrong storage":   wrongBackend,
			"state ConfigMap missing labels": unownedState,
		} {
			if s.get(objectPathKey(o)) == nil {
				t.Errorf("disableHetznerStorage deleted %s", name)
			}
		}

		err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default:  "local",
			Backends: []model.StorageBackend{{Name: "local"}, {Name: "hetzner", FS: "ext4", Credentials: map[string]string{"token": "tok"}, Version: testHCloudCSIVersion}},
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "not managed by moostack") {
			t.Fatalf("enable over partial-label foreign objects = %v, want not managed by moostack refusal", err)
		}
		if s.get(fakeObjKey("apps", "deployments", hcloudCSINamespace, hcloudControllerName)) != nil {
			t.Error("enableHetznerStorage applied Deployment after foreign preflight should have refused")
		}
	})

	t.Run("writeStorageRecord failure preserves existing StorageClass during fsType change", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		makeHCloudCSIReadyHook(s)

		if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default:  "local",
			Backends: []model.StorageBackend{{Name: "local"}, {Name: "hetzner", FS: "ext4", Credentials: map[string]string{"token": "tok1"}, Version: testHCloudCSIVersion}},
		}, nil); err != nil {
			t.Fatalf("initial enable: %v", err)
		}
		scUID := s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", hcloudStorageClass)).GetUID()

		s.mu.Lock()
		s.onApply = func(_ *fakeClusterServer, key string, _ []byte) (int, any, bool) {
			if key == fakeObjKey("", "configmaps", systemNamespace, hcloudStorageStateName) {
				return 404, apierrors.NewNotFound(corev1.Resource("namespaces"), systemNamespace).Status(), true
			}
			return 0, nil, false
		}
		s.mu.Unlock()

		err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default:  "local",
			Backends: []model.StorageBackend{{Name: "local"}, {Name: "hetzner", FS: "xfs", Credentials: map[string]string{"token": "tok1"}, Version: testHCloudCSIVersion}},
		}, nil)
		if err == nil {
			t.Fatal("expected fsType change to fail when moostack-system is unavailable")
		}
		scAfter := s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", hcloudStorageClass))
		if scAfter == nil || scAfter.GetUID() != scUID {
			t.Fatalf("StorageClass/hcloud-volumes was deleted before writeStorageRecord succeeded")
		}
	})

	t.Run("preflight refuses late foreign Deployment with no state ConfigMap before creating any object", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata": map[string]any{
				"name":      hcloudControllerName,
				"namespace": hcloudCSINamespace,
				"labels":    map[string]any{storageLabel: hcloudCSIStorageBackend},
			},
		}})
		err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default:  "local",
			Backends: []model.StorageBackend{{Name: "local"}, {Name: "hetzner", FS: "ext4", Credentials: map[string]string{"token": "tok"}, Version: testHCloudCSIVersion}},
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "not managed by moostack") {
			t.Fatalf("enable over late foreign Deployment = %v, want not managed by moostack refusal", err)
		}
		if s.get(fakeObjKey("", "configmaps", systemNamespace, hcloudStorageStateName)) != nil {
			t.Error("enableHetznerStorage wrote cluster-storage-hetzner-state despite late foreign Deployment")
		}
		if s.get(fakeObjKey("", "secrets", hcloudCSINamespace, hcloudSecretName)) != nil {
			t.Error("enableHetznerStorage created Secret/hcloud-csi-token despite late foreign Deployment")
		}
	})
}

func TestReconcileStorageCleanupStateMachine(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	makeHCloudCSIReadyHook(s)

	foreignCM := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      "user-extra",
			"namespace": hcloudCSINamespace,
			"labels":    map[string]any{storageLabel: hcloudCSIStorageBackend},
		},
	}}
	s.put(foreignCM)

	rng := mathrand.New(mathrand.NewPCG(12, 34))
	for step := range 25 {
		enable := rng.IntN(2) == 0
		var cfg model.StorageConfig
		if enable {
			fs := "ext4"
			if rng.IntN(2) == 0 {
				fs = "xfs"
			}
			cfg = model.StorageConfig{
				Default:  "local",
				Backends: []model.StorageBackend{{Name: "local"}, {Name: "hetzner", FS: fs, Credentials: map[string]string{"token": fmt.Sprintf("tok-%d", step)}, Version: testHCloudCSIVersion}},
			}
		} else {
			cfg = model.StorageConfig{
				Default:  "local",
				Backends: []model.StorageBackend{{Name: "local"}},
			}
		}
		if err := b.ReconcileStorage(t.Context(), cfg, nil); err != nil {
			t.Fatalf("step %d (enable=%t): %v", step, enable, err)
		}
		if s.get(objectPathKey(foreignCM)) == nil {
			t.Fatalf("step %d: foreign ConfigMap missing managed-by was deleted", step)
		}
		st, err := b.ClusterState(t.Context())
		if err != nil {
			t.Fatalf("step %d ClusterState: %v", step, err)
		}
		hasHetzner := slices.ContainsFunc(st.Storage, func(x model.StorageState) bool { return x.Name == "hetzner" && x.Ready })
		if hasHetzner != enable {
			t.Fatalf("step %d: ClusterState hetzner ready = %t, want %t", step, hasHetzner, enable)
		}
	}
}

func TestReadHetznerStorageDriftSidecarsMissingDSAndLongOCITag(t *testing.T) {
	t.Parallel()
	runCase := func(tag string, mutate func(s *fakeClusterServer)) string {
		t.Helper()
		s, b := newFakeClusterServer(t)
		makeHCloudCSIReadyHook(s)
		cfg := model.StorageConfig{
			Default:  "local",
			Backends: []model.StorageBackend{{Name: "local"}, {Name: "hetzner", FS: "ext4", Credentials: map[string]string{"token": "tok1"}, Version: tag}},
		}
		if err := b.ReconcileStorage(t.Context(), cfg, nil); err != nil {
			t.Fatalf("ReconcileStorage(%q): %v", tag, err)
		}
		if mutate != nil {
			mutate(s)
		}
		st, err := b.ClusterState(t.Context())
		if err != nil {
			t.Fatalf("ClusterState: %v", err)
		}
		for _, ss := range st.Storage {
			if ss.Name == "hetzner" {
				return ss.Version
			}
		}
		return ""
	}

	for _, tag := range []string{"v2.25.0", "v2.25.0-", "v2.25.0_", "v2.25.0-" + strings.Repeat("b", 65)} {
		if got := runCase(tag, nil); got != tag {
			t.Errorf("valid OCI tag %q: live version = %q, want %q", tag, got, tag)
		}
	}
	if got := runCase("v2.25.0", func(s *fakeClusterServer) {
		dep := s.get(fakeObjKey("apps", "deployments", hcloudCSINamespace, hcloudControllerName)).DeepCopy()
		cs, _, _ := unstructured.NestedSlice(dep.Object, "spec", "template", "spec", "containers")
		for _, raw := range cs {
			m := raw.(map[string]any)
			if m["name"] == "csi-attacher" {
				m["image"] = "registry.k8s.io/sig-storage/csi-attacher:v0.0.1"
			}
		}
		_ = unstructured.SetNestedSlice(dep.Object, cs, "spec", "template", "spec", "containers")
		s.put(dep)
	}); got != "" {
		t.Errorf("drifted controller sidecar: live version = %q, want empty", got)
	}
	if got := runCase("v2.25.0", func(s *fakeClusterServer) {
		ds := s.get(fakeObjKey("apps", "daemonsets", hcloudCSINamespace, hcloudNodeName)).DeepCopy()
		cs, _, _ := unstructured.NestedSlice(ds.Object, "spec", "template", "spec", "containers")
		for _, raw := range cs {
			m := raw.(map[string]any)
			if m["name"] == "hcloud-csi-driver" {
				m["image"] = "docker.io/hetznercloud/hcloud-csi-driver:v2.24.0"
			}
		}
		_ = unstructured.SetNestedSlice(ds.Object, cs, "spec", "template", "spec", "containers")
		s.put(ds)
	}); got != "" {
		t.Errorf("drifted node driver: live version = %q, want empty", got)
	}
	if got := runCase("v2.25.0", func(s *fakeClusterServer) {
		ds := s.get(fakeObjKey("apps", "daemonsets", hcloudCSINamespace, hcloudNodeName)).DeepCopy()
		lbls := ds.GetLabels()
		lbls[versionLabel] = "v2.24.0"
		ds.SetLabels(lbls)
		s.put(ds)
	}); got != "" {
		t.Errorf("DS version mismatch: live version = %q, want empty", got)
	}
	if got := runCase("v2.25.0", func(s *fakeClusterServer) {
		s.mu.Lock()
		delete(s.objs, fakeObjKey("apps", "daemonsets", hcloudCSINamespace, hcloudNodeName))
		s.mu.Unlock()
	}); got != "" {
		t.Errorf("missing DS: live version = %q, want empty", got)
	}
}
