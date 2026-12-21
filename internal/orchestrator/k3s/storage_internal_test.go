package k3s

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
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
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func resourceToListKind(resource string) string {
	switch resource {
	case "nodes":
		return "NodeList"
	case "namespaces":
		return "NamespaceList"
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
	case "statefulsets":
		return "StatefulSetList"
	case "daemonsets":
		return "DaemonSetList"
	case "storageclasses":
		return "StorageClassList"
	case "csidrivers":
		return "CSIDriverList"
	case "volumeattachments":
		return "VolumeAttachmentList"
	case "validatingadmissionpolicies":
		return "ValidatingAdmissionPolicyList"
	case "validatingadmissionpolicybindings":
		return "ValidatingAdmissionPolicyBindingList"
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
		case fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration": cp.GetGeneration(),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"availableReplicas":  int64(1),
			}
			return 200, cp.Object, true
		case fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName):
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

func testHetznerProvider(fs, endpoint, ca, token, version string) model.StorageProvider {
	opts := map[string]string{}
	if endpoint != "" {
		opts["endpoint"] = endpoint
	}
	if ca != "" {
		opts["ca"] = ca
	}
	bOpts := map[string]string{}
	if fs != "" {
		bOpts["fs"] = fs
	}
	return model.StorageProvider{
		Name:        "hetzner",
		Version:     version,
		Options:     opts,
		Credentials: map[string]string{"token": token},
		Backends: []model.StorageBackend{
			{Name: "hetzner", Options: bOpts},
		},
	}
}

func localOnlyStorageConfig() model.StorageConfig {
	return model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{
			{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
		},
	}
}

type noopVerifyDriver struct{ storageDriver }

func (noopVerifyDriver) VerifyCredentials(context.Context, orchestrator.Host, model.StorageProvider) error {
	return nil
}

func skipCredentialVerify(b *Backend) {
	drivers := b.storageDrivers()
	wrapped := make([]storageDriver, len(drivers))
	for i, d := range drivers {
		wrapped[i] = noopVerifyDriver{d}
	}
	b.drivers = wrapped
}

func TestReconcileStorageHetznerEnableRotateUpdateAndClusterState(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	skipCredentialVerify(b)
	makeHCloudCSIReadyHook(s)

	const tok1 = "abc"
	tok1Hash := model.StorageSecretHash(map[string]string{"token": tok1})
	const tok2 = "hc_token_beta_secret_2222"
	hash2 := model.StorageSecretHash(map[string]string{"token": tok2})
	caPEM := testStorageCA(t)

	var steps []orchestrator.Progress
	cfg := model.StorageConfig{
		Default: "hetzner",
		Providers: []model.StorageProvider{
			{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
			testHetznerProvider("ext4", "https://10.0.2.2:8443/v1", caPEM, tok1, testHCloudCSIVersion),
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
	if !slices.ContainsFunc(steps, func(p orchestrator.Progress) bool {
		return p.Step == orchestrator.WaitingForReady && p.Item == hcloudControllerName && p.Outcome == orchestrator.Done
	}) {
		t.Errorf("missing controller ready event: %+v", steps)
	}
	if !slices.ContainsFunc(steps, func(p orchestrator.Progress) bool {
		return p.Step == orchestrator.WaitingForReady && p.Item == hcloudNodeName && p.Outcome == orchestrator.Done
	}) {
		t.Errorf("missing node daemonset ready event: %+v", steps)
	}

	sc := s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner"))
	if sc == nil {
		t.Fatal("StorageClass/hetzner not created")
	}
	if _, hasDefault := sc.GetAnnotations()["storageclass.kubernetes.io/is-default-class"]; hasDefault {
		t.Errorf("StorageClass/hetzner must not set is-default-class: %v", sc.GetAnnotations())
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

	sec := s.get(fakeObjKey("", "secrets", csiNamespace, hcloudSecretName))
	if sec == nil {
		t.Fatal("Secret/hcloud-csi-token not created")
	}
	if sec.GetAnnotations()[secretHashAnnotation] != tok1Hash {
		t.Errorf("Secret secret-hash = %q, want %q", sec.GetAnnotations()[secretHashAnnotation], tok1Hash)
	}
	tokB64, _, _ := unstructured.NestedString(sec.Object, "data", "token")
	rawTok, err := base64.StdEncoding.DecodeString(tokB64)
	if err != nil || string(rawTok) != tok1 {
		t.Errorf("Secret token = %q (err=%v), want %q", rawTok, err, tok1)
	}

	dep := s.get(fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName))
	if dep == nil {
		t.Fatal("Deployment/hcloud-csi-controller not created")
	}
	depJSON, _ := json.Marshal(dep.Object)
	for _, wantImg := range []string{hcloudDriverImage(testHCloudCSIVersion), hcloudAttacherImage, hcloudResizerImage, hcloudProvisionerImage, hcloudLivenessProbeImage} {
		if !strings.Contains(string(depJSON), wantImg) {
			t.Errorf("controller deployment missing image %q", wantImg)
		}
	}
	if got, _, _ := unstructured.NestedString(dep.Object, "spec", "template", "metadata", "annotations", secretHashAnnotation); got != tok1Hash {
		t.Errorf("controller pod template secret-hash = %q, want %q", got, tok1Hash)
	}
	if !strings.Contains(string(depJSON), `"HCLOUD_ENDPOINT"`) || !strings.Contains(string(depJSON), `"SSL_CERT_FILE"`) {
		t.Errorf("controller deployment missing HCLOUD_ENDPOINT or SSL_CERT_FILE")
	}
	if s.get(fakeObjKey("", "configmaps", csiNamespace, hcloudCAConfigMapName)) == nil {
		t.Fatal("ConfigMap/hcloud-csi-ca not created")
	}

	ds := s.get(fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName))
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
	hi := slices.IndexFunc(st.Storage, func(x model.StorageProviderState) bool { return x.Name == "hetzner" })
	if hi < 0 {
		t.Fatalf("ClusterState.Storage missing hetzner: %+v", st.Storage)
	}
	hs := st.Storage[hi]
	if !hs.Ready || hs.Options["endpoint"] != "https://10.0.2.2:8443/v1" || hs.Options["ca"] != caPEM || hs.SecretHash != tok1Hash || hs.Version != testHCloudCSIVersion {
		t.Errorf("ClusterState hetzner = %+v, want Ready=true endpoint=https://10.0.2.2:8443/v1 SecretHash=%s Version=%s", hs, tok1Hash, testHCloudCSIVersion)
	}
	if len(hs.Backends) != 1 || hs.Backends[0].Name != "hetzner" || hs.Backends[0].Options["fs"] != "ext4" || !hs.Backends[0].Ready {
		t.Errorf("ClusterState hetzner backends = %+v, want [hetzner fs=ext4 ready=true]", hs.Backends)
	}

	if err := b.ReconcileStorage(t.Context(), cfg, nil); err != nil {
		t.Fatalf("idempotent re-apply: %v", err)
	}
	if len(s.deletes()) != 0 {
		t.Errorf("idempotent re-apply deleted objects: %v", s.deletes())
	}

	hp2 := testHetznerProvider("xfs", "https://10.0.2.2:8443/v1", "", tok2, testHCloudCSIVersion)
	hp2.SecretHash = hash2
	cfg2 := model.StorageConfig{
		Default: "hetzner",
		Providers: []model.StorageProvider{
			{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
			hp2,
		},
	}
	if err := b.ReconcileStorage(t.Context(), cfg2, nil); err != nil {
		t.Fatalf("ReconcileStorage(rotate+xfs): %v", err)
	}
	sc2 := s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner"))
	if got, _, _ := unstructured.NestedString(sc2.Object, "parameters", "fsType"); got != "xfs" {
		t.Errorf("updated StorageClass fsType = %q, want xfs", got)
	}
	if s.get(fakeObjKey("", "configmaps", csiNamespace, hcloudCAConfigMapName)) != nil {
		t.Error("ConfigMap/hcloud-csi-ca was not pruned when CA was removed")
	}
	dep2 := s.get(fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName))
	if got, _, _ := unstructured.NestedString(dep2.Object, "spec", "template", "metadata", "annotations", secretHashAnnotation); got != hash2 {
		t.Errorf("rotated controller pod template secret-hash = %q, want %q", got, hash2)
	}
	st2, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState after rotation: %v", err)
	}
	hi2 := slices.IndexFunc(st2.Storage, func(x model.StorageProviderState) bool { return x.Name == "hetzner" })
	if hi2 < 0 || !st2.Storage[hi2].Ready || st2.Storage[hi2].SecretHash != hash2 || st2.Storage[hi2].Options["ca"] != "" ||
		len(st2.Storage[hi2].Backends) != 1 || st2.Storage[hi2].Backends[0].Options["fs"] != "xfs" {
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
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
				testHetznerProvider("ext4", "", "", "tok", ver),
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
	skipCredentialVerify(b)

	const secretTok = "hc_bad_revoked_token_99999"
	hash := model.StorageSecretHash(map[string]string{"token": secretTok})

	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if obj != nil && key == fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName) {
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
			"namespace": csiNamespace,
			"labels":    storageLabels(partHCloudCSI, hetznerProviderName, componentController),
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

	hp := testHetznerProvider("ext4", "", "", secretTok, testHCloudCSIVersion)
	hp.SecretHash = hash
	err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:   "local",
		Providers: []model.StorageProvider{hp},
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
	skipCredentialVerify(b)
	makeHCloudCSIReadyHook(s)
	caPEM := testStorageCA(t)

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{
			testHetznerProvider("ext4", "https://10.0.2.2:8443/v1", caPEM, "tok", testHCloudCSIVersion),
		},
	}, nil); err != nil {
		t.Fatalf("enable: %v", err)
	}

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:   "hetzner",
		Providers: []model.StorageProvider{{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}}},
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
			"storageClassName": "hetzner",
		},
	}})
	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState with PVC: %v", err)
	}
	hi := slices.IndexFunc(st.Storage, func(x model.StorageProviderState) bool { return x.Name == "hetzner" })
	if hi < 0 || !slices.Equal(st.Storage[hi].InUseBy, []string{"acme/prod/web/uploads"}) ||
		len(st.Storage[hi].Backends) != 1 || !slices.Equal(st.Storage[hi].Backends[0].InUseBy, []string{"acme/prod/web/uploads"}) {
		t.Fatalf("ClusterState InUseBy = %+v, want [acme/prod/web/uploads]", st.Storage)
	}

	if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err == nil || !strings.Contains(err.Error(), "acme/prod/web/uploads") {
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
	if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err == nil || !strings.Contains(err.Error(), "pv/pvc-orphan") {
		t.Fatalf("remove while CSI PV exists = %v, want pv/pvc-orphan error", err)
	}
	s.mu.Lock()
	delete(s.objs, pvKey)
	s.mu.Unlock()

	ctrlPodKey := fakeObjKey("", "pods", csiNamespace, "hcloud-csi-controller-1")
	nodePodKey := fakeObjKey("", "pods", csiNamespace, "hcloud-csi-node-1")
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":      "hcloud-csi-controller-1",
			"namespace": csiNamespace,
			"labels":    storageLabels(partHCloudCSI, hetznerProviderName, componentController),
		},
	}})
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":      "hcloud-csi-node-1",
			"namespace": csiNamespace,
			"labels":    storageLabels(partHCloudCSI, hetznerProviderName, componentNode),
		},
	}})

	ctrlPolls := 0
	nodePolls := 0
	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == fakeObjKey("", "pods", csiNamespace, "") {
			if s.objs[fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName)] == nil && s.objs[ctrlPodKey] != nil {
				ctrlPolls++
				if ctrlPolls >= 2 {
					delete(s.objs, ctrlPodKey)
				}
			}
			if s.objs[fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName)] == nil && s.objs[nodePodKey] != nil {
				nodePolls++
				if nodePolls >= 2 {
					delete(s.objs, nodePodKey)
				}
			}
		}
		return 0, nil, false
	}
	s.onDelete = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName) && s.objs[ctrlPodKey] != nil {
			t.Errorf("DaemonSet deleted while controller pod still existed")
		}
		if key == fakeObjKey("", "secrets", csiNamespace, hcloudSecretName) && s.objs[nodePodKey] != nil {
			t.Errorf("Secret deleted while node pod still existed")
		}
		return 0, nil, false
	}

	if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err != nil {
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
	scIdx := idx(fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner"))
	drvIdx := idx(fakeObjKey("storage.k8s.io", "csidrivers", "", hcloudCSIDriverName))
	ctrlIdx := idx(fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName))
	nodeIdx := idx(fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName))
	secIdx := idx(fakeObjKey("", "secrets", csiNamespace, hcloudSecretName))
	caIdx := idx(fakeObjKey("", "configmaps", csiNamespace, hcloudCAConfigMapName))
	crbIdx := idx(fakeObjKey("rbac.authorization.k8s.io", "clusterrolebindings", "", hcloudControllerName))
	saIdx := idx(fakeObjKey("", "serviceaccounts", csiNamespace, hcloudControllerName))
	recIdx := idx(fakeObjKey("", "configmaps", systemNamespace, storageStateName(hetznerProviderName)))

	if !(scIdx < ctrlIdx && drvIdx < ctrlIdx && ctrlIdx < nodeIdx && nodeIdx < secIdx && nodeIdx < caIdx && secIdx < crbIdx && crbIdx < saIdx && saIdx < recIdx) {
		t.Errorf("teardown order violated:\n%v", dels)
	}
	if len(s.keys()) != 0 {
		t.Errorf("leftover objects after teardown: %v", s.keys())
	}

	told := false
	if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), func(orchestrator.Progress) { told = true }); err != nil || told {
		t.Errorf("idempotent second disable = %v (told=%t)", err, told)
	}
}

func TestReconcileStoragePartialTeardownRecoveryAndForeignOwnershipGuard(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	skipCredentialVerify(b)
	makeHCloudCSIReadyHook(s)

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:   "local",
		Providers: []model.StorageProvider{testHetznerProvider("ext4", "", "", "tok", testHCloudCSIVersion)},
	}, nil); err != nil {
		t.Fatalf("enable: %v", err)
	}

	failOnce := true
	s.onDelete = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if failOnce && key == fakeObjKey("", "secrets", csiNamespace, hcloudSecretName) {
			failOnce = false
			return http.StatusInternalServerError, map[string]any{"kind": "Status", "status": "Failure", "message": "injected failure"}, true
		}
		return 0, nil, false
	}
	if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err == nil {
		t.Fatal("teardown succeeded despite injected delete failure")
	}

	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState after partial teardown: %v", err)
	}
	hi := slices.IndexFunc(st.Storage, func(x model.StorageProviderState) bool { return x.Name == "hetzner" })
	if hi < 0 || st.Storage[hi].Ready {
		t.Fatalf("ClusterState after partial teardown = %+v, want present with Ready=false", st.Storage)
	}

	s.onDelete = nil
	if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err != nil {
		t.Fatalf("retry teardown: %v", err)
	}
	if len(s.keys()) != 0 {
		t.Fatalf("leftover objects after recovery teardown: %v", s.keys())
	}

	s.put(storageRecordObject(partHCloudCSI, hetznerProviderName, nil))
	foreignSecret := fakeObjKey("", "secrets", csiNamespace, hcloudSecretName)
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name":      hcloudSecretName,
			"namespace": csiNamespace,
		},
		"data": map[string]any{"token": base64.StdEncoding.EncodeToString([]byte("foreign"))},
	}})
	if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err != nil {
		t.Fatalf("disable with foreign Secret: %v", err)
	}
	if s.get(foreignSecret) == nil {
		t.Fatal("disable deleted foreign unlabeled Secret/hcloud-csi-token")
	}
	if s.get(fakeObjKey("", "configmaps", systemNamespace, storageStateName(hetznerProviderName))) != nil {
		t.Fatal("disable did not delete owned storage record")
	}

	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion":  "storage.k8s.io/v1",
		"kind":        "StorageClass",
		"metadata":    map[string]any{"name": "hetzner"},
		"provisioner": "other.csi.driver",
	}})
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:   "local",
		Providers: []model.StorageProvider{testHetznerProvider("ext4", "", "", "tok", testHCloudCSIVersion)},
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
		Default:   "local",
		Providers: []model.StorageProvider{testHetznerProvider("ext4", srv.URL+"/v1", caPEM, wrongTok, testHCloudCSIVersion)},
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
		Default:   "local",
		Providers: []model.StorageProvider{testHetznerProvider("ext4", "https://user:secretpass@127.0.0.1:443/v1", "", validTok, testHCloudCSIVersion)},
	}, nil)
	if err == nil || strings.Contains(err.Error(), "secretpass") {
		t.Fatalf("ReconcileStorage(userinfo endpoint) = %v, want refusal without leaking userinfo", err)
	}

	mode = "redirect"
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:   "local",
		Providers: []model.StorageProvider{testHetznerProvider("ext4", srv.URL+"/v1", caPEM, validTok, testHCloudCSIVersion)},
	}, nil); err == nil || !strings.Contains(err.Error(), "302") {
		t.Fatalf("ReconcileStorage(302 redirect) = %v, want HTTP 302 refusal", err)
	}

	mode = "500"
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:   "local",
		Providers: []model.StorageProvider{testHetznerProvider("ext4", srv.URL+"/v1", caPEM, validTok, testHCloudCSIVersion)},
	}, nil); err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("ReconcileStorage(500) = %v, want HTTP 500 refusal", err)
	}
	mode = "normal"

	err = b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:   "local",
		Providers: []model.StorageProvider{testHetznerProvider("ext4", srv.URL+"/v1", "", validTok, testHCloudCSIVersion)},
	}, nil)
	if err == nil {
		t.Fatal("ReconcileStorage without CA succeeded against self-signed TLS server")
	}
	if strings.Contains(err.Error(), validTok) {
		t.Errorf("TLS error leaked raw token: %q", err.Error())
	}

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:   "local",
		Providers: []model.StorageProvider{testHetznerProvider("ext4", srv.URL+"/v1", caPEM, validTok, testHCloudCSIVersion)},
	}, nil); err != nil {
		t.Fatalf("ReconcileStorage(valid token + CA): %v", err)
	}
	if s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner")) == nil {
		t.Error("StorageClass/hetzner not created after token verification succeeded")
	}
}

func TestReconcileStorageWaitsForOldControllerPodToDrain(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	skipCredentialVerify(b)

	const tok = "hc_drain_test_token"
	newHash := model.StorageSecretHash(map[string]string{"token": tok})
	oldPodKey := fakeObjKey("", "pods", csiNamespace, "hcloud-csi-controller-old")
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":              "hcloud-csi-controller-old",
			"namespace":         csiNamespace,
			"deletionTimestamp": "2026-12-15T20:00:00Z",
			"labels":            storageLabels(partHCloudCSI, hetznerProviderName, componentController),
			"annotations":       map[string]any{secretHashAnnotation: "0000000000000000"},
		},
		"status": map[string]any{"phase": "Failed"},
	}})
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":        "hcloud-csi-controller-evicted",
			"namespace":   csiNamespace,
			"labels":      storageLabels(partHCloudCSI, hetznerProviderName, componentController),
			"annotations": map[string]any{secretHashAnnotation: "0000000000000000"},
		},
		"status": map[string]any{"phase": "Failed"},
	}})

	podPolls := 0
	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == fakeObjKey("", "pods", csiNamespace, "") {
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
		case fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration": cp.GetGeneration(),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"availableReplicas":  int64(1),
			}
			return 200, cp.Object, true
		case fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName):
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
	hp := testHetznerProvider("ext4", "", "", tok, testHCloudCSIVersion)
	hp.SecretHash = newHash
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:   "local",
		Providers: []model.StorageProvider{hp},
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
	skipCredentialVerify(b)
	makeHCloudCSIReadyHook(s)
	caPEM := testStorageCA(t)

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default:   "local",
		Providers: []model.StorageProvider{testHetznerProvider("ext4", "https://10.0.2.2:8443/v1", caPEM, "tok1", testHCloudCSIVersion)},
	}, nil); err != nil {
		t.Fatalf("enable: %v", err)
	}

	secKey := fakeObjKey("", "secrets", csiNamespace, hcloudSecretName)
	sec := s.get(secKey).DeepCopy()
	sec.Object["data"] = map[string]any{"token": base64.StdEncoding.EncodeToString([]byte("tampered"))}
	s.put(sec)

	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState: %v", err)
	}
	hi := slices.IndexFunc(st.Storage, func(x model.StorageProviderState) bool { return x.Name == "hetzner" })
	if hi < 0 || st.Storage[hi].Ready || st.Storage[hi].SecretHash != "" {
		t.Errorf("ClusterState with tampered secret data = %+v, want Ready=false SecretHash=\"\"", st.Storage)
	}
}

func TestHCloudCSIForeignPodsAndPartialLabelsOwnershipGuards(t *testing.T) {
	t.Parallel()

	t.Run("foreign helm hcloud-csi pods do not block teardown or readiness", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		skipCredentialVerify(b)
		makeHCloudCSIReadyHook(s)

		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": map[string]any{
				"name":      "helm-hcloud-csi-controller-0",
				"namespace": csiNamespace,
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
				"namespace": csiNamespace,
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
			Default: "local",
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
				testHetznerProvider("ext4", "", "", "tok1", testHCloudCSIVersion),
			},
		}
		if err := b.ReconcileStorage(ctx, cfg, nil); err != nil {
			t.Fatalf("enable beside foreign helm pods: %v", err)
		}
		if err := b.ReconcileStorage(ctx, localOnlyStorageConfig(), nil); err != nil {
			t.Fatalf("disable beside foreign helm pods: %v", err)
		}
		if s.get(fakeObjKey("", "pods", csiNamespace, "helm-hcloud-csi-controller-0")) == nil {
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
				"namespace": csiNamespace,
				"labels":    map[string]any{storageLabel: hetznerProviderName},
			},
		}}
		wrongBackend := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      hcloudCAConfigMapName,
				"namespace": csiNamespace,
				"labels":    map[string]any{managedByLabel: managedByValue, storageLabel: "other"},
			},
		}}
		unownedState := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      storageStateName(hetznerProviderName),
				"namespace": systemNamespace,
				"labels":    map[string]any{storageLabel: hetznerProviderName},
			},
			"data": map[string]any{"objects": "Secret/kube-system/hcloud-csi-token"},
		}}
		ownedSA := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ServiceAccount",
			"metadata": map[string]any{
				"name":      hcloudNodeName,
				"namespace": csiNamespace,
				"labels":    storageLabels(partHCloudCSI, hetznerProviderName, componentNode),
			},
		}}
		for _, o := range []*unstructured.Unstructured{missingManagedBy, wrongBackend, unownedState, ownedSA} {
			s.put(o)
		}

		if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err != nil {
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
				t.Errorf("disable deleted %s", name)
			}
		}

		err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default: "local",
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
				testHetznerProvider("ext4", "", "", "tok", testHCloudCSIVersion),
			},
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "not managed by moostack") {
			t.Fatalf("enable over partial-label foreign objects = %v, want not managed by moostack refusal", err)
		}
		if s.get(fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName)) != nil {
			t.Error("enable applied Deployment after foreign preflight should have refused")
		}
	})

	t.Run("writeStorageRecord failure preserves existing StorageClass during fsType change", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		skipCredentialVerify(b)
		makeHCloudCSIReadyHook(s)

		if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default: "local",
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
				testHetznerProvider("ext4", "", "", "tok1", testHCloudCSIVersion),
			},
		}, nil); err != nil {
			t.Fatalf("initial enable: %v", err)
		}
		scUID := s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner")).GetUID()

		s.mu.Lock()
		s.onApply = func(_ *fakeClusterServer, key string, _ []byte) (int, any, bool) {
			if key == fakeObjKey("", "configmaps", systemNamespace, storageStateName(hetznerProviderName)) {
				return 404, apierrors.NewNotFound(corev1.Resource("namespaces"), systemNamespace).Status(), true
			}
			return 0, nil, false
		}
		s.mu.Unlock()

		err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default: "local",
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
				testHetznerProvider("xfs", "", "", "tok1", testHCloudCSIVersion),
			},
		}, nil)
		if err == nil {
			t.Fatal("expected fsType change to fail when moostack-system is unavailable")
		}
		scAfter := s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner"))
		if scAfter == nil || scAfter.GetUID() != scUID {
			t.Fatalf("StorageClass/hetzner was deleted before writeStorageRecord succeeded")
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
				"namespace": csiNamespace,
				"labels":    map[string]any{storageLabel: hetznerProviderName},
			},
		}})
		err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default: "local",
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
				testHetznerProvider("ext4", "", "", "tok", testHCloudCSIVersion),
			},
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "not managed by moostack") {
			t.Fatalf("enable over late foreign Deployment = %v, want not managed by moostack refusal", err)
		}
		if s.get(fakeObjKey("", "configmaps", systemNamespace, storageStateName(hetznerProviderName))) != nil {
			t.Error("enable wrote cluster-storage-hetzner-state despite late foreign Deployment")
		}
		if s.get(fakeObjKey("", "secrets", csiNamespace, hcloudSecretName)) != nil {
			t.Error("enable created Secret/hcloud-csi-token despite late foreign Deployment")
		}
	})
}

func TestReconcileStorageCleanupStateMachine(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	b.drivers = []storageDriver{localStorageDriver{}, noopVerifyDriver{hetznerStorageDriver{}}, syntheticSTSDriver{}}
	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if obj == nil {
			return 0, nil, false
		}
		switch key {
		case fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration": cp.GetGeneration(),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"availableReplicas":  int64(1),
			}
			return 200, cp.Object, true
		case fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration":     cp.GetGeneration(),
				"desiredNumberScheduled": int64(1),
				"updatedNumberScheduled": int64(1),
				"numberReady":            int64(1),
			}
			return 200, cp.Object, true
		case fakeObjKey("apps", "statefulsets", csiNamespace, synthControllerName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration": cp.GetGeneration(),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"readyReplicas":      int64(1),
				"currentRevision":    "rev-1",
				"updateRevision":     "rev-1",
			}
			return 200, cp.Object, true
		case fakeObjKey("apps", "daemonsets", csiNamespace, synthNodeName):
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

	foreignCM := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      "user-extra",
			"namespace": csiNamespace,
			"labels":    map[string]any{storageLabel: hetznerProviderName},
		},
	}}
	foreignSC := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion":  "storage.k8s.io/v1",
		"kind":        "StorageClass",
		"metadata":    map[string]any{"name": "foreign-sc", "labels": map[string]any{storageLabel: synthProviderName}},
		"provisioner": "other.csi.driver",
	}}
	s.put(foreignCM)
	s.put(foreignSC)

	rng := mathrand.New(mathrand.NewPCG(12, 34))
	hetznerBackendSets := [][]model.StorageBackend{
		{{Name: "hetzner", Options: map[string]string{"fs": "ext4"}}},
		{{Name: "hetzner", Options: map[string]string{"fs": "xfs"}}},
		{
			{Name: "hetzner-ext4", Options: map[string]string{"fs": "ext4"}},
			{Name: "hetzner-xfs", Options: map[string]string{"fs": "xfs"}},
		},
		{
			{Name: "hetzner-a", Options: map[string]string{"fs": "ext4"}},
			{Name: "hetzner-b", Options: map[string]string{"fs": "xfs"}},
			{Name: "hetzner-c", Options: map[string]string{"fs": "ext4"}},
		},
	}
	synthBackendSets := [][]model.StorageBackend{
		{{Name: "synth-std", Options: map[string]string{"tier": "std"}}},
		{
			{Name: "synth-std", Options: map[string]string{"tier": "std"}},
			{Name: "synth-fast", Options: map[string]string{"tier": "fast"}},
		},
	}

	for step := range 30 {
		enableHetzner := rng.IntN(2) == 0
		enableSynth := rng.IntN(2) == 0
		if step == 29 {
			enableHetzner = false
			enableSynth = false
		}
		providers := []model.StorageProvider{{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}}}
		var wantHetznerNames, wantSynthNames []string
		if enableHetzner {
			bks := hetznerBackendSets[rng.IntN(len(hetznerBackendSets))]
			for _, bk := range bks {
				wantHetznerNames = append(wantHetznerNames, bk.Name)
			}
			slices.Sort(wantHetznerNames)
			providers = append(providers, model.StorageProvider{
				Name:        hetznerProviderName,
				Version:     testHCloudCSIVersion,
				Credentials: map[string]string{"token": fmt.Sprintf("tok-%d", step)},
				Backends:    bks,
			})
		}
		if enableSynth {
			bks := synthBackendSets[rng.IntN(len(synthBackendSets))]
			for _, bk := range bks {
				wantSynthNames = append(wantSynthNames, bk.Name)
			}
			slices.Sort(wantSynthNames)
			providers = append(providers, model.StorageProvider{
				Name:        synthProviderName,
				Version:     "v1.0.0",
				Credentials: map[string]string{"access_key": fmt.Sprintf("ak-%d", step), "secret_key": fmt.Sprintf("sk-%d", step)},
				Backends:    bks,
			})
		}
		cfg := model.StorageConfig{Default: "local", Providers: providers}
		if err := b.ReconcileStorage(t.Context(), cfg, nil); err != nil {
			t.Fatalf("step %d (hetzner=%t synth=%t): %v", step, enableHetzner, enableSynth, err)
		}
		if s.get(objectPathKey(foreignCM)) == nil {
			t.Fatalf("step %d: foreign ConfigMap missing managed-by was deleted", step)
		}
		if s.get(objectPathKey(foreignSC)) == nil {
			t.Fatalf("step %d: foreign StorageClass missing managed-by was deleted", step)
		}
		st, err := b.ClusterState(t.Context())
		if err != nil {
			t.Fatalf("step %d ClusterState: %v", step, err)
		}
		checkProvider := func(name string, wantOn bool, wantBackends []string) {
			t.Helper()
			idx := slices.IndexFunc(st.Storage, func(x model.StorageProviderState) bool { return x.Name == name })
			if !wantOn {
				if idx >= 0 {
					t.Fatalf("step %d: ClusterState still reports disabled provider %s: %+v", step, name, st.Storage[idx])
				}
				return
			}
			if idx < 0 || !st.Storage[idx].Ready {
				t.Fatalf("step %d: ClusterState %s ready = false (%+v)", step, name, st.Storage)
			}
			var gotNames []string
			for _, bk := range st.Storage[idx].Backends {
				if !bk.Ready {
					t.Fatalf("step %d: backend %s/%s not ready", step, name, bk.Name)
				}
				gotNames = append(gotNames, bk.Name)
			}
			if !slices.Equal(gotNames, wantBackends) {
				t.Fatalf("step %d: %s backends = %v, want %v", step, name, gotNames, wantBackends)
			}
		}
		checkProvider(hetznerProviderName, enableHetzner, wantHetznerNames)
		checkProvider(synthProviderName, enableSynth, wantSynthNames)
	}
	if got := s.keys(); len(got) != 2 {
		t.Errorf("leftover objects after disabling both providers = %v, want only the 2 foreign objects", got)
	}
}

func TestReadHetznerStorageDriftSidecarsMissingDSAndLongOCITag(t *testing.T) {
	t.Parallel()
	runCase := func(tag string, mutate func(s *fakeClusterServer)) string {
		t.Helper()
		s, b := newFakeClusterServer(t)
		skipCredentialVerify(b)
		makeHCloudCSIReadyHook(s)
		cfg := model.StorageConfig{
			Default: "local",
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
				testHetznerProvider("ext4", "", "", "tok1", tag),
			},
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
		dep := s.get(fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName)).DeepCopy()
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
		ds := s.get(fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName)).DeepCopy()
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
		ds := s.get(fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName)).DeepCopy()
		lbls := ds.GetLabels()
		lbls[versionLabel] = "v2.24.0"
		ds.SetLabels(lbls)
		s.put(ds)
	}); got != "" {
		t.Errorf("DS version mismatch: live version = %q, want empty", got)
	}
	if got := runCase("v2.25.0", func(s *fakeClusterServer) {
		s.mu.Lock()
		delete(s.objs, fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName))
		s.mu.Unlock()
	}); got != "" {
		t.Errorf("missing DS: live version = %q, want empty", got)
	}
}

type syntheticSTSDriver struct {
	resizeMode model.ResizeMode
}

const (
	synthProviderName   = "synth"
	synthPartName       = "synth-csi"
	synthCSIDriverName  = "csi.synth.example"
	synthControllerName = "synth-csi-controller"
	synthNodeName       = "synth-csi-node"
	synthSecretName     = "synth-csi-creds"
	synthDriverCont     = "synth-csi-driver"
)

func (d syntheticSTSDriver) Spec() model.StorageProviderSpec {
	rm := d.resizeMode
	if rm == 0 {
		rm = model.ResizeOnline
	}
	return model.StorageProviderSpec{
		Name:      synthProviderName,
		Versioned: true,
		BackendOptions: []model.StorageOptionSpec{
			{Name: "tier", Kind: model.StorageOptionEnum, Allowed: []string{"std", "fast"}, Default: "std"},
		},
		Credentials: []model.StorageCredentialSpec{
			{Name: "access_key", Required: true},
			{Name: "secret_key", Required: true},
		},
		Volume: model.VolumeCapabilities{
			Movable: true,
			Resize:  rm,
			Bounds:  model.VolumeSizeBounds{DefaultSize: "10Gi", MinUnits: 10, MaxUnits: 1000, UnitRule: model.SizeUnitGiB},
		},
	}
}

func (d syntheticSTSDriver) ValidateProvider(model.StorageProvider) error {
	return nil
}

func (d syntheticSTSDriver) VerifyCredentials(context.Context, orchestrator.Host, model.StorageProvider) error {
	return nil
}

func (d syntheticSTSDriver) BuildCSIPlan(cfg model.StorageProvider) (csiPlan, error) {
	ver := cfg.Version
	if ver == "" {
		ver = "v1.0.0"
	}
	secretHash := cfg.SecretHash
	if secretHash == "" && len(cfg.Credentials) > 0 {
		secretHash = model.StorageSecretHash(cfg.Credentials)
	}
	saCtrl := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ServiceAccount",
		"metadata": map[string]any{
			"name":      synthControllerName,
			"namespace": csiNamespace,
			"labels":    storageLabels(synthPartName, synthProviderName, componentController),
		},
	}}
	sec := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name":        synthSecretName,
			"namespace":   csiNamespace,
			"labels":      storageLabels(synthPartName, synthProviderName, componentController),
			"annotations": map[string]any{secretHashAnnotation: secretHash},
		},
		"type": "Opaque",
		"data": map[string]any{
			"access_key": base64.StdEncoding.EncodeToString([]byte(cfg.Credentials["access_key"])),
			"secret_key": base64.StdEncoding.EncodeToString([]byte(cfg.Credentials["secret_key"])),
		},
	}}
	csiDrv := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "storage.k8s.io/v1",
		"kind":       "CSIDriver",
		"metadata": map[string]any{
			"name":   synthCSIDriverName,
			"labels": storageLabels(synthPartName, synthProviderName, ""),
		},
		"spec": map[string]any{"attachRequired": true},
	}}
	sts := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "StatefulSet",
		"metadata": map[string]any{
			"name":      synthControllerName,
			"namespace": csiNamespace,
			"labels":    versionedStorageLabels(synthPartName, synthProviderName, componentController, ver),
		},
		"spec": map[string]any{
			"serviceName": synthControllerName,
			"replicas":    int64(1),
			"selector": map[string]any{
				"matchLabels": csiWorkloadSelector(synthPartName, componentController),
			},
			"template": map[string]any{
				"metadata": map[string]any{
					"labels":      storageLabels(synthPartName, synthProviderName, componentController),
					"annotations": map[string]any{secretHashAnnotation: secretHash},
				},
				"spec": map[string]any{
					"serviceAccountName": synthControllerName,
					"containers": []any{
						map[string]any{
							"name":  synthDriverCont,
							"image": "registry.example/synth-csi:" + ver,
						},
					},
				},
			},
		},
	}}
	ds := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "DaemonSet",
		"metadata": map[string]any{
			"name":      synthNodeName,
			"namespace": csiNamespace,
			"labels":    versionedStorageLabels(synthPartName, synthProviderName, componentNode, ver),
		},
		"spec": map[string]any{
			"selector": map[string]any{
				"matchLabels": csiWorkloadSelector(synthPartName, componentNode),
			},
			"template": map[string]any{
				"metadata": map[string]any{
					"labels": storageLabels(synthPartName, synthProviderName, componentNode),
				},
				"spec": map[string]any{
					"containers": []any{
						map[string]any{
							"name":  synthDriverCont,
							"image": "registry.example/synth-csi:" + ver,
						},
					},
				},
			},
		},
	}}
	var scs []*unstructured.Unstructured
	for _, b := range cfg.Backends {
		tier := b.Options["tier"]
		if tier == "" {
			tier = "std"
		}
		scs = append(scs, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion":           "storage.k8s.io/v1",
			"kind":                 "StorageClass",
			"metadata":             map[string]any{"name": b.Name, "labels": storageClassLabels(synthPartName, synthProviderName, b.Name, "")},
			"provisioner":          synthCSIDriverName,
			"reclaimPolicy":        "Delete",
			"volumeBindingMode":    "WaitForFirstConsumer",
			"allowVolumeExpansion": true,
			"parameters":           map[string]any{"tier": tier},
		}})
	}
	objs := []*unstructured.Unstructured{saCtrl, sec, csiDrv, sts, ds}
	objs = append(objs, scs...)

	ctrlSel := csiPodSelectorString(synthPartName, synthProviderName, componentController)
	nodeSel := csiPodSelectorString(synthPartName, synthProviderName, componentNode)
	return csiPlan{
		PartName:           synthPartName,
		CSIDriverName:      synthCSIDriverName,
		Namespace:          csiNamespace,
		ControllerKind:     csiControllerStatefulSet,
		ControllerName:     synthControllerName,
		ControllerSelector: ctrlSel,
		DriverContainer:    synthDriverCont,
		NodeDaemonSetName:  synthNodeName,
		NodeSelector:       nodeSel,
		SecretName:         synthSecretName,
		StorageClasses:     scs,
		Objects:            objs,
		TeardownStages: []storageTeardownStage{
			{label: "removing storage classes and CSI driver", objs: append(slices.Clone(scs), csiDrv)},
			{label: "removing controller", objs: []*unstructured.Unstructured{sts}, waitPodSelector: ctrlSel},
			{label: "removing node plugin", objs: []*unstructured.Unstructured{ds}, waitPodSelector: nodeSel},
			{label: "removing credentials", objs: []*unstructured.Unstructured{sec}},
			{label: "removing RBAC", objs: []*unstructured.Unstructured{saCtrl}},
		},
	}, nil
}

func (d syntheticSTSDriver) InspectLive(snap csiLiveSnapshot) (string, map[string]string, []model.StorageBackendState, bool, bool) {
	sts := snap.ProviderObjects["StatefulSet/"+synthControllerName]
	ds := snap.ProviderObjects["DaemonSet/"+synthNodeName]
	sec := snap.ProviderObjects["Secret/"+synthSecretName]
	var ver string
	if sts != nil {
		ver = sts.GetLabels()[versionLabel]
	}
	imagesMatch := sts != nil && ds != nil && ver != "" && ds.GetLabels()[versionLabel] == ver
	secretConsistent := false
	if sec != nil {
		akB64, _, _ := unstructured.NestedString(sec.Object, "data", "access_key")
		skB64, _, _ := unstructured.NestedString(sec.Object, "data", "secret_key")
		ak, err1 := base64.StdEncoding.DecodeString(akB64)
		sk, err2 := base64.StdEncoding.DecodeString(skB64)
		if err1 == nil && err2 == nil && len(ak) > 0 && len(sk) > 0 {
			secretConsistent = sec.GetAnnotations()[secretHashAnnotation] == model.StorageSecretHash(map[string]string{
				"access_key": string(ak),
				"secret_key": string(sk),
			})
		}
	}
	var backends []model.StorageBackendState
	for _, sc := range snap.StorageClasses {
		tier := sc.Parameters["tier"]
		if tier == "" {
			tier = "std"
		}
		backends = append(backends, model.StorageBackendState{
			Name:    sc.Name,
			Options: map[string]string{"tier": tier},
			Ready:   true,
		})
	}
	return ver, nil, backends, secretConsistent, imagesMatch
}

func TestStatefulSetStorageDriverRolloutStalePodCrashLoopAndTeardown(t *testing.T) {
	t.Parallel()

	t.Run("rollout waits for UpdateRevision == CurrentRevision, stale pod drain, multi-backend prune, and staged teardown", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		b.drivers = []storageDriver{localStorageDriver{}, syntheticSTSDriver{}}

		creds := map[string]string{"access_key": "ak-1", "secret_key": "sk-1"}
		wantHash := model.StorageSecretHash(creds)
		oldPodKey := fakeObjKey("", "pods", csiNamespace, "synth-csi-controller-0-old")
		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": map[string]any{
				"name":        "synth-csi-controller-0-old",
				"namespace":   csiNamespace,
				"labels":      storageLabels(synthPartName, synthProviderName, componentController),
				"annotations": map[string]any{secretHashAnnotation: "0000000000000000"},
			},
			"status": map[string]any{"phase": "Running"},
		}})

		stsPolls := 0
		podPolls := 0
		s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			if key == fakeObjKey("", "pods", csiNamespace, "") {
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
			case fakeObjKey("apps", "statefulsets", csiNamespace, synthControllerName):
				stsPolls++
				cp := obj.DeepCopy()
				curRev := "rev-old"
				if stsPolls >= 2 {
					curRev = "rev-new"
				}
				cp.Object["status"] = map[string]any{
					"observedGeneration": cp.GetGeneration(),
					"replicas":           int64(1),
					"updatedReplicas":    int64(1),
					"readyReplicas":      int64(1),
					"currentRevision":    curRev,
					"updateRevision":     "rev-new",
				}
				return 200, cp.Object, true
			case fakeObjKey("apps", "daemonsets", csiNamespace, synthNodeName):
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

		cfg := model.StorageConfig{
			Default: "local",
			Providers: []model.StorageProvider{
				{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
				{
					Name:        synthProviderName,
					Version:     "v1.0.0",
					Credentials: creds,
					Backends: []model.StorageBackend{
						{Name: "synth-std", Options: map[string]string{"tier": "std"}},
						{Name: "synth-fast", Options: map[string]string{"tier": "fast"}},
					},
				},
			},
		}
		if err := b.ReconcileStorage(t.Context(), cfg, nil); err != nil {
			t.Fatalf("ReconcileStorage(enable 2 backends): %v", err)
		}
		if stsPolls < 2 {
			t.Errorf("expected StatefulSet rollout to poll while currentRevision != updateRevision, got %d polls", stsPolls)
		}
		if podPolls < 2 {
			t.Errorf("expected stale controller pod drain to poll, got %d polls", podPolls)
		}

		st, err := b.ClusterState(t.Context())
		if err != nil {
			t.Fatalf("ClusterState: %v", err)
		}
		si := slices.IndexFunc(st.Storage, func(x model.StorageProviderState) bool { return x.Name == synthProviderName })
		if si < 0 || !st.Storage[si].Ready || st.Storage[si].SecretHash != wantHash || len(st.Storage[si].Backends) != 2 {
			t.Fatalf("ClusterState synth = %+v", st.Storage)
		}

		pvcKey := fakeObjKey("", "persistentvolumeclaims", "acme-prod-api", "wal")
		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "PersistentVolumeClaim",
			"metadata": map[string]any{
				"name":      "wal",
				"namespace": "acme-prod-api",
				"labels":    map[string]any{projectLabel: "acme", environmentLabel: "prod", appLabel: "api"},
			},
			"spec": map[string]any{"storageClassName": "synth-fast"},
		}})
		cfgOne := cfg
		cfgOne.Providers = []model.StorageProvider{
			{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
			{
				Name:        synthProviderName,
				Version:     "v1.0.0",
				Credentials: creds,
				Backends:    []model.StorageBackend{{Name: "synth-std", Options: map[string]string{"tier": "std"}}},
			},
		}
		if err := b.ReconcileStorage(t.Context(), cfgOne, nil); err == nil || !strings.Contains(err.Error(), "acme/prod/api/wal") {
			t.Fatalf("prune in-use backend = %v, want acme/prod/api/wal error", err)
		}

		s.mu.Lock()
		delete(s.objs, pvcKey)
		s.mu.Unlock()
		if err := b.ReconcileStorage(t.Context(), cfgOne, nil); err != nil {
			t.Fatalf("prune unused backend: %v", err)
		}
		if s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", "synth-fast")) != nil {
			t.Error("StorageClass/synth-fast was not pruned")
		}
		if s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", "synth-std")) == nil {
			t.Error("StorageClass/synth-std was unexpectedly deleted")
		}

		ctrlPodKey := fakeObjKey("", "pods", csiNamespace, "synth-csi-controller-0")
		nodePodKey := fakeObjKey("", "pods", csiNamespace, "synth-csi-node-0")
		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": map[string]any{
				"name":      "synth-csi-controller-0",
				"namespace": csiNamespace,
				"labels":    storageLabels(synthPartName, synthProviderName, componentController),
			},
		}})
		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": map[string]any{
				"name":      "synth-csi-node-0",
				"namespace": csiNamespace,
				"labels":    storageLabels(synthPartName, synthProviderName, componentNode),
			},
		}})
		ctrlTeardownPolls, nodeTeardownPolls := 0, 0
		s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			if key == fakeObjKey("", "pods", csiNamespace, "") {
				if s.objs[fakeObjKey("apps", "statefulsets", csiNamespace, synthControllerName)] == nil && s.objs[ctrlPodKey] != nil {
					ctrlTeardownPolls++
					if ctrlTeardownPolls >= 2 {
						delete(s.objs, ctrlPodKey)
					}
				}
				if s.objs[fakeObjKey("apps", "daemonsets", csiNamespace, synthNodeName)] == nil && s.objs[nodePodKey] != nil {
					nodeTeardownPolls++
					if nodeTeardownPolls >= 2 {
						delete(s.objs, nodePodKey)
					}
				}
			}
			return 0, nil, false
		}
		s.onDelete = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			if key == fakeObjKey("apps", "daemonsets", csiNamespace, synthNodeName) && s.objs[ctrlPodKey] != nil {
				t.Errorf("DaemonSet deleted before StatefulSet controller pod exited")
			}
			if key == fakeObjKey("", "secrets", csiNamespace, synthSecretName) && s.objs[nodePodKey] != nil {
				t.Errorf("Secret deleted before node pod exited")
			}
			return 0, nil, false
		}
		if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err != nil {
			t.Fatalf("disable synth provider: %v", err)
		}
		if ctrlTeardownPolls < 2 || nodeTeardownPolls < 2 {
			t.Errorf("teardown pod polls = (%d, %d), want >= 2 each", ctrlTeardownPolls, nodeTeardownPolls)
		}
		dels := s.deletes()
		idx := func(k string) int {
			i := slices.Index(dels, k)
			if i < 0 {
				t.Fatalf("missing delete %s in %v", k, dels)
			}
			return i
		}
		scIdx := idx(fakeObjKey("storage.k8s.io", "storageclasses", "", "synth-std"))
		drvIdx := idx(fakeObjKey("storage.k8s.io", "csidrivers", "", synthCSIDriverName))
		stsIdx := idx(fakeObjKey("apps", "statefulsets", csiNamespace, synthControllerName))
		dsIdx := idx(fakeObjKey("apps", "daemonsets", csiNamespace, synthNodeName))
		secIdx := idx(fakeObjKey("", "secrets", csiNamespace, synthSecretName))
		saIdx := idx(fakeObjKey("", "serviceaccounts", csiNamespace, synthControllerName))
		recIdx := idx(fakeObjKey("", "configmaps", systemNamespace, storageStateName(synthProviderName)))
		if !(scIdx < stsIdx && drvIdx < stsIdx && stsIdx < dsIdx && dsIdx < secIdx && secIdx < saIdx && saIdx < recIdx) {
			t.Errorf("StatefulSet teardown order violated: %v", dels)
		}
		if len(s.keys()) != 0 {
			t.Errorf("leftover objects after StatefulSet teardown: %v", s.keys())
		}
	})

	t.Run("crash-looping StatefulSet controller fails fast without credential leak", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		b.drivers = []storageDriver{localStorageDriver{}, syntheticSTSDriver{}}

		creds := map[string]string{"access_key": "ak-secret-1", "secret_key": "sk-secret-2"}
		hash := model.StorageSecretHash(creds)
		s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			if obj != nil && key == fakeObjKey("apps", "statefulsets", csiNamespace, synthControllerName) {
				cp := obj.DeepCopy()
				cp.Object["status"] = map[string]any{
					"observedGeneration": cp.GetGeneration(),
					"replicas":           int64(1),
					"updatedReplicas":    int64(1),
					"readyReplicas":      int64(0),
					"currentRevision":    "rev-1",
					"updateRevision":     "rev-1",
				}
				return 200, cp.Object, true
			}
			return 0, nil, false
		}
		s.put(&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": map[string]any{
				"name":        "synth-csi-controller-0",
				"namespace":   csiNamespace,
				"labels":      storageLabels(synthPartName, synthProviderName, componentController),
				"annotations": map[string]any{secretHashAnnotation: hash},
			},
			"status": map[string]any{
				"containerStatuses": []any{
					map[string]any{
						"name":         synthDriverCont,
						"restartCount": int64(2),
						"state":        map[string]any{"waiting": map[string]any{"reason": "CrashLoopBackOff"}},
					},
				},
			},
		}})
		err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default: "local",
			Providers: []model.StorageProvider{{
				Name:        synthProviderName,
				Version:     "v1.0.0",
				SecretHash:  hash,
				Credentials: creds,
				Backends:    []model.StorageBackend{{Name: "synth-std"}},
			}},
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "crash-looping") {
			t.Fatalf("ReconcileStorage = %v, want crash-looping error", err)
		}
		if strings.Contains(err.Error(), "ak-secret-1") || strings.Contains(err.Error(), "sk-secret-2") {
			t.Errorf("error leaked credentials: %q", err.Error())
		}
	})
}

func TestReconcileStoragePhase1PreflightTwoProvidersBeforeMutation(t *testing.T) {
	t.Parallel()

	cases := map[string]*unstructured.Unstructured{
		"foreign object on second provider": {Object: map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "StatefulSet",
			"metadata": map[string]any{
				"name":      synthControllerName,
				"namespace": csiNamespace,
			},
		}},
		"terminating state ConfigMap on second provider": {Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":              storageStateName(synthProviderName),
				"namespace":         systemNamespace,
				"deletionTimestamp": "2026-12-17T09:00:00Z",
				"labels":            storageLabels(synthPartName, synthProviderName, ""),
			},
		}},
	}

	for name, blocker := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, b := newFakeClusterServer(t)
			b.drivers = []storageDriver{localStorageDriver{}, hetznerStorageDriver{}, syntheticSTSDriver{}}
			s.put(blocker.DeepCopy())
			beforeKeys := s.keys()

			cfg := model.StorageConfig{
				Default: "local",
				Providers: []model.StorageProvider{
					{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
					testHetznerProvider("ext4", "", "", "tok-1", testHCloudCSIVersion),
					{
						Name:        synthProviderName,
						Version:     "v1.0.0",
						Credentials: map[string]string{"access_key": "ak-1", "secret_key": "sk-1"},
						Backends:    []model.StorageBackend{{Name: "synth-std"}},
					},
				},
			}

			var told []orchestrator.Progress
			err := b.ReconcileStorage(t.Context(), cfg, func(p orchestrator.Progress) {
				told = append(told, p)
			})
			if err == nil {
				t.Fatalf("ReconcileStorage succeeded despite %s", name)
			}
			if !slices.Equal(s.keys(), beforeKeys) {
				t.Errorf("cluster mutated before Phase 1 conflict refused: before=%v after=%v", beforeKeys, s.keys())
			}
			if len(told) != 0 {
				t.Errorf("Phase 1 preflight refusal told progress steps: %+v", told)
			}
		})
	}
}

func TestReconcileStorageProgressImmutableSCReplaceAndMultiProviderTeardown(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	b.drivers = []storageDriver{localStorageDriver{}, noopVerifyDriver{hetznerStorageDriver{}}, syntheticSTSDriver{}}

	readyHook := func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if obj == nil {
			return 0, nil, false
		}
		switch key {
		case fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration": cp.GetGeneration(),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"availableReplicas":  int64(1),
			}
			return 200, cp.Object, true
		case fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration":     cp.GetGeneration(),
				"desiredNumberScheduled": int64(1),
				"updatedNumberScheduled": int64(1),
				"numberReady":            int64(1),
			}
			return 200, cp.Object, true
		case fakeObjKey("apps", "statefulsets", csiNamespace, synthControllerName):
			cp := obj.DeepCopy()
			cp.Object["status"] = map[string]any{
				"observedGeneration": cp.GetGeneration(),
				"replicas":           int64(1),
				"updatedReplicas":    int64(1),
				"readyReplicas":      int64(1),
				"currentRevision":    "rev-1",
				"updateRevision":     "rev-1",
			}
			return 200, cp.Object, true
		case fakeObjKey("apps", "daemonsets", csiNamespace, synthNodeName):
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
	s.onGet = readyHook

	synthProv := model.StorageProvider{
		Name:        synthProviderName,
		Version:     "v1.0.0",
		Credentials: map[string]string{"access_key": "ak-1", "secret_key": "sk-1"},
		Backends:    []model.StorageBackend{{Name: "synth-std"}},
	}
	cfgBoth := model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{
			{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
			testHetznerProvider("ext4", "", "", "tok-1", testHCloudCSIVersion),
			synthProv,
		},
	}
	if err := b.ReconcileStorage(t.Context(), cfgBoth, nil); err != nil {
		t.Fatalf("enable both providers: %v", err)
	}

	scKey := fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner")
	scDeleteHeld := false
	scGetAfterDelete := 0
	s.onDelete = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == scKey && !scDeleteHeld {
			scDeleteHeld = true
			return 200, map[string]any{"kind": "Status", "status": "Success"}, true
		}
		return 0, nil, false
	}
	s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == scKey && scDeleteHeld {
			scGetAfterDelete++
			if scGetAfterDelete >= 2 {
				delete(s.objs, scKey)
				scDeleteHeld = false
				return 404, apierrors.NewNotFound(corev1.Resource("storageclasses"), "hetzner").Status(), true
			}
			return 200, obj.Object, true
		}
		return readyHook(s, key, obj)
	}

	cfgReplace := model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{
			{Name: "local", Backends: []model.StorageBackend{{Name: "local"}}},
			testHetznerProvider("xfs", "", "", "tok-1", testHCloudCSIVersion),
			synthProv,
		},
	}
	var replaceEvents []orchestrator.Progress
	if err := b.ReconcileStorage(t.Context(), cfgReplace, func(p orchestrator.Progress) {
		replaceEvents = append(replaceEvents, p)
	}); err != nil {
		t.Fatalf("immutable SC replace: %v", err)
	}
	var sawReplacing, sawWaitingRemoval, sawReplacedDone bool
	for _, ev := range replaceEvents {
		if ev.Step == orchestrator.Applying && ev.Item == "hetzner" {
			switch {
			case ev.State == "replacing" && ev.Outcome == orchestrator.Waiting:
				sawReplacing = true
			case ev.State == "waiting for removal" && ev.Outcome == orchestrator.Waiting:
				sawWaitingRemoval = true
			case ev.State == "replaced" && ev.Outcome == orchestrator.Done:
				sawReplacedDone = true
			}
		}
	}
	if !sawReplacing || !sawWaitingRemoval || !sawReplacedDone {
		t.Errorf("immutable SC replacement progress = %+v, want replacing, waiting for removal, and replaced(Done)", replaceEvents)
	}

	s.onDelete = nil
	s.onGet = nil
	var removeEvents []orchestrator.Progress
	if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), func(p orchestrator.Progress) {
		removeEvents = append(removeEvents, p)
	}); err != nil {
		t.Fatalf("disable both providers: %v", err)
	}

	doneItems := map[string]bool{}
	seenHetzner, seenSynth := false, false
	for _, ev := range removeEvents {
		if ev.Step != orchestrator.Removing || ev.Item == "" {
			continue
		}
		if doneItems[ev.Item] {
			t.Errorf("teardown reused Progress.Item %q after Outcome: Done", ev.Item)
		}
		switch {
		case strings.HasPrefix(ev.Item, "hetzner/"):
			seenHetzner = true
		case strings.HasPrefix(ev.Item, "synth/"):
			seenSynth = true
		default:
			t.Errorf("teardown Progress.Item %q is not namespaced by provider", ev.Item)
		}
		if ev.Outcome == orchestrator.Done {
			doneItems[ev.Item] = true
		}
	}
	if !seenHetzner || !seenSynth {
		t.Errorf("expected teardown items for both hetzner and synth, got %+v", removeEvents)
	}
	if len(s.keys()) != 0 {
		t.Errorf("leftover objects after removing both providers: %v", s.keys())
	}
}

func TestReconcileStorageRetryTeardownPreservesRecordedStorageClassGuard(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	skipCredentialVerify(b)
	makeHCloudCSIReadyHook(s)

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{
			testHetznerProvider("ext4", "", "", "tok-1", testHCloudCSIVersion),
		},
	}, nil); err != nil {
		t.Fatalf("enable: %v", err)
	}

	scKey := fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner")
	injected := false
	s.onDelete = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
		if key == scKey && !injected {
			injected = true
			pvc := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "v1",
				"kind":       "PersistentVolumeClaim",
				"metadata": map[string]any{
					"name":      "uploads",
					"namespace": "acme-prod-app",
					"labels":    map[string]any{projectLabel: "acme", environmentLabel: "prod", appLabel: "app"},
				},
				"spec": map[string]any{
					"storageClassName": "hetzner",
				},
			}}
			pvc.SetUID("uid-pvc-race")
			pvc.SetResourceVersion("99")
			s.objs[objectPathKey(pvc)] = pvc
		}
		return 0, nil, false
	}

	err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil)
	if err == nil || !strings.Contains(err.Error(), "acme/prod/app/uploads") {
		t.Fatalf("first disable = %v, want acme/prod/app/uploads refusal after Stage 0", err)
	}
	s.onDelete = nil

	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState: %v", err)
	}
	hi := slices.IndexFunc(st.Storage, func(p model.StorageProviderState) bool { return p.Name == "hetzner" })
	if hi < 0 || !slices.Contains(st.Storage[hi].InUseBy, "acme/prod/app/uploads") {
		t.Errorf("ClusterState after aborted Stage 0 lost InUseBy for pending PVC: %+v", st.Storage)
	}

	if err := b.ReconcileStorage(t.Context(), localOnlyStorageConfig(), nil); err == nil || !strings.Contains(err.Error(), "acme/prod/app/uploads") {
		t.Fatalf("retry disable after aborted Stage 0 = %v, want refusal (remaining keys: %v)", err, s.keys())
	}
	if s.get(fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName)) == nil {
		t.Error("retry disable deleted hcloud-csi-controller while pending PVC still existed")
	}
}

func TestApplyCSIProviderPrunesOrphanedOwnedStorageClassMissingFromRecord(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	skipCredentialVerify(b)
	makeHCloudCSIReadyHook(s)

	cfgTwo := model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{{
			Name:        hetznerProviderName,
			Version:     testHCloudCSIVersion,
			Credentials: map[string]string{"token": "tok-1"},
			Backends: []model.StorageBackend{
				{Name: "hetzner-ext4", Options: map[string]string{"fs": "ext4"}},
				{Name: "hetzner-xfs", Options: map[string]string{"fs": "xfs"}},
			},
		}},
	}
	if err := b.ReconcileStorage(t.Context(), cfgTwo, nil); err != nil {
		t.Fatalf("enable 2 backends: %v", err)
	}

	s.mu.Lock()
	delete(s.objs, fakeObjKey("", "configmaps", systemNamespace, storageStateName(hetznerProviderName)))
	s.mu.Unlock()

	cfgOne := model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{{
			Name:        hetznerProviderName,
			Version:     testHCloudCSIVersion,
			Credentials: map[string]string{"token": "tok-1"},
			Backends: []model.StorageBackend{
				{Name: "hetzner-ext4", Options: map[string]string{"fs": "ext4"}},
			},
		}},
	}
	if err := b.ReconcileStorage(t.Context(), cfgOne, nil); err != nil {
		t.Fatalf("reconcile to 1 backend: %v", err)
	}
	if s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner-xfs")) != nil {
		t.Error("StorageClass/hetzner-xfs was not pruned when missing from state ConfigMap")
	}
	if s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner-ext4")) == nil {
		t.Error("StorageClass/hetzner-ext4 was unexpectedly deleted")
	}
}

func TestReconcileStorageRejectsMismatchedSecretHash(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	skipCredentialVerify(b)
	makeHCloudCSIReadyHook(s)

	p1 := testHetznerProvider("ext4", "", "", "tok-alpha", testHCloudCSIVersion)
	p1.SecretHash = model.StorageSecretHash(p1.Credentials)
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{Default: "local", Providers: []model.StorageProvider{p1}}, nil); err != nil {
		t.Fatalf("enable: %v", err)
	}

	p2 := p1.Clone()
	p2.Credentials["token"] = "tok-beta"
	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{Default: "local", Providers: []model.StorageProvider{p2}}, nil); err == nil || !strings.Contains(err.Error(), "secret hash") {
		t.Fatalf("ReconcileStorage with stale SecretHash = %v, want secret hash mismatch error", err)
	}

	st, err := b.ClusterState(t.Context())
	if err != nil {
		t.Fatalf("ClusterState: %v", err)
	}
	hi := slices.IndexFunc(st.Storage, func(p model.StorageProviderState) bool { return p.Name == hetznerProviderName })
	if hi < 0 || !st.Storage[hi].Ready || st.Storage[hi].SecretHash != p1.SecretHash {
		t.Errorf("cluster state mutated after rejected stale SecretHash: %+v", st.Storage)
	}
}

func TestWaitCSIProviderReadyRejectsForeignWorkload(t *testing.T) {
	t.Parallel()

	t.Run("foreign controller Deployment", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		skipCredentialVerify(b)
		depKey := fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName)
		dsKey := fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName)
		swapped := false
		s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			if obj == nil {
				return 0, nil, false
			}
			if key == depKey {
				if !swapped && s.objs[dsKey] != nil {
					swapped = true
					foreign := &unstructured.Unstructured{Object: map[string]any{
						"apiVersion": "apps/v1",
						"kind":       "Deployment",
						"metadata":   map[string]any{"name": hcloudControllerName, "namespace": csiNamespace, "uid": "uid-foreign-dep", "generation": int64(1)},
						"spec":       map[string]any{"replicas": int64(1)},
						"status":     map[string]any{"observedGeneration": int64(1), "replicas": int64(1), "updatedReplicas": int64(1), "availableReplicas": int64(1)},
					}}
					s.objs[depKey] = foreign
					return 200, foreign.Object, true
				}
				cp := obj.DeepCopy()
				cp.Object["status"] = map[string]any{"observedGeneration": cp.GetGeneration(), "replicas": int64(1), "updatedReplicas": int64(1), "availableReplicas": int64(1)}
				return 200, cp.Object, true
			}
			if key == dsKey {
				cp := obj.DeepCopy()
				cp.Object["status"] = map[string]any{"observedGeneration": cp.GetGeneration(), "desiredNumberScheduled": int64(1), "updatedNumberScheduled": int64(1), "numberReady": int64(1)}
				return 200, cp.Object, true
			}
			return 0, nil, false
		}

		err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default:   "local",
			Providers: []model.StorageProvider{testHetznerProvider("ext4", "", "", "tok-1", testHCloudCSIVersion)},
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "not managed by moostack") {
			t.Fatalf("ReconcileStorage on foreign Deployment = %v, want not managed by moostack error", err)
		}
	})

	t.Run("foreign node DaemonSet", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		skipCredentialVerify(b)
		depKey := fakeObjKey("apps", "deployments", csiNamespace, hcloudControllerName)
		dsKey := fakeObjKey("apps", "daemonsets", csiNamespace, hcloudNodeName)
		swapped := false
		s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			if obj == nil {
				return 0, nil, false
			}
			if key == depKey {
				cp := obj.DeepCopy()
				cp.Object["status"] = map[string]any{"observedGeneration": cp.GetGeneration(), "replicas": int64(1), "updatedReplicas": int64(1), "availableReplicas": int64(1)}
				return 200, cp.Object, true
			}
			if key == dsKey {
				if !swapped && s.objs[depKey] != nil {
					swapped = true
					foreign := &unstructured.Unstructured{Object: map[string]any{
						"apiVersion": "apps/v1",
						"kind":       "DaemonSet",
						"metadata":   map[string]any{"name": hcloudNodeName, "namespace": csiNamespace, "uid": "uid-foreign-ds", "generation": int64(1)},
						"status":     map[string]any{"observedGeneration": int64(1), "desiredNumberScheduled": int64(1), "updatedNumberScheduled": int64(1), "numberReady": int64(1)},
					}}
					s.objs[dsKey] = foreign
					return 200, foreign.Object, true
				}
				cp := obj.DeepCopy()
				cp.Object["status"] = map[string]any{"observedGeneration": cp.GetGeneration(), "desiredNumberScheduled": int64(1), "updatedNumberScheduled": int64(1), "numberReady": int64(1)}
				return 200, cp.Object, true
			}
			return 0, nil, false
		}

		err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default:   "local",
			Providers: []model.StorageProvider{testHetznerProvider("ext4", "", "", "tok-1", testHCloudCSIVersion)},
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "not managed by moostack") {
			t.Fatalf("ReconcileStorage on foreign DaemonSet = %v, want not managed by moostack error", err)
		}
	})

	t.Run("foreign controller StatefulSet", func(t *testing.T) {
		t.Parallel()
		s, b := newFakeClusterServer(t)
		b.drivers = []storageDriver{localStorageDriver{}, syntheticSTSDriver{}}
		stsKey := fakeObjKey("apps", "statefulsets", csiNamespace, synthControllerName)
		dsKey := fakeObjKey("apps", "daemonsets", csiNamespace, synthNodeName)
		swapped := false
		s.onGet = func(s *fakeClusterServer, key string, obj *unstructured.Unstructured) (int, any, bool) {
			if obj == nil {
				return 0, nil, false
			}
			if key == stsKey {
				if !swapped && s.objs[dsKey] != nil {
					swapped = true
					foreign := &unstructured.Unstructured{Object: map[string]any{
						"apiVersion": "apps/v1",
						"kind":       "StatefulSet",
						"metadata":   map[string]any{"name": synthControllerName, "namespace": csiNamespace, "uid": "uid-foreign-sts", "generation": int64(1)},
						"spec":       map[string]any{"replicas": int64(1)},
						"status":     map[string]any{"observedGeneration": int64(1), "replicas": int64(1), "updatedReplicas": int64(1), "readyReplicas": int64(1), "currentRevision": "r1", "updateRevision": "r1"},
					}}
					s.objs[stsKey] = foreign
					return 200, foreign.Object, true
				}
				cp := obj.DeepCopy()
				cp.Object["status"] = map[string]any{"observedGeneration": cp.GetGeneration(), "replicas": int64(1), "updatedReplicas": int64(1), "readyReplicas": int64(1), "currentRevision": "r1", "updateRevision": "r1"}
				return 200, cp.Object, true
			}
			if key == dsKey {
				cp := obj.DeepCopy()
				cp.Object["status"] = map[string]any{"observedGeneration": cp.GetGeneration(), "desiredNumberScheduled": int64(1), "updatedNumberScheduled": int64(1), "numberReady": int64(1)}
				return 200, cp.Object, true
			}
			return 0, nil, false
		}

		err := b.ReconcileStorage(t.Context(), model.StorageConfig{
			Default: "local",
			Providers: []model.StorageProvider{{
				Name:        synthProviderName,
				Version:     "v1.0.0",
				Credentials: map[string]string{"access_key": "ak-1", "secret_key": "sk-1"},
				Backends:    []model.StorageBackend{{Name: "synth-std"}},
			}},
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "not managed by moostack") {
			t.Fatalf("ReconcileStorage on foreign StatefulSet = %v, want not managed by moostack error", err)
		}
	})
}

func TestRedactStorageSecretsLongestValueFirst(t *testing.T) {
	t.Parallel()
	creds := map[string]string{
		"access_key": "abc",
		"secret_key": "abc_top_secret_999",
		"prefix":     "abc_top",
	}
	got := redactStorageSecrets("failed with secret abc_top_secret_999 and short abc", creds)
	if strings.Contains(got, "top_secret_999") || strings.Contains(got, "abc") {
		t.Errorf("redactStorageSecrets leaked secret material: %q", got)
	}
	if got != "failed with secret <redacted> and short <redacted>" {
		t.Errorf("redactStorageSecrets = %q", got)
	}
}

func TestApplyCSIProviderIgnoresForeignStorageClassWithPVCWhenPruning(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	skipCredentialVerify(b)
	makeHCloudCSIReadyHook(s)

	cfgTwo := model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{{
			Name:        hetznerProviderName,
			Version:     testHCloudCSIVersion,
			Credentials: map[string]string{"token": "tok-1"},
			Backends: []model.StorageBackend{
				{Name: "hetzner-ext4", Options: map[string]string{"fs": "ext4"}},
				{Name: "hetzner-xfs", Options: map[string]string{"fs": "xfs"}},
			},
		}},
	}
	if err := b.ReconcileStorage(t.Context(), cfgTwo, nil); err != nil {
		t.Fatalf("enable 2 backends: %v", err)
	}

	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion":  "storage.k8s.io/v1",
		"kind":        "StorageClass",
		"metadata":    map[string]any{"name": "hetzner-xfs"},
		"provisioner": "other.csi.driver",
	}})
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata":   map[string]any{"name": "foreign-vol", "namespace": "other-ns"},
		"spec":       map[string]any{"storageClassName": "hetzner-xfs"},
	}})

	cfgOne := model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{{
			Name:        hetznerProviderName,
			Version:     testHCloudCSIVersion,
			Credentials: map[string]string{"token": "tok-1"},
			Backends: []model.StorageBackend{
				{Name: "hetzner-ext4", Options: map[string]string{"fs": "ext4"}},
			},
		}},
	}
	if err := b.ReconcileStorage(t.Context(), cfgOne, nil); err != nil {
		t.Fatalf("reconcile removing backend whose StorageClass is now foreign failed: %v", err)
	}
	if s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner-xfs")) == nil {
		t.Error("foreign StorageClass/hetzner-xfs was unexpectedly deleted")
	}
}

func TestReplaceAndPruneStorageClassUseResourceVersionPrecondition(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	skipCredentialVerify(b)
	makeHCloudCSIReadyHook(s)

	if err := b.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{{
			Name:        hetznerProviderName,
			Version:     testHCloudCSIVersion,
			Credentials: map[string]string{"token": "tok-1"},
			Backends: []model.StorageBackend{
				{Name: "hetzner-ext4", Options: map[string]string{"fs": "ext4"}},
				{Name: "hetzner-xfs", Options: map[string]string{"fs": "xfs"}},
			},
		}},
	}, nil); err != nil {
		t.Fatalf("enable: %v", err)
	}

	var replaceHadUID, replaceHadRV bool
	var pruneHadUID, pruneHadRV bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/apis/storage.k8s.io/v1/storageclasses/") {
			rawBody, _ := io.ReadAll(r.Body)
			var opts metav1.DeleteOptions
			if err := json.Unmarshal(rawBody, &opts); err != nil {
				t.Errorf("decoding DeleteOptions for %s: %v (body=%q)", r.URL.Path, err, string(rawBody))
			}
			hasUID := opts.Preconditions != nil && opts.Preconditions.UID != nil && *opts.Preconditions.UID != ""
			hasRV := opts.Preconditions != nil && opts.Preconditions.ResourceVersion != nil && *opts.Preconditions.ResourceVersion != ""
			switch r.URL.Path {
			case "/apis/storage.k8s.io/v1/storageclasses/hetzner-ext4":
				replaceHadUID = hasUID
				replaceHadRV = hasRV
			case "/apis/storage.k8s.io/v1/storageclasses/hetzner-xfs":
				pruneHadUID = hasUID
				pruneHadRV = hasRV
			}
			r.Body = io.NopCloser(strings.NewReader(string(rawBody)))
		}
		s.serveHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	b2, err := New(&rest.Config{
		Host:          srv.URL,
		QPS:           -1,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	})
	if err != nil {
		t.Fatal(err)
	}
	b2.api.pollInterval = 5 * time.Millisecond
	skipCredentialVerify(b2)

	if err := b2.ReconcileStorage(t.Context(), model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{{
			Name:        hetznerProviderName,
			Version:     testHCloudCSIVersion,
			Credentials: map[string]string{"token": "tok-1"},
			Backends: []model.StorageBackend{
				{Name: "hetzner-ext4", Options: map[string]string{"fs": "xfs"}},
			},
		}},
	}, nil); err != nil {
		t.Fatalf("reconcile replace+prune: %v", err)
	}
	if !replaceHadUID || !replaceHadRV {
		t.Errorf("replaceStorageClassIfImmutableDiff preconditions: uid=%t rv=%t, want both true", replaceHadUID, replaceHadRV)
	}
	if !pruneHadUID || !pruneHadRV {
		t.Errorf("applyCSIProvider SC prune preconditions: uid=%t rv=%t, want both true", pruneHadUID, pruneHadRV)
	}
}

func TestHetznerInspectLiveValidatesStorageClassSpec(t *testing.T) {
	t.Parallel()
	drv := hetznerStorageDriver{}
	cfg := testHetznerProvider("ext4", "", "", "tok-1", testHCloudCSIVersion)
	cfg.SecretHash = model.StorageSecretHash(cfg.Credentials)
	plan, err := drv.BuildCSIPlan(cfg)
	if err != nil {
		t.Fatal(err)
	}
	baseObjs := map[string]*unstructured.Unstructured{}
	for _, o := range plan.Objects {
		baseObjs[o.GetKind()+"/"+o.GetName()] = o.DeepCopy()
	}

	validSC := func() storagev1.StorageClass {
		return storagev1.StorageClass{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "hetzner",
				Labels: map[string]string{managedByLabel: managedByValue, storageLabel: hetznerProviderName, storageBackendLabel: "hetzner"},
			},
			Provisioner:          hcloudCSIDriverName,
			AllowVolumeExpansion: ptr.To(true),
			VolumeBindingMode:    ptr.To(storagev1.VolumeBindingWaitForFirstConsumer),
			ReclaimPolicy:        ptr.To(corev1.PersistentVolumeReclaimDelete),
			Parameters:           map[string]string{"fsType": "ext4"},
		}
	}

	cases := []struct {
		name      string
		mutate    func(*storagev1.StorageClass)
		wantReady bool
	}{
		{name: "valid ext4", mutate: func(*storagev1.StorageClass) {}, wantReady: true},
		{name: "valid xfs", mutate: func(sc *storagev1.StorageClass) { sc.Parameters["fsType"] = "xfs" }, wantReady: true},
		{name: "wrong provisioner", mutate: func(sc *storagev1.StorageClass) { sc.Provisioner = "wrong.csi.driver" }, wantReady: false},
		{name: "allowVolumeExpansion false", mutate: func(sc *storagev1.StorageClass) { sc.AllowVolumeExpansion = ptr.To(false) }, wantReady: false},
		{name: "allowVolumeExpansion nil", mutate: func(sc *storagev1.StorageClass) { sc.AllowVolumeExpansion = nil }, wantReady: false},
		{name: "immediate binding mode", mutate: func(sc *storagev1.StorageClass) { sc.VolumeBindingMode = ptr.To(storagev1.VolumeBindingImmediate) }, wantReady: false},
		{name: "binding mode nil", mutate: func(sc *storagev1.StorageClass) { sc.VolumeBindingMode = nil }, wantReady: false},
		{name: "retain reclaim policy", mutate: func(sc *storagev1.StorageClass) { sc.ReclaimPolicy = ptr.To(corev1.PersistentVolumeReclaimRetain) }, wantReady: false},
		{name: "reclaim policy nil", mutate: func(sc *storagev1.StorageClass) { sc.ReclaimPolicy = nil }, wantReady: false},
		{name: "invalid fsType", mutate: func(sc *storagev1.StorageClass) { sc.Parameters["fsType"] = "ntfs" }, wantReady: false},
		{name: "missing fsType", mutate: func(sc *storagev1.StorageClass) { sc.Parameters = nil }, wantReady: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sc := validSC()
			tc.mutate(&sc)
			_, _, backends, _, _ := drv.InspectLive(csiLiveSnapshot{
				ProviderObjects: baseObjs,
				StorageClasses:  []storagev1.StorageClass{sc},
			})
			if len(backends) != 1 {
				t.Fatalf("backends = %+v, want 1", backends)
			}
			if backends[0].Ready != tc.wantReady {
				t.Errorf("InspectLive(%s).Ready = %t, want %t", tc.name, backends[0].Ready, tc.wantReady)
			}
		})
	}
}

func TestStorageProbeClientRejectsTLSBelow12(t *testing.T) {
	t.Parallel()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS10,
		MaxVersion: tls.VersionTLS11,
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	caPEM := string(pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: srv.Certificate().Raw,
	}))
	client, cleanup, err := newStorageProbeClient(&countingDialHost{}, "127.0.0.1", caPEM)
	if err != nil {
		t.Fatalf("newStorageProbeClient: %v", err)
	}
	defer cleanup()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if resp != nil {
		resp.Body.Close()
	}
	if err == nil {
		t.Fatal("newStorageProbeClient unexpectedly accepted a TLS 1.1 server")
	}
}

type providerOptRequiringDriver struct{ syntheticSTSDriver }

func (d providerOptRequiringDriver) Spec() model.StorageProviderSpec {
	sp := d.syntheticSTSDriver.Spec()
	sp.ProviderOptions = []model.StorageOptionSpec{
		{Name: "region", Kind: model.StorageOptionString},
	}
	sp.BackendOptions = []model.StorageOptionSpec{
		{Name: "tier", Kind: model.StorageOptionEnum, Allowed: []string{"std", "fast"}, Default: "std"},
		{Name: "zone", Kind: model.StorageOptionString, RequiresOption: "region"},
	}
	return sp
}

func TestReconcileStorageBackendRequiresProviderOption(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	drv := providerOptRequiringDriver{}
	b.drivers = []storageDriver{localStorageDriver{}, drv}

	cfgMissing := model.StorageConfig{
		Default: "local",
		Providers: []model.StorageProvider{{
			Name:        synthProviderName,
			Version:     "v1.0.0",
			Credentials: map[string]string{"access_key": "ak", "secret_key": "sk"},
			Backends:    []model.StorageBackend{{Name: "synth-z", Options: map[string]string{"tier": "std", "zone": "a"}}},
		}},
	}
	if err := b.ReconcileStorage(t.Context(), cfgMissing, nil); err == nil || !strings.Contains(err.Error(), `requires "region"`) {
		t.Fatalf("ReconcileStorage without required provider option = %v, want requires \"region\" error", err)
	}

	cfgPresent := cfgMissing
	cfgPresent.Providers[0].Options = map[string]string{"region": "eu-1"}
	plan, err := drv.BuildCSIPlan(cfgPresent.Providers[0])
	if err != nil {
		t.Fatal(err)
	}
	makeGenericCSIReadyHook(s, plan)
	if err := b.ReconcileStorage(t.Context(), cfgPresent, nil); err != nil {
		t.Fatalf("ReconcileStorage with required provider option present failed: %v", err)
	}
}

func TestLocalStorageDriverValidateProviderRejectsDuplicateAndSecretHash(t *testing.T) {
	t.Parallel()
	drv := localStorageDriver{}

	if err := drv.ValidateProvider(model.StorageProvider{
		Name:     "local",
		Backends: []model.StorageBackend{{Name: "local"}},
	}); err != nil {
		t.Errorf("valid local provider rejected: %v", err)
	}

	bad := map[string]model.StorageProvider{
		"non-empty SecretHash": {
			Name:       "local",
			SecretHash: "deadbeef01234567",
			Backends:   []model.StorageBackend{{Name: "local"}},
		},
		"duplicate local backend": {
			Name:     "local",
			Backends: []model.StorageBackend{{Name: "local"}, {Name: "local"}},
		},
		"non-empty version": {
			Name:     "local",
			Version:  "v1.0.0",
			Backends: []model.StorageBackend{{Name: "local"}},
		},
		"non-empty options": {
			Name:     "local",
			Options:  map[string]string{"k": "v"},
			Backends: []model.StorageBackend{{Name: "local"}},
		},
		"non-empty credentials": {
			Name:        "local",
			Credentials: map[string]string{"token": "tok"},
			Backends:    []model.StorageBackend{{Name: "local"}},
		},
		"unexpected backend name": {
			Name:     "local",
			Backends: []model.StorageBackend{{Name: "other"}},
		},
	}
	for name, cfg := range bad {
		if err := drv.ValidateProvider(cfg); err == nil {
			t.Errorf("localStorageDriver.ValidateProvider(%s) = nil, want error", name)
		}
	}
}

func TestApplyCSIProviderLowercaseRecordedStorageClassEnforcesInUseGuard(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)

	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "storage.k8s.io/v1",
		"kind":       "StorageClass",
		"metadata": map[string]any{
			"name":   "hetzner-old",
			"labels": storageClassLabels(partHCloudCSI, hetznerProviderName, "hetzner-old", testHCloudCSIVersion),
		},
		"provisioner": hcloudCSIDriverName,
	}})
	s.put(storageRecordObject(partHCloudCSI, hetznerProviderName, []objectEntry{
		{gk: schema.GroupKind{Group: "storage.k8s.io", Kind: "storageclass"}, name: "hetzner-old"},
	}))
	s.put(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata": map[string]any{
			"name":      "data",
			"namespace": "acme-prod-api",
			"labels":    map[string]any{projectLabel: "acme", environmentLabel: "prod", appLabel: "api"},
		},
		"spec": map[string]any{"storageClassName": "hetzner-old"},
	}})

	cfg := testHetznerProvider("ext4", "", "", "tok-1", testHCloudCSIVersion)
	plan, err := (hetznerStorageDriver{}).BuildCSIPlan(cfg)
	if err != nil {
		t.Fatalf("BuildCSIPlan: %v", err)
	}
	err = b.api.applyCSIProvider(t.Context(), hetznerProviderName, plan, entriesOf(plan.Objects), b.storageDrivers(), nil)
	if err == nil || !strings.Contains(err.Error(), "acme/prod/api/data") {
		t.Fatalf("applyCSIProvider(lowercase recorded SC in use) = %v, want in-use refusal naming acme/prod/api/data", err)
	}
	if s.get(fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner-old")) == nil {
		t.Fatal("in-use StorageClass/hetzner-old was deleted via lowercase record entry")
	}

	s2, b2 := newFakeClusterServer(t)
	s2.put(storageRecordObject(partHCloudCSI, hetznerProviderName, []objectEntry{
		{gk: schema.GroupKind{Group: "storage.k8s.io", Kind: "StorageClass"}, namespace: kubeSystemNamespace, name: "hetzner"},
	}))
	if err := b2.api.applyCSIProvider(t.Context(), hetznerProviderName, plan, entriesOf(plan.Objects), b2.storageDrivers(), nil); err != nil {
		t.Fatalf("applyCSIProvider(malformed namespaced StorageClass record entry): %v", err)
	}
	if s2.get(fakeObjKey("storage.k8s.io", "storageclasses", "", "hetzner")) == nil {
		t.Fatal("planned StorageClass/hetzner was deleted by malformed namespaced StorageClass record entry")
	}
}
