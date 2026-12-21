package k3s

import (
	"encoding/base64"
	"encoding/json"
	"net/netip"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
)

func TestAppSecretsDedicatedSecretLifecycleAndDeployIsolation(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	ctx := t.Context()

	ref := model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}
	ns := namespaceOf(ref)

	// When the app namespace does not exist, AppSecrets returns empty without
	// querying namespaced Secrets.
	got, err := b.AppSecrets(ctx, ref)
	if err != nil {
		t.Fatalf("AppSecrets(absent): %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("AppSecrets(absent) = %v, want empty", got)
	}
	if err := b.PutAppSecrets(ctx, ref, nil); err != nil {
		t.Fatalf("PutAppSecrets(absent, empty): %v", err)
	}

	s.put(namespaceObject(model.App{Project: ref.Project, Environment: ref.Environment, Name: ref.Name}))

	want := map[string]string{
		"DB_URL":           "postgres://app:pass@db/shop",
		"API_KEY":          "sk-live-123",
		"shop/prod/shared": "slash-key-secret",
	}
	if err := b.PutAppSecrets(ctx, ref, want); err != nil {
		t.Fatalf("PutAppSecrets(create): %v", err)
	}

	secKey := fakeObjKey("", "secrets", ns, appManagedSecretName)
	rawSec := s.get(secKey)
	if rawSec == nil {
		t.Fatalf("expected Secret/%s in namespace %s", appManagedSecretName, ns)
	}
	if imm, _, _ := unstructured.NestedBool(rawSec.Object, "immutable"); imm {
		t.Fatalf("Secret/%s must be mutable, not immutable", appManagedSecretName)
	}

	got, err = b.AppSecrets(ctx, ref)
	if err != nil {
		t.Fatalf("AppSecrets(after create): %v", err)
	}
	if got["DB_URL"] != want["DB_URL"] || got["API_KEY"] != want["API_KEY"] || got["shop/prod/shared"] != want["shop/prod/shared"] || len(got) != 3 {
		t.Fatalf("AppSecrets = %v, want %v", got, want)
	}

	want2 := map[string]string{"DB_URL": "postgres://rotated"}
	if err := b.PutAppSecrets(ctx, ref, want2); err != nil {
		t.Fatalf("PutAppSecrets(update): %v", err)
	}
	got, err = b.AppSecrets(ctx, ref)
	if err != nil {
		t.Fatalf("AppSecrets(after update): %v", err)
	}
	if got["DB_URL"] != "postgres://rotated" || len(got) != 1 {
		t.Fatalf("AppSecrets after update = %v, want %v", got, want2)
	}

	if err := b.PutAppSecrets(ctx, ref, nil); err != nil {
		t.Fatalf("PutAppSecrets(empty): %v", err)
	}
	if s.get(secKey) != nil {
		t.Fatalf("Secret/%s should be deleted when empty", appManagedSecretName)
	}
}

func TestAppObjectsPullCredentialsSecretAndImagePullSecrets(t *testing.T) {
	t.Parallel()
	app := model.App{
		Project:     "acme",
		Environment: "prod",
		Name:        "shop",
		Containers: []model.Container{{
			Name:     "web",
			Image:    "ghcr.io/acme/private:1.0",
			Port:     8080,
			Replicas: 1,
		}},
		Cron: []model.Cron{{
			Name:     "cleanup",
			Image:    "ghcr.io/acme/private:1.0",
			Schedule: "0 3 * * *",
			Command:  []string{"cleanup"},
		}},
		RegistryCredentials: []model.RegistryAuth{{
			Server:   "ghcr.io",
			Username: "bot",
			Password: "ghp_secret_token",
		}},
	}

	_, own, err := objectsOf(app)
	if err != nil {
		t.Fatalf("objectsOf: %v", err)
	}

	var pullSec *unstructured.Unstructured
	var dep, cj *unstructured.Unstructured
	for _, o := range own {
		switch o.GetKind() {
		case "Secret":
			if strings.HasPrefix(o.GetName(), pullSecretPrefix) {
				pullSec = o
			}
		case "Deployment":
			dep = o
		case "CronJob":
			cj = o
		}
	}
	if pullSec == nil {
		t.Fatal("expected immutable pull Secret")
	}
	secType, _, _ := unstructured.NestedString(pullSec.Object, "type")
	if secType != "kubernetes.io/dockerconfigjson" {
		t.Fatalf("pull secret type = %q, want kubernetes.io/dockerconfigjson", secType)
	}
	imm, _, _ := unstructured.NestedBool(pullSec.Object, "immutable")
	if !imm {
		t.Fatal("pull secret must be immutable")
	}
	cfgB64, _, _ := unstructured.NestedString(pullSec.Object, "data", ".dockerconfigjson")
	cfgRaw, err := base64.StdEncoding.DecodeString(cfgB64)
	if err != nil {
		t.Fatalf("decode .dockerconfigjson: %v", err)
	}
	var parsed struct {
		Auths map[string]struct {
			Username string `json:"username"`
			Password string `json:"password"`
			Auth     string `json:"auth"`
		} `json:"auths"`
	}
	if err := json.Unmarshal(cfgRaw, &parsed); err != nil {
		t.Fatalf("unmarshal .dockerconfigjson: %v", err)
	}
	entry, ok := parsed.Auths["ghcr.io"]
	if !ok || entry.Username != "bot" || entry.Password != "ghp_secret_token" {
		t.Fatalf("dockerconfigjson auths = %+v", parsed.Auths)
	}

	depPull, _, _ := unstructured.NestedSlice(dep.Object, "spec", "template", "spec", "imagePullSecrets")
	if len(depPull) != 1 || depPull[0].(map[string]any)["name"] != pullSec.GetName() {
		t.Fatalf("Deployment imagePullSecrets = %v, want [%s]", depPull, pullSec.GetName())
	}
	cjPull, _, _ := unstructured.NestedSlice(cj.Object, "spec", "jobTemplate", "spec", "template", "spec", "imagePullSecrets")
	if len(cjPull) != 1 || cjPull[0].(map[string]any)["name"] != pullSec.GetName() {
		t.Fatalf("CronJob imagePullSecrets = %v, want [%s]", cjPull, pullSec.GetName())
	}
}

func TestServerRegistrySecretMountAndNetPolEgress5000(t *testing.T) {
	t.Parallel()
	cpPriv := netip.MustParseAddr("10.0.0.10")
	cpPub := netip.MustParseAddr("203.0.113.10")

	pki, err := registry.GeneratePKI(cpPriv)
	if err != nil {
		t.Fatal(err)
	}
	regCreds := &model.ServerRegistryTLS{
		Address:   "10.0.0.10:5000",
		CACert:    pki.CACert,
		AdminCert: pki.AdminCert,
		AdminKey:  pki.AdminKey,
		NodeCert:  pki.NodeCert,
		NodeKey:   pki.NodeKey,
	}

	objs := consoleObjectList(model.ConsoleSpec{
		Version:  "v0.2.0",
		Image:    "ghcr.io/moostackhq/server:v0.2.0",
		Registry: regCreds,
	}, []netip.Addr{cpPub, cpPriv})

	var regSec, dep *unstructured.Unstructured
	for _, o := range objs {
		if o.GetKind() == "Secret" && o.GetName() == serverRegistrySecretName {
			regSec = o
		}
		if o.GetKind() == "Deployment" && o.GetName() == consoleName {
			dep = o
		}
	}
	if regSec == nil {
		t.Fatalf("missing Secret/%s", serverRegistrySecretName)
	}
	data, _, _ := unstructured.NestedStringMap(regSec.Object, "data")
	for _, key := range []string{"address", "ca.crt", "admin.crt", "admin.key", "node.crt", "node.key"} {
		if data[key] == "" {
			t.Errorf("Secret/%s missing key %q", serverRegistrySecretName, key)
		}
	}
	if _, leaked := data["ca.key"]; leaked {
		t.Errorf("Secret/%s must never include ca.key", serverRegistrySecretName)
	}

	vols, _, _ := unstructured.NestedSlice(dep.Object, "spec", "template", "spec", "volumes")
	foundVol := false
	for _, raw := range vols {
		v, _ := raw.(map[string]any)
		if sec, ok := v["secret"].(map[string]any); ok && sec["secretName"] == serverRegistrySecretName {
			foundVol = true
		}
	}
	if !foundVol {
		t.Fatalf("Deployment/server missing secret volume for %s", serverRegistrySecretName)
	}

	manifest := systemObjects(cpPriv)
	if !strings.Contains(manifest, "port: 5000") {
		t.Errorf("systemObjects missing TCP 5000 egress:\n%s", manifest)
	}

	np := serverNetworkPolicyObject([]netip.Addr{cpPub, cpPriv}, cpPriv)
	egress, _, _ := unstructured.NestedSlice(np.Object, "spec", "egress")
	foundPriv5000 := false
	foundPub5000 := false
	for _, raw := range egress {
		rule, _ := raw.(map[string]any)
		ports, _, _ := unstructured.NestedSlice(rule, "ports")
		has5000 := false
		for _, rp := range ports {
			pm, _ := rp.(map[string]any)
			if p, ok := pm["port"].(int64); ok && p == 5000 {
				has5000 = true
			}
		}
		if !has5000 {
			continue
		}
		toList, _, _ := unstructured.NestedSlice(rule, "to")
		for _, rt := range toList {
			tm, _ := rt.(map[string]any)
			cidr, _, _ := unstructured.NestedString(tm, "ipBlock", "cidr")
			if cidr == "10.0.0.10/32" {
				foundPriv5000 = true
			}
			if cidr == "203.0.113.10/32" {
				foundPub5000 = true
			}
		}
	}
	if !foundPriv5000 {
		t.Error("serverNetworkPolicyObject missing <cp-priv>/32:5000 egress")
	}
	if foundPub5000 {
		t.Error("serverNetworkPolicyObject must not allow port 5000 egress to public IP")
	}
}

func TestBackendIsReservedScope(t *testing.T) {
	t.Parallel()
	_, b := newFakeClusterServer(t)
	for _, reserved := range []string{"default", "moostack-system", "kube-system", "kube-public", "kube-node-lease", "kube-extra", "cert-manager"} {
		if !b.IsReservedScope(reserved) {
			t.Errorf("IsReservedScope(%q) = false, want true", reserved)
		}
	}
	for _, allowed := range []string{"acme", "prod", "my-app"} {
		if b.IsReservedScope(allowed) {
			t.Errorf("IsReservedScope(%q) = true, want false", allowed)
		}
	}
}

func TestAppSecretsRefusesCollidingNamespaceWithDifferentProjectOrEnv(t *testing.T) {
	t.Parallel()
	s, b := newFakeClusterServer(t)
	ctx := t.Context()

	owner := model.AppRef{Project: "a-b", Environment: "c", Name: "d"}
	other := model.AppRef{Project: "a", Environment: "b-c", Name: "d"}
	s.put(namespaceObject(model.App{Project: owner.Project, Environment: owner.Environment, Name: owner.Name}))
	if err := b.PutAppSecrets(ctx, owner, map[string]string{"KEY": "secret-of-ab-c-d"}); err != nil {
		t.Fatalf("PutAppSecrets(owner): %v", err)
	}
	if _, err := b.AppSecrets(ctx, other); err == nil {
		t.Fatal("AppSecrets(colliding app) succeeded, want ownership refusal")
	}
	if err := b.PutAppSecrets(ctx, other, map[string]string{"KEY": "tampered"}); err == nil {
		t.Fatal("PutAppSecrets(colliding app) succeeded, want ownership refusal")
	}
	if err := b.PutAppSecrets(ctx, other, nil); err == nil {
		t.Fatal("PutAppSecrets(colliding app, delete) succeeded, want ownership refusal")
	}
	got, err := b.AppSecrets(ctx, owner)
	if err != nil || got["KEY"] != "secret-of-ab-c-d" {
		t.Fatalf("owner secrets after colliding attempts = %v (err=%v)", got, err)
	}
}
