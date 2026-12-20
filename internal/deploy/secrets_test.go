package deploy_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/model"
)

func TestParseAndValidateSecretStoreTargets(t *testing.T) {
	t.Parallel()
	clusterTarget, err := deploy.ParseSecretStoreTarget("cluster")
	if err != nil || clusterTarget.Kind != deploy.SecretStoreCluster {
		t.Fatalf("ParseSecretStoreTarget(cluster) = (%+v, %v)", clusterTarget, err)
	}
	if err := deploy.ValidateDeploySecretTarget(clusterTarget); err == nil {
		t.Fatal("ValidateDeploySecretTarget(cluster) = nil, want refusal")
	}

	appTarget, err := deploy.ParseSecretStoreTarget("cluster:shop/prod/web")
	if err != nil || appTarget.Kind != deploy.SecretStoreClusterApp || appTarget.Project != "shop" || appTarget.Environment != "prod" || appTarget.App != "web" {
		t.Fatalf("ParseSecretStoreTarget(cluster:shop/prod/web) = (%+v, %v)", appTarget, err)
	}
	if err := deploy.ValidateDeploySecretTarget(appTarget); err != nil {
		t.Fatalf("ValidateDeploySecretTarget(appTarget) = %v", err)
	}

	localTarget, err := deploy.ParseSecretStoreTarget("secrets.prod.enc.yaml")
	if err != nil || localTarget.Kind != deploy.SecretStoreLocal {
		t.Fatalf("ParseSecretStoreTarget(local) = (%+v, %v)", localTarget, err)
	}
	if err := deploy.ValidateDeploySecretTarget(localTarget); err != nil {
		t.Fatalf("ValidateDeploySecretTarget(local) = %v", err)
	}
}

func TestResolveSecretStoreAndRefusesSymlink(t *testing.T) {
	t.Parallel()
	cdir := filepath.Join(t.TempDir(), "prod")
	d, err := clusterdir.Init(cdir, clusterdir.Cluster{
		Ref:    "prod",
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	appDir := t.TempDir()
	ref := model.AppRef{Project: "shop", Environment: "prod", Name: "web"}

	if _, err := deploy.ResolveSecretStore(appDir, d, ref, nil); !errors.Is(err, deploy.ErrNoSecretStore) {
		t.Fatalf("ResolveSecretStore(missing) = %v, want ErrNoSecretStore", err)
	}

	localFile := filepath.Join(appDir, "secrets.prod.enc.yaml")
	if err := os.WriteFile(localFile, []byte("version: \"1.0\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	info, err := deploy.ResolveSecretStore(appDir, d, ref, nil)
	if err != nil || info.Path != localFile || info.InCluster {
		t.Fatalf("ResolveSecretStore(local) = (%+v, %v)", info, err)
	}

	os.Remove(localFile)
	outside := filepath.Join(t.TempDir(), "outside.yaml")
	if err := os.WriteFile(outside, []byte("version: \"1.0\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	secDir := filepath.Join(cdir, "secrets", "shop", "prod")
	if err := os.MkdirAll(secDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(secDir, "web.enc.yaml")); err != nil {
		t.Fatal(err)
	}
	if _, err := deploy.ResolveSecretStore(appDir, d, ref, nil); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("ResolveSecretStore(symlink) = %v, want symlink refusal", err)
	}
}

func TestDeployTypesFormattingAndSecretStorePartitions(t *testing.T) {
	t.Parallel()

	p := &deploy.DeployPlan{
		VolumeResizeModes: map[string]model.ResizeMode{
			"local":   model.ResizeNone,
			"hetzner": model.ResizeOnline,
		},
	}
	if p.ResizeMode("") != model.ResizeNone || p.ResizeMode("hetzner") != model.ResizeOnline || p.ResizeMode("unknown") != model.ResizeNone {
		t.Fatalf("ResizeMode returned unexpected values")
	}

	ccErr := &deploy.ConcurrentChangeError{ClusterRef: "prod\x1b[31m"}
	if !strings.Contains(ccErr.Error(), "prod") || strings.Contains(ccErr.Error(), "\x1b") {
		t.Errorf("ConcurrentChangeError = %q", ccErr.Error())
	}
	nsErr := &deploy.NoSecretStoreError{
		ClusterRef:     "prod\x1b[31m\nFAKE",
		LocalFileName:  "secrets.prod.enc.yaml",
		ClusterTarget:  "cluster:p/e/web",
		AppRef:         model.AppRef{Project: "p", Environment: "e", Name: "web"},
	}
	if strings.Contains(nsErr.Error(), "\x1b") || strings.Contains(nsErr.Error(), "\nFAKE") {
		t.Errorf("NoSecretStoreError leaked ANSI/newline: %q", nsErr.Error())
	}
	msErr := &deploy.MissingSecretError{
		Store: deploy.SecretStoreInfo{PlanLabel: "secrets.prod.enc.yaml"},
		Ref:   appfile.SecretRef{Name: "API_KEY", StoreKey: "API_KEY\x1b[31m"},
	}
	if strings.Contains(msErr.Error(), "\x1b") {
		t.Errorf("MissingSecretError leaked ANSI: %q", msErr.Error())
	}

	for _, bad := range []string{"", "cluster:only-two/parts", "cluster:BAD/prod/web"} {
		if _, err := deploy.ParseSecretStoreTarget(bad); err == nil {
			t.Errorf("ParseSecretStoreTarget(%q) = nil, want error", bad)
		}
	}

	cdir := filepath.Join(t.TempDir(), "prod")
	d, err := clusterdir.Init(cdir, clusterdir.Cluster{
		Ref:    "prod",
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	ref := model.AppRef{Project: "shop", Environment: "prod", Name: "web"}

	appDir := t.TempDir()
	localFile := filepath.Join(appDir, "secrets.prod.enc.yaml")
	if err := os.WriteFile(localFile, []byte("version: \"1.0\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	secDir := filepath.Join(cdir, "secrets", "shop", "prod")
	if err := os.MkdirAll(secDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secDir, "web.enc.yaml"), []byte("version: \"1.0\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := deploy.ResolveSecretStore(appDir, d, ref, nil); err == nil || !strings.Contains(err.Error(), "both") {
		t.Fatalf("ResolveSecretStore(ambiguous) = %v, want ambiguity error", err)
	}

	if _, err := deploy.ResolveSecretStore(appDir, nil, ref, nil); err == nil {
		t.Fatal("ResolveSecretStore(nil cluster dir) = nil, want error")
	}
	localOverride, _ := deploy.ParseSecretStoreTarget("missing.enc.yaml")
	if _, err := deploy.ResolveSecretStore(appDir, nil, ref, &localOverride); !errors.Is(err, deploy.ErrNoSecretStore) {
		t.Fatalf("ResolveSecretStore(nil cluster dir, local override) = %v, want ErrNoSecretStore", err)
	}
	clusterOverride, _ := deploy.ParseSecretStoreTarget("cluster:shop/prod/web")
	if _, err := deploy.ResolveSecretStore(appDir, nil, ref, &clusterOverride); err == nil {
		t.Fatal("ResolveSecretStore(nil cluster dir, cluster override) = nil, want error")
	}

	brokenAppDir := t.TempDir()
	if err := os.Symlink(filepath.Join(brokenAppDir, "missing.yaml"), filepath.Join(brokenAppDir, "secrets.prod.enc.yaml")); err != nil {
		t.Fatal(err)
	}
	cleanCdir := filepath.Join(t.TempDir(), "prod-clean")
	cleanD, err := clusterdir.Init(cleanCdir, clusterdir.Cluster{
		Ref:    "prod",
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := deploy.ResolveSecretStore(brokenAppDir, cleanD, ref, nil); err == nil || !strings.Contains(err.Error(), "broken symbolic link") {
		t.Fatalf("ResolveSecretStore(broken local symlink) = %v, want broken symlink refusal", err)
	}
}
