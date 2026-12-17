package deploy_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/random"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/orchestratortest"
	"github.com/moostackhq/moostack/internal/registry"
)

func FuzzParseSecretStoreTarget(f *testing.F) {
	for _, seed := range []string{
		"",
		"   ",
		"cluster",
		"cluster:",
		"cluster:a/b",
		"cluster:acme/prod/shop",
		"cluster:acme/prod/../../cluster",
		"cluster:ACME/prod/shop",
		"secrets.main.enc.yaml",
		"../../secrets.main.enc.yaml",
		"bad\x1b[31m\n\u009bstore.enc.yaml",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		target, err := deploy.ParseSecretStoreTarget(raw)
		if err != nil {
			return
		}
		if target.Kind == deploy.SecretStoreCluster {
			if err := deploy.ValidateDeploySecretTarget(target); err == nil {
				t.Errorf("ValidateDeploySecretTarget accepted cluster target for %q", raw)
			}
			return
		}
		if err := deploy.ValidateDeploySecretTarget(target); err != nil {
			t.Errorf("ValidateDeploySecretTarget rejected parsed target %+v for %q: %v", target, raw, err)
		}
		if target.Kind == deploy.SecretStoreClusterApp {
			for _, seg := range []string{target.Project, target.Environment, target.App} {
				if err := model.CheckName(seg); err != nil {
					t.Errorf("parsed invalid cluster segment %q from %q: %v", seg, raw, err)
				}
			}
		}
	})
}

func TestResolveSecretStorePartitionsAndPathTraversal(t *testing.T) {
	t.Parallel()
	rig := newTestRig(t, "")
	d, err := clusterdir.Open(rig.clusterDir)
	if err != nil {
		t.Fatal(err)
	}
	clusterSecrets := filepath.Join(rig.clusterDir, "secrets", "cluster.enc.yaml")
	if err := os.MkdirAll(filepath.Dir(clusterSecrets), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clusterSecrets, []byte("cluster-secret-data"), 0o600); err != nil {
		t.Fatal(err)
	}

	traversalOverride := &deploy.SecretStoreTarget{
		Kind:        deploy.SecretStoreClusterApp,
		Raw:         "cluster:a/b/../../cluster",
		Project:     "a",
		Environment: "b",
		App:         "../../cluster",
	}
	if got, err := deploy.ResolveSecretStore(rig.appDir, d, model.AppRef{Project: "acme", Environment: "main", Name: "shop"}, traversalOverride); err == nil {
		t.Fatalf("traversal override resolved to %+v, want error", got)
	}

	if got, err := deploy.ResolveSecretStore(rig.appDir, d, model.AppRef{Project: "a", Environment: "b", Name: "../../cluster"}, nil); err == nil {
		t.Fatalf("traversal appRef resolved to %+v, want error", got)
	}

	emptyLocal := &deploy.SecretStoreTarget{Kind: deploy.SecretStoreLocal, Raw: ""}
	if got, err := deploy.ResolveSecretStore(rig.appDir, d, model.AppRef{Project: "acme", Environment: "main", Name: "shop"}, emptyLocal); err == nil {
		t.Fatalf("empty local override resolved to %+v, want error", got)
	}

	unknownKind := &deploy.SecretStoreTarget{Kind: deploy.SecretStoreKind(99), Raw: "weird"}
	if got, err := deploy.ResolveSecretStore(rig.appDir, d, model.AppRef{Project: "acme", Environment: "main", Name: "shop"}, unknownKind); err == nil {
		t.Fatalf("unknown kind override resolved to %+v, want error", got)
	}

	localFile := filepath.Join(rig.appDir, "custom.enc.yaml")
	if err := os.WriteFile(localFile, []byte("local"), 0o600); err != nil {
		t.Fatal(err)
	}
	locTarget := &deploy.SecretStoreTarget{Kind: deploy.SecretStoreLocal, Raw: "custom.enc.yaml"}
	info, err := deploy.ResolveSecretStore(rig.appDir, d, model.AppRef{Project: "acme", Environment: "main", Name: "shop"}, locTarget)
	if err != nil || info.InCluster || info.Path != localFile || info.PlanLabel != "custom.enc.yaml" {
		t.Fatalf("local override = %+v, %v", info, err)
	}

	missingLocal := &deploy.SecretStoreTarget{Kind: deploy.SecretStoreLocal, Raw: "missing\x1b[31m\n\u009b.enc.yaml"}
	_, err = deploy.ResolveSecretStore(rig.appDir, d, model.AppRef{Project: "acme", Environment: "main", Name: "shop"}, missingLocal)
	if !errors.Is(err, deploy.ErrNoSecretStore) {
		t.Fatalf("missing local override = %v, want ErrNoSecretStore", err)
	}
	if !strings.HasPrefix(err.Error(), "there is no secret store") {
		t.Errorf("NoSecretStoreError wording = %q, want 'there is no secret store' prefix", err.Error())
	}
	if strings.ContainsAny(err.Error(), "\x1b\n\r\u009b") {
		t.Errorf("NoSecretStoreError leaked control chars: %q", err.Error())
	}

	danglingLocal := filepath.Join(rig.appDir, "dangling.enc.yaml")
	if err := os.Symlink("nonexistent-target", danglingLocal); err != nil {
		t.Fatal(err)
	}
	if _, err := deploy.ResolveSecretStore(rig.appDir, d, model.AppRef{Project: "acme", Environment: "main", Name: "shop"}, &deploy.SecretStoreTarget{Kind: deploy.SecretStoreLocal, Raw: "dangling.enc.yaml"}); err == nil || !strings.Contains(err.Error(), "broken symbolic link") {
		t.Fatalf("dangling local override = %v, want broken symbolic link", err)
	}

	clusterAppTarget := &deploy.SecretStoreTarget{
		Kind:        deploy.SecretStoreClusterApp,
		Raw:         "cluster:acme/main/shop",
		Project:     "acme",
		Environment: "main",
		App:         "shop",
	}
	_, err = deploy.ResolveSecretStore(rig.appDir, d, model.AppRef{Project: "acme", Environment: "main", Name: "shop"}, clusterAppTarget)
	if !errors.Is(err, deploy.ErrNoSecretStore) {
		t.Fatalf("missing cluster app override = %v, want ErrNoSecretStore", err)
	}

	clusterAppYAML := filepath.Join(rig.clusterDir, "secrets", "acme", "main", "shop.enc.yaml")
	clusterAppYML := filepath.Join(rig.clusterDir, "secrets", "acme", "main", "shop.enc.yml")
	if err := os.MkdirAll(filepath.Dir(clusterAppYAML), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(clusterAppYAML, []byte("a"), 0o600); err != nil {
		t.Fatal(err)
	}
	info, err = deploy.ResolveSecretStore(rig.appDir, d, model.AppRef{Project: "acme", Environment: "main", Name: "shop"}, clusterAppTarget)
	if err != nil || !info.InCluster || info.Path != clusterAppYAML {
		t.Fatalf("cluster app override = %+v, %v", info, err)
	}
	if err := os.WriteFile(clusterAppYML, []byte("b"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := deploy.ResolveSecretStore(rig.appDir, d, model.AppRef{Project: "acme", Environment: "main", Name: "shop"}, clusterAppTarget); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("cluster app .yaml+.yml conflict = %v, want ambiguous", err)
	}
}

func TestStorageHelpersPartitionsAndResizeMode(t *testing.T) {
	t.Parallel()
	specs := []model.StorageProviderSpec{
		{
			Name:    "local",
			BuiltIn: true,
			Volume:  model.VolumeCapabilities{Resize: model.ResizeNone, Bounds: model.VolumeSizeBounds{DefaultSize: "1Gi"}},
		},
		{
			Name: "cloudblk",
			BackendOptions: []model.StorageOptionSpec{
				{Name: "tier", Default: "std"},
			},
			Volume: model.VolumeCapabilities{
				Resize: model.ResizeOffline,
				Bounds: model.VolumeSizeBounds{DefaultSize: "10G"},
				OptionOverrides: []model.VolumeOptionOverride{
					{Option: "tier", Value: "fast", Bounds: model.VolumeSizeBounds{DefaultSize: "40G"}},
				},
			},
		},
	}
	storage := clusterdir.Storage{
		Default: "blk-fast",
		Providers: map[string]clusterdir.StorageProviderConfig{
			"cloudblk": {
				Backends: map[string]map[string]string{
					"blk-fast": {"tier": "fast"},
					"blk-std":  {"tier": "std"},
				},
			},
		},
	}
	sizeOf := deploy.DefaultVolumeSizeFunc(storage, specs)
	if got := sizeOf("local"); got != "1Gi" {
		t.Errorf("sizeOf(local) = %q, want 1Gi", got)
	}
	if got := sizeOf("blk-fast"); got != "40G" {
		t.Errorf("sizeOf(blk-fast) = %q, want 40G", got)
	}
	if got := sizeOf("blk-std"); got != "10G" {
		t.Errorf("sizeOf(blk-std) = %q, want 10G", got)
	}
	if got := sizeOf("unknown"); got != "" {
		t.Errorf("sizeOf(unknown) = %q, want empty", got)
	}

	resizeOf := deploy.VolumeResizeModeFunc(storage, specs)
	if got := resizeOf("blk-fast"); got != model.ResizeOffline {
		t.Errorf("resizeOf(blk-fast) = %v, want ResizeOffline", got)
	}
	if got := resizeOf("blk-std"); got != model.ResizeOffline {
		t.Errorf("resizeOf(blk-std) = %v, want ResizeOffline", got)
	}
	if got := resizeOf("unknown"); got != model.ResizeNone {
		t.Errorf("resizeOf(unknown) = %v, want ResizeNone", got)
	}

	plan := &deploy.DeployPlan{
		VolumeResizeModes: map[string]model.ResizeMode{
			"local":    model.ResizeOnline,
			"blk-fast": model.ResizeOffline,
		},
	}
	if got := plan.ResizeMode(""); got != model.ResizeOnline {
		t.Errorf("plan.ResizeMode(\"\") = %v, want ResizeOnline (normalized to local)", got)
	}
	if got := plan.ResizeMode("blk-fast"); got != model.ResizeOffline {
		t.Errorf("plan.ResizeMode(blk-fast) = %v, want ResizeOffline", got)
	}
	if got := plan.ResizeMode("other"); got != model.ResizeNone {
		t.Errorf("plan.ResizeMode(other) = %v, want ResizeNone", got)
	}
	var nilPlan *deploy.DeployPlan
	if got := nilPlan.ResizeMode("local"); got != model.ResizeNone {
		t.Errorf("nilPlan.ResizeMode = %v, want ResizeNone", got)
	}

	rig := newTestRig(t, `project: acme
environment: main
name: shop
volumes:
  data:
    storage: cloudblk
    size: 10G
containers:
  web:
    image: nginx:1
    volumes:
      data: /data
`)
	rig.orch.Supported = &orchestrator.Capabilities{StorageProviders: specs}
	_, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
	if err == nil || !strings.Contains(err.Error(), `is not enabled on this cluster`) || !strings.Contains(err.Error(), "mooctl cluster storage set cloudblk") {
		t.Fatalf("disabled known provider err = %v, want actionable storage set hint", err)
	}
	if rig.dialer.dials != 0 {
		t.Errorf("dialed %d times on disabled provider refusal", rig.dialer.dials)
	}
}

func TestExecuteSecurityAndTOCTOUCoverage(t *testing.T) {
	t.Parallel()

	t.Run("pre-unlock symlink swap in cluster secrets is refused before Unlock", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1, env: {K: '${secrets.K}'}}}\n")
		clusterStore := filepath.Join(rig.clusterDir, "secrets", "cluster.enc.yaml")
		appStore := filepath.Join(rig.clusterDir, "secrets", "acme", "main", "shop.enc.yaml")
		if err := os.MkdirAll(filepath.Dir(appStore), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(clusterStore, []byte("cluster-data"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(appStore, []byte("app-data"), 0o600); err != nil {
			t.Fatal(err)
		}
		rig.secrets.stores[appStore] = &memUnlockedStore{values: map[string]string{"K": "v"}}

		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		if err := os.Remove(appStore); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join("..", "..", "cluster.enc.yaml"), appStore); err != nil {
			t.Fatal(err)
		}
		_, err = rig.deployer.Execute(t.Context(), plan, nil)
		if err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("Execute after symlink swap = %v, want symlink refusal", err)
		}
		if rig.secrets.unlockCalls != 0 {
			t.Errorf("Unlock called %d times on symlinked secret store, want 0", rig.secrets.unlockCalls)
		}
	})

	t.Run("already canceled context does not call Secrets.Unlock", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1, env: {K: '${secrets.K}'}}}\n")
		storePath := filepath.Join(rig.appDir, "secrets.main.enc.yaml")
		if err := os.WriteFile(storePath, []byte("v1"), 0o600); err != nil {
			t.Fatal(err)
		}
		rig.secrets.stores[storePath] = &memUnlockedStore{values: map[string]string{"K": "v"}}
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		ctx, cancel := context.WithCancelCause(t.Context())
		want := errors.New("canceled-before-execute")
		cancel(want)
		_, err = rig.deployer.Execute(ctx, plan, nil)
		if !errors.Is(err, want) {
			t.Fatalf("Execute on canceled ctx = %v, want %v", err, want)
		}
		if rig.secrets.unlockCalls != 0 {
			t.Errorf("Unlock called %d times on canceled context, want 0", rig.secrets.unlockCalls)
		}
	})

	t.Run("nil Builder refused offline in Plan before dialing", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {build: .}}\n")
		if err := os.WriteFile(filepath.Join(rig.appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		dep, err := deploy.New(deploy.Deps{
			Orchestrator: func(orchestrator.Host, deploy.OrchestratorSpec) (deploy.Orchestrator, error) { return rig.orch, nil },
			Hosts:        rig.dialer,
			Registry:     rig.reg,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := dep.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil); err == nil || !strings.Contains(err.Error(), "ImageBuilder") {
			t.Fatalf("Plan with nil Builder = %v, want ImageBuilder error", err)
		}
		if rig.dialer.dials != 0 {
			t.Errorf("dialed %d times with nil Builder, want 0", rig.dialer.dials)
		}
	})

	t.Run("sameControlPlane detects PrivateAddress change", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		rig.sync.fn = func(_ context.Context, dir string, _ int) error {
			d, err := clusterdir.Open(dir)
			if err != nil {
				return err
			}
			return d.WriteNode(clusterdir.Node{
				Name:           "node1",
				Target:         "root@h1",
				ControlPlane:   true,
				PrivateAddress: netip.MustParseAddr("10.0.0.99"),
				Architecture:   "amd64",
				HostKey:        rig.cpKey,
			})
		}
		_, err = rig.deployer.Execute(t.Context(), plan, nil)
		var cc *deploy.ConcurrentChangeError
		if !errors.As(err, &cc) || !strings.Contains(err.Error(), "control plane changed") {
			t.Fatalf("Execute after PrivateAddress change = %v, want control plane ConcurrentChangeError", err)
		}
	})

	t.Run("remote deletion of cluster secret emits ConcurrentChangeError on EventStepFail", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1, env: {K: '${secrets.K}'}}}\n")
		appStore := filepath.Join(rig.clusterDir, "secrets", "acme", "main", "shop.enc.yaml")
		if err := os.MkdirAll(filepath.Dir(appStore), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(appStore, []byte("v1"), 0o600); err != nil {
			t.Fatal(err)
		}
		rig.secrets.stores[appStore] = &memUnlockedStore{values: map[string]string{"K": "val"}}
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		rig.sync.fn = func(context.Context, string, int) error {
			return os.Remove(appStore)
		}
		var stepFailErr error
		_, err = rig.deployer.Execute(t.Context(), plan, func(e deploy.Event) {
			if e.Step == deploy.StepCheck && e.Kind == deploy.EventStepFail {
				stepFailErr = e.Err
			}
		})
		var cc *deploy.ConcurrentChangeError
		if !errors.As(err, &cc) {
			t.Fatalf("Execute = %v, want *ConcurrentChangeError", err)
		}
		var failCC *deploy.ConcurrentChangeError
		if !errors.As(stepFailErr, &failCC) {
			t.Errorf("EventStepFail.Err = %T (%v), want *ConcurrentChangeError", stepFailErr, stepFailErr)
		}
	})

	t.Run("nil RegistrySession returns error without panicking", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {build: .}}\n")
		if err := os.WriteFile(filepath.Join(rig.appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		rig.reg.nilSess = true
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()
		if _, err := rig.deployer.Execute(t.Context(), plan, nil); err == nil || !strings.Contains(err.Error(), "nil session") {
			t.Fatalf("Execute with nil RegistrySession = %v, want nil session error", err)
		}
	})

	t.Run("architectures filters empty state arch, rejects invalid arch, and rejects all-empty", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {build: .}}\n")
		if err := os.WriteFile(filepath.Join(rig.appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(rig.clusterDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.WriteNode(clusterdir.Node{
			Name:           "node1",
			Target:         "root@h1",
			ControlPlane:   true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"),
			Architecture:   "",
			HostKey:        rig.cpKey,
		}); err != nil {
			t.Fatal(err)
		}
		rig.orch.onNodes = func(context.Context) ([]model.NodeState, error) {
			return []model.NodeState{{Name: "node1", Architecture: ""}}, nil
		}
		if _, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil); err == nil || !strings.Contains(err.Error(), "no nodes with a known architecture") {
			t.Fatalf("all-empty arches Plan = %v, want known architecture error", err)
		}

		rig.orch.onNodes = func(context.Context) ([]model.NodeState, error) {
			return []model.NodeState{{Name: "node1", Architecture: "../escape"}}, nil
		}
		if _, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil); err == nil || !strings.Contains(err.Error(), "invalid architecture") {
			t.Fatalf("traversal arch Plan = %v, want invalid architecture error", err)
		}
	})

	t.Run("builds run unlocked, arch drift during build refuses under lock, and lock releases before Certificate", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    build: .\n    port: 80\nproxy:\n  web: {host: shop.example.com, to: web}\n")
		if err := os.WriteFile(filepath.Join(rig.appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		isLocked := func(h *memHost) bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.lock != nil && !h.lock.closed.Load()
		}
		var lockedDuringBuild, lockedDuringPush, lockedDuringCert bool
		rig.builder.onBuild = func(_ context.Context, _ deploy.BuildRequest, _ deploy.BuildCallbacks) (map[string]string, func(), error) {
			lockedDuringBuild = isLocked(rig.cpHost)
			return map[string]string{"amd64": t.TempDir()}, func() {}, nil
		}
		rig.reg.session.onPush = func(context.Context, string) error {
			lockedDuringPush = isLocked(rig.cpHost)
			return nil
		}
		rig.orch.onCertificate = func(context.Context, model.AppRef, []string, func(orchestrator.Progress)) error {
			lockedDuringCert = isLocked(rig.cpHost)
			return nil
		}
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()
		if _, err := rig.deployer.Execute(t.Context(), plan, nil); err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if lockedDuringBuild {
			t.Error("operation lock was held during local image build")
		}
		if !lockedDuringPush {
			t.Error("operation lock was not held during registry push")
		}
		if lockedDuringCert {
			t.Error("operation lock was still held during certificate wait")
		}

		rig2 := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {build: .}}\n")
		if err := os.WriteFile(filepath.Join(rig2.appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		buildRan := false
		cleaned := 0
		rig2.builder.onBuild = func(_ context.Context, _ deploy.BuildRequest, _ deploy.BuildCallbacks) (map[string]string, func(), error) {
			buildRan = true
			rig2.orch.onNodes = func(context.Context) ([]model.NodeState, error) {
				return []model.NodeState{
					{Name: "node1", Architecture: "amd64"},
					{Name: "node2", Architecture: "arm64"},
				}, nil
			}
			return map[string]string{"amd64": t.TempDir()}, func() { cleaned++ }, nil
		}
		plan2, err := rig2.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig2.appDir, ClusterDir: rig2.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan2.Close()
		_, err = rig2.deployer.Execute(t.Context(), plan2, nil)
		var cc *deploy.ConcurrentChangeError
		if !buildRan || !errors.As(err, &cc) || !strings.Contains(err.Error(), "architectures") {
			t.Fatalf("arch drift during build: buildRan=%v err=%v, want ConcurrentChangeError about architectures", buildRan, err)
		}
		if len(rig2.reg.session.pushed) != 0 {
			t.Errorf("arch drift pushed images: %+v", rig2.reg.session.pushed)
		}
		if cleaned != 1 {
			t.Errorf("staged build cleaned %d times on mid-build arch drift, want 1", cleaned)
		}

		rig3 := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {build: .}}\n")
		if err := os.WriteFile(filepath.Join(rig3.appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		plan3, err := rig3.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig3.appDir, ClusterDir: rig3.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan3.Close()
		rig3.orch.onNodes = func(context.Context) ([]model.NodeState, error) {
			return []model.NodeState{
				{Name: "node1", Architecture: "amd64"},
				{Name: "node2", Architecture: "arm64"},
			}, nil
		}
		_, err = rig3.deployer.Execute(t.Context(), plan3, nil)
		if !errors.As(err, &cc) || !strings.Contains(err.Error(), "architectures") {
			t.Fatalf("pre-build arch drift err=%v, want ConcurrentChangeError about architectures", err)
		}
		if len(rig3.builder.requests) != 0 {
			t.Errorf("pre-build arch drift ran %d builds, want 0", len(rig3.builder.requests))
		}

		rig4 := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers:\n  api: {build: ./api}\n  web: {build: ./web}\n")
		if err := os.MkdirAll(filepath.Join(rig4.appDir, "api"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(rig4.appDir, "web"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(rig4.appDir, "api", "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(rig4.appDir, "web", "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		cleanedPartial := 0
		buildIdx := 0
		rig4.builder.onBuild = func(_ context.Context, _ deploy.BuildRequest, _ deploy.BuildCallbacks) (map[string]string, func(), error) {
			buildIdx++
			if buildIdx == 2 {
				return nil, func() { cleanedPartial++ }, errors.New("docker build failed")
			}
			return map[string]string{"amd64": t.TempDir()}, func() { cleanedPartial++ }, nil
		}
		plan4, err := rig4.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig4.appDir, ClusterDir: rig4.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan4.Close()
		if _, err := rig4.deployer.Execute(t.Context(), plan4, nil); err == nil {
			t.Fatal("partial multi-build failure succeeded")
		}
		if cleanedPartial != 2 {
			t.Errorf("partial multi-build cleanup count = %d, want 2", cleanedPartial)
		}
	})

	t.Run("oplock.Acquire pre-closed lock cancels synchronously and Sync/Push/TagLive/Remove preserve ErrLockLost", func(t *testing.T) {
		for range 25 {
			rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
			rig.cpHost.onLock = func(l *memLock) { _ = l.Close() }
			rig.sync.fn = func(ctx context.Context, _ string, call int) error {
				if call == 2 {
					t.Errorf("sync fn ran despite pre-closed lock")
				}
				return nil
			}
			plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = rig.deployer.Execute(t.Context(), plan, nil)
			_ = plan.Close()
			if !errors.Is(err, orchestrator.ErrLockLost) || rig.sync.calls != 1 {
				t.Fatalf("pre-closed lock: sync.calls=%d err=%v, want 1 and synchronous ErrLockLost", rig.sync.calls, err)
			}
		}

		rigSyncExec := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
		rigSyncExec.sync.fn = func(ctx context.Context, _ string, call int) error {
			if call == 2 {
				_ = rigSyncExec.cpHost.lock.Close()
				<-ctx.Done()
				return errors.New("git fetch failed without wrapping")
			}
			return nil
		}
		planSync, err := rigSyncExec.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rigSyncExec.appDir, ClusterDir: rigSyncExec.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer planSync.Close()
		if _, err := rigSyncExec.deployer.Execute(t.Context(), planSync, nil); !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("Execute syncCluster lock loss err = %v, want ErrLockLost", err)
		}

		rigSyncRem := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
		if err := rigSyncRem.orch.Deploy(t.Context(), model.App{
			Project: "acme", Environment: "main", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		rigSyncRem.sync.fn = func(ctx context.Context, _ string, call int) error {
			if call == 2 {
				_ = rigSyncRem.cpHost.lock.Close()
				<-ctx.Done()
				return errors.New("git fetch failed without wrapping")
			}
			return nil
		}
		remPlan, err := rigSyncRem.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{AppDir: rigSyncRem.appDir, ClusterDir: rigSyncRem.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer remPlan.Close()
		if _, err := rigSyncRem.deployer.Remove(t.Context(), remPlan, nil); !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("Remove syncCluster lock loss err = %v, want ErrLockLost", err)
		}

		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {build: .}}\n")
		if err := os.WriteFile(filepath.Join(rig.appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		rig.reg.session.onPush = func(ctx context.Context, _ string) error {
			_ = rig.cpHost.lock.Close()
			<-ctx.Done()
			return errors.New("http transport failed: context canceled")
		}
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()
		_, err = rig.deployer.Execute(t.Context(), plan, nil)
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("Push lock-loss err = %v, want ErrLockLost", err)
		}

		rig2 := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {build: .}}\n")
		if err := os.WriteFile(filepath.Join(rig2.appDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		rig2.reg.session.onTag = func(ctx context.Context, _, _ string) error {
			_ = rig2.cpHost.lock.Close()
			<-ctx.Done()
			return errors.New("tag transport failed")
		}
		plan2, err := rig2.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig2.appDir, ClusterDir: rig2.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan2.Close()
		_, err = rig2.deployer.Execute(t.Context(), plan2, nil)
		if !errors.Is(err, orchestrator.ErrLockLost) {
			t.Fatalf("TagLive lock-loss err = %v, want ErrLockLost", err)
		}
	})

	t.Run("mutating exported DeployPlan fields does not bypass TOCTOU checks", func(t *testing.T) {
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
		plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()

		plan.Updating = true
		plan.ClusterRef = "tampered"
		if err := rig.orch.Deploy(t.Context(), model.App{
			Project: "acme", Environment: "main", Name: "shop",
			Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		_, err = rig.deployer.Execute(t.Context(), plan, nil)
		var cc *deploy.ConcurrentChangeError
		if !errors.As(err, &cc) || !strings.Contains(err.Error(), "changed meanwhile") {
			t.Fatalf("Execute after mutating exported plan.Updating = %v, want ConcurrentChangeError", err)
		}
	})
}

func TestPlanAndExecuteLifecycleStateMachineAndConcurrency(t *testing.T) {
	t.Parallel()

	t.Run("concurrent Execute vs Execute and Execute vs Close under race", func(t *testing.T) {
		for range 30 {
			rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
			plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
			if err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			errs := make([]error, 2)
			for i := range 2 {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					_, errs[idx] = rig.deployer.Execute(t.Context(), plan, nil)
				}(i)
			}
			wg.Wait()
			_ = plan.Close()
			var okCount, dupCount int
			for _, e := range errs {
				if e == nil {
					okCount++
				} else if errors.Is(e, deploy.ErrPlanAlreadyExecuted) {
					dupCount++
				} else {
					t.Fatalf("unexpected concurrent Execute error: %v", e)
				}
			}
			if okCount != 1 || dupCount != 1 {
				t.Fatalf("concurrent Execute counts: ok=%d dup=%d, want 1 and 1", okCount, dupCount)
			}
		}

		for range 50 {
			rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
			plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
			if err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			var execErr error
			wg.Add(2)
			go func() {
				defer wg.Done()
				_, execErr = rig.deployer.Execute(t.Context(), plan, nil)
			}()
			go func() {
				defer wg.Done()
				_ = plan.Close()
			}()
			wg.Wait()
			if execErr != nil && !errors.Is(execErr, deploy.ErrPlanClosed) && !errors.Is(execErr, errHostClosed) {
				t.Fatalf("unexpected Execute vs Close error: %v", execErr)
			}
		}
	})

	t.Run("plan and remove state machine model", func(t *testing.T) {
		rng := mathrand.New(mathrand.NewPCG(42, 7))
		rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
		deployed := false
		for step := range 25 {
			switch rng.IntN(4) {
			case 0:
				p, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
				if err != nil {
					t.Fatalf("step %d Plan: %v", step, err)
				}
				if p.Updating != deployed {
					t.Fatalf("step %d Plan.Updating=%t, model deployed=%t", step, p.Updating, deployed)
				}
				out, err := rig.deployer.Execute(t.Context(), p, nil)
				if err != nil || !out.Deployed {
					t.Fatalf("step %d Execute: %v, out=%+v", step, err, out)
				}
				deployed = true
				_ = p.Close()
				if _, err := rig.deployer.Execute(t.Context(), p, nil); !errors.Is(err, deploy.ErrPlanAlreadyExecuted) {
					t.Fatalf("step %d re-Execute = %v, want ErrPlanAlreadyExecuted", step, err)
				}
			case 1:
				p, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
				if err != nil {
					t.Fatalf("step %d Plan(abort): %v", step, err)
				}
				_ = p.Close()
				if _, err := rig.deployer.Execute(t.Context(), p, nil); !errors.Is(err, deploy.ErrPlanClosed) {
					t.Fatalf("step %d Execute(closed) = %v, want ErrPlanClosed", step, err)
				}
			case 2:
				p, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
				if !deployed {
					var nf *deploy.AppNotFoundError
					if !errors.As(err, &nf) {
						t.Fatalf("step %d PlanRemove when absent = %v, want *AppNotFoundError", step, err)
					}
					continue
				}
				if err != nil {
					t.Fatalf("step %d PlanRemove: %v", step, err)
				}
				if _, err := rig.deployer.Remove(t.Context(), p, nil); err != nil {
					t.Fatalf("step %d Remove: %v", step, err)
				}
				deployed = false
				_ = p.Close()
				if _, err := rig.deployer.Remove(t.Context(), p, nil); !errors.Is(err, deploy.ErrPlanAlreadyExecuted) {
					t.Fatalf("step %d re-Remove = %v, want ErrPlanAlreadyExecuted", step, err)
				}
			case 3:
				p, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
				if !deployed {
					continue
				}
				if err != nil {
					t.Fatalf("step %d PlanRemove(abort): %v", step, err)
				}
				_ = p.Close()
				if _, err := rig.deployer.Remove(t.Context(), p, nil); !errors.Is(err, deploy.ErrPlanClosed) {
					t.Fatalf("step %d Remove(closed) = %v, want ErrPlanClosed", step, err)
				}
			}
		}
	})
}

type dialingMemHost struct {
	*memHost
	registryAddr string
}

func (h *dialingMemHost) DialTCP(ctx context.Context, _ string) (net.Conn, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	return (&net.Dialer{}).DialContext(ctx, "tcp", h.registryAddr)
}

func runRegistryPortContract(t *testing.T, openSession func(t *testing.T) (deploy.RegistrySession, map[string]string)) {
	t.Helper()
	sess, layouts := openSession(t)
	ctx := t.Context()

	var progressCalls int
	digest, err := sess.Push(ctx, "acme/main/shop/web", layouts, func(complete, total int64) {
		progressCalls++
		if complete < 0 || total < 0 {
			t.Errorf("negative progress: %d/%d", complete, total)
		}
	})
	if err != nil || digest == "" {
		t.Fatalf("Push: digest=%q err=%v", digest, err)
	}
	if err := sess.TagLive(ctx, "acme/main/shop/web", digest); err != nil {
		t.Fatalf("TagLive: %v", err)
	}
	otherDigest, err := sess.Push(ctx, "acme/main/other/web", layouts, nil)
	if err != nil {
		t.Fatalf("Push other: %v", err)
	}
	if err := sess.TagLive(ctx, "acme/main/other/web", otherDigest); err != nil {
		t.Fatalf("TagLive other: %v", err)
	}

	pushed, err := sess.PushedUnder(ctx, "acme/main/shop")
	if err != nil || len(pushed) == 0 {
		t.Fatalf("PushedUnder(shop): pushed=%+v err=%v", pushed, err)
	}
	for _, p := range pushed {
		if !strings.HasPrefix(p.Repository, "acme/main/shop/") {
			t.Errorf("PushedUnder(shop) returned foreign repo %+v", p)
		}
	}
	if err := sess.RemovePushed(ctx, pushed); err != nil {
		t.Fatalf("RemovePushed: %v", err)
	}
	afterShop, err := sess.PushedUnder(ctx, "acme/main/shop")
	if err != nil || len(afterShop) != 0 {
		t.Errorf("PushedUnder(shop) after RemovePushed = %+v, %v; want empty", afterShop, err)
	}
	afterOther, err := sess.PushedUnder(ctx, "acme/main/other")
	if err != nil || len(afterOther) == 0 {
		t.Errorf("RemovePushed deleted sibling tenant repo: %+v, %v", afterOther, err)
	}

	canceled, cancel := context.WithCancelCause(ctx)
	cancel(errors.New("cancelled"))
	if _, err := sess.Push(canceled, "acme/main/shop/web", layouts, nil); err == nil {
		t.Error("Push on canceled context succeeded")
	}
	if err := sess.TagLive(canceled, "acme/main/shop/web", digest); err == nil {
		t.Error("TagLive on canceled context succeeded")
	}
	if _, err := sess.PushedUnder(canceled, "acme/main/shop"); err == nil {
		t.Error("PushedUnder on canceled context succeeded")
	}
	if err := sess.RemovePushed(canceled, pushed); err == nil {
		t.Error("RemovePushed on canceled context succeeded")
	}
}

func makeOCILayout(t *testing.T) string {
	t.Helper()
	img, err := random.Image(128, 1)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "layout")
	p, err := layout.Write(dir, empty.Index)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.AppendImage(img); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestDefaultRegistryContractRedactionAndAddrNormalization(t *testing.T) {
	t.Parallel()

	t.Run("port-contract on memRegistry", func(t *testing.T) {
		runRegistryPortContract(t, func(t *testing.T) (deploy.RegistrySession, map[string]string) {
			r := &memRegistry{session: &memRegistrySession{}}
			s, err := r.Open(t.Context(), &memHost{target: "root@h1"}, clusterdir.Node{Name: "node1", PrivateAddress: netip.MustParseAddr("10.0.0.1")})
			if err != nil {
				t.Fatal(err)
			}
			return s, map[string]string{"amd64": "/tmp/fake"}
		})
	})

	t.Run("port-contract and redaction on DefaultRegistry over mTLS", func(t *testing.T) {
		cpAddr := netip.MustParseAddr("10.0.0.1")
		pki, err := registry.GeneratePKI(cpAddr)
		if err != nil {
			t.Fatal(err)
		}
		serverCert, err := tls.X509KeyPair(pki.ServerCert, pki.ServerKey)
		if err != nil {
			t.Fatal(err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pki.AdminTLS().CACert) {
			t.Fatal("failed to parse CA cert")
		}
		srv := httptest.NewUnstartedServer(ggcrregistry.New(ggcrregistry.Logger(log.New(io.Discard, "", 0))))
		srv.TLS = &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{serverCert},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    pool,
		}
		srv.StartTLS()
		defer srv.Close()

		admin := pki.AdminTLS()
		base := &memHost{
			target: "root@h1",
			files: map[string]string{
				registry.ZotCACert:    string(admin.CACert),
				registry.ZotAdminCert: string(admin.ClientCert),
				registry.ZotAdminKey:  string(admin.ClientKey),
			},
		}
		dialerHost := &dialingMemHost{memHost: base, registryAddr: srv.Listener.Addr().String()}

		runRegistryPortContract(t, func(t *testing.T) (deploy.RegistrySession, map[string]string) {
			sess, err := deploy.DefaultRegistry().Open(t.Context(), dialerHost, clusterdir.Node{
				Name:           "node1",
				PrivateAddress: netip.MustParseAddr("::ffff:10.0.0.1"),
			})
			if err != nil {
				t.Fatal(err)
			}
			var logBuf bytes.Buffer
			slog.New(slog.NewTextHandler(&logBuf, nil)).Info("sess", "session", sess)
			fmtChecks := []struct {
				label     string
				formatted string
				wantSub   string
			}{
				{"%v", fmt.Sprintf("%v", sess), "adminTLS:[REDACTED]"},
				{"%+v", fmt.Sprintf("%+v", sess), "adminTLS:[REDACTED]"},
				{"%#v", fmt.Sprintf("%#v", sess), "adminTLS:[REDACTED]"},
				{"slog", logBuf.String(), "admin_tls=[REDACTED]"},
			}
			for _, tc := range fmtChecks {
				if !strings.Contains(tc.formatted, tc.wantSub) {
					t.Errorf("defaultRegistrySession %s missing %q: %q", tc.label, tc.wantSub, tc.formatted)
				}
				for _, leak := range []string{"PRIVATE KEY", "-----BEGIN", "45 45 45", "0x2d, 0x2d", "ClientKey"} {
					if strings.Contains(tc.formatted, leak) {
						t.Errorf("defaultRegistrySession leaked %q via %s: %q", leak, tc.label, tc.formatted)
					}
				}
			}
			return sess, map[string]string{"amd64": makeOCILayout(t)}
		})

		if _, err := deploy.DefaultRegistry().Open(t.Context(), nil, clusterdir.Node{Name: "node1", PrivateAddress: cpAddr}); err == nil {
			t.Error("DefaultRegistry().Open(nil) succeeded")
		}
		if _, err := deploy.DefaultRegistry().Open(t.Context(), dialerHost, clusterdir.Node{Name: "node1"}); err == nil {
			t.Error("DefaultRegistry().Open with zero PrivateAddress succeeded")
		}
		zonedSess, err := deploy.DefaultRegistry().Open(t.Context(), dialerHost, clusterdir.Node{
			Name:           "node1",
			PrivateAddress: netip.MustParseAddr("fe80::1%eth0"),
		})
		if err != nil {
			t.Fatalf("DefaultRegistry().Open with zoned IPv6: %v", err)
		}
		if got := fmt.Sprintf("%v", zonedSess); strings.Contains(got, "%eth0") {
			t.Errorf("zoned IPv6 not stripped in session addr: %q", got)
		}
	})
}

func TestTestHarnessFakesKeepContract(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(t.Context())
	want := errors.New("boom-cancel")
	cancel(want)

	h := &memHost{target: "root@h1"}
	if _, err := h.Run(ctx, "cat /x", nil); !errors.Is(err, want) {
		t.Errorf("memHost.Run on canceled ctx = %v", err)
	}
	if _, err := h.Lock(ctx); !errors.Is(err, want) {
		t.Errorf("memHost.Lock on canceled ctx = %v", err)
	}
	l1, err := h.Lock(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Lock(t.Context()); err == nil {
		t.Error("memHost.Lock allowed double lock")
	}
	_ = l1.Close()
	_ = h.Close()
	if _, err := h.Lock(t.Context()); !errors.Is(err, errHostClosed) {
		t.Errorf("memHost.Lock after Close = %v", err)
	}

	ms := &memSync{}
	if err := ms.Sync(ctx, "/tmp"); !errors.Is(err, want) {
		t.Errorf("memSync.Sync on canceled ctx = %v", err)
	}
	mr := &memRegistry{}
	if _, err := mr.Open(ctx, h, clusterdir.Node{}); !errors.Is(err, want) {
		t.Errorf("memRegistry.Open on canceled ctx = %v", err)
	}
	mb := &memBuilder{}
	if _, _, err := mb.Build(ctx, deploy.BuildRequest{Arches: []string{"amd64"}}, deploy.BuildCallbacks{}); !errors.Is(err, want) {
		t.Errorf("memBuilder.Build on canceled ctx = %v", err)
	}

	ho := &hookOrch{Fake: &orchestratortest.Fake{}}
	if _, err := ho.App(ctx, model.AppRef{Project: "acme", Environment: "main", Name: "web"}); !errors.Is(err, want) {
		t.Errorf("hookOrch.App on canceled ctx = %v", err)
	}
	if _, err := ho.App(t.Context(), model.AppRef{Project: "acme", Environment: "main", Name: "web"}); !errors.Is(err, orchestrator.ErrNoApp) {
		t.Errorf("hookOrch.App(missing) = %v, want ErrNoApp", err)
	}
	hooked := errors.New("hooked-app")
	ho.onApp = func(context.Context, model.AppRef) (model.AppState, error) {
		return model.AppState{}, hooked
	}
	if _, err := ho.App(t.Context(), model.AppRef{Project: "acme", Environment: "main", Name: "web"}); !errors.Is(err, hooked) {
		t.Errorf("hookOrch.App(onApp) = %v, want %v", err, hooked)
	}
}

func TestRemoveAdditionalTOCTOUAndEdgeCases(t *testing.T) {
	t.Parallel()
	appYAML := "project: acme\nenvironment: main\nname: web\ncontainers: {web: {image: nginx:1}}\n"

	t.Run("NoNodesError pre-connect", func(t *testing.T) {
		cDir := filepath.Join(t.TempDir(), "empty")
		if _, err := clusterdir.Init(cDir, clusterdir.Cluster{
			Ref:    "empty",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.35.0+k3s1"},
		}); err != nil {
			t.Fatal(err)
		}
		rig := newTestRig(t, appYAML)
		_, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{AppDir: rig.appDir, ClusterDir: cDir}, nil)
		var noNodes *deploy.NoNodesError
		if !errors.As(err, &noNodes) || noNodes.ForDeploy {
			t.Fatalf("PlanRemove on empty cluster = %v, want *NoNodesError{ForDeploy: false}", err)
		}
	})

	t.Run("nil RegistrySession in PlanRemove fails without panicking and closes host", func(t *testing.T) {
		rig := newTestRig(t, appYAML)
		if err := rig.orch.Deploy(t.Context(), model.App{
			Project: "acme", Environment: "main", Name: "web",
			Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		rig.reg.nilSess = true
		if _, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil); err == nil || !strings.Contains(err.Error(), "nil session") {
			t.Fatalf("PlanRemove with nil RegistrySession = %v, want nil session error", err)
		}
		if !rig.cpHost.closed.Load() {
			t.Error("cpHost leaked on nil RegistrySession in PlanRemove")
		}
	})

	t.Run("orch.Remove ErrNoApp maps to AppNotFoundError", func(t *testing.T) {
		rig := newTestRig(t, appYAML)
		if err := rig.orch.Deploy(t.Context(), model.App{
			Project: "acme", Environment: "main", Name: "web",
			Containers: []model.Container{{Name: "web", Image: "nginx:1", Replicas: 1}},
		}, func(orchestrator.Progress) {}); err != nil {
			t.Fatal(err)
		}
		rig.orch.onRemove = func(context.Context, model.AppRef, func(orchestrator.Progress)) error {
			return orchestrator.ErrNoApp
		}
		plan, err := rig.deployer.PlanRemove(t.Context(), deploy.RemoveRequest{AppDir: rig.appDir, ClusterDir: rig.clusterDir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Close()
		_, err = rig.deployer.Remove(t.Context(), plan, nil)
		var nf *deploy.AppNotFoundError
		if !errors.As(err, &nf) {
			t.Fatalf("Remove on ErrNoApp = %v, want *AppNotFoundError", err)
		}
	})
}

func TestDeployerForwardsOrchestratorSpecFields(t *testing.T) {
	t.Parallel()
	rig := newTestRig(t, "project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n")
	pki, err := registry.GeneratePKI(netip.MustParseAddr("10.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}
	caPEM := string(pki.AdminTLS().CACert)
	cDir := filepath.Join(t.TempDir(), "custom")
	d, err := clusterdir.Init(cDir, clusterdir.Cluster{
		Ref:        "custom",
		Engine:     clusterdir.Engine{Type: "k3s", Version: "v1.36.0+k3s1"},
		Components: clusterdir.Components{CertManager: "v1.18.2"},
		ACME:       clusterdir.ACME{Email: "ops@example.com", Server: "https://acme.test/dir", CA: caPEM},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.WriteNode(clusterdir.Node{
		Name:           "node1",
		Target:         "root@h1",
		ControlPlane:   true,
		PrivateAddress: netip.MustParseAddr("10.0.0.1"),
		Architecture:   "amd64",
		HostKey:        rig.cpKey,
	}); err != nil {
		t.Fatal(err)
	}
	plan, err := rig.deployer.Plan(t.Context(), deploy.PlanRequest{AppDir: rig.appDir, ClusterDir: cDir}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer plan.Close()

	if len(rig.orchSpecs) < 2 {
		t.Fatalf("orchSpecs = %+v, want offline check + live connect specs", rig.orchSpecs)
	}
	if rig.orchSpecs[0] != (deploy.OrchestratorSpec{}) {
		t.Errorf("offline check spec = %+v, want zero OrchestratorSpec", rig.orchSpecs[0])
	}
	got := rig.orchSpecs[1]
	want := deploy.OrchestratorSpec{
		Engine:             clusterdir.Engine{Type: "k3s", Version: "v1.36.0+k3s1"},
		CertManagerVersion: "v1.18.2",
		ACME:               clusterdir.ACME{Email: "ops@example.com", Server: "https://acme.test/dir", CA: caPEM},
	}
	if got != want {
		t.Errorf("live OrchestratorSpec = %+v, want %+v", got, want)
	}
}

func TestMissingSecretErrorSanitizesC1Controls(t *testing.T) {
	t.Parallel()
	err := (&deploy.MissingSecretError{
		Store: deploy.SecretStoreInfo{PlanLabel: "store\x1b[31m\n\u009b[32m.enc.yaml"},
		Ref:   appfile.SecretRef{Name: "API\x1b[31m\n", StoreKey: "KEY\u009b[31mVAL"},
	}).Error()
	if strings.ContainsAny(err, "\x1b\n\r\u009b") {
		t.Errorf("MissingSecretError leaked raw control bytes: %q", err)
	}
	invalidUTF8 := (&deploy.MissingSecretError{
		Store: deploy.SecretStoreInfo{PlanLabel: "\x80ab\ncd"},
		Ref:   appfile.SecretRef{Name: "K", StoreKey: "K"},
	}).Error()
	if !strings.Contains(invalidUTF8, "\ufffdab cd") {
		t.Errorf("invalid UTF-8 adjacent bytes swallowed: %q", invalidUTF8)
	}
}

var _ http.Handler
