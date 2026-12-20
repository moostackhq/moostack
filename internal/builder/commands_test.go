package builder_test

import (
	"archive/tar"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/types"

	"github.com/moostackhq/moostack/internal/builder"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
)

func TestRunBuildPlanAppFileMode(t *testing.T) {
	t.Parallel()

	srcDir := t.TempDir()
	outDir := t.TempDir()
	appYAML := `project: acme
environment: prod
name: shop
containers:
  web:
    build:
      dockerfile: .
    port: 8080
    replicas: 1
  worker:
    build:
      railpack: ./worker
    replicas: 1
proxy:
  web:
    to: web
    default_host: true
`
	if err := os.MkdirAll(filepath.Join(srcDir, "worker"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "app.yaml"), []byte(appYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	err := builder.RunBuildPlan(builder.BuildPlanOptions{
		SrcDir:      srcDir,
		OutDir:      outDir,
		AppFileMode: true,
	})
	if err != nil {
		t.Fatalf("RunBuildPlan(appfile): %v", err)
	}

	rawPlan, err := os.ReadFile(filepath.Join(outDir, "plan.json"))
	if err != nil {
		t.Fatalf("read plan.json: %v", err)
	}
	var plan builder.BuildPlanFile
	if err := json.Unmarshal(rawPlan, &plan); err != nil {
		t.Fatalf("unmarshal plan.json: %v", err)
	}
	if plan.AppRef != (model.AppRef{Project: "acme", Environment: "prod", Name: "shop"}) {
		t.Fatalf("AppRef = %+v", plan.AppRef)
	}
	if plan.Spec == nil || len(plan.Spec.Containers) != 2 {
		t.Fatalf("expected 2 containers in parsed Spec, got %+v", plan.Spec)
	}
	if len(plan.Targets) != 2 {
		t.Fatalf("expected 2 build targets, got %+v", plan.Targets)
	}

	tsv, err := os.ReadFile(filepath.Join(outDir, "targets.tsv"))
	if err != nil {
		t.Fatalf("read targets.tsv: %v", err)
	}
	if !strings.Contains(string(tsv), "\tfile\t") || !strings.Contains(string(tsv), "\trailpack\t") {
		t.Fatalf("unexpected targets.tsv:\n%s", tsv)
	}
}

func TestRunBuildPushPushesLayoutAndReportsResult(t *testing.T) {
	t.Parallel()

	outDir := t.TempDir()
	planDir := t.TempDir()
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("ms_bld_test_token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	img, err := random.Image(1024, 1)
	if err != nil {
		t.Fatal(err)
	}
	lp, err := layout.Write(filepath.Join(outDir, "0"), mutate.IndexMediaType(empty.Index, types.OCIImageIndex))
	if err != nil {
		t.Fatal(err)
	}
	if err := lp.AppendImage(img); err != nil {
		t.Fatal(err)
	}

	plan := builder.BuildPlanFile{
		AppRef: model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
		Targets: []model.BuildTarget{
			{Name: "web", Kind: "container", Repository: "acme/prod/shop/web", Mode: model.GitBuildFile},
		},
	}
	rawPlan, _ := json.Marshal(plan)
	if err := os.WriteFile(filepath.Join(planDir, "plan.json"), rawPlan, 0o644); err != nil {
		t.Fatal(err)
	}

	regHandler := ggcrregistry.New()
	var mu sync.Mutex
	var reported builder.BuildResultReport
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer ms_bld_test_token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		mu.Unlock()
		if r.URL.Path == "/internal/builds/bld-123/result" && r.Method == http.MethodPost {
			var rep builder.BuildResultReport
			if err := json.NewDecoder(r.Body).Decode(&rep); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			reported = rep
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}
		regHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	err = builder.RunBuildPush(t.Context(), builder.BuildPushOptions{
		PlanPath:  filepath.Join(planDir, "plan.json"),
		OutDir:    outDir,
		Endpoint:  srv.URL,
		TokenFile: tokFile,
		BuildID:   "bld-123",
		Arch:      "amd64",
	})
	if err != nil {
		t.Fatalf("RunBuildPush: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotAuth != "Bearer ms_bld_test_token" {
		t.Fatalf("auth header = %q", gotAuth)
	}
	ref := reported.BuiltImages["web"]
	if !strings.HasPrefix(ref, registry.Name+"/acme/prod/shop/web@sha256:") {
		t.Fatalf("reported image ref = %q", ref)
	}
}

func TestRunBuildPlanPreservesCronFrom(t *testing.T) {
	t.Parallel()

	srcDir := t.TempDir()
	outDir := t.TempDir()
	appYAML := `project: acme
environment: prod
name: shop
containers:
  web:
    build:
      dockerfile: .
    port: 8080
    replicas: 1
cron:
  cleanup:
    from: web
    schedule: "0 3 * * *"
    command: ["/app", "cleanup"]
`
	if err := os.WriteFile(filepath.Join(srcDir, "app.yaml"), []byte(appYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := builder.RunBuildPlan(builder.BuildPlanOptions{
		SrcDir:      srcDir,
		OutDir:      outDir,
		AppFileMode: true,
	}); err != nil {
		t.Fatalf("RunBuildPlan: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(outDir, "plan.json"))
	if err != nil {
		t.Fatal(err)
	}
	var plan builder.BuildPlanFile
	if err := json.Unmarshal(raw, &plan); err != nil {
		t.Fatal(err)
	}
	if plan.CronFrom["cleanup"] != "web" {
		t.Fatalf("plan.CronFrom = %v, want cleanup->web", plan.CronFrom)
	}
}

func TestRunBuildPlanRejectsSymlinkEscape(t *testing.T) {
	t.Parallel()

	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "app.yaml"), []byte("project: p\nenvironment: e\nname: a\ncontainers:\n  web:\n    image: busybox\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	srcDir := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(srcDir, "escape")); err != nil {
		t.Fatal(err)
	}
	err := builder.RunBuildPlan(builder.BuildPlanOptions{
		SrcDir:      srcDir,
		OutDir:      t.TempDir(),
		Subpath:     "escape",
		AppFileMode: true,
	})
	if err == nil || !strings.Contains(err.Error(), "escapes") {
		t.Fatalf("expected symlink escape error, got %v", err)
	}
}

func TestRunBuildPushUnpacksTarArchiveAndRejectsMaliciousTar(t *testing.T) {
	t.Parallel()

	layoutDir := t.TempDir()
	img, err := random.Image(512, 1)
	if err != nil {
		t.Fatal(err)
	}
	lp, err := layout.Write(layoutDir, mutate.IndexMediaType(empty.Index, types.OCIImageIndex))
	if err != nil {
		t.Fatal(err)
	}
	if err := lp.AppendImage(img); err != nil {
		t.Fatal(err)
	}

	outDir := t.TempDir()
	tarPath := filepath.Join(outDir, "0.tar")
	tf, err := os.Create(tarPath)
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(tf)
	if err := filepath.Walk(layoutDir, func(p string, info os.FileInfo, werr error) error {
		if werr != nil || p == layoutDir {
			return werr
		}
		rel, _ := filepath.Rel(layoutDir, p)
		hdr, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		hdr.Name = filepath.ToSlash(rel)
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if !info.IsDir() {
			f, err := os.Open(p)
			if err != nil {
				return err
			}
			_, err = io.Copy(tw, f)
			f.Close()
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tf.Close(); err != nil {
		t.Fatal(err)
	}

	planDir := t.TempDir()
	rawPlan, _ := json.Marshal(builder.BuildPlanFile{
		AppRef:  model.AppRef{Project: "acme", Environment: "prod", Name: "tarapp"},
		Targets: []model.BuildTarget{{Name: "web", Kind: "container", Repository: "acme/prod/tarapp/web", Mode: model.GitBuildFile}},
	})
	if err := os.WriteFile(filepath.Join(planDir, "plan.json"), rawPlan, 0o644); err != nil {
		t.Fatal(err)
	}
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("ms_bld_tar\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	ociHandler := ggcrregistry.New()
	var reported builder.BuildResultReport
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/internal/builds/bld-tar/result" {
			_ = json.NewDecoder(r.Body).Decode(&reported)
			w.WriteHeader(http.StatusOK)
			return
		}
		ociHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	if err := builder.RunBuildPush(t.Context(), builder.BuildPushOptions{
		PlanPath:  filepath.Join(planDir, "plan.json"),
		OutDir:    outDir,
		Endpoint:  srv.URL,
		TokenFile: tokFile,
		BuildID:   "bld-tar",
		Arch:      "amd64",
	}); err != nil {
		t.Fatalf("RunBuildPush from .tar: %v", err)
	}
	if !strings.HasPrefix(reported.BuiltImages["web"], registry.Name+"/acme/prod/tarapp/web@sha256:") {
		t.Fatalf("reported image = %q", reported.BuiltImages["web"])
	}

	evilOut := t.TempDir()
	evilTar, err := os.Create(filepath.Join(evilOut, "0.tar"))
	if err != nil {
		t.Fatal(err)
	}
	etw := tar.NewWriter(evilTar)
	_ = etw.WriteHeader(&tar.Header{Name: "../escape", Typeflag: tar.TypeReg, Mode: 0o644, Size: 2})
	_, _ = etw.Write([]byte("hi"))
	_ = etw.Close()
	_ = evilTar.Close()

	err = builder.RunBuildPush(t.Context(), builder.BuildPushOptions{
		PlanPath:  filepath.Join(planDir, "plan.json"),
		OutDir:    evilOut,
		Endpoint:  srv.URL,
		TokenFile: tokFile,
		BuildID:   "bld-tar",
		Arch:      "amd64",
	})
	if err == nil || !strings.Contains(err.Error(), "escapes") {
		t.Fatalf("expected tar path escape error, got %v", err)
	}
}

func TestRunBuildPlanReadsAndValidatesCommitSHA(t *testing.T) {
	t.Parallel()

	srcDir := t.TempDir()
	outDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	targetsJSON, err := json.Marshal([]model.BuildTarget{{
		Name:       "web",
		Kind:       "container",
		Repository: "acme/prod/shop/web",
		Mode:       model.GitBuildFile,
	}})
	if err != nil {
		t.Fatal(err)
	}
	wantSHA := strings.Repeat("a", 40)
	if err := os.WriteFile(filepath.Join(outDir, "commit"), []byte(wantSHA+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := builder.RunBuildPlan(builder.BuildPlanOptions{
		SrcDir:      srcDir,
		OutDir:      outDir,
		AppRef:      model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
		TargetsJSON: string(targetsJSON),
	}); err != nil {
		t.Fatalf("RunBuildPlan with valid commit: %v", err)
	}
	rawPlan, err := os.ReadFile(filepath.Join(outDir, "plan.json"))
	if err != nil {
		t.Fatal(err)
	}
	var plan builder.BuildPlanFile
	if err := json.Unmarshal(rawPlan, &plan); err != nil {
		t.Fatal(err)
	}
	if plan.CommitSHA != wantSHA {
		t.Fatalf("plan.CommitSHA = %q, want %q", plan.CommitSHA, wantSHA)
	}

	badOut := t.TempDir()
	if err := os.WriteFile(filepath.Join(badOut, "commit"), []byte("not-a-valid-sha\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	err = builder.RunBuildPlan(builder.BuildPlanOptions{
		SrcDir:      srcDir,
		OutDir:      badOut,
		AppRef:      model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
		TargetsJSON: string(targetsJSON),
	})
	if err == nil || !strings.Contains(err.Error(), "invalid commit SHA") {
		t.Fatalf("RunBuildPlan with invalid commit err = %v, want invalid commit SHA", err)
	}
}
