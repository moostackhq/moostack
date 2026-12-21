package builder_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/builder"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
)

func TestLimitsForNodeRAM(t *testing.T) {
	t.Parallel()

	small := builder.LimitsForNodeRAM(1974)
	if small.MemoryLimitMiB != 768 || small.GoMemLimit != "256MiB" || small.MaxParallelism != 1 || small.MaxConcurrency != 1 {
		t.Fatalf("2GB node limits = %+v, want 768MiB / 256MiB / par=1 / conc=1", small)
	}

	medium := builder.LimitsForNodeRAM(4096)
	if medium.MemoryLimitMiB != 1536 || medium.MaxConcurrency != 1 || medium.MaxParallelism != 2 {
		t.Fatalf("4GB node limits = %+v, want 1536MiB / par=2 / conc=1", medium)
	}

	large := builder.LimitsForNodeRAM(8192)
	if large.MemoryLimitMiB != 2048 || large.MaxConcurrency != 2 || large.MaxParallelism != 2 {
		t.Fatalf("8GB node limits = %+v, want 2048MiB / par=2 / conc=2", large)
	}
}

func TestTokenStoreScopingExpiryAndRevocation(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	ts := builder.NewTokenStore()
	ts.SetClock(func() time.Time { return now })

	tok, revoke := ts.Mint("bld-1", []string{"acme/prod/shop/web"}, "", 5*time.Minute)
	if tok == "" {
		t.Fatal("expected non-empty build token")
	}

	grant, ok := ts.Authenticate(tok)
	if !ok {
		t.Fatal("expected minted token to authenticate")
	}
	if grant.BuildID != "bld-1" {
		t.Fatalf("BuildID = %q, want bld-1", grant.BuildID)
	}
	if !grant.AllowsRepo("acme/prod/shop/web") {
		t.Error("expected grant to allow acme/prod/shop/web")
	}
	if grant.AllowsRepo("acme/prod/shop/worker") || grant.AllowsRepo("other/prod/app/web") {
		t.Error("grant unexpectedly allowed out-of-scope repository")
	}

	now = now.Add(5 * time.Minute)
	if _, ok := ts.Authenticate(tok); ok {
		t.Error("token at exact expiry deadline unexpectedly authenticated")
	}

	now = time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	tok2, revoke2 := ts.Mint("bld-2", nil, "acme/prod/shop/", 5*time.Minute)
	grant2, ok := ts.Authenticate(tok2)
	if !ok {
		t.Fatal("expected prefix token to authenticate")
	}
	if !grant2.AllowsRepo("acme/prod/shop/web") || !grant2.AllowsRepo("acme/prod/shop/cron/cleanup") {
		t.Error("expected prefix grant to allow target app repos")
	}
	if grant2.AllowsRepo("acme/prod/other/web") || grant2.AllowsRepo("acme/prod/shop/../other/web") {
		t.Error("prefix grant unexpectedly allowed another app or traversal")
	}

	_ = ts.RecordResult("bld-2", builder.BuildResultReport{Architecture: "amd64"})
	revoke()
	revoke2()
	if _, ok := ts.Authenticate(tok2); ok {
		t.Error("revoked token unexpectedly authenticated")
	}
	if _, ok := ts.TakeResult("bld-2"); ok {
		t.Error("revoked build result remained in TokenStore")
	}
}

type fakeJobRunner struct {
	mu       sync.Mutex
	active   atomic.Int32
	maxSeen  atomic.Int32
	specs    []model.BuildJobSpec
	runFunc  func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error)
}

func (f *fakeJobRunner) RunBuildJob(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
	cur := f.active.Add(1)
	for {
		prev := f.maxSeen.Load()
		if cur <= prev || f.maxSeen.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer f.active.Add(-1)

	f.mu.Lock()
	f.specs = append(f.specs, spec)
	f.mu.Unlock()

	return f.runFunc(ctx, spec, onLog)
}

func TestManagerSerializesSmallClusterBuildsAndRevokesTokens(t *testing.T) {
	t.Parallel()

	ts := builder.NewTokenStore()
	digestHex := strings.Repeat("a", 64)
	imgRef := registry.Name + "/acme/prod/shop/web@sha256:" + digestHex

	started := make(chan struct{}, 2)
	release := make(chan struct{})
	runner := &fakeJobRunner{
		runFunc: func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
			if _, ok := ts.Authenticate(spec.PushToken); !ok {
				t.Errorf("build %s token not valid during job run", spec.BuildID)
			}
			onLog("cloning " + spec.Git.URL)
			onLog("building image")
			started <- struct{}{}
			<-release
			if err := ts.RecordResult(spec.BuildID, builder.BuildResultReport{
				BuiltImages: map[string]string{"web": imgRef},
			}); err != nil {
				return model.BuildJobResult{}, err
			}
			return model.BuildJobResult{ExitCode: 0}, nil
		},
	}

	mgr := builder.NewManager(runner, ts, nil)
	req := builder.BuildRequest{
		AppRef: model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
		Git: model.GitSourceSpec{
			URL:  "https://github.com/acme/shop.git",
			Ref:  "main",
			Mode: model.GitBuildFile,
		},
		Targets: []model.BuildTarget{
			{Name: "web", Kind: "container", Repository: "acme/prod/shop/web", Mode: model.GitBuildFile},
		},
		Architectures:    []string{"amd64"},
		MinNodeMemoryMiB: 1974,
		RegistryEndpoint: "http://builder.internal:8081",
		ServerImage:      "ghcr.io/moostackhq/server:v0.1.0",
	}

	var wg sync.WaitGroup
	errs := make([]error, 2)
	outs := make([]builder.BuildOutcome, 2)
	var logsMu sync.Mutex
	var seenLogs []string

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			out, err := mgr.RunBuild(t.Context(), req, func(line string) {
				logsMu.Lock()
				seenLogs = append(seenLogs, line)
				logsMu.Unlock()
			})
			outs[idx] = out
			errs[idx] = err
		}(i)
	}

	<-started
	time.Sleep(30 * time.Millisecond)
	if runner.active.Load() != 1 {
		t.Fatalf("active concurrent builds = %d, want 1 on 2 GB node", runner.active.Load())
	}
	release <- struct{}{}
	<-started
	release <- struct{}{}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("build[%d] failed: %v", i, err)
		}
		if outs[i].BuiltImages["web"] != imgRef {
			t.Errorf("build[%d] image = %q, want %q", i, outs[i].BuiltImages["web"], imgRef)
		}
	}
	if runner.maxSeen.Load() != 1 {
		t.Fatalf("max concurrent builds seen = %d, want 1", runner.maxSeen.Load())
	}
	if len(seenLogs) < 4 {
		t.Errorf("expected streamed log lines, got %v", seenLogs)
	}
	for _, sp := range runner.specs {
		if _, ok := ts.Authenticate(sp.PushToken); ok {
			t.Errorf("build %s push token remained valid after completion", sp.BuildID)
		}
	}
}

func TestManagerReturnsActionableOOMError(t *testing.T) {
	t.Parallel()

	ts := builder.NewTokenStore()
	runner := &fakeJobRunner{
		runFunc: func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
			return model.BuildJobResult{ExitCode: 137, OOMKilled: true, Reason: "OOMKilled"}, errors.New("job failed: OOMKilled")
		},
	}

	mgr := builder.NewManager(runner, ts, nil)
	_, err := mgr.RunBuild(t.Context(), builder.BuildRequest{
		AppRef: model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
		Git: model.GitSourceSpec{
			URL:  "https://github.com/acme/shop.git",
			Mode: model.GitBuildRailpack,
		},
		Targets: []model.BuildTarget{
			{Name: "web", Kind: "container", Repository: "acme/prod/shop/web", Mode: model.GitBuildRailpack},
		},
		Architectures:    []string{"amd64"},
		MinNodeMemoryMiB: 1974,
		RegistryEndpoint: "http://builder.internal:8081",
		ServerImage:      "ghcr.io/moostackhq/server:v0.1.0",
	}, nil)
	if err == nil {
		t.Fatal("expected OOM error")
	}
	var oomErr *builder.OOMError
	if !errors.As(err, &oomErr) {
		t.Fatalf("expected *builder.OOMError, got %T: %v", err, err)
	}
	if !strings.Contains(err.Error(), "768 MiB") || !strings.Contains(err.Error(), "mooctl deploy") {
		t.Errorf("OOM error message not actionable: %v", err)
	}
}

func TestTokenStoreAuthorizePushPinsAppfileTokenToFirstApp(t *testing.T) {
	t.Parallel()

	ts := builder.NewTokenStore()
	tok, revoke := ts.Mint("bld-appfile", nil, "", 5*time.Minute)
	defer revoke()

	if _, ok := ts.AuthorizePush(tok, "short/repo"); ok {
		t.Fatal("expected short repo without project/env/app/container to be rejected")
	}
	if _, ok := ts.AuthorizePush(tok, "acme/prod/shop/web"); !ok {
		t.Fatal("expected first valid app repo to succeed and pin prefix")
	}
	if _, ok := ts.AuthorizePush(tok, "acme/prod/shop/worker"); !ok {
		t.Fatal("expected sibling container in same app to succeed")
	}
	if _, ok := ts.AuthorizePush(tok, "acme/prod/other/web"); ok {
		t.Fatal("expected cross-app repo to be rejected after pinning")
	}
}

type fakeAssembler struct {
	mu    sync.Mutex
	calls map[string]map[string]string
}

func (a *fakeAssembler) AssembleIndex(_ context.Context, repo string, archDigests map[string]string) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.calls == nil {
		a.calls = map[string]map[string]string{}
	}
	cp := make(map[string]string, len(archDigests))
	for k, v := range archDigests {
		cp[k] = v
	}
	a.calls[repo] = cp
	return strings.Repeat("f", 64), nil
}

func TestManagerMultiArchDisablesSharedRWOCacheAndAssemblesIndex(t *testing.T) {
	t.Parallel()

	ts := builder.NewTokenStore()
	assembler := &fakeAssembler{}
	runner := &fakeJobRunner{
		runFunc: func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
			if spec.UseCache {
				t.Errorf("multi-arch build unexpectedly enabled shared RWO cache on arch %s", spec.Architecture)
			}
			hexChar := "a"
			if spec.Architecture == "arm64" {
				hexChar = "b"
			}
			_ = ts.RecordResult(spec.BuildID, builder.BuildResultReport{
				BuiltImages:  map[string]string{"web": registry.Name + "/acme/prod/shop/web@sha256:" + strings.Repeat(hexChar, 64)},
				Architecture: spec.Architecture,
				CommitSHA:    strings.Repeat("1", 40),
			})
			return model.BuildJobResult{}, nil
		},
	}

	mgr := builder.NewManager(runner, ts, assembler)
	out, err := mgr.RunBuild(t.Context(), builder.BuildRequest{
		AppRef: model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
		Git: model.GitSourceSpec{
			URL:  "https://github.com/acme/shop.git",
			Mode: model.GitBuildFile,
		},
		Targets: []model.BuildTarget{
			{Name: "web", Kind: "container", Repository: "acme/prod/shop/web", Mode: model.GitBuildFile},
		},
		Architectures:    []string{"amd64", "arm64"},
		MinNodeMemoryMiB: 2048,
	}, nil)
	if err != nil {
		t.Fatalf("RunBuild multi-arch: %v", err)
	}
	wantRef := registry.Name + "/acme/prod/shop/web@sha256:" + strings.Repeat("f", 64)
	if out.BuiltImages["web"] != wantRef {
		t.Fatalf("BuiltImages[web] = %q, want %q", out.BuiltImages["web"], wantRef)
	}
	if got := assembler.calls["acme/prod/shop/web"]; got["amd64"] != strings.Repeat("a", 64) || got["arm64"] != strings.Repeat("b", 64) {
		t.Fatalf("AssembleIndex arch digests = %v", got)
	}
}

func TestManagerMultiArchPinsCommitAndRefusesIncompleteIndexes(t *testing.T) {
	t.Parallel()

	t.Run("pins first arch CommitSHA into subsequent arch Git.Ref", func(t *testing.T) {
		t.Parallel()
		ts := builder.NewTokenStore()
		assembler := &fakeAssembler{}
		const sha = "0123456789abcdef0123456789abcdef01234567"
		var seenRefs []string
		runner := &fakeJobRunner{
			runFunc: func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
				seenRefs = append(seenRefs, spec.Git.Ref)
				hexChar := "a"
				if spec.Architecture == "arm64" {
					hexChar = "b"
				}
				_ = ts.RecordResult(spec.BuildID, builder.BuildResultReport{
					BuiltImages:  map[string]string{"web": registry.Name + "/acme/prod/shop/web@sha256:" + strings.Repeat(hexChar, 64)},
					Architecture: spec.Architecture,
					CommitSHA:    sha,
				})
				return model.BuildJobResult{}, nil
			},
		}
		mgr := builder.NewManager(runner, ts, assembler)
		if _, err := mgr.RunBuild(t.Context(), builder.BuildRequest{
			AppRef:        model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
			Git:           model.GitSourceSpec{URL: "https://github.com/acme/shop.git", Ref: "main", Mode: model.GitBuildFile},
			Targets:       []model.BuildTarget{{Name: "web", Kind: "container", Repository: "acme/prod/shop/web", Mode: model.GitBuildFile}},
			Architectures: []string{"amd64", "arm64"},
		}, nil); err != nil {
			t.Fatalf("RunBuild: %v", err)
		}
		if len(seenRefs) != 2 || seenRefs[0] != "main" || seenRefs[1] != sha {
			t.Fatalf("Git.Ref per arch = %v, want [main %s]", seenRefs, sha)
		}
	})

	t.Run("rejects appfile target drift between architectures without publishing index", func(t *testing.T) {
		t.Parallel()
		ts := builder.NewTokenStore()
		assembler := &fakeAssembler{}
		appSpec := model.AppSpec{
			Project: "acme", Environment: "prod", Name: "shop",
			Containers: []model.ContainerSpec{{Name: "web", Replicas: 1}},
		}
		runner := &fakeJobRunner{
			runFunc: func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
				imgs := map[string]string{
					"web": registry.Name + "/acme/prod/shop/web@sha256:" + strings.Repeat("a", 64),
				}
				if spec.Architecture == "arm64" {
					imgs["worker"] = registry.Name + "/acme/prod/shop/worker@sha256:" + strings.Repeat("b", 64)
				}
				_ = ts.RecordResult(spec.BuildID, builder.BuildResultReport{
					Spec:         &appSpec,
					BuiltImages:  imgs,
					Architecture: spec.Architecture,
				})
				return model.BuildJobResult{}, nil
			},
		}
		mgr := builder.NewManager(runner, ts, assembler)
		_, err := mgr.RunBuild(t.Context(), builder.BuildRequest{
			AppRef:        model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
			Git:           model.GitSourceSpec{URL: "https://github.com/acme/shop.git", Mode: model.GitBuildAppFile},
			AppFileMode:   true,
			Architectures: []string{"amd64", "arm64"},
		}, nil)
		if err == nil {
			t.Fatal("RunBuild succeeded despite target drift across architectures")
		}
		if len(assembler.calls) != 0 {
			t.Fatalf("AssembleIndex called despite incomplete targets: %v", assembler.calls)
		}
	})

	t.Run("rejects missing target or wrong reported architecture", func(t *testing.T) {
		t.Parallel()
		ts := builder.NewTokenStore()
		assembler := &fakeAssembler{}
		runner := &fakeJobRunner{
			runFunc: func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
				_ = ts.RecordResult(spec.BuildID, builder.BuildResultReport{
					BuiltImages:  map[string]string{"web": registry.Name + "/acme/prod/shop/web@sha256:" + strings.Repeat("a", 64)},
					Architecture: "amd64",
					CommitSHA:    strings.Repeat("1", 40),
				})
				return model.BuildJobResult{}, nil
			},
		}
		mgr := builder.NewManager(runner, ts, assembler)
		_, err := mgr.RunBuild(t.Context(), builder.BuildRequest{
			AppRef:        model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
			Git:           model.GitSourceSpec{URL: "https://github.com/acme/shop.git", Mode: model.GitBuildFile},
			Targets:       []model.BuildTarget{{Name: "web", Kind: "container", Repository: "acme/prod/shop/web", Mode: model.GitBuildFile}},
			Architectures: []string{"amd64", "arm64"},
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "reported architecture") {
			t.Fatalf("RunBuild wrong arch err = %v, want reported architecture error", err)
		}
		if len(assembler.calls) != 0 {
			t.Fatalf("AssembleIndex called despite wrong arch report: %v", assembler.calls)
		}
	})

	t.Run("rejects empty or mismatched CommitSHA across architectures", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name    string
			sha0    string
			sha1    string
			wantErr string
		}{
			{name: "empty on first arch", sha0: "", sha1: strings.Repeat("1", 40), wantErr: "invalid commit SHA"},
			{name: "invalid hex", sha0: "not-a-sha", sha1: strings.Repeat("1", 40), wantErr: "invalid commit SHA"},
			{name: "mismatched on second arch", sha0: strings.Repeat("1", 40), sha1: strings.Repeat("2", 40), wantErr: "expected pinned commit"},
			{name: "empty on second arch", sha0: strings.Repeat("1", 40), sha1: "", wantErr: "invalid commit SHA"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				ts := builder.NewTokenStore()
				assembler := &fakeAssembler{}
				runner := &fakeJobRunner{
					runFunc: func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
						sha := tc.sha0
						if spec.Architecture == "arm64" {
							sha = tc.sha1
						}
						_ = ts.RecordResult(spec.BuildID, builder.BuildResultReport{
							BuiltImages:  map[string]string{"web": registry.Name + "/acme/prod/shop/web@sha256:" + strings.Repeat("a", 64)},
							Architecture: spec.Architecture,
							CommitSHA:    sha,
						})
						return model.BuildJobResult{}, nil
					},
				}
				mgr := builder.NewManager(runner, ts, assembler)
				_, err := mgr.RunBuild(t.Context(), builder.BuildRequest{
					AppRef:        model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
					Git:           model.GitSourceSpec{URL: "https://github.com/acme/shop.git", Mode: model.GitBuildFile},
					Targets:       []model.BuildTarget{{Name: "web", Kind: "container", Repository: "acme/prod/shop/web", Mode: model.GitBuildFile}},
					Architectures: []string{"amd64", "arm64"},
				}, nil)
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("RunBuild(%s) err = %v, want substring %q", tc.name, err, tc.wantErr)
				}
				if len(assembler.calls) != 0 {
					t.Fatalf("AssembleIndex called despite commit SHA error: %v", assembler.calls)
				}
			})
		}
	})

	t.Run("rejects asymmetric CronFrom drift across architectures", func(t *testing.T) {
		t.Parallel()
		ts := builder.NewTokenStore()
		assembler := &fakeAssembler{}
		sha := strings.Repeat("c", 40)
		runner := &fakeJobRunner{
			runFunc: func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
				var cronFrom map[string]string
				if spec.Architecture == "arm64" {
					cronFrom = map[string]string{"nightly": "web"}
				}
				_ = ts.RecordResult(spec.BuildID, builder.BuildResultReport{
					BuiltImages:  map[string]string{"web": registry.Name + "/acme/prod/shop/web@sha256:" + strings.Repeat("a", 64)},
					CronFrom:     cronFrom,
					Architecture: spec.Architecture,
					CommitSHA:    sha,
				})
				return model.BuildJobResult{}, nil
			},
		}
		mgr := builder.NewManager(runner, ts, assembler)
		_, err := mgr.RunBuild(t.Context(), builder.BuildRequest{
			AppRef:        model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
			Git:           model.GitSourceSpec{URL: "https://github.com/acme/shop.git", Mode: model.GitBuildAppFile},
			AppFileMode:   true,
			Architectures: []string{"amd64", "arm64"},
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "different cron image bindings") {
			t.Fatalf("RunBuild asymmetric CronFrom err = %v, want cron-from mismatch", err)
		}
		if len(assembler.calls) != 0 {
			t.Fatalf("AssembleIndex called despite CronFrom drift: %v", assembler.calls)
		}
	})

	t.Run("rejects missing requested target in non-appfile mode", func(t *testing.T) {
		t.Parallel()
		ts := builder.NewTokenStore()
		assembler := &fakeAssembler{}
		runner := &fakeJobRunner{
			runFunc: func(ctx context.Context, spec model.BuildJobSpec, onLog func(string)) (model.BuildJobResult, error) {
				_ = ts.RecordResult(spec.BuildID, builder.BuildResultReport{
					BuiltImages:  map[string]string{"web": registry.Name + "/acme/prod/shop/web@sha256:" + strings.Repeat("a", 64)},
					Architecture: spec.Architecture,
					CommitSHA:    strings.Repeat("d", 40),
				})
				return model.BuildJobResult{}, nil
			},
		}
		mgr := builder.NewManager(runner, ts, assembler)
		_, err := mgr.RunBuild(t.Context(), builder.BuildRequest{
			AppRef: model.AppRef{Project: "acme", Environment: "prod", Name: "shop"},
			Git:    model.GitSourceSpec{URL: "https://github.com/acme/shop.git", Mode: model.GitBuildFile},
			Targets: []model.BuildTarget{
				{Name: "web", Kind: "container", Repository: "acme/prod/shop/web", Mode: model.GitBuildFile},
				{Name: "worker", Kind: "container", Repository: "acme/prod/shop/worker", Mode: model.GitBuildFile},
			},
			Architectures: []string{"amd64", "arm64"},
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "built targets") {
			t.Fatalf("RunBuild missing target err = %v, want missing target error", err)
		}
		if len(assembler.calls) != 0 {
			t.Fatalf("AssembleIndex called despite missing target: %v", assembler.calls)
		}
	})
}
