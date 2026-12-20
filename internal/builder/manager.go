package builder

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/registry"
)

const defaultBuildTokenTTL = 35 * time.Minute

// JobRunner executes a single ephemeral in-cluster build run and streams log
// lines to onLog.
type JobRunner interface {
	RunBuildJob(ctx context.Context, spec model.BuildJobSpec, onLog func(line string)) (model.BuildJobResult, error)
}

// IndexAssembler merges single-arch image manifests pushed under a repository
// into a single multi-arch OCI image index and returns the index digest hex.
type IndexAssembler interface {
	AssembleIndex(ctx context.Context, repo string, archDigests map[string]string) (string, error)
}

// OOMError is returned when an ephemeral build exceeds its memory limit.
type OOMError struct {
	MemoryLimitMiB int
	NodeMemoryMiB  int
}

func (e *OOMError) Error() string {
	nodeDesc := "this node"
	if e.NodeMemoryMiB > 0 {
		nodeDesc = fmt.Sprintf("this %d MiB node", e.NodeMemoryMiB)
	}
	return fmt.Sprintf("build ran out of memory (limit %d MiB on %s); run 'mooctl deploy' to build locally, or add a larger node", e.MemoryLimitMiB, nodeDesc)
}

// BuildRequest describes a full in-cluster Git build across all target
// architectures of a cluster.
type BuildRequest struct {
	AppRef           model.AppRef
	Git              model.GitSourceSpec
	Credentials      *model.GitCredentials
	Targets          []model.BuildTarget
	AppFileMode      bool
	AppEnvironment   string
	Architectures    []string
	MinNodeMemoryMiB int
	RegistryEndpoint string
	ServerImage      string
}

// BuildOutcome holds the verified built image references and (for appfile mode)
// the parsed canonical AppSpec.
type BuildOutcome struct {
	Spec        *model.AppSpec
	CronFrom    map[string]string
	BuiltImages map[string]string
	BuiltCron   map[string]string
}

// Manager serializes and runs ephemeral in-cluster builds within the cluster's
// memory and concurrency budget.
type Manager struct {
	runner    JobRunner
	tokens    *TokenStore
	assembler IndexAssembler

	semMu  sync.Mutex
	active int
	waitCh chan struct{}
}

func NewManager(runner JobRunner, tokens *TokenStore, assembler IndexAssembler) *Manager {
	if tokens == nil {
		tokens = NewTokenStore()
	}
	return &Manager{
		runner:    runner,
		tokens:    tokens,
		assembler: assembler,
		waitCh:    make(chan struct{}),
	}
}

func (m *Manager) Tokens() *TokenStore {
	return m.tokens
}

func (m *Manager) acquireSlot(ctx context.Context, maxConcurrency int) (func(), error) {
	if maxConcurrency < 1 {
		maxConcurrency = 1
	}
	for {
		m.semMu.Lock()
		if m.active < maxConcurrency {
			m.active++
			m.semMu.Unlock()
			var once sync.Once
			return func() {
				once.Do(func() {
					m.semMu.Lock()
					m.active--
					close(m.waitCh)
					m.waitCh = make(chan struct{})
					m.semMu.Unlock()
				})
			}, nil
		}
		ch := m.waitCh
		m.semMu.Unlock()

		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-ch:
		}
	}
}

func newBuildID() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return "bld-" + hex.EncodeToString(b[:])
}

func (m *Manager) RunBuild(ctx context.Context, req BuildRequest, onLog func(line string)) (BuildOutcome, error) {
	if m.runner == nil {
		return BuildOutcome{}, errors.New("in-cluster builder is not configured")
	}
	if err := req.Git.Validate(); err != nil {
		return BuildOutcome{}, err
	}
	if req.Credentials != nil {
		if err := req.Credentials.Validate(); err != nil {
			return BuildOutcome{}, err
		}
	}
	if !req.AppFileMode && len(req.Targets) == 0 {
		return BuildOutcome{}, errors.New("at least one build target is required")
	}
	if len(req.Architectures) == 0 {
		return BuildOutcome{}, errors.New("at least one target architecture is required")
	}

	arches := slices.Clone(req.Architectures)
	slices.Sort(arches)
	arches = slices.Compact(arches)

	limits := LimitsForNodeRAM(req.MinNodeMemoryMiB)
	release, err := m.acquireSlot(ctx, limits.MaxConcurrency)
	if err != nil {
		return BuildOutcome{}, err
	}
	defer release()

	var allowedRepos []string
	var allowedPrefix string
	if !req.AppFileMode {
		for _, t := range req.Targets {
			if t.Repository == "" {
				return BuildOutcome{}, fmt.Errorf("build target %q is missing repository", t.Name)
			}
			allowedRepos = append(allowedRepos, t.Repository)
		}
		slices.Sort(allowedRepos)
		allowedRepos = slices.Compact(allowedRepos)
	} else if req.AppRef.Project != "" && req.AppRef.Environment != "" && req.AppRef.Name != "" {
		allowedPrefix = req.AppRef.Project + "/" + req.AppRef.Environment + "/" + req.AppRef.Name + "/"
	}

	emit := func(line string) {
		if onLog != nil {
			onLog(line)
		}
	}

	useCache := req.Git.CacheEnabled() && limits.MaxConcurrency == 1 && len(arches) == 1

	var (
		parsedSpec  *model.AppSpec
		cronFrom    map[string]string
		perTarget   = make(map[string]map[string]string)
		targetRepo  = make(map[string]string)
		singleBuilt = make(map[string]string)
		singleCron  = make(map[string]string)
	)

	for _, arch := range arches {
		buildID := newBuildID()
		pushToken, revoke := m.tokens.Mint(buildID, allowedRepos, allowedPrefix, defaultBuildTokenTTL)

		spec := model.BuildJobSpec{
			BuildID:          buildID,
			AppRef:           req.AppRef,
			Architecture:     arch,
			Git:              req.Git,
			Credentials:      req.Credentials,
			Targets:          slices.Clone(req.Targets),
			AppFileMode:      req.AppFileMode,
			AppEnvironment:   cmp.Or(req.AppEnvironment, req.Git.Environment),
			RegistryEndpoint: req.RegistryEndpoint,
			PushToken:        pushToken,
			MemoryLimitMiB:   limits.MemoryLimitMiB,
			GoMemLimit:       limits.GoMemLimit,
			MaxParallelism:   limits.MaxParallelism,
			UseCache:         useCache,
			ServerImage:      req.ServerImage,
			BuildkitImage:    DefaultBuildkitImage,
			GitImage:         DefaultGitImage,
			PrepImage:        DefaultPrepImage,
			RailpackVersion:  DefaultRailpackVersion,
			RailpackFrontend: DefaultRailpackFrontend,
			RailpackSHA256:   RailpackSHA256ForArch(arch),
		}

		res, runErr := m.runner.RunBuildJob(ctx, spec, emit)
		report, hasReport := m.tokens.TakeResult(buildID)
		revoke()

		if res.OOMKilled {
			return BuildOutcome{}, &OOMError{
				MemoryLimitMiB: limits.MemoryLimitMiB,
				NodeMemoryMiB:  req.MinNodeMemoryMiB,
			}
		}
		if runErr != nil {
			return BuildOutcome{}, runErr
		}
		if !hasReport {
			return BuildOutcome{}, fmt.Errorf("build %s completed without reporting built image references", buildID)
		}

		if report.Spec != nil {
			cp := report.Spec.Normalize()
			if parsedSpec == nil {
				parsedSpec = &cp
				if req.AppFileMode && allowedPrefix == "" {
					discovered := cp.Ref()
					if discovered.Project != "" && discovered.Environment != "" && discovered.Name != "" {
						allowedPrefix = discovered.Project + "/" + discovered.Environment + "/" + discovered.Name + "/"
					}
				}
			} else if cp.Ref() != parsedSpec.Ref() {
				return BuildOutcome{}, fmt.Errorf("architecture %s reported app %s, expected %s", arch, cp.Ref(), parsedSpec.Ref())
			}
		}
		if len(report.CronFrom) > 0 && len(cronFrom) == 0 {
			cronFrom = maps.Clone(report.CronFrom)
		}

		if len(arches) == 1 {
			for k, ref := range report.BuiltImages {
				if err := validateBuiltRef(ref, allowedRepos, allowedPrefix); err != nil {
					return BuildOutcome{}, err
				}
				singleBuilt[k] = ref
			}
			for k, ref := range report.BuiltCron {
				if err := validateBuiltRef(ref, allowedRepos, allowedPrefix); err != nil {
					return BuildOutcome{}, err
				}
				singleCron[k] = ref
			}
		} else {
			for k, ref := range report.BuiltImages {
				repo, digest, err := splitBuiltRef(ref, allowedRepos, allowedPrefix)
				if err != nil {
					return BuildOutcome{}, err
				}
				tk := "container:" + k
				if perTarget[tk] == nil {
					perTarget[tk] = make(map[string]string)
				}
				perTarget[tk][arch] = digest
				if prev, exists := targetRepo[tk]; exists && prev != repo {
					return BuildOutcome{}, fmt.Errorf("architecture %s built %s to %q, expected %q", arch, tk, repo, prev)
				}
				targetRepo[tk] = repo
			}
			for k, ref := range report.BuiltCron {
				repo, digest, err := splitBuiltRef(ref, allowedRepos, allowedPrefix)
				if err != nil {
					return BuildOutcome{}, err
				}
				tk := "cron:" + k
				if perTarget[tk] == nil {
					perTarget[tk] = make(map[string]string)
				}
				perTarget[tk][arch] = digest
				if prev, exists := targetRepo[tk]; exists && prev != repo {
					return BuildOutcome{}, fmt.Errorf("architecture %s built %s to %q, expected %q", arch, tk, repo, prev)
				}
				targetRepo[tk] = repo
			}
		}
	}

	if len(arches) > 1 {
		if m.assembler == nil {
			return BuildOutcome{}, errors.New("multi-architecture index assembly is not configured")
		}
		for _, tk := range slices.Sorted(maps.Keys(perTarget)) {
			repo := targetRepo[tk]
			indexDigest, err := m.assembler.AssembleIndex(ctx, repo, perTarget[tk])
			if err != nil {
				return BuildOutcome{}, fmt.Errorf("assembling multi-arch image for %s: %w", tk, err)
			}
			fullRef := registry.Name + "/" + repo + "@sha256:" + indexDigest
			if name, ok := strings.CutPrefix(tk, "container:"); ok {
				singleBuilt[name] = fullRef
			} else if name, ok := strings.CutPrefix(tk, "cron:"); ok {
				singleCron[name] = fullRef
			}
		}
	}

	return BuildOutcome{
		Spec:        parsedSpec,
		CronFrom:    cronFrom,
		BuiltImages: singleBuilt,
		BuiltCron:   singleCron,
	}, nil
}

func validateBuiltRef(ref string, allowedRepos []string, allowedPrefix string) error {
	_, _, err := splitBuiltRef(ref, allowedRepos, allowedPrefix)
	return err
}

func splitBuiltRef(ref string, allowedRepos []string, allowedPrefix string) (repo, digestHex string, err error) {
	prefix := registry.Name + "/"
	if !strings.HasPrefix(ref, prefix) {
		return "", "", fmt.Errorf("built image reference %q is outside cluster registry", ref)
	}
	rest := strings.TrimPrefix(ref, prefix)
	repo, digestHex, ok := strings.Cut(rest, "@sha256:")
	if !ok || len(digestHex) != 64 {
		return "", "", fmt.Errorf("built image reference %q has invalid digest", ref)
	}
	for i := 0; i < len(digestHex); i++ {
		c := digestHex[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return "", "", fmt.Errorf("built image reference %q has non-hex digest", ref)
		}
	}
	if len(allowedRepos) > 0 && !slices.Contains(allowedRepos, repo) {
		return "", "", fmt.Errorf("built image repository %q is outside allowed build targets", repo)
	}
	if allowedPrefix != "" && !strings.HasPrefix(repo, allowedPrefix) {
		return "", "", fmt.Errorf("built image repository %q is outside allowed app scope %q", repo, allowedPrefix)
	}
	return repo, digestHex, nil
}
