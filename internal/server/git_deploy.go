package server

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/builder"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/store"
)

type GitDeployRequest struct {
	Git                     model.GitSourceSpec `json:"git"`
	GitSecret               string              `json:"git_secret,omitempty"`
	GitKnownHosts           string              `json:"git_known_hosts,omitempty"`
	Spec                    *model.AppSpec      `json:"spec,omitempty"`
	Source                  model.AppSource     `json:"source"`
	ExpectedClusterRevision *int64              `json:"expected_cluster_revision,omitempty"`
	ExpectedAppRevision     *int64              `json:"expected_app_revision,omitempty"`
	IdempotencyKey          string              `json:"idempotency_key,omitempty"`
	Secrets                 map[string]string   `json:"secrets,omitempty"`
	DeleteSecrets           []string            `json:"delete_secrets,omitempty"`
	PreserveUnusedSecrets   bool                `json:"preserve_unused_secrets,omitempty"`
	PlannedAction           string              `json:"planned_action,omitempty"`
}

type RebuildAppRequest struct {
	Ref                     string          `json:"ref,omitempty"`
	GitSecret               string          `json:"git_secret,omitempty"`
	Source                  model.AppSource `json:"source,omitempty"`
	ExpectedClusterRevision *int64          `json:"expected_cluster_revision,omitempty"`
	ExpectedAppRevision     *int64          `json:"expected_app_revision,omitempty"`
	IdempotencyKey          string          `json:"idempotency_key,omitempty"`
}

type BuildLogEventPayload struct {
	Line string `json:"line"`
}

// NormalizeGitBuildMode maps user-facing mode names (including "dockerfile") to
// canonical model.GitBuildMode values.
func NormalizeGitBuildMode(raw string) model.GitBuildMode {
	return builder.NormalizeGitBuildMode(raw)
}

func (s *Service) GitDeploy(ctx context.Context, req GitDeployRequest) (store.Operation, bool, error) {
	if s.store == nil || s.ops == nil {
		return store.Operation{}, false, ErrStoreUnavailable
	}
	if !s.cluster.Capabilities().InClusterBuilds {
		return store.Operation{}, false, validationRequestError{err: errors.New("in-cluster Git builds are not supported by this cluster backend")}
	}
	if s.registry == nil {
		return store.Operation{}, false, validationRequestError{err: errors.New("cluster image registry is not configured on Moostack server")}
	}

	source := req.Source
	if source == "" {
		source = model.AppSourceConsole
	}
	if !source.Valid() {
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("invalid app source %q (expected cli or console)", source)}
	}
	switch req.PlannedAction {
	case "", "create", "update":
	default:
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("invalid planned_action %q (expected create or update)", req.PlannedAction)}
	}

	gitSpec := req.Git
	gitSpec.Mode = NormalizeGitBuildMode(string(gitSpec.Mode))
	if gitSpec.AuthKind != model.GitAuthNone && gitSpec.AuthSecretKey == "" {
		gitSpec.AuthSecretKey = model.GitCredentialSecretKey
	}
	if err := gitSpec.Validate(); err != nil {
		return store.Operation{}, false, validationRequestError{err: err}
	}

	var preSpec *model.AppSpec
	var targetRef model.AppRef
	if req.Spec != nil {
		norm := req.Spec.Normalize()
		preSpec = &norm
		targetRef = norm.Ref()
		if err := model.CheckName(targetRef.Project); err != nil {
			return store.Operation{}, false, validationRequestError{err: fmt.Errorf("project: %w", err)}
		}
		if err := model.CheckName(targetRef.Environment); err != nil {
			return store.Operation{}, false, validationRequestError{err: fmt.Errorf("environment: %w", err)}
		}
		if err := model.CheckName(targetRef.Name); err != nil {
			return store.Operation{}, false, validationRequestError{err: fmt.Errorf("name: %w", err)}
		}
	}
	if gitSpec.Mode != model.GitBuildAppFile {
		if preSpec == nil || len(preSpec.Containers) == 0 {
			return store.Operation{}, false, validationRequestError{err: errors.New("app specification with at least one container is required when not reading app.yaml")}
		}
	}

	var preRefPtr *model.AppRef
	if targetRef.Project != "" && targetRef.Environment != "" && targetRef.Name != "" {
		refCopy := targetRef
		preRefPtr = &refCopy
	}

	submittedSecrets := maps.Clone(req.Secrets)
	deleteSecrets := slices.Clone(req.DeleteSecrets)
	gitSecretRaw := req.GitSecret
	gitKnownHosts := req.GitKnownHosts

	return s.ops.Start(ctx, operations.StartRequest{
		Kind:                "app.git_deploy",
		IdempotencyKey:      req.IdempotencyKey,
		ExpectedRevision:    req.ExpectedClusterRevision,
		AppRef:              preRefPtr,
		ExpectedAppRevision: req.ExpectedAppRevision,
	}, func(opCtx context.Context, h *operations.Handle) error {
		stageTarget := gitSpec.URL
		if targetRef.Name != "" {
			stageTarget = targetRef.String()
		}
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "running"})

		if req.PlannedAction != "" && preRefPtr != nil {
			hasStored := false
			if _, serr := s.store.GetApp(opCtx, *preRefPtr); serr == nil {
				hasStored = true
			} else if !errors.Is(serr, store.ErrNotFound) {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
				return serr
			}
			hasLive := false
			if _, lerr := s.cluster.App(opCtx, *preRefPtr); lerr == nil {
				hasLive = true
			} else if !errors.Is(lerr, orchestrator.ErrNoApp) {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
				return lerr
			}
			existsNow := hasStored || hasLive
			if req.PlannedAction == "create" && existsNow {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
				return fmt.Errorf("app %s already exists", *preRefPtr)
			}
			if req.PlannedAction == "update" && !existsNow {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
				return fmt.Errorf("app %s does not exist", *preRefPtr)
			}
		}

		info, err := s.readClusterRuntime(opCtx)
		if err != nil {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
			return err
		}
		nodes, err := s.cluster.Nodes(opCtx)
		if err != nil {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
			return fmt.Errorf("listing cluster nodes: %w", err)
		}
		var arches []string
		minNodeRAM := 0
		for _, n := range nodes {
			if n.Architecture != "" {
				arches = append(arches, n.Architecture)
			}
			if n.MemoryMiB > 0 && (minNodeRAM == 0 || n.MemoryMiB < minNodeRAM) {
				minNodeRAM = n.MemoryMiB
			}
		}
		slices.Sort(arches)
		arches = slices.Compact(arches)
		if len(arches) == 0 {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
			return errors.New("cluster has no nodes with a known architecture")
		}

		var existingSecrets map[string]string
		if preRefPtr != nil {
			existingSecrets, err = s.cluster.AppSecrets(opCtx, *preRefPtr)
			if err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
				return err
			}
		}

		var creds *model.GitCredentials
		effectiveGitSecret := gitSecretRaw
		if gitSpec.AuthKind != model.GitAuthNone {
			credKey := cmp.Or(gitSpec.AuthSecretKey, model.GitCredentialSecretKey)
			if effectiveGitSecret == "" && existingSecrets != nil {
				effectiveGitSecret = existingSecrets[credKey]
			}
			if effectiveGitSecret == "" {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
				return fmt.Errorf("git %s credential is required for private repository authentication", gitSpec.AuthKind)
			}
			c := model.GitCredentials{
				Kind:       gitSpec.AuthKind,
				Username:   gitSpec.AuthUsername,
				KnownHosts: gitKnownHosts,
			}
			if gitSpec.AuthKind == model.GitAuthToken {
				c.Token = effectiveGitSecret
			} else {
				c.SSHKey = effectiveGitSecret
			}
			if err := c.Validate(); err != nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
				return err
			}
			creds = &c
		}

		var targets []model.BuildTarget
		if gitSpec.Mode != model.GitBuildAppFile {
			for _, c := range preSpec.Containers {
				if c.Image != "" && !strings.HasPrefix(c.Image, registry.Name+"/") {
					continue
				}
				targets = append(targets, model.BuildTarget{
					Name:       c.Name,
					Kind:       "container",
					Repository: targetRef.Project + "/" + targetRef.Environment + "/" + targetRef.Name + "/" + c.Name,
					Mode:       gitSpec.Mode,
					Context:    gitSpec.Subpath,
					BuildFile:  gitSpec.BuildFile,
				})
			}
			if len(targets) == 0 && len(preSpec.Containers) > 0 {
				c := preSpec.Containers[0]
				targets = append(targets, model.BuildTarget{
					Name:       c.Name,
					Kind:       "container",
					Repository: targetRef.Project + "/" + targetRef.Environment + "/" + targetRef.Name + "/" + c.Name,
					Mode:       gitSpec.Mode,
					Context:    gitSpec.Subpath,
					BuildFile:  gitSpec.BuildFile,
				})
			}
		}
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "done", Checkpointed: true})

		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "build", Target: stageTarget, Status: "running"})
		outcome, err := s.builder.RunBuild(opCtx, builder.BuildRequest{
			AppRef:           targetRef,
			Git:              gitSpec,
			Credentials:      creds,
			Targets:          targets,
			AppFileMode:      gitSpec.Mode == model.GitBuildAppFile,
			AppEnvironment:   gitSpec.Environment,
			Architectures:    arches,
			MinNodeMemoryMiB: minNodeRAM,
			RegistryEndpoint: s.resolveBuilderEndpoint(),
		}, func(line string) {
			_ = h.Emit(opCtx, "build_log", BuildLogEventPayload{Line: line})
		})
		if err != nil {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "build", Target: stageTarget, Status: "failed"})
			return err
		}
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "build", Target: stageTarget, Status: "done", Checkpointed: true})

		var effectiveSpec model.AppSpec
		if gitSpec.Mode == model.GitBuildAppFile {
			if outcome.Spec == nil {
				return errors.New("appfile build completed without returning parsed app specification")
			}
			effectiveSpec = outcome.Spec.Normalize()
			if preRefPtr != nil && effectiveSpec.Ref() != *preRefPtr {
				return fmt.Errorf("build reported app %s, expected %s", effectiveSpec.Ref(), *preRefPtr)
			}
			containerImages := make(map[string]string, len(effectiveSpec.Containers))
			for i := range effectiveSpec.Containers {
				if img, ok := outcome.BuiltImages[effectiveSpec.Containers[i].Name]; ok && img != "" {
					effectiveSpec.Containers[i].Image = img
				}
				if effectiveSpec.Containers[i].Image != "" {
					containerImages[effectiveSpec.Containers[i].Name] = effectiveSpec.Containers[i].Image
				}
			}
			for i := range effectiveSpec.Cron {
				if img, ok := outcome.BuiltCron[effectiveSpec.Cron[i].Name]; ok && img != "" {
					effectiveSpec.Cron[i].Image = img
				} else if fromName, ok := outcome.CronFrom[effectiveSpec.Cron[i].Name]; ok {
					if img, ok := containerImages[fromName]; ok && img != "" {
						effectiveSpec.Cron[i].Image = img
					}
				}
			}
		} else {
			effectiveSpec = preSpec.Normalize()
			for i := range effectiveSpec.Containers {
				if img, ok := outcome.BuiltImages[effectiveSpec.Containers[i].Name]; ok && img != "" {
					effectiveSpec.Containers[i].Image = img
				}
			}
		}
		gitCopy := gitSpec
		effectiveSpec.Git = &gitCopy
		effectiveSpec = effectiveSpec.Normalize()
		ref := effectiveSpec.Ref()

		if existingSecrets == nil {
			existingSecrets, err = s.cluster.AppSecrets(opCtx, ref)
			if err != nil {
				return err
			}
		}
		mergedSecrets := make(map[string]string, len(existingSecrets)+len(submittedSecrets)+1)
		maps.Copy(mergedSecrets, existingSecrets)
		for _, delKey := range deleteSecrets {
			delete(mergedSecrets, delKey)
		}
		maps.Copy(mergedSecrets, submittedSecrets)
		if gitSpec.AuthKind != model.GitAuthNone && effectiveGitSecret != "" {
			credKey := cmp.Or(gitSpec.AuthSecretKey, model.GitCredentialSecretKey)
			mergedSecrets[credKey] = effectiveGitSecret
		}

		expectedAppRev := int64(0)
		if req.PlannedAction != "" {
			hasStored := false
			var existingRec store.AppRecord
			if rec, gerr := s.store.GetApp(opCtx, ref); gerr == nil {
				hasStored = true
				existingRec = rec
			} else if !errors.Is(gerr, store.ErrNotFound) {
				return gerr
			}
			hasLive := false
			if _, lerr := s.cluster.App(opCtx, ref); lerr == nil {
				hasLive = true
			} else if !errors.Is(lerr, orchestrator.ErrNoApp) {
				return lerr
			}
			existsNow := hasStored || hasLive
			if req.PlannedAction == "create" && existsNow {
				return fmt.Errorf("app %s already exists", ref)
			}
			if req.PlannedAction == "update" && !existsNow {
				return fmt.Errorf("app %s does not exist", ref)
			}
			if req.ExpectedAppRevision != nil {
				expectedAppRev = *req.ExpectedAppRevision
			} else if hasStored {
				expectedAppRev = existingRec.Revision
			}
		} else if req.ExpectedAppRevision != nil {
			expectedAppRev = *req.ExpectedAppRevision
		} else if existingRec, gerr := s.store.GetApp(opCtx, ref); gerr == nil {
			expectedAppRev = existingRec.Revision
		} else if !errors.Is(gerr, store.ErrNotFound) {
			return gerr
		}

		if len(outcome.BuiltImages) > 0 || len(outcome.BuiltCron) > 0 {
			liveArchesNow, aerr := s.liveNodeArchitectures(opCtx)
			if aerr != nil {
				return aerr
			}
			for _, la := range liveArchesNow {
				if !slices.Contains(arches, la) {
					return fmt.Errorf("cluster gained a %s node during the build (built for %s); re-run the deploy to include %s", la, strings.Join(arches, ", "), la)
				}
			}
		}

		info, err = s.readClusterRuntime(opCtx)
		if err != nil {
			return err
		}

		preserveUnused := req.PreserveUnusedSecrets || source == model.AppSourceConsole
		return s.deployAndRecordApp(opCtx, h, info, effectiveSpec, existingSecrets, mergedSecrets, preserveUnused, source, expectedAppRev, false)
	})
}

func (s *Service) RebuildApp(ctx context.Context, ref model.AppRef, req RebuildAppRequest) (store.Operation, bool, error) {
	if s.store == nil || s.ops == nil {
		return store.Operation{}, false, ErrStoreUnavailable
	}
	rec, err := s.store.GetApp(ctx, ref)
	if err != nil {
		return store.Operation{}, false, err
	}
	if rec.Spec.Git == nil {
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("app %s was not deployed from a Git repository", ref)}
	}
	gitSpec := *rec.Spec.Git
	if strings.TrimSpace(req.Ref) != "" {
		gitSpec.Ref = strings.TrimSpace(req.Ref)
	}
	specCopy := rec.Spec.Normalize()
	rev := rec.Revision
	expectedAppRev := &rev
	if req.ExpectedAppRevision != nil {
		expectedAppRev = req.ExpectedAppRevision
	}
	source := req.Source
	if source == "" {
		source = cmp.Or(rec.Source, model.AppSourceConsole)
	}
	return s.GitDeploy(ctx, GitDeployRequest{
		Git:                     gitSpec,
		GitSecret:               req.GitSecret,
		Spec:                    &specCopy,
		Source:                  source,
		ExpectedClusterRevision: req.ExpectedClusterRevision,
		ExpectedAppRevision:     expectedAppRev,
		IdempotencyKey:          req.IdempotencyKey,
	})
}

func (s *Server) handleAppGitDeploy(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	var req GitDeployRequest
	if !decodeJSONBodyLimit(w, r, &req, maxAppRequestLen) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	op, dedup, err := s.service.GitDeploy(ctx, req)
	if err != nil {
		s.writeAppMutationError(w, r, "deploying app from git", err)
		return
	}
	code := http.StatusAccepted
	if dedup {
		code = http.StatusOK
	}
	writeJSON(w, code, op)
}

func (s *Server) handleAppRebuild(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	ref, ok := parseAppRef(w, r)
	if !ok {
		return
	}
	var req RebuildAppRequest
	r.Body = http.MaxBytesReader(w, r.Body, maxAPIRequestLen)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "request_too_large", "request body exceeds size limit")
			return
		}
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "invalid JSON request body")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiReadTimeout)
	defer cancel()
	op, dedup, err := s.service.RebuildApp(ctx, ref, req)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", fmt.Sprintf("app %s not found", ref))
			return
		}
		s.writeAppMutationError(w, r, "rebuilding app", err)
		return
	}
	code := http.StatusAccepted
	if dedup {
		code = http.StatusOK
	}
	writeJSON(w, code, op)
}
