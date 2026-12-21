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
	"time"

	"github.com/moostackhq/moostack/internal/appfile"
	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/builder"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/operations"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/registry"
	"github.com/moostackhq/moostack/internal/store"
)

const gitPlanTimeout = 5 * time.Minute

type GitDeployPlanRequest struct {
	Git                   model.GitSourceSpec `json:"git"`
	GitSecret             string              `json:"git_secret,omitempty"`
	GitKnownHosts         string              `json:"git_known_hosts,omitempty"`
	Spec                  *model.AppSpec      `json:"spec,omitempty"`
	SecretHashes          map[string]string   `json:"secret_hashes,omitempty"`
	DeleteSecrets         []string            `json:"delete_secrets,omitempty"`
	PreserveUnusedSecrets bool                `json:"preserve_unused_secrets,omitempty"`
	AllowHostKeyDowngrade bool                `json:"allow_host_key_downgrade,omitempty"`
}

type GitDeployPlanResponse struct {
	ClusterRevision int64                `json:"cluster_revision"`
	AppRevision     int64                `json:"app_revision"`
	Action          string               `json:"action"`
	AppRef          model.AppRef         `json:"app_ref"`
	Spec            model.AppSpec        `json:"spec"`
	Targets         []model.BuildTarget  `json:"targets,omitempty"`
	CommitSHA       string               `json:"commit_sha,omitempty"`
	ExistingSource  model.AppSource      `json:"existing_source,omitempty"`
	ExistingGit     *model.GitSourceSpec `json:"existing_git,omitempty"`
	SecretChanges   []SecretChange       `json:"secret_changes,omitempty"`
	MissingSecrets  []string             `json:"missing_secrets,omitempty"`
	Warnings        []string             `json:"warnings,omitempty"`
}

type GitDeployRequest struct {
	Git                     model.GitSourceSpec `json:"git"`
	GitSecret               string              `json:"git_secret,omitempty"`
	GitKnownHosts           string              `json:"git_known_hosts,omitempty"`
	AllowHostKeyDowngrade   bool                `json:"allow_host_key_downgrade,omitempty"`
	Spec                    *model.AppSpec      `json:"spec,omitempty"`
	Source                  model.AppSource     `json:"source"`
	ExpectedClusterRevision *int64              `json:"expected_cluster_revision,omitempty"`
	ExpectedAppRevision     *int64              `json:"expected_app_revision,omitempty"`
	ExpectedExistingGitURL  *string             `json:"expected_existing_git_url,omitempty"`
	ExpectedExistingSource  *model.AppSource    `json:"expected_existing_source,omitempty"`
	ExpectedCommitSHA       string              `json:"expected_commit_sha,omitempty"`
	IdempotencyKey          string              `json:"idempotency_key,omitempty"`
	Secrets                 map[string]string   `json:"secrets,omitempty"`
	DeleteSecrets           []string            `json:"delete_secrets,omitempty"`
	PreserveUnusedSecrets   bool                `json:"preserve_unused_secrets,omitempty"`
	PlannedAction           string              `json:"planned_action,omitempty"`
}

type RebuildAppRequest struct {
	Ref                     string          `json:"ref,omitempty"`
	GitSecret               string          `json:"git_secret,omitempty"`
	GitKnownHosts           string          `json:"git_known_hosts,omitempty"`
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

func resolveGitKnownHosts(gitSpec model.GitSourceSpec, submittedKnownHosts string, prevGit *model.GitSourceSpec, allowDowngrade bool) (string, error) {
	submitted := strings.TrimSpace(cmp.Or(submittedKnownHosts, gitSpec.KnownHosts))
	if submitted != "" {
		return submitted, nil
	}
	if prevGit == nil || !gitSpec.IsSSHURL() {
		return "", nil
	}
	prevKH := strings.TrimSpace(prevGit.KnownHosts)
	if prevKH == "" {
		return "", nil
	}
	if prevGit.URL == gitSpec.URL {
		return prevKH, nil
	}
	if allowDowngrade {
		return "", nil
	}
	return "", validationRequestError{
		err: fmt.Errorf("SSH repository changed from %s to %s while the existing app used pinned known_hosts; supply git_known_hosts for the new repository or explicitly allow host key downgrade", prevGit.URL, gitSpec.URL),
	}
}

func (s *Service) PlanGitDeploy(ctx context.Context, req GitDeployPlanRequest) (GitDeployPlanResponse, error) {
	if s.store == nil || s.ops == nil {
		return GitDeployPlanResponse{}, ErrStoreUnavailable
	}
	if !s.cluster.Capabilities().InClusterBuilds {
		return GitDeployPlanResponse{}, validationRequestError{err: errors.New("in-cluster Git builds are not supported by this cluster backend")}
	}
	if s.registry == nil {
		return GitDeployPlanResponse{}, validationRequestError{err: errors.New("cluster image registry is not configured on Moostack server")}
	}

	gitSpec := req.Git
	gitSpec.Mode = NormalizeGitBuildMode(string(gitSpec.Mode))
	if gitSpec.AuthKind != model.GitAuthNone && gitSpec.AuthSecretKey == "" {
		gitSpec.AuthSecretKey = model.GitCredentialSecretKey
	}
	if submittedKH := strings.TrimSpace(req.GitKnownHosts); submittedKH != "" {
		gitSpec.KnownHosts = submittedKH
	}
	if err := gitSpec.Validate(); err != nil {
		return GitDeployPlanResponse{}, validationRequestError{err: err}
	}

	var preSpec *model.AppSpec
	var targetRef model.AppRef
	if req.Spec != nil {
		norm := req.Spec.Normalize()
		preSpec = &norm
		targetRef = norm.Ref()
		if err := model.CheckName(targetRef.Project); err != nil {
			return GitDeployPlanResponse{}, validationRequestError{err: fmt.Errorf("project: %w", err)}
		}
		if err := model.CheckName(targetRef.Environment); err != nil {
			return GitDeployPlanResponse{}, validationRequestError{err: fmt.Errorf("environment: %w", err)}
		}
		if err := model.CheckName(targetRef.Name); err != nil {
			return GitDeployPlanResponse{}, validationRequestError{err: fmt.Errorf("name: %w", err)}
		}
	}
	if gitSpec.Mode != model.GitBuildAppFile {
		if preSpec == nil || len(preSpec.Containers) == 0 {
			return GitDeployPlanResponse{}, validationRequestError{err: errors.New("app specification with at least one container is required when not reading app.yaml")}
		}
	}

	info, err := s.readClusterRuntime(ctx)
	if err != nil {
		return GitDeployPlanResponse{}, err
	}

	var (
		resolvedSpec model.AppSpec
		targets      []model.BuildTarget
		commitSHA    string
	)
	if gitSpec.Mode == model.GitBuildAppFile {
		nodes, err := s.cluster.Nodes(ctx)
		if err != nil {
			return GitDeployPlanResponse{}, fmt.Errorf("listing cluster nodes: %w", err)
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
			return GitDeployPlanResponse{}, errors.New("cluster has no nodes with a known architecture")
		}

		var creds *model.GitCredentials
		if gitSpec.AuthKind != model.GitAuthNone {
			effectiveSecret := req.GitSecret
			knownHosts := strings.TrimSpace(cmp.Or(req.GitKnownHosts, gitSpec.KnownHosts))
			if targetRef.Name != "" {
				if existingRec, gerr := s.store.GetApp(ctx, targetRef); gerr == nil {
					if kh, kerr := resolveGitKnownHosts(gitSpec, req.GitKnownHosts, existingRec.Spec.Git, req.AllowHostKeyDowngrade); kerr != nil {
						return GitDeployPlanResponse{}, kerr
					} else {
						knownHosts = kh
					}
				}
				if effectiveSecret == "" {
					if secs, serr := s.cluster.AppSecrets(ctx, targetRef); serr == nil {
						effectiveSecret = secs[cmp.Or(gitSpec.AuthSecretKey, model.GitCredentialSecretKey)]
					}
				}
			}
			if effectiveSecret == "" {
				return GitDeployPlanResponse{}, validationRequestError{err: fmt.Errorf("git %s credential is required for private repository authentication", gitSpec.AuthKind)}
			}
			c := model.GitCredentials{
				Kind:       gitSpec.AuthKind,
				Username:   gitSpec.AuthUsername,
				KnownHosts: knownHosts,
			}
			if gitSpec.AuthKind == model.GitAuthToken {
				c.Token = effectiveSecret
			} else {
				c.SSHKey = effectiveSecret
			}
			if err := c.Validate(); err != nil {
				return GitDeployPlanResponse{}, validationRequestError{err: err}
			}
			creds = &c
		}

		inspected, err := s.builder.InspectAppFile(ctx, builder.BuildRequest{
			AppRef:           targetRef,
			Git:              gitSpec,
			Credentials:      creds,
			AppFileMode:      true,
			AppEnvironment:   gitSpec.Environment,
			Architectures:    arches,
			MinNodeMemoryMiB: minNodeRAM,
			RegistryEndpoint: s.resolveBuilderEndpoint(),
		})
		if err != nil {
			return GitDeployPlanResponse{}, err
		}
		if inspected.Spec == nil {
			return GitDeployPlanResponse{}, errors.New("repository app.yaml inspection returned no app specification")
		}
		resolvedSpec = inspected.Spec.Normalize()
		if targetRef.Name != "" && resolvedSpec.Ref() != targetRef {
			return GitDeployPlanResponse{}, validationRequestError{err: fmt.Errorf("repository app.yaml declares %s, expected %s", resolvedSpec.Ref(), targetRef)}
		}
		targetRef = resolvedSpec.Ref()
		targets = inspected.Targets
		commitSHA = inspected.CommitSHA
	} else {
		resolvedSpec = preSpec.Normalize()
		for _, c := range resolvedSpec.Containers {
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
		if len(targets) == 0 && len(resolvedSpec.Containers) > 0 {
			c := resolvedSpec.Containers[0]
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

	if err := s.reconcilePendingAppIntent(ctx, targetRef); err != nil && !errors.Is(err, store.ErrLockHeld) {
		return GitDeployPlanResponse{}, err
	}

	var (
		hasStored      bool
		storedRec      store.AppRecord
		appRev         int64
		existingSource model.AppSource
		existingGit    *model.GitSourceSpec
		warnings       []string
	)
	if rec, gerr := s.store.GetApp(ctx, targetRef); gerr == nil {
		hasStored = true
		storedRec = rec
		appRev = rec.Revision
		existingSource = rec.Source
		existingGit = rec.Spec.Git.Clone()
	} else if !errors.Is(gerr, store.ErrNotFound) {
		return GitDeployPlanResponse{}, fmt.Errorf("reading persisted app %s: %w", targetRef, gerr)
	}

	hasLive := false
	if _, lerr := s.cluster.App(ctx, targetRef); lerr == nil {
		hasLive = true
	} else if !errors.Is(lerr, orchestrator.ErrNoApp) {
		return GitDeployPlanResponse{}, fmt.Errorf("reading live app %s: %w", targetRef, lerr)
	}

	action := "create"
	if hasStored || hasLive {
		action = "update"
	}
	if hasStored {
		if _, kerr := resolveGitKnownHosts(gitSpec, req.GitKnownHosts, storedRec.Spec.Git, req.AllowHostKeyDowngrade); kerr != nil {
			return GitDeployPlanResponse{}, kerr
		}
		if storedRec.Spec.Git != nil && storedRec.Spec.Git.URL != "" && storedRec.Spec.Git.URL != gitSpec.URL {
			warnings = append(warnings, fmt.Sprintf("replaces existing app %s currently built from %s with %s", targetRef, storedRec.Spec.Git.URL, gitSpec.URL))
		} else if storedRec.Spec.Git == nil {
			warnings = append(warnings, fmt.Sprintf("replaces existing app %s (currently managed via %s) with Git repository %s", targetRef, cmp.Or(string(storedRec.Source), "manual"), gitSpec.URL))
		}
	} else if hasLive {
		warnings = append(warnings, fmt.Sprintf("app %s exists live on cluster without persisted state and will be overwritten", targetRef))
	}

	serverHashes := map[string]string{}
	liveSecs, serr := s.cluster.AppSecrets(ctx, targetRef)
	if serr != nil {
		return GitDeployPlanResponse{}, fmt.Errorf("reading live app secrets for %s: %w", targetRef, serr)
	}
	for k, v := range liveSecs {
		serverHashes[k] = model.SecretValueHash(v)
	}
	if len(serverHashes) == 0 && hasStored {
		maps.Copy(serverHashes, storedRec.SecretHashes)
	}

	previewSpec := resolvedSpec
	if gitSpec.Mode == model.GitBuildAppFile && hasStored {
		previewSpec = carryForwardPullCredentials(previewSpec, &storedRec.Spec, req.DeleteSecrets)
	}
	previewSpec = fillPlaceholderImagesForPlan(previewSpec)
	_, referencedKeys, rerr := appfile.ResolveSpec(previewSpec, appfile.ResolveInput{
		Domain:            info.domain,
		DefaultStorage:    info.defaultStorage,
		DefaultVolumeSize: defaultVolumeSizeFn(info),
	})
	if rerr != nil {
		return GitDeployPlanResponse{}, validationRequestError{err: appfile.FormatError(rerr)}
	}
	gitCredKey := ""
	if gitSpec.AuthKind != model.GitAuthNone {
		gitCredKey = cmp.Or(gitSpec.AuthSecretKey, model.GitCredentialSecretKey)
	}
	secretChanges, missingSecrets := computeAppSecretChanges(
		referencedKeys,
		serverHashes,
		req.SecretHashes,
		req.DeleteSecrets,
		gitCredKey,
		req.PreserveUnusedSecrets,
	)
	if gitCredKey != "" && req.GitSecret != "" {
		if prevHash, hasPrev := serverHashes[gitCredKey]; hasPrev && prevHash != model.SecretValueHash(req.GitSecret) {
			secretChanges = append(secretChanges, SecretChange{Key: gitCredKey, Action: SecretActionChanged})
		}
	}

	var overwrittenSecrets, removedSecrets []string
	for _, sc := range secretChanges {
		switch sc.Action {
		case SecretActionChanged:
			overwrittenSecrets = append(overwrittenSecrets, sc.Key)
		case SecretActionRemoved:
			removedSecrets = append(removedSecrets, sc.Key)
		}
	}
	if len(overwrittenSecrets) > 0 {
		warnings = append(warnings, fmt.Sprintf("overwrites existing secrets for %s: %s", targetRef, strings.Join(overwrittenSecrets, ", ")))
	}
	if len(removedSecrets) > 0 {
		warnings = append(warnings, fmt.Sprintf("removes existing secrets for %s: %s", targetRef, strings.Join(removedSecrets, ", ")))
	}

	return GitDeployPlanResponse{
		ClusterRevision: info.clusterRevision,
		AppRevision:     appRev,
		Action:          action,
		AppRef:          targetRef,
		Spec:            resolvedSpec,
		Targets:         targets,
		CommitSHA:       commitSHA,
		ExistingSource:  existingSource,
		ExistingGit:     existingGit,
		SecretChanges:   secretChanges,
		MissingSecrets:  missingSecrets,
		Warnings:        warnings,
	}, nil
}

func fillPlaceholderImagesForPlan(spec model.AppSpec) model.AppSpec {
	out := spec.Normalize()
	for i := range out.Containers {
		if out.Containers[i].Image == "" {
			out.Containers[i].Image = "placeholder:plan"
		}
	}
	for i := range out.Cron {
		if out.Cron[i].Image == "" {
			out.Cron[i].Image = "placeholder:plan"
		}
	}
	return out
}

func isValidGitCommitSHA(s string) bool {
	if len(s) < 7 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func (s *Service) GitDeploy(ctx context.Context, req GitDeployRequest) (store.Operation, bool, error) {
	return s.gitDeploy(ctx, req, "")
}

func (s *Service) gitDeploy(ctx context.Context, req GitDeployRequest, overrideRequestHash string) (store.Operation, bool, error) {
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
	if submittedKH := strings.TrimSpace(req.GitKnownHosts); submittedKH != "" {
		gitSpec.KnownHosts = submittedKH
	}
	expectedCommitSHA := strings.TrimSpace(req.ExpectedCommitSHA)
	if expectedCommitSHA != "" && !isValidGitCommitSHA(expectedCommitSHA) {
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("invalid expected_commit_sha %q", req.ExpectedCommitSHA)}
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
	slices.Sort(deleteSecrets)
	gitSecretRaw := req.GitSecret
	gitKnownHosts := strings.TrimSpace(cmp.Or(req.GitKnownHosts, gitSpec.KnownHosts))

	if preRefPtr != nil {
		if err := s.reconcilePendingAppIntent(ctx, *preRefPtr); err != nil && !errors.Is(err, store.ErrLockHeld) {
			return store.Operation{}, false, err
		}
	}

	opTarget := gitSpec.URL
	if preRefPtr != nil {
		opTarget = preRefPtr.String()
	}
	secretHashes := make(map[string]string, len(submittedSecrets))
	for k, v := range submittedSecrets {
		secretHashes[k] = model.SecretValueHash(v)
	}
	gitSecretHash := ""
	if gitSecretRaw != "" {
		gitSecretHash = model.SecretValueHash(gitSecretRaw)
	}
	reqHash := overrideRequestHash
	if reqHash == "" {
		reqHash = idempotencyRequestHash(struct {
			Git                     model.GitSourceSpec `json:"git"`
			GitSecretHash           string              `json:"git_secret_hash,omitempty"`
			GitKnownHosts           string              `json:"git_known_hosts,omitempty"`
			AllowHostKeyDowngrade   bool                `json:"allow_host_key_downgrade,omitempty"`
			Spec                    *model.AppSpec      `json:"spec,omitempty"`
			Source                  model.AppSource     `json:"source"`
			ExpectedClusterRevision *int64              `json:"expected_cluster_revision,omitempty"`
			ExpectedAppRevision     *int64              `json:"expected_app_revision,omitempty"`
			ExpectedExistingGitURL  *string             `json:"expected_existing_git_url,omitempty"`
			ExpectedExistingSource  *model.AppSource    `json:"expected_existing_source,omitempty"`
			ExpectedCommitSHA       string              `json:"expected_commit_sha,omitempty"`
			SecretHashes            map[string]string   `json:"secret_hashes,omitempty"`
			DeleteSecrets           []string            `json:"delete_secrets,omitempty"`
			PreserveUnusedSecrets   bool                `json:"preserve_unused_secrets,omitempty"`
			PlannedAction           string              `json:"planned_action,omitempty"`
		}{
			Git:                     gitSpec,
			GitSecretHash:           gitSecretHash,
			GitKnownHosts:           gitKnownHosts,
			AllowHostKeyDowngrade:   req.AllowHostKeyDowngrade,
			Spec:                    preSpec,
			Source:                  source,
			ExpectedClusterRevision: req.ExpectedClusterRevision,
			ExpectedAppRevision:     req.ExpectedAppRevision,
			ExpectedExistingGitURL:  req.ExpectedExistingGitURL,
			ExpectedExistingSource:  req.ExpectedExistingSource,
			ExpectedCommitSHA:       strings.ToLower(expectedCommitSHA),
			SecretHashes:            secretHashes,
			DeleteSecrets:           deleteSecrets,
			PreserveUnusedSecrets:   req.PreserveUnusedSecrets,
			PlannedAction:           req.PlannedAction,
		})
	}

	var startExpectedAppRev *int64
	if preRefPtr != nil {
		startExpectedAppRev = req.ExpectedAppRevision
	}

	return s.ops.Start(ctx, operations.StartRequest{
		Kind:                "app.git_deploy",
		Target:              opTarget,
		RequestHash:         reqHash,
		IdempotencyKey:      req.IdempotencyKey,
		ExpectedRevision:    req.ExpectedClusterRevision,
		AppRef:              preRefPtr,
		ExpectedAppRevision: startExpectedAppRev,
	}, func(opCtx context.Context, h *operations.Handle) error {
		stageTarget := gitSpec.URL
		if targetRef.Name != "" {
			stageTarget = targetRef.String()
		}
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "running"})

		var preStoredRec *store.AppRecord
		if preRefPtr != nil {
			hasStored := false
			if rec, serr := s.store.GetApp(opCtx, *preRefPtr); serr == nil {
				hasStored = true
				recCopy := rec
				preStoredRec = &recCopy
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
			if existsNow && req.ExpectedAppRevision == nil {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
				return fmt.Errorf("%w: app %s already exists; preview the target and confirm an update with expected_app_revision", store.ErrRevisionMismatch, *preRefPtr)
			}
			if hasStored && req.ExpectedAppRevision != nil && *req.ExpectedAppRevision != preStoredRec.Revision {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
				return fmt.Errorf("%w: app %s changed meanwhile (expected revision %d, current %d)", store.ErrRevisionMismatch, *preRefPtr, *req.ExpectedAppRevision, preStoredRec.Revision)
			}
			if !hasStored && hasLive && req.ExpectedAppRevision != nil && *req.ExpectedAppRevision != 0 {
				_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
				return fmt.Errorf("%w: app %s has no persisted revision (expected revision %d)", store.ErrRevisionMismatch, *preRefPtr, *req.ExpectedAppRevision)
			}
			if req.ExpectedExistingGitURL != nil {
				curGitURL := ""
				if hasStored && preStoredRec.Spec.Git != nil {
					curGitURL = preStoredRec.Spec.Git.URL
				}
				if curGitURL != *req.ExpectedExistingGitURL {
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
					return fmt.Errorf("%w: app %s Git source changed meanwhile (%q -> %q); plan and apply again", store.ErrRevisionMismatch, *preRefPtr, *req.ExpectedExistingGitURL, curGitURL)
				}
			}
			if req.ExpectedExistingSource != nil {
				curSource := model.AppSource("")
				if hasStored {
					curSource = preStoredRec.Source
				}
				if curSource != *req.ExpectedExistingSource {
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
					return fmt.Errorf("%w: app %s source changed meanwhile (%q -> %q); plan and apply again", store.ErrRevisionMismatch, *preRefPtr, *req.ExpectedExistingSource, curSource)
				}
			}
			if preStoredRec != nil {
				resolvedKH, kerr := resolveGitKnownHosts(gitSpec, req.GitKnownHosts, preStoredRec.Spec.Git, req.AllowHostKeyDowngrade)
				if kerr != nil {
					_ = h.Checkpoint(opCtx, store.OperationStage{Name: "check", Target: stageTarget, Status: "failed"})
					return kerr
				}
				gitKnownHosts = resolvedKH
				gitSpec.KnownHosts = resolvedKH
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

		buildGit := gitSpec
		if expectedCommitSHA != "" {
			buildGit.Ref = expectedCommitSHA
		}
		_ = h.Checkpoint(opCtx, store.OperationStage{Name: "build", Target: stageTarget, Status: "running"})
		outcome, err := s.builder.RunBuild(opCtx, builder.BuildRequest{
			AppRef:           targetRef,
			Git:              buildGit,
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
		if expectedCommitSHA != "" && !strings.EqualFold(strings.TrimSpace(outcome.CommitSHA), expectedCommitSHA) {
			_ = h.Checkpoint(opCtx, store.OperationStage{Name: "build", Target: stageTarget, Status: "failed"})
			return fmt.Errorf("%w: repository commit changed from confirmed %s to %s; plan and deploy again",
				store.ErrRevisionMismatch, expectedCommitSHA, cmp.Or(strings.TrimSpace(outcome.CommitSHA), "unknown"))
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
		if preRefPtr == nil {
			if pendingIntent, ierr := s.store.GetAppIntent(opCtx, ref); ierr == nil {
				return fmt.Errorf("%w: app %s has an unreconciled deployment intent (%s); retry after reconciliation",
					store.ErrAppRevisionMismatch, ref, pendingIntent.OperationID)
			} else if !errors.Is(ierr, store.ErrNotFound) {
				return ierr
			}
		}

		var (
			hasStored   bool
			existingRec store.AppRecord
		)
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

		if hasStored {
			resolvedKH, kerr := resolveGitKnownHosts(gitSpec, req.GitKnownHosts, existingRec.Spec.Git, req.AllowHostKeyDowngrade)
			if kerr != nil {
				return kerr
			}
			gitSpec.KnownHosts = resolvedKH
			gitCopy := gitSpec
			effectiveSpec.Git = &gitCopy
		}
		if gitSpec.Mode == model.GitBuildAppFile && hasStored {
			effectiveSpec = carryForwardPullCredentials(effectiveSpec, &existingRec.Spec, deleteSecrets)
		}
		effectiveSpec = effectiveSpec.Normalize()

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

		if req.PlannedAction == "create" && existsNow {
			return fmt.Errorf("app %s already exists", ref)
		}
		if req.PlannedAction == "update" && !existsNow {
			return fmt.Errorf("app %s does not exist", ref)
		}
		if req.ExpectedExistingGitURL != nil {
			curGitURL := ""
			if hasStored && existingRec.Spec.Git != nil {
				curGitURL = existingRec.Spec.Git.URL
			}
			if curGitURL != *req.ExpectedExistingGitURL {
				return fmt.Errorf("%w: app %s Git source changed meanwhile (%q -> %q); plan and apply again", store.ErrRevisionMismatch, ref, *req.ExpectedExistingGitURL, curGitURL)
			}
		}
		if req.ExpectedExistingSource != nil {
			curSource := model.AppSource("")
			if hasStored {
				curSource = existingRec.Source
			}
			if curSource != *req.ExpectedExistingSource {
				return fmt.Errorf("%w: app %s source changed meanwhile (%q -> %q); plan and apply again", store.ErrRevisionMismatch, ref, *req.ExpectedExistingSource, curSource)
			}
		}

		expectedAppRev := int64(0)
		if existsNow {
			if req.ExpectedAppRevision == nil {
				return fmt.Errorf("%w: app %s already exists; preview the target and confirm an update with expected_app_revision", store.ErrRevisionMismatch, ref)
			}
			if hasStored && *req.ExpectedAppRevision != existingRec.Revision {
				return fmt.Errorf("%w: app %s changed meanwhile (expected revision %d, current %d)", store.ErrRevisionMismatch, ref, *req.ExpectedAppRevision, existingRec.Revision)
			}
			if !hasStored && *req.ExpectedAppRevision != 0 {
				return fmt.Errorf("%w: app %s has no persisted revision (expected revision %d)", store.ErrRevisionMismatch, ref, *req.ExpectedAppRevision)
			}
			expectedAppRev = *req.ExpectedAppRevision
		} else if req.ExpectedAppRevision != nil && *req.ExpectedAppRevision != 0 {
			return fmt.Errorf("%w: app %s does not exist (expected revision %d)", store.ErrRevisionMismatch, ref, *req.ExpectedAppRevision)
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
	if err := s.reconcilePendingAppIntent(ctx, ref); err != nil && !errors.Is(err, store.ErrLockHeld) {
		return store.Operation{}, false, err
	}
	rec, err := s.store.GetApp(ctx, ref)
	if err != nil {
		return store.Operation{}, false, err
	}
	if rec.Spec.Git == nil {
		return store.Operation{}, false, validationRequestError{err: fmt.Errorf("app %s was not deployed from a Git repository", ref)}
	}
	gitSpec := *rec.Spec.Git
	trimmedRef := strings.TrimSpace(req.Ref)
	if trimmedRef != "" {
		gitSpec.Ref = trimmedRef
	}
	trimmedKH := strings.TrimSpace(req.GitKnownHosts)
	if trimmedKH != "" {
		gitSpec.KnownHosts = trimmedKH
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
	prevGitURL := rec.Spec.Git.URL
	prevSource := rec.Source
	gitSecretHash := ""
	if req.GitSecret != "" {
		gitSecretHash = model.SecretValueHash(req.GitSecret)
	}
	rebuildHash := idempotencyRequestHash(struct {
		Kind                    string          `json:"kind"`
		Ref                     model.AppRef    `json:"app_ref"`
		GitRef                  string          `json:"git_ref,omitempty"`
		GitSecretHash           string          `json:"git_secret_hash,omitempty"`
		GitKnownHosts           string          `json:"git_known_hosts,omitempty"`
		Source                  model.AppSource `json:"source,omitempty"`
		ExpectedClusterRevision *int64          `json:"expected_cluster_revision,omitempty"`
		ExpectedAppRevision     *int64          `json:"expected_app_revision,omitempty"`
	}{
		Kind:                    "app.rebuild",
		Ref:                     ref,
		GitRef:                  trimmedRef,
		GitSecretHash:           gitSecretHash,
		GitKnownHosts:           trimmedKH,
		Source:                  req.Source,
		ExpectedClusterRevision: req.ExpectedClusterRevision,
		ExpectedAppRevision:     req.ExpectedAppRevision,
	})
	return s.gitDeploy(ctx, GitDeployRequest{
		Git:                     gitSpec,
		GitSecret:               req.GitSecret,
		GitKnownHosts:           gitSpec.KnownHosts,
		Spec:                    &specCopy,
		Source:                  source,
		ExpectedClusterRevision: req.ExpectedClusterRevision,
		ExpectedAppRevision:     expectedAppRev,
		ExpectedExistingGitURL:  &prevGitURL,
		ExpectedExistingSource:  &prevSource,
		PlannedAction:           "update",
		IdempotencyKey:          req.IdempotencyKey,
	}, rebuildHash)
}

func (s *Server) handleAppGitPlan(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	var req GitDeployPlanRequest
	if !decodeJSONBodyLimit(w, r, &req, maxAppRequestLen) {
		return
	}
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(gitPlanTimeout))
	ctx, cancel := context.WithTimeout(r.Context(), gitPlanTimeout)
	defer cancel()
	plan, err := s.service.PlanGitDeploy(ctx, req)
	if err != nil {
		s.writeAppMutationError(w, r, "planning git deploy", err)
		return
	}
	writeJSON(w, http.StatusOK, plan)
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
