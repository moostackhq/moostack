package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/builder"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/interrupt"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/tui"
)

func runGitDeploy(ctx context.Context, env Env, cmd *cli.Command) error {
	if cmd.Args().Len() > 1 {
		return errors.New("deploy takes at most one environment")
	}
	envOverlay := strings.TrimSpace(cmd.Args().First())

	gitURL := strings.TrimSpace(cmd.String("git"))
	gitRef := strings.TrimSpace(cmd.String("ref"))
	subpath := strings.TrimSpace(cmd.String("subpath"))
	mode := builder.NormalizeGitBuildMode(cmd.String("build"))
	buildFile := strings.TrimSpace(cmd.String("dockerfile"))
	useCache := !cmd.Bool("no-cache")

	overrideSecrets, err := parseDeploySecretsOverride(cmd)
	if err != nil {
		return err
	}

	if cmd.IsSet("git-token") && strings.TrimSpace(cmd.String("git-token")) == "" {
		return errors.New("--git-token cannot be empty")
	}
	gitToken := strings.TrimSpace(cmd.String("git-token"))
	if gitToken == "" {
		gitToken = strings.TrimSpace(os.Getenv("MOOCTL_GIT_TOKEN"))
	}
	if cmd.IsSet("git-ssh-key") && strings.TrimSpace(cmd.String("git-ssh-key")) == "" {
		return errors.New("--git-ssh-key path cannot be empty")
	}
	sshKeyPath := strings.TrimSpace(cmd.String("git-ssh-key"))
	if cmd.IsSet("git-known-hosts") && strings.TrimSpace(cmd.String("git-known-hosts")) == "" {
		return errors.New("--git-known-hosts path cannot be empty")
	}
	knownHostsPath := strings.TrimSpace(cmd.String("git-known-hosts"))
	if gitToken != "" && sshKeyPath != "" {
		return errors.New("--git-token and --git-ssh-key cannot be used together")
	}

	var (
		authKind      model.GitAuthKind
		gitSecret     string
		gitKnownHosts string
	)
	if knownHostsPath != "" {
		fi, err := os.Stat(knownHostsPath)
		if err != nil {
			return fmt.Errorf("reading --git-known-hosts %s: %w", knownHostsPath, err)
		}
		if fi.Size() > 64<<10 {
			return fmt.Errorf("--git-known-hosts %s exceeds 64 KiB limit", knownHostsPath)
		}
		rawKH, err := os.ReadFile(knownHostsPath)
		if err != nil {
			return fmt.Errorf("reading --git-known-hosts %s: %w", knownHostsPath, err)
		}
		normalizedKH := strings.ReplaceAll(string(rawKH), "\r\n", "\n")
		normalizedKH = strings.ReplaceAll(normalizedKH, "\r", "\n")
		gitKnownHosts = strings.TrimSpace(normalizedKH)
		if gitKnownHosts == "" {
			return fmt.Errorf("--git-known-hosts %s is empty", knownHostsPath)
		}
	}
	if sshKeyPath != "" {
		fi, err := os.Stat(sshKeyPath)
		if err != nil {
			return fmt.Errorf("reading --git-ssh-key %s: %w", sshKeyPath, err)
		}
		if fi.Size() > 64<<10 {
			return fmt.Errorf("--git-ssh-key %s exceeds 64 KiB limit", sshKeyPath)
		}
		rawKey, err := os.ReadFile(sshKeyPath)
		if err != nil {
			return fmt.Errorf("reading --git-ssh-key %s: %w", sshKeyPath, err)
		}
		authKind = model.GitAuthSSH
		gitSecret = string(rawKey)
	} else if gitToken != "" {
		authKind = model.GitAuthToken
		gitSecret = gitToken
	}

	gitSpec := model.GitSourceSpec{
		URL:          gitURL,
		Ref:          gitRef,
		Subpath:      subpath,
		Mode:         mode,
		Environment:  envOverlay,
		BuildFile:    buildFile,
		AuthKind:     authKind,
		AuthUsername: strings.TrimSpace(cmd.String("git-user")),
		KnownHosts:   gitKnownHosts,
		UseCache:     &useCache,
	}
	if authKind != model.GitAuthNone {
		gitSpec.AuthSecretKey = model.GitCredentialSecretKey
	}
	if err := gitSpec.Validate(); err != nil {
		return err
	}

	var specPtr *model.AppSpec
	if mode != model.GitBuildAppFile {
		proj := strings.TrimSpace(cmd.String("project"))
		appName := strings.TrimSpace(cmd.String("name"))
		envName := cmp.Or(envOverlay, "prod")
		if proj == "" || appName == "" {
			return errors.New("--project and --name are required when --build is dockerfile or railpack")
		}
		port := cmd.Int("port")
		spec := model.AppSpec{
			Project:     proj,
			Environment: envName,
			Name:        appName,
			Containers: []model.ContainerSpec{
				{Name: "web", Port: port, Replicas: 1},
			},
		}
		if cmd.Bool("default-host") {
			spec.Routes = []model.Route{
				{Name: "web", DefaultHost: true, Paths: []model.RoutePath{{Path: "/", Container: "web"}}},
			}
		}
		specPtr = &spec
	}

	target, err := resolveAppTarget(ctx, env, cmd, true)
	if err != nil {
		return err
	}

	var submittedSecrets map[string]string
	if overrideSecrets != nil {
		var storeInfo deploy.SecretStoreInfo
		if target.clusterDir != nil {
			if overrideSecrets.Kind == deploy.SecretStoreClusterApp {
				if err := updateFromRemote(ctx, target.clusterDir.Path); err != nil {
					return err
				}
			}
			storeInfo, err = deploy.ResolveSecretStore(env.dir(), target.clusterDir, model.AppRef{}, overrideSecrets)
		} else {
			storeInfo, err = resolveLocalOnlySecretStore(env.dir(), model.AppRef{}, overrideSecrets)
		}
		if err != nil {
			return err
		}
		keyCache := &secretstore.KeyCache{}
		if err := keyOptions(env, cmd, nil, keyCache).Validate(); err != nil {
			return err
		}
		t, closeTerminal := openTerminal(env)
		unlocked, err := secretstore.Unlock(storeInfo.Path, keyOptions(env, cmd, t, keyCache))
		closeTerminal()
		if err != nil {
			return err
		}
		submittedSecrets = make(map[string]string)
		for _, name := range unlocked.Names() {
			sec, gerr := unlocked.Get(name)
			if gerr != nil {
				return gerr
			}
			submittedSecrets[name] = sec.Value
		}
	}

	r := newReport(env)
	defer r.Close()
	ctx, stop := interrupt.Context(ctx, func(code int) {
		r.Close()
		env.Exit(code)
	})
	defer stop()

	label := gitURL
	if specPtr != nil {
		label = specPtr.Name
	}
	r.Say("Deploying %s from Git to %s", tui.Clean(label), tui.Clean(target.label))

	connStep := r.Step(fmt.Sprintf("Connecting to %s", tui.Clean(target.label)))
	client, cleanup, err := target.connect(ctx, env, true)
	if err != nil {
		failOrInterruptStep(ctx, connStep)
		return err
	}
	defer cleanup()
	connStep.Done()

	var submittedSecretHashes map[string]string
	if len(submittedSecrets) > 0 {
		submittedSecretHashes = make(map[string]string, len(submittedSecrets))
		for k, v := range submittedSecrets {
			submittedSecretHashes[k] = model.SecretValueHash(v)
		}
	}

	planStep := r.Step(fmt.Sprintf("Inspecting %s", tui.Clean(label)))
	plan, err := client.PlanGitDeploy(ctx, server.GitDeployPlanRequest{
		Git:           gitSpec,
		GitSecret:     gitSecret,
		GitKnownHosts: gitKnownHosts,
		Spec:          specPtr,
		SecretHashes:  submittedSecretHashes,
	})
	if err != nil {
		failOrInterruptStep(ctx, planStep)
		return formatAppMutationError(target, "planning Git deploy", err)
	}
	planStep.Done()

	r.Close()
	if err := confirmPlan(ctx, env, cmd, formatGitDeployPlan(target.label, gitSpec, plan)); err != nil {
		return err
	}

	r = newReport(env)
	defer r.Close()
	if plan.AppRef.Name != "" {
		label = plan.AppRef.Name
	}

	boundSpec := specPtr
	if boundSpec == nil && plan.AppRef.Name != "" {
		boundSpec = &model.AppSpec{
			Project:     plan.AppRef.Project,
			Environment: plan.AppRef.Environment,
			Name:        plan.AppRef.Name,
		}
	}
	clusterRev := plan.ClusterRevision
	appRev := plan.AppRevision
	existingGitURL := ""
	if plan.ExistingGit != nil {
		existingGitURL = plan.ExistingGit.URL
	}
	existingSource := plan.ExistingSource

	checkStep := r.Step(fmt.Sprintf("Checking %s", tui.Clean(target.label)))
	op, _, err := client.GitDeploy(ctx, server.GitDeployRequest{
		Git:                     gitSpec,
		GitSecret:               gitSecret,
		GitKnownHosts:           gitKnownHosts,
		Spec:                    boundSpec,
		Secrets:                 submittedSecrets,
		Source:                  model.AppSourceCLI,
		PlannedAction:           plan.Action,
		ExpectedClusterRevision: &clusterRev,
		ExpectedAppRevision:     &appRev,
		ExpectedExistingGitURL:  &existingGitURL,
		ExpectedExistingSource:  &existingSource,
		ExpectedCommitSHA:       plan.CommitSHA,
		IdempotencyKey:          newIdempotencyKey(),
	})
	if err != nil {
		failOrInterruptStep(ctx, checkStep)
		return formatAppMutationError(target, "deploying from Git", err)
	}

	var result server.AppApplyResult
	deployed, err := streamDeployOperation(ctx, client, op.ID, label, r, checkStep, &result)
	if err != nil {
		if ctx.Err() != nil {
			r.Close()
			fmt.Fprintf(env.Stderr, "Disconnected from operation %s; the server build may continue in the background.\n", op.ID)
		}
		return err
	}
	r.Close()
	if !deployed {
		return fmt.Errorf("deploy operation %s ended without a deployment result", op.ID)
	}

	printDeployedResult(env.Stdout, deploy.DeployOutcome{
		App:        result.App,
		ClusterRef: target.label,
		Images:     result.Images,
		Hosts:      result.Hosts,
	})
	return nil
}
