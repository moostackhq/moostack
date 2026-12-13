package cli

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/secretstore"
)

func TestDeployTwoPlaceResolutionOverridesAndZeroSecrets(t *testing.T) {
	t.Run("in-repo secrets.<env>.enc.yaml auto-resolves and never falls back to cluster.enc.yaml", func(t *testing.T) {
		c, home := deployingProd(t)
		key := filepath.Join(home, "id_ed25519")
		// Put a secret in the isolated cluster store; deploy must NEVER read it.
		if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if _, _, err := runMooctlIO(t, home, home, strings.NewReader("cluster-secret\n"), nil, "-c", "prod", "--key", key, "secret", "set", "cluster", "DB_PASS"); err != nil {
			t.Fatal(err)
		}

		appDir := t.TempDir()
		writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      DB_PASS: \"${secrets.DB_PASS}\"\n")
		if err := os.WriteFile(filepath.Join(appDir, "deploy.staging.yaml"), []byte("environment: staging\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Chdir(appDir)

		// Without any app store, deploy fails closed BEFORE dialing nodes even though cluster.enc.yaml has DB_PASS.
		beforeRuns := len(c.runs)
		var stderr bytes.Buffer
		env := fakeEnvFor(c, home, &stderr)
		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y", "staging"})
		if !errors.Is(err, secretstore.ErrNoStore) {
			t.Fatalf("deploy without app store err = %v, want ErrNoStore", err)
		}
		if len(c.runs) != beforeRuns {
			t.Errorf("deploy dialed cluster nodes before resolving secret store")
		}
		if !strings.Contains(err.Error(), "mooctl secret init secrets.staging.enc.yaml") || !strings.Contains(err.Error(), "mooctl -c prod secret init cluster:acme/staging/shop") {
			t.Errorf("missing store error lacks both init hints: %v", err)
		}

		// Create in-repo secrets.staging.enc.yaml and deploy cleanly.
		if _, errOut, err := runMooctlSplit(t, home, appDir, "--key", key, "secret", "init", "secrets.staging.enc.yaml"); err != nil {
			t.Fatalf("init in-repo: %v\n%s", err, errOut)
		}
		if _, errOut, err := runMooctlIO(t, home, appDir, strings.NewReader("in-repo-pass\n"), nil, "--key", key, "secret", "set", "secrets.staging.enc.yaml", "DB_PASS"); err != nil {
			t.Fatalf("set in-repo: %v\n%s", err, errOut)
		}
		stderr.Reset()
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y", "staging"}); err != nil {
			t.Fatalf("deploy with in-repo store: %v\n%s", err, stderr.String())
		}
		if !strings.Contains(stderr.String(), "  Secret store: secrets.staging.enc.yaml\n  Secrets: DB_PASS\n") {
			t.Errorf("plan missing Secret store line directly above Secrets:\n%s", stderr.String())
		}
		if got := c.orch.deployed["shop"].Containers[0].Env["DB_PASS"].Value; got != "in-repo-pass" {
			t.Errorf("deployed DB_PASS = %q, want in-repo-pass", got)
		}

		// Adding the cluster-dir store too creates two-place ambiguity -> refused BEFORE dialing nodes!
		if _, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster:acme/staging/shop"); err != nil {
			t.Fatalf("init cluster app store: %v\n%s", err, errOut)
		}
		if _, errOut, err := runMooctlIO(t, home, home, strings.NewReader("cluster-app-pass\n"), nil, "-c", "prod", "--key", key, "secret", "set", "cluster:acme/staging/shop", "DB_PASS"); err != nil {
			t.Fatalf("set cluster app store: %v\n%s", err, errOut)
		}
		beforeRuns = len(c.runs)
		stderr.Reset()
		err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y", "staging"})
		if err == nil || !strings.Contains(err.Error(), "ambiguous") || !strings.Contains(err.Error(), "--secrets") {
			t.Fatalf("ambiguity err = %v", err)
		}
		if len(c.runs) != beforeRuns {
			t.Errorf("ambiguous deploy dialed cluster nodes before refusing")
		}

		// Passing --secrets disambiguates to the cluster-dir store (and overrides MOOCTL_SECRETS).
		t.Setenv("MOOCTL_SECRETS", "secrets.staging.enc.yaml")
		stderr.Reset()
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y", "--secrets", "cluster:acme/staging/shop", "staging"}); err != nil {
			t.Fatalf("deploy --secrets disambiguation: %v\n%s", err, stderr.String())
		}
		if got := c.orch.deployed["shop"].Containers[0].Env["DB_PASS"].Value; got != "cluster-app-pass" {
			t.Errorf("deployed DB_PASS = %q, want cluster-app-pass", got)
		}
	})

	t.Run("--secrets and MOOCTL_SECRETS validated even when zero secrets referenced", func(t *testing.T) {
		c, home := deployingProd(t)
		appIn(t, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n")
		var stderr bytes.Buffer
		env := fakeEnvFor(c, home, &stderr)
		beforeRuns := len(c.runs)

		for _, args := range [][]string{
			{"mooctl", "-c", "prod", "deploy", "-y", "--secrets", "cluster"},
			{"mooctl", "-c", "prod", "deploy", "-y", "--secrets", "cluster:bad/target"},
			{"mooctl", "-c", "prod", "deploy", "-y", "--secrets", "   "},
		} {
			if err := New(env).Run(t.Context(), args); err == nil {
				t.Errorf("%v unexpectedly succeeded on zero-secret deploy", args)
			}
		}
		t.Setenv("MOOCTL_SECRETS", "cluster")
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err == nil {
			t.Error("MOOCTL_SECRETS=cluster succeeded on zero-secret deploy")
		}
		t.Setenv("MOOCTL_SECRETS", " ")
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err == nil {
			t.Error("empty MOOCTL_SECRETS succeeded on zero-secret deploy")
		}
		if len(c.runs) != beforeRuns {
			t.Errorf("refused --secrets/MOOCTL_SECRETS dialed cluster nodes")
		}

		// Valid --secrets on a zero-secret deploy does NOT require the store to exist and deploys cleanly.
		t.Setenv("MOOCTL_SECRETS", "nonexistent-monorepo.enc.yaml")
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
			t.Fatalf("zero-secret deploy with valid --secrets failed: %v\n%s", err, stderr.String())
		}
		if strings.Contains(stderr.String(), "Secret store:") {
			t.Errorf("zero-secret deploy should not print Secret store:\n%s", stderr.String())
		}
	})

	t.Run("monorepo shared store and cross-app cluster store override", func(t *testing.T) {
		c, home := deployingProd(t)
		key := filepath.Join(home, "id_ed25519")
		root := t.TempDir()
		appDir := filepath.Join(root, "apps", "web")
		if err := os.MkdirAll(appDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if _, errOut, err := runMooctlSplit(t, home, root, "--key", key, "secret", "init", "secrets.main.enc.yaml"); err != nil {
			t.Fatalf("%v\n%s", err, errOut)
		}
		if _, errOut, err := runMooctlIO(t, home, root, strings.NewReader("shared-val\n"), nil, "--key", key, "secret", "set", "secrets.main.enc.yaml", "SHARED"); err != nil {
			t.Fatalf("%v\n%s", err, errOut)
		}
		writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      SHARED: \"${secrets.SHARED}\"\n")
		t.Chdir(appDir)

		var stderr bytes.Buffer
		env := fakeEnvFor(c, home, &stderr)
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y", "--secrets", "../../secrets.main.enc.yaml"}); err != nil {
			t.Fatalf("monorepo deploy: %v\n%s", err, stderr.String())
		}
		if !strings.Contains(stderr.String(), "  Secret store: ../../secrets.main.enc.yaml\n  Secrets: SHARED\n") {
			t.Errorf("plan:\n%s", stderr.String())
		}
		if got := c.orch.deployed["shop"].Containers[0].Env["SHARED"].Value; got != "shared-val" {
			t.Errorf("SHARED = %q", got)
		}

		// Cross-app cluster store override (--secrets cluster:other/env/shared).
		if _, errOut, err := runMooctlSplit(t, home, appDir, "-c", "prod", "--key", key, "secret", "init", "cluster:other/env/shared"); err != nil {
			t.Fatalf("%v\n%s", err, errOut)
		}
		if _, errOut, err := runMooctlIO(t, home, appDir, strings.NewReader("cross-app-val\n"), nil, "-c", "prod", "--key", key, "secret", "set", "cluster:other/env/shared", "SHARED"); err != nil {
			t.Fatalf("%v\n%s", err, errOut)
		}
		stderr.Reset()
		env = fakeEnvFor(c, home, &stderr)
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y", "--secrets", "cluster:other/env/shared"}); err != nil {
			t.Fatalf("cross-app cluster override deploy: %v\n%s", err, stderr.String())
		}
		if !strings.Contains(stderr.String(), "  Secret store: cluster prod (secrets/other/env/shared.enc.yaml)\n") {
			t.Errorf("cross-app plan:\n%s", stderr.String())
		}
		if got := c.orch.deployed["shop"].Containers[0].Env["SHARED"].Value; got != "cross-app-val" {
			t.Errorf("cross-app SHARED = %q, want cross-app-val", got)
		}
	})

	t.Run("symlink into cluster.enc.yaml and --remove --secrets and conflict markers are refused", func(t *testing.T) {
		c, home := deployingProd(t)
		key := filepath.Join(home, "id_ed25519")
		clusterDir := filepath.Join(home, "clusters", "default", "prod")

		// Create isolated cluster store with INFRA_TOKEN.
		if _, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster"); err != nil {
			t.Fatalf("%v\n%s", err, errOut)
		}
		if _, errOut, err := runMooctlIO(t, home, home, strings.NewReader("infra-secret\n"), nil, "-c", "prod", "--key", key, "secret", "set", "cluster", "INFRA_TOKEN"); err != nil {
			t.Fatalf("%v\n%s", err, errOut)
		}

		// Plant a git-committable symlink from app store -> ../../cluster.enc.yaml.
		appStoreDir := filepath.Join(clusterDir, "secrets", "acme", "main")
		if err := os.MkdirAll(appStoreDir, 0o755); err != nil {
			t.Fatal(err)
		}
		symStore := filepath.Join(appStoreDir, "shop.enc.yaml")
		if err := os.Symlink(filepath.Join("..", "..", "..", "secrets", "cluster.enc.yaml"), symStore); err != nil {
			t.Fatal(err)
		}

		appDir := t.TempDir()
		writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      INFRA: \"${secrets.INFRA_TOKEN}\"\n")
		t.Chdir(appDir)

		beforeRuns := len(c.runs)
		var stderr bytes.Buffer
		env := fakeEnvFor(c, home, &stderr)
		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"})
		if err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("deploy across symlink to cluster.enc.yaml = %v, want symlink refusal", err)
		}
		if len(c.runs) != beforeRuns {
			t.Errorf("deploy dialed cluster despite symlink inside secrets dir")
		}
		_ = os.Remove(symStore)

		// --remove combined with --secrets must be refused.
		err = New(fakeEnvFor(c, home, &bytes.Buffer{})).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "--remove", "-y", "--secrets", "cluster"})
		if err == nil || !strings.Contains(err.Error(), "--secrets cannot be combined with --remove") {
			t.Errorf("--remove --secrets = %v", err)
		}

		// Merge conflict markers in secret store refused during deploy.
		if err := os.WriteFile(filepath.Join(appDir, "secrets.main.enc.yaml"), []byte("<<<<<<< HEAD\nversion: 1\n=======\nversion: 1\n>>>>>>> main\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		err = New(fakeEnvFor(c, home, &bytes.Buffer{})).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"})
		if !errors.Is(err, secretstore.ErrConflict) {
			t.Errorf("deploy with conflict markers = %v, want ErrConflict", err)
		}
		_ = os.Remove(filepath.Join(appDir, "secrets.main.enc.yaml"))

		// Merged environment key differing from CLI environment filename selects secrets.<merged-env>.enc.yaml.
		writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      API_KEY: \"${secrets.API_KEY}\"\n")
		if err := os.WriteFile(filepath.Join(appDir, "deploy.preview.yaml"), []byte("environment: staging\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, errOut, err := runMooctlSplit(t, home, appDir, "--key", key, "secret", "init", "secrets.staging.enc.yaml"); err != nil {
			t.Fatalf("%v\n%s", err, errOut)
		}
		if _, errOut, err := runMooctlIO(t, home, appDir, strings.NewReader("merged-env-secret\n"), nil, "--key", key, "secret", "set", "secrets.staging.enc.yaml", "API_KEY"); err != nil {
			t.Fatalf("%v\n%s", err, errOut)
		}
		stderr.Reset()
		env = fakeEnvFor(c, home, &stderr)
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y", "preview"}); err != nil {
			t.Fatalf("deploy preview->staging: %v\n%s", err, stderr.String())
		}
		if !strings.Contains(stderr.String(), "  Secret store: secrets.staging.enc.yaml\n") {
			t.Errorf("merged env plan:\n%s", stderr.String())
		}
		if got := c.orch.deployed["shop"].Containers[0].Env["API_KEY"].Value; got != "merged-env-secret" {
			t.Errorf("merged env API_KEY = %q, want merged-env-secret", got)
		}

		// Missing space-containing StoreKey is quoted in hint.
		writeApp(t, appDir, "name: shop\nsecrets:\n  TOK: \"FOO BAR\"\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      TOK: \"${secrets.TOK}\"\n")
		err = New(fakeEnvFor(c, home, &bytes.Buffer{})).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y", "preview"})
		if err == nil || !strings.Contains(err.Error(), `secret set secrets.staging.enc.yaml "FOO BAR"`) {
			t.Errorf("space StoreKey error = %v", err)
		}
	})

	t.Run("locked post-updateFromRemote detects newly introduced ambiguity", func(t *testing.T) {
		c, home := prodWithANode(t)
		remote := withRemote(t, c, home)
		keyPath := filepath.Join(home, "id_ed25519")

		appDir := t.TempDir()
		writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      API_KEY: \"${secrets.API_KEY}\"\n")
		if _, errOut, err := runMooctlSplit(t, home, appDir, "--key", keyPath, "secret", "init", "secrets.main.enc.yaml"); err != nil {
			t.Fatalf("%v\n%s", err, errOut)
		}
		if _, errOut, err := runMooctlIO(t, home, appDir, strings.NewReader("local-val\n"), nil, "--key", keyPath, "secret", "set", "secrets.main.enc.yaml", "API_KEY"); err != nil {
			t.Fatalf("%v\n%s", err, errOut)
		}

		// During confirmPlan, another operator pushes cluster:acme/main/shop to the remote, introducing ambiguity!
		var asked bytes.Buffer
		pt := &probeTerminal{
			out: &asked,
			readLine: func() (string, error) {
				other := filepath.Join(t.TempDir(), "other")
				git(t, home, "clone", "--quiet", remote, other)
				git(t, other, "config", "user.name", "Other")
				git(t, other, "config", "user.email", "other@example.com")
				dest := filepath.Join(other, "secrets", "acme", "main", "shop.enc.yaml")
				if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
					t.Fatal(err)
				}
				srcBytes, _ := os.ReadFile(filepath.Join(appDir, "secrets.main.enc.yaml"))
				if err := os.WriteFile(dest, srcBytes, 0o600); err != nil {
					t.Fatal(err)
				}
				git(t, other, "add", "secrets/acme/main/shop.enc.yaml")
				git(t, other, "commit", "--quiet", "-m", "add cluster store mid-deploy")
				git(t, other, "push", "--quiet")
				return "y", nil
			},
		}
		_, stderr, err := runPlanCmd(t, t.Context(), c, home, appDir, pt, "--key", keyPath, "deploy")
		if err == nil || !strings.Contains(err.Error(), "ambiguous") {
			t.Fatalf("expected ambiguity error after post-confirm remote push, got: %v\nstderr=%s", err, stderr)
		}
		if _, ok := c.orch.deployed["shop"]; ok {
			t.Error("app was deployed despite mid-deploy ambiguity")
		}
	})
}
