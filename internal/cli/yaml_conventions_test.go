package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/deploy"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/terminal"
)

func TestClusterInitGitignoreIncludesYMLTempPattern(t *testing.T) {
	home := newHome(t)
	if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	dir := filepath.Join(home, "clusters", "default", "prod")
	if _, err := os.Lstat(filepath.Join(dir, "cluster.yaml")); err != nil {
		t.Fatalf("expected cluster.yaml: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dir, ".gitignore"))
	if err != nil {
		t.Fatal(err)
	}
	want := "*.tmp\n.*.enc.yaml.*\n.*.enc.yml.*\n"
	if string(got) != want {
		t.Errorf(".gitignore = %q, want %q", string(got), want)
	}

	checkIgnore := func(rel string, wantIgnored bool) {
		t.Helper()
		cmd := exec.Command("git", "check-ignore", "-q", rel)
		cmd.Dir = dir
		err := cmd.Run()
		if wantIgnored && err != nil {
			t.Errorf("git check-ignore %s: want ignored, got %v", rel, err)
		}
		if !wantIgnored && err == nil {
			t.Errorf("git check-ignore %s: want tracked, but git ignored it", rel)
		}
	}
	checkIgnore("secrets/.cluster.enc.yml.123456", true)
	checkIgnore("secrets/acme/main/.shop.enc.yml.999999", true)
	checkIgnore("secrets/.cluster.enc.yaml.123456", true)
	checkIgnore("cluster.yml.999.tmp", true)
	checkIgnore("secrets/cluster.enc.yml", false)
	checkIgnore("secrets/acme/main/shop.enc.yml", false)
}

func TestClusterUseSurfacesConflictAndInvalidClusterErrors(t *testing.T) {
	home := newHome(t)
	if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	dir := filepath.Join(home, "clusters", "default", "prod")
	activePath := filepath.Join(home, "active-cluster")
	if err := os.Remove(activePath); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}

	t.Run("cluster.yaml and cluster.yml conflict surfaced without updating active-cluster", func(t *testing.T) {
		ymlPath := filepath.Join(dir, "cluster.yml")
		data, err := os.ReadFile(filepath.Join(dir, "cluster.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(ymlPath, data, 0o644); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Remove(ymlPath) })

		_, err = mooctl(t, home, home, "cluster", "use", "prod")
		if err == nil {
			t.Fatal("expected error for conflicting cluster files")
		}
		if strings.Contains(err.Error(), "there is no cluster") {
			t.Errorf("cluster use masked conflict error as missing cluster: %v", err)
		}
		if !strings.Contains(err.Error(), "cluster.yaml") || !strings.Contains(err.Error(), "cluster.yml") {
			t.Errorf("expected both conflicting filenames in error: %v", err)
		}
		if _, err := os.Stat(activePath); !os.IsNotExist(err) {
			t.Errorf("refused cluster use wrote active-cluster: %v", err)
		}
	})

	t.Run("invalid cluster.yaml surfaced instead of missing cluster", func(t *testing.T) {
		yamlPath := filepath.Join(dir, "cluster.yaml")
		orig, err := os.ReadFile(yamlPath)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.WriteFile(yamlPath, orig, 0o644) })
		if err := os.WriteFile(yamlPath, []byte("ref: prod\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		_, err = mooctl(t, home, home, "cluster", "use", "prod")
		if err == nil || strings.Contains(err.Error(), "there is no cluster") || !strings.Contains(err.Error(), "engine: type: required") {
			t.Errorf("got %v, want real validation error", err)
		}
	})
}

func TestClusterDirYMLAcrossClusterCommands(t *testing.T) {
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")

	dir := prodDir(t, home).Path
	if err := os.Rename(filepath.Join(dir, "cluster.yaml"), filepath.Join(dir, "cluster.yml")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, "cluster.state.yaml"), filepath.Join(dir, "cluster.state.yml")); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", "-A")
	git(t, dir, "commit", "--quiet", "-m", "switch cluster to .yml")

	if out, err := mooctl(t, home, home, "cluster", "use", "prod"); err != nil {
		t.Fatalf("cluster use on cluster.yml: %v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "cluster", "list"); err != nil || !strings.Contains(out, "prod") {
		t.Fatalf("cluster list on cluster.yml = %q, %v", out, err)
	}
	withDomain(t, c, home, "c1.example.com")
	if _, err := os.Lstat(filepath.Join(dir, "cluster.yaml")); !os.IsNotExist(err) {
		t.Fatalf("cluster domain created cluster.yaml beside cluster.yml: %v", err)
	}
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	if _, err := os.Lstat(filepath.Join(dir, "cluster.state.yaml")); !os.IsNotExist(err) {
		t.Fatalf("node-add created cluster.state.yaml beside cluster.state.yml: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(dir, "cluster.state.yml")); err != nil {
		t.Fatalf("node-add did not keep cluster.state.yml: %v", err)
	}
	mustRun(t, c, home, "cluster", "node-remove", "-y", "node2")
	if _, err := os.Lstat(filepath.Join(dir, "cluster.state.yml")); err != nil {
		t.Fatalf("node-remove deleted cluster.state.yml while node1 remains: %v", err)
	}
	mustRun(t, c, home, "cluster", "node-remove", "-y", "node1")
	if _, err := os.Lstat(filepath.Join(dir, "cluster.state.yml")); !os.IsNotExist(err) {
		t.Fatalf("node-remove left cluster.state.yml after removing last node: %v", err)
	}

	remote := filepath.Join(t.TempDir(), "conflict.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	seed := filepath.Join(t.TempDir(), "seed")
	git(t, home, "clone", "--quiet", remote, seed)
	git(t, seed, "config", "user.name", "Test")
	git(t, seed, "config", "user.email", "test@example.com")
	validDup := "version: \"1.0\"\nref: dup\nengine:\n  type: " + defaultEngine().Type + "\n  version: " + defaultEngine().Version + "\n"
	if err := os.WriteFile(filepath.Join(seed, "cluster.yaml"), []byte(validDup), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(seed, "cluster.yml"), []byte(validDup), 0o644); err != nil {
		t.Fatal(err)
	}
	git(t, seed, "add", "-A")
	git(t, seed, "commit", "--quiet", "-m", "conflict")
	git(t, seed, "push", "--quiet")

	if _, err := mooctl(t, home, home, "cluster", "clone", "dup", remote); err == nil || !strings.Contains(err.Error(), "cluster.yaml") || !strings.Contains(err.Error(), "cluster.yml") {
		t.Fatalf("cluster clone conflict = %v", err)
	}
	if _, err := os.Lstat(filepath.Join(home, "clusters", "default", "dup")); !os.IsNotExist(err) {
		t.Errorf("failed cluster clone left directory behind: %v", err)
	}
}

func TestDeployLogsExecAcceptDeployYMLAndRefuseConflict(t *testing.T) {
	c, home := fakeProd(t)
	mustRun(t, c, home, "cluster", "node-add", "root@h1")

	appDir := t.TempDir()
	appYML := "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n    port: 80\n"
	if err := os.WriteFile(filepath.Join(appDir, "app.yml"), []byte(appYML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(appDir, "app.staging.yml"), []byte("environment: staging\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runInApp := func(args ...string) (string, error) {
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		env.Dir = appDir
		err := New(env).Run(t.Context(), append([]string{"mooctl", "-c", "prod"}, args...))
		return out.String(), err
	}

	if out, err := runInApp("deploy", "-y", "staging"); err != nil {
		t.Fatalf("deploy with app.yml + app.staging.yml failed: %v\n%s", err, out)
	}
	if out, err := runInApp("logs", "staging"); err != nil {
		t.Fatalf("logs with app.yml + app.staging.yml failed: %v\n%s", err, out)
	}
	execCalled := false
	c.orch.OnExec = func(_ context.Context, _ orchestrator.ExecReplica, _ orchestrator.ExecOptions) error {
		execCalled = true
		return nil
	}
	if out, err := runInApp("exec", "staging", "--", "true"); err != nil || !execCalled {
		t.Fatalf("exec with app.yml + app.staging.yml failed: called=%t err=%v\n%s", execCalled, err, out)
	}
	if out, err := runInApp("deploy", "--remove", "-y", "staging"); err != nil {
		t.Fatalf("deploy --remove with app.yml + app.staging.yml failed: %v\n%s", err, out)
	}

	if err := os.WriteFile(filepath.Join(appDir, "app.staging.yaml"), []byte("environment: staging\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"deploy", "-y", "staging"},
		{"deploy", "--remove", "-y", "staging"},
		{"logs", "staging"},
		{"exec", "staging", "--", "true"},
	} {
		_, err := runInApp(args...)
		if err == nil || strings.Contains(err.Error(), "there is no app.staging.yaml") || !strings.Contains(err.Error(), "app.staging.yaml") || !strings.Contains(err.Error(), "app.staging.yml") {
			t.Errorf("%v env conflict = %v", args, err)
		}
	}
	os.Remove(filepath.Join(appDir, "app.staging.yaml"))

	if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte(appYML), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"deploy", "-y"},
		{"deploy", "--remove", "-y"},
		{"logs"},
		{"exec", "--", "true"},
	} {
		_, err := runInApp(args...)
		if err == nil {
			t.Errorf("%v accepted conflicting app.yaml + app.yml", args)
			continue
		}
		if strings.Contains(err.Error(), "there is no app.yaml") {
			t.Errorf("%v masked conflict as missing file: %v", args, err)
		}
		if !strings.Contains(err.Error(), "app.yaml") || !strings.Contains(err.Error(), "app.yml") {
			t.Errorf("%v error should name both files: %v", args, err)
		}
	}

	os.Remove(filepath.Join(appDir, "app.yaml"))
	os.Remove(filepath.Join(appDir, "app.yml"))
	if err := os.Symlink("missing-base.yml", filepath.Join(appDir, "app.yml")); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"deploy", "-y"},
		{"deploy", "--remove", "-y"},
		{"logs"},
		{"exec", "--", "true"},
	} {
		_, err := runInApp(args...)
		if err == nil || strings.Contains(err.Error(), "there is no app.yaml") || !strings.Contains(err.Error(), "broken symbolic link") {
			t.Errorf("%v dangling app.yml = %v", args, err)
		}
	}

	os.Remove(filepath.Join(appDir, "app.yml"))
	os.Remove(filepath.Join(appDir, "app.staging.yml"))
	for _, pair := range [][2]string{
		{"app.yaml", "app.staging.yml"},
		{"app.yml", "app.staging.yaml"},
	} {
		if err := os.WriteFile(filepath.Join(appDir, pair[0]), []byte(appYML), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(appDir, pair[1]), []byte("environment: staging\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if out, err := runInApp("deploy", "-y", "staging"); err != nil {
			t.Fatalf("deploy with %s + %s failed: %v\n%s", pair[0], pair[1], err, out)
		}
		if out, err := runInApp("logs", "staging"); err != nil {
			t.Fatalf("logs with %s + %s failed: %v\n%s", pair[0], pair[1], err, out)
		}
		execCalled = false
		if out, err := runInApp("exec", "staging", "--", "true"); err != nil || !execCalled {
			t.Fatalf("exec with %s + %s failed: called=%t err=%v\n%s", pair[0], pair[1], execCalled, err, out)
		}
		if out, err := runInApp("deploy", "--remove", "-y", "staging"); err != nil {
			t.Fatalf("deploy --remove with %s + %s failed: %v\n%s", pair[0], pair[1], err, out)
		}
		os.Remove(filepath.Join(appDir, pair[0]))
		os.Remove(filepath.Join(appDir, pair[1]))
	}

	for _, otherBase := range []string{"deploy.yaml", "deploy.yml"} {
		if err := os.WriteFile(filepath.Join(appDir, otherBase), []byte(appYML), 0o644); err != nil {
			t.Fatal(err)
		}
		beforeCalls := len(c.orch.made(""))
		for _, tc := range []struct {
			args []string
			want string
		}{
			{[]string{"deploy", "-y"}, "there is no app.yaml here; run mooctl deploy in the app's directory"},
			{[]string{"deploy", "--remove", "-y"}, "there is no app.yaml here; run mooctl deploy --remove in the app's directory"},
			{[]string{"logs"}, "there is no app.yaml here; run mooctl logs in the app's directory"},
			{[]string{"exec", "--", "true"}, "there is no app.yaml here; run mooctl exec in the app's directory"},
		} {
			_, err := runInApp(tc.args...)
			if err == nil || err.Error() != tc.want {
				t.Errorf("%v with %s alone = %v, want %q", tc.args, otherBase, err, tc.want)
			}
		}
		if calls := c.orch.made("")[beforeCalls:]; len(calls) != 0 {
			t.Errorf("%s clean break made orchestrator calls: %v", otherBase, calls)
		}
		os.Remove(filepath.Join(appDir, otherBase))
	}

	if err := os.WriteFile(filepath.Join(appDir, "app.yaml"), []byte(appYML), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, otherEnv := range []string{"deploy.staging.yaml", "deploy.staging.yml"} {
		if err := os.WriteFile(filepath.Join(appDir, otherEnv), []byte("environment: staging\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		beforeCalls := len(c.orch.made(""))
		for _, tc := range []struct {
			args []string
			want string
		}{
			{[]string{"deploy", "-y", "staging"}, "there is no app.staging.yaml here"},
			{[]string{"deploy", "--remove", "-y", "staging"}, "there is no app.staging.yaml here"},
			{[]string{"logs", "staging"}, "there is no app.staging.yaml here"},
			{[]string{"exec", "staging", "--", "true"}, "there is no app.staging.yaml here (commands in the default environment go after --)"},
		} {
			_, err := runInApp(tc.args...)
			if err == nil || err.Error() != tc.want {
				t.Errorf("%v with %s alone = %v, want %q", tc.args, otherEnv, err, tc.want)
			}
		}
		if calls := c.orch.made("")[beforeCalls:]; len(calls) != 0 {
			t.Errorf("%s clean break made orchestrator calls: %v", otherEnv, calls)
		}
		os.Remove(filepath.Join(appDir, otherEnv))
	}

	t.Run("missing build directory named app.yaml or app.staging.yaml is not masked by notHere", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			files map[string]string
			args  []string
			want  string
		}{
			{
				name: "app.yml with build app.yaml",
				files: map[string]string{
					"app.yml": "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    build: {dockerfile: app.yaml}\n",
				},
				args: []string{"deploy", "-y"},
				want: "containers: web: build:",
			},
			{
				name: "app.yaml with build sub/app.yaml",
				files: map[string]string{
					"app.yaml": "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    build: {dockerfile: ./sub/app.yaml}\n",
				},
				args: []string{"deploy", "-y"},
				want: "containers: web: build:",
			},
			{
				name: "app.staging.yaml with railpack sub/app.staging.yaml",
				files: map[string]string{
					"app.yaml":         "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n",
					"app.staging.yaml": "environment: staging\ncontainers:\n  web:\n    image: null\n    build: {railpack: ./sub/app.staging.yaml}\n",
				},
				args: []string{"deploy", "-y", "staging"},
				want: "containers: web: build:",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				d := t.TempDir()
				for k, v := range tc.files {
					if err := os.WriteFile(filepath.Join(d, k), []byte(v), 0o644); err != nil {
						t.Fatal(err)
					}
				}
				var stderr bytes.Buffer
				env := fakeEnvFor(c, home, &stderr)
				env.Dir = d
				err := New(env).Run(t.Context(), append([]string{"mooctl", "-c", "prod"}, tc.args...))
				if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "there is no app.") {
					t.Fatalf("deploy = %v, want %q without missing-app-file rewrite", err, tc.want)
				}
			})
		}
	})
}

func TestNotHereMatchesOnlyAppDirFiles(t *testing.T) {
	dir := t.TempDir()
	realDir := filepath.Join(dir, "real")
	if err := os.MkdirAll(realDir, 0o755); err != nil {
		t.Fatal(err)
	}
	symDir := filepath.Join(dir, "link")
	if err := os.Symlink(realDir, symDir); err != nil {
		t.Fatal(err)
	}

	pe := func(p string) error {
		return &os.PathError{Op: "open", Path: p, Err: os.ErrNotExist}
	}

	if got := notHere(pe(filepath.Join(dir, "sub", "app.yaml")), dir, "deploy", "", ""); strings.Contains(got.Error(), "there is no app.yaml") {
		t.Errorf("foreign-dir unwrapped PathError was rewritten: %v", got)
	}
	namedAppDir := filepath.Join(dir, "app.yaml")
	if got := notHere(pe(namedAppDir), namedAppDir, "deploy", "", ""); strings.Contains(got.Error(), "there is no app.yaml") {
		t.Errorf("missing dir named app.yaml was rewritten: %v", got)
	}
	if got := notHere(pe(filepath.Join(dir, "app..yaml")), dir, "deploy", "", ""); strings.Contains(got.Error(), "there is no app..yaml") {
		t.Errorf("empty environment matched app..yaml: %v", got)
	}
	if got := notHere(pe(filepath.Join(symDir, "app.yaml")), symDir, "logs", "", ""); got.Error() != "there is no app.yaml here; run mooctl logs in the app's directory" {
		t.Errorf("symlinked app dir = %v", got)
	}
	if got := notHere(pe(filepath.Join(symDir, "app.prod.yaml")), symDir, "exec", "prod", "commands in the default environment go after --"); got.Error() != "there is no app.prod.yaml here (commands in the default environment go after --)" {
		t.Errorf("symlinked env file with hint = %v", got)
	}
}

func TestSecretClusterShorthandYMLInPlaceConflictInitAndSymlink(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	dir := filepath.Join(home, "clusters", "default", "prod")

	if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	yamlPath := filepath.Join(dir, "secrets", "cluster.enc.yaml")
	ymlPath := filepath.Join(dir, "secrets", "cluster.enc.yml")
	if err := os.Rename(yamlPath, ymlPath); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", "-A")
	git(t, dir, "commit", "--quiet", "-m", "rename to .enc.yml")

	if _, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster"); err == nil || !strings.Contains(err.Error(), "exists") {
		t.Fatalf("secret init cluster with existing .enc.yml = %v, want ErrExist", err)
	}

	assertOnlyYML := func(op string) {
		t.Helper()
		if _, err := os.Lstat(yamlPath); !os.IsNotExist(err) {
			t.Fatalf("%s created cluster.enc.yaml alongside cluster.enc.yml: %v", op, err)
		}
		if _, err := os.Lstat(ymlPath); err != nil {
			t.Fatalf("%s missing cluster.enc.yml: %v", op, err)
		}
	}

	stdout, stderr, err := runMooctlIO(t, home, home, strings.NewReader("v1\n"), nil, "-c", "prod", "--key", key, "secret", "set", "cluster", "API_KEY")
	if err != nil {
		t.Fatalf("secret set on .enc.yml: %v\n%s%s", err, stdout, stderr)
	}
	if !strings.Contains(stdout, "secrets/cluster.enc.yml") {
		t.Errorf("stdout should name resolved secrets/cluster.enc.yml:\n%s", stdout)
	}
	assertOnlyYML("secret set")

	if _, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "set", "--generate", "hex", "cluster", "GEN_KEY"); err != nil {
		t.Fatalf("secret set --generate on .enc.yml: %v\n%s", err, errOut)
	}
	assertOnlyYML("secret set --generate")

	if stdout, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "rotate", "cluster", "GEN_KEY"); err != nil {
		t.Fatalf("secret rotate on .enc.yml: %v\n%s", err, errOut)
	} else if !strings.Contains(stdout, "secrets/cluster.enc.yml") {
		t.Errorf("secret rotate stdout should name .enc.yml:\n%s", stdout)
	}
	assertOnlyYML("secret rotate")

	ed := filepath.Join(t.TempDir(), "ed.sh")
	if err := os.WriteFile(ed, []byte("#!/bin/sh\nprintf 'EDITED:\\n  value: \"yes\"\\n' >> \"$1\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EDITOR", ed)
	if stdout, stderr, err := runMooctlIO(t, home, home, nil, nil, "-c", "prod", "--key", key, "secret", "edit", "cluster"); err != nil {
		t.Fatalf("secret edit on .enc.yml: %v\n%s%s", err, stdout, stderr)
	} else if !strings.Contains(stdout, "secrets/cluster.enc.yml") {
		t.Errorf("secret edit stdout should name .enc.yml:\n%s", stdout)
	}
	assertOnlyYML("secret edit")

	if stdout, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "unset", "cluster", "EDITED"); err != nil {
		t.Fatalf("secret unset on .enc.yml: %v\n%s", err, errOut)
	} else if !strings.Contains(stdout, "secrets/cluster.enc.yml") {
		t.Errorf("secret unset stdout should name .enc.yml:\n%s", stdout)
	}
	assertOnlyYML("secret unset")

	age2, err := secretstore.GenerateAgeKey("second")
	if err != nil {
		t.Fatal(err)
	}
	age3, err := secretstore.GenerateAgeKey("third")
	if err != nil {
		t.Fatal(err)
	}
	if _, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "recipients", "add", "cluster", age2.Recipient.Age.String()); err != nil {
		t.Fatalf("recipients add on .enc.yml: %v\n%s", err, errOut)
	}
	assertOnlyYML("recipients add")
	if _, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "recipients", "replace", "cluster", age2.Recipient.Age.String(), age3.Recipient.Age.String()); err != nil {
		t.Fatalf("recipients replace on .enc.yml: %v\n%s", err, errOut)
	}
	assertOnlyYML("recipients replace")
	if _, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "recipients", "rm", "cluster", age3.Recipient.Age.String()); err != nil {
		t.Fatalf("recipients rm on .enc.yml: %v\n%s", err, errOut)
	}
	assertOnlyYML("recipients rm")

	got, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "get", "cluster", "API_KEY")
	if err != nil || got != "v1" {
		t.Fatalf("secret get on .enc.yml = %q, %v\n%s", got, err, errOut)
	}
	if out, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "secret", "ls", "cluster"); err != nil || !strings.Contains(out, "API_KEY") {
		t.Fatalf("secret ls on .enc.yml = %q, %v\n%s", out, err, errOut)
	}
	if out, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "view", "cluster"); err != nil || !strings.Contains(out, "API_KEY") {
		t.Fatalf("secret view on .enc.yml = %q, %v\n%s", out, err, errOut)
	}
	if out, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "recipients", "ls", "cluster"); err != nil || !strings.Contains(out, "SHA256:") {
		t.Fatalf("secret recipients ls on .enc.yml = %q, %v\n%s", out, err, errOut)
	}
	localCopy := filepath.Join(t.TempDir(), "copied.enc.yaml")
	if _, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "init", "--from", "cluster", localCopy); err != nil {
		t.Fatalf("secret init --from cluster(.enc.yml): %v\n%s", err, errOut)
	}

	if _, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster:acme/main/shop"); err != nil {
		t.Fatalf("init cluster app: %v\n%s", err, errOut)
	}
	appYAML := filepath.Join(dir, "secrets", "acme", "main", "shop.enc.yaml")
	appYML := filepath.Join(dir, "secrets", "acme", "main", "shop.enc.yml")
	if err := os.Rename(appYAML, appYML); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", "-A")
	git(t, dir, "commit", "--quiet", "-m", "rename app store to .enc.yml")
	if out, errOut, err := runMooctlIO(t, home, home, strings.NewReader("app-v1\n"), nil, "-c", "prod", "--key", key, "secret", "set", "cluster:acme/main/shop", "DB_PASS"); err != nil || !strings.Contains(out, "secrets/acme/main/shop.enc.yml") {
		t.Fatalf("secret set cluster:acme/main/shop on .enc.yml = %q, %v\n%s", out, err, errOut)
	}
	if _, err := os.Lstat(appYAML); !os.IsNotExist(err) {
		t.Fatalf("secret set on cluster app .enc.yml created shop.enc.yaml")
	}

	data, err := os.ReadFile(ymlPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(yamlPath, data, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"-c", "prod", "--key", key, "secret", "ls", "cluster"},
		{"-c", "prod", "--key", key, "secret", "get", "cluster", "API_KEY"},
		{"-c", "prod", "--key", key, "secret", "unset", "cluster", "API_KEY"},
	} {
		_, err := mooctl(t, home, home, args...)
		if err == nil || !strings.Contains(err.Error(), "cluster.enc.yaml") || !strings.Contains(err.Error(), "cluster.enc.yml") {
			t.Errorf("%v conflict = %v, want both filenames", args, err)
		}
	}
	os.Remove(yamlPath)

	outside := filepath.Join(t.TempDir(), "outside.enc.yml")
	if err := os.WriteFile(outside, data, 0o644); err != nil {
		t.Fatal(err)
	}
	os.Remove(ymlPath)
	if err := os.Symlink(outside, ymlPath); err != nil {
		t.Fatal(err)
	}
	if _, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "ls", "cluster"); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Errorf("symlinked cluster.enc.yml = %v, want symlink refusal", err)
	}
}

func TestSecretExplicitLocalPathsAreStrictlyVerbatim(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	work := t.TempDir()

	if _, errOut, err := runMooctlSplit(t, home, work, "--key", key, "secret", "init", "custom.yml"); err != nil {
		t.Fatalf("init custom.yml: %v\n%s", err, errOut)
	}
	if _, errOut, err := runMooctlIO(t, home, work, strings.NewReader("val\n"), nil, "--key", key, "secret", "set", "custom.yml", "K"); err != nil {
		t.Fatalf("set custom.yml: %v\n%s", err, errOut)
	}
	if _, _, err := runMooctlSplit(t, home, work, "--key", key, "secret", "get", "custom.yaml", "K"); err == nil {
		t.Fatal("secret get custom.yaml fell back to custom.yml")
	}
	if _, errOut, err := runMooctlSplit(t, home, work, "--key", key, "secret", "init", "--from", "custom.yml", "custom.yaml"); err != nil {
		t.Fatalf("secret init custom.yaml beside custom.yml failed: %v\n%s", err, errOut)
	}
}

func TestExplicitLocalDanglingSymlinkReportsBrokenSymlink(t *testing.T) {
	c, home := deployingProd(t)
	key := filepath.Join(home, "id_ed25519")
	work := t.TempDir()
	writeApp(t, work, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      DB_PASS: \"${secrets.DB_PASS}\"\n")
	if err := os.Symlink("does-not-exist.enc.yml", filepath.Join(work, "broken.enc.yml")); err != nil {
		t.Fatal(err)
	}

	for _, args := range [][]string{
		{"secret", "ls", "broken.enc.yml"},
		{"--key", key, "secret", "get", "broken.enc.yml", "DB_PASS"},
		{"--key", key, "secret", "set", "--generate", "hex", "broken.enc.yml", "DB_PASS"},
		{"--key", key, "secret", "init", "--from", "broken.enc.yml", "fresh.enc.yaml"},
	} {
		if _, _, err := runMooctlSplit(t, home, work, args...); err == nil || !strings.Contains(err.Error(), "broken symbolic link") {
			t.Errorf("%v = %v, want broken symbolic link", args, err)
		}
	}

	var stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stderr)
	env.Dir = work
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y", "--secrets", "broken.enc.yml"}); err == nil || !strings.Contains(err.Error(), "broken symbolic link") {
		t.Errorf("deploy --secrets broken.enc.yml = %v, want broken symbolic link", err)
	}

	t.Setenv("MOOCTL_SECRETS", "broken.enc.yml")
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"}); err == nil || !strings.Contains(err.Error(), "broken symbolic link") {
		t.Errorf("deploy MOOCTL_SECRETS=broken.enc.yml = %v, want broken symbolic link", err)
	}
}

func TestDeployFourWaySecretResolutionAndResolvedFilenames(t *testing.T) {
	c, home := deployingProd(t)
	key := filepath.Join(home, "id_ed25519")
	appDir := t.TempDir()
	writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      DB_PASS: \"${secrets.DB_PASS}\"\n")
	if err := os.WriteFile(filepath.Join(appDir, "app.staging.yaml"), []byte("environment: staging\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	runDeploy := func(extra ...string) (string, error) {
		var stderr bytes.Buffer
		env := fakeEnvFor(c, home, &stderr)
		env.Dir = appDir
		args := append([]string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"}, extra...)
		args = append(args, "staging")
		err := New(env).Run(t.Context(), args)
		return stderr.String(), err
	}

	if _, errOut, err := runMooctlSplit(t, home, appDir, "--key", key, "secret", "init", "secrets.staging.enc.yml"); err != nil {
		t.Fatalf("init .enc.yml: %v\n%s", err, errOut)
	}
	if _, err := runDeploy(); err == nil || !strings.Contains(err.Error(), "secrets.staging.enc.yml") {
		t.Fatalf("missing secret error should name resolved secrets.staging.enc.yml: %v", err)
	}
	if _, errOut, err := runMooctlIO(t, home, appDir, strings.NewReader("yml-pass\n"), nil, "--key", key, "secret", "set", "secrets.staging.enc.yml", "DB_PASS"); err != nil {
		t.Fatalf("set .enc.yml: %v\n%s", err, errOut)
	}
	stderr, err := runDeploy()
	if err != nil {
		t.Fatalf("deploy with secrets.staging.enc.yml: %v\n%s", err, stderr)
	}
	if !strings.Contains(stderr, "  Secret store: secrets.staging.enc.yml\n  Secrets: DB_PASS\n") {
		t.Errorf("deploy plan should name resolved secrets.staging.enc.yml:\n%s", stderr)
	}
	if got := c.orch.deployed["shop"].Containers[0].Env["DB_PASS"].Value; got != "yml-pass" {
		t.Errorf("deployed DB_PASS = %q, want yml-pass", got)
	}

	t.Run("MOOCTL_SECRETS is strictly verbatim", func(t *testing.T) {
		t.Setenv("MOOCTL_SECRETS", "secrets.staging.enc.yaml")
		if _, err := runDeploy(); err == nil || !errors.Is(err, secretstore.ErrNoStore) {
			t.Fatalf("MOOCTL_SECRETS=secrets.staging.enc.yaml should not fall back to .enc.yml: %v", err)
		}
	})

	if _, errOut, err := runMooctlSplit(t, home, appDir, "--key", key, "secret", "init", "secrets.staging.enc.yaml"); err != nil {
		t.Fatalf("init .enc.yaml: %v\n%s", err, errOut)
	}
	if _, err := runDeploy(); err == nil || !strings.Contains(err.Error(), "secrets.staging.enc.yaml") || !strings.Contains(err.Error(), "secrets.staging.enc.yml") {
		t.Fatalf("local dual-ext conflict = %v, want both filenames", err)
	}
	if stderr, err := runDeploy("--secrets", "secrets.staging.enc.yml"); err != nil {
		t.Fatalf("explicit --secrets secrets.staging.enc.yml failed: %v\n%s", err, stderr)
	}

	os.Remove(filepath.Join(appDir, "secrets.staging.enc.yaml"))
	os.Remove(filepath.Join(appDir, "secrets.staging.enc.yml"))
	if _, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster:acme/staging/shop"); err != nil {
		t.Fatalf("init cluster app store: %v\n%s", err, errOut)
	}
	if _, errOut, err := runMooctlIO(t, home, home, strings.NewReader("cluster-yml-pass\n"), nil, "-c", "prod", "--key", key, "secret", "set", "cluster:acme/staging/shop", "DB_PASS"); err != nil {
		t.Fatalf("set cluster app store: %v\n%s", err, errOut)
	}
	cDir := prodDir(t, home).Path
	cYAML := filepath.Join(cDir, "secrets", "acme", "staging", "shop.enc.yaml")
	cYML := filepath.Join(cDir, "secrets", "acme", "staging", "shop.enc.yml")
	if err := os.Rename(cYAML, cYML); err != nil {
		t.Fatal(err)
	}
	stderr, err = runDeploy()
	if err != nil {
		t.Fatalf("deploy with cluster .enc.yml: %v\n%s", err, stderr)
	}
	if !strings.Contains(stderr, "  Secret store: cluster prod (secrets/acme/staging/shop.enc.yml)\n") {
		t.Errorf("plan should show resolved cluster .enc.yml:\n%s", stderr)
	}
	if got := c.orch.deployed["shop"].Containers[0].Env["DB_PASS"].Value; got != "cluster-yml-pass" {
		t.Errorf("deployed DB_PASS = %q, want cluster-yml-pass", got)
	}
	if stderr, err := runDeploy("--secrets", "cluster:acme/staging/shop"); err != nil || !strings.Contains(stderr, "secrets/acme/staging/shop.enc.yml") {
		t.Fatalf("--secrets cluster:acme/staging/shop with .enc.yml: err=%v\n%s", err, stderr)
	}

	cData, _ := os.ReadFile(cYML)
	if err := os.WriteFile(cYAML, cData, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := runDeploy(); err == nil || !strings.Contains(err.Error(), "shop.enc.yaml") || !strings.Contains(err.Error(), "shop.enc.yml") || strings.Contains(err.Error(), "--secrets") {
		t.Fatalf("cluster-only dual-ext auto conflict = %v, want both filenames and no --secrets hint", err)
	}
	if _, err := runDeploy("--secrets", "cluster:acme/staging/shop"); err == nil || !strings.Contains(err.Error(), "shop.enc.yaml") || !strings.Contains(err.Error(), "shop.enc.yml") {
		t.Fatalf("cluster dual-ext override conflict = %v", err)
	}

	if err := os.WriteFile(filepath.Join(appDir, "secrets.staging.enc.yaml"), cData, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := runDeploy(); err == nil || !strings.Contains(err.Error(), "secrets.staging.enc.yaml") || !strings.Contains(err.Error(), "shop.enc.yaml") || !strings.Contains(err.Error(), "shop.enc.yml") {
		t.Fatalf("3-way conflict should list all 3 stores: %v", err)
	}
	if err := os.WriteFile(filepath.Join(appDir, "secrets.staging.enc.yml"), cData, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := runDeploy(); err == nil || !strings.Contains(err.Error(), "secrets.staging.enc.yaml") || !strings.Contains(err.Error(), "secrets.staging.enc.yml") || !strings.Contains(err.Error(), "shop.enc.yaml") || !strings.Contains(err.Error(), "shop.enc.yml") {
		t.Fatalf("4-way conflict should list all 4 stores: %v", err)
	}
}

func TestSecretMutateReResolvesAfterPull(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	remote := filepath.Join(t.TempDir(), "prod.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	if out, err := mooctl(t, home, home, "-c", "prod", "cluster", "remote", remote); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}

	other := filepath.Join(t.TempDir(), "other")
	git(t, home, "clone", "--quiet", remote, other)
	git(t, other, "config", "user.name", "Teammate")
	git(t, other, "config", "user.email", "teammate@example.com")
	if err := os.Rename(filepath.Join(other, "secrets", "cluster.enc.yaml"), filepath.Join(other, "secrets", "cluster.enc.yml")); err != nil {
		t.Fatal(err)
	}
	git(t, other, "add", "-A")
	git(t, other, "commit", "--quiet", "-m", "switch to .enc.yml")
	git(t, other, "push", "--quiet")

	stdout, stderr, err := runMooctlIO(t, home, home, strings.NewReader("after-pull\n"), nil, "-c", "prod", "--key", key, "secret", "set", "cluster", "TOKEN")
	if err != nil {
		t.Fatalf("secret set after remote rename to .enc.yml failed: %v\n%s%s", err, stdout, stderr)
	}
	if !strings.Contains(stdout, "secrets/cluster.enc.yml") {
		t.Errorf("stdout should reflect post-pull resolved .enc.yml:\n%s", stdout)
	}

	git(t, other, "pull", "--quiet")
	data, err := os.ReadFile(filepath.Join(other, "secrets", "cluster.enc.yml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(other, "secrets", "cluster.enc.yaml"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	git(t, other, "add", "-A")
	git(t, other, "commit", "--quiet", "-m", "introduce conflict")
	git(t, other, "push", "--quiet")

	if _, _, err := runMooctlIO(t, home, home, strings.NewReader("should-fail\n"), nil, "-c", "prod", "--key", key, "secret", "set", "cluster", "TOKEN2"); err == nil || !strings.Contains(err.Error(), "cluster.enc.yaml") || !strings.Contains(err.Error(), "cluster.enc.yml") {
		t.Fatalf("post-pull conflict = %v, want conflict naming both files", err)
	}

	os.Remove(filepath.Join(other, "secrets", "cluster.enc.yaml"))
	os.Remove(filepath.Join(other, "secrets", "cluster.enc.yml"))
	if err := os.Symlink("../cluster.yaml", filepath.Join(other, "secrets", "cluster.enc.yml")); err != nil {
		t.Fatal(err)
	}
	git(t, other, "add", "-A")
	git(t, other, "commit", "--quiet", "-m", "replace with symlink")
	git(t, other, "push", "--quiet")
	localDir := filepath.Join(home, "clusters", "default", "prod")
	os.Remove(filepath.Join(localDir, "secrets", "cluster.enc.yaml"))
	git(t, localDir, "reset", "--hard", "--quiet", "HEAD~1")
	if _, _, err := runMooctlIO(t, home, home, strings.NewReader("should-fail\n"), nil, "-c", "prod", "--key", key, "secret", "set", "cluster", "TOKEN3"); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("post-pull symlink = %v, want symlink refusal", err)
	}
}

func TestSecretInitPostPullRefusesRemoteYML(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	remote := filepath.Join(t.TempDir(), "prod.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	if out, err := mooctl(t, home, home, "-c", "prod", "cluster", "remote", remote); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}

	other := filepath.Join(t.TempDir(), "other")
	git(t, home, "clone", "--quiet", remote, other)
	git(t, other, "config", "user.name", "Teammate")
	git(t, other, "config", "user.email", "teammate@example.com")
	if err := os.MkdirAll(filepath.Join(other, "secrets"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(other, "secrets", "cluster.enc.yml"), []byte("version: 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git(t, other, "add", "-A")
	git(t, other, "commit", "--quiet", "-m", "add remote cluster.enc.yml")
	git(t, other, "push", "--quiet")

	if _, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster"); err == nil || !errors.Is(err, os.ErrExist) {
		t.Fatalf("secret init post-pull remote .enc.yml = %v, want ErrExist", err)
	}
	if _, err := os.Lstat(filepath.Join(home, "clusters", "default", "prod", "secrets", "cluster.enc.yaml")); !os.IsNotExist(err) {
		t.Fatalf("secret init created cluster.enc.yaml beside remote cluster.enc.yml")
	}
}

func TestSecretMutatePostPullStaysPinnedWhenActiveClusterChanges(t *testing.T) {
	home := newHome(t)
	key := sshKey(t, home)
	for _, name := range []string{"prod", "staging"} {
		if out, err := mooctl(t, home, home, "cluster", "init", name); err != nil {
			t.Fatalf("init %s: %v\n%s", name, err, out)
		}
		if out, err := mooctl(t, home, home, "-c", name, "--key", key, "secret", "init", "cluster"); err != nil {
			t.Fatalf("secret init %s: %v\n%s", name, err, out)
		}
	}
	remote := filepath.Join(t.TempDir(), "prod.git")
	git(t, home, "init", "--bare", "--quiet", "--initial-branch=main", remote)
	if out, err := mooctl(t, home, home, "-c", "prod", "cluster", "remote", remote); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := mooctl(t, home, home, "cluster", "use", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}

	activeFile := filepath.Join(home, "active-cluster")
	wrapper := filepath.Join(t.TempDir(), "flip-upload-pack.sh")
	wrapperScript := "#!/bin/sh\nprintf 'default/staging\\n' > '" + activeFile + "'\nexec git-upload-pack \"$@\"\n"
	if err := os.WriteFile(wrapper, []byte(wrapperScript), 0o755); err != nil {
		t.Fatal(err)
	}
	prodPath := filepath.Join(home, "clusters", "default", "prod")
	git(t, prodPath, "config", "remote.origin.uploadpack", wrapper)

	stdout, stderr, err := runMooctlIO(t, home, home, strings.NewReader("prod-secret\n"), nil, "--key", key, "secret", "set", "cluster", "API_KEY")
	if err != nil {
		t.Fatalf("secret set with active-cluster flip during pull: %v\n%s%s", err, stdout, stderr)
	}
	activeNow, err := os.ReadFile(activeFile)
	if err != nil || strings.TrimSpace(string(activeNow)) != "default/staging" {
		t.Fatalf("uploadpack wrapper did not flip active-cluster: got %q, %v", activeNow, err)
	}
	if !strings.Contains(stdout, "cluster prod:") {
		t.Errorf("expected prod to be mutated, got stdout:\n%s", stdout)
	}
	if got, _, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "get", "cluster", "API_KEY"); err != nil || got != "prod-secret" {
		t.Errorf("prod API_KEY = %q, %v; want prod-secret", got, err)
	}
	if _, _, err := runMooctlSplit(t, home, home, "-c", "staging", "--key", key, "secret", "get", "cluster", "API_KEY"); err == nil {
		t.Errorf("staging was unexpectedly mutated with prod-secret")
	}

	if out, err := mooctl(t, home, home, "cluster", "use", "prod"); err != nil {
		t.Fatalf("cluster use prod: %v\n%s", err, out)
	}
	if err := os.Remove(filepath.Join(home, "clusters", "default", "staging", "secrets", "cluster.enc.yaml")); err != nil {
		t.Fatal(err)
	}
	if stdout, stderr, err := runMooctlSplit(t, home, home, "--key", key, "secret", "init", "--from", "cluster", "cluster:acme/main/shop"); err != nil || !strings.Contains(stdout, "cluster prod:") {
		t.Fatalf("secret init --from cluster with active-cluster flip during pull: err=%v\n%s\n%s", err, stdout, stderr)
	}
	activeNow, err = os.ReadFile(activeFile)
	if err != nil || strings.TrimSpace(string(activeNow)) != "default/staging" {
		t.Fatalf("uploadpack wrapper did not flip active-cluster on init: got %q, %v", activeNow, err)
	}
	if _, err := os.Lstat(filepath.Join(prodPath, "secrets", "acme", "main", "shop.enc.yaml")); err != nil {
		t.Errorf("prod app store not created: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(home, "clusters", "default", "staging", "secrets", "acme", "main", "shop.enc.yaml")); !os.IsNotExist(err) {
		t.Errorf("staging unexpectedly received app store: %v", err)
	}
}

func TestSecretEditAndInitRecheckConflictsAndSymlinksAfterWait(t *testing.T) {
	t.Run("secret edit refuses sibling conflict created while editor is open", func(t *testing.T) {
		home := newHome(t)
		key := sshKey(t, home)
		if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		dir := filepath.Join(home, "clusters", "default", "prod")
		yamlPath := filepath.Join(dir, "secrets", "cluster.enc.yaml")
		ymlPath := filepath.Join(dir, "secrets", "cluster.enc.yml")
		if err := os.Rename(yamlPath, ymlPath); err != nil {
			t.Fatal(err)
		}
		git(t, dir, "add", "-A")
		git(t, dir, "commit", "--quiet", "-m", "rename to .enc.yml")

		ed := filepath.Join(t.TempDir(), "conflict-ed.sh")
		script := "#!/bin/sh\ncp '" + ymlPath + "' '" + yamlPath + "'\nprintf 'NEW_KEY:\\n  value: \"v\"\\n' >> \"$1\"\n"
		if err := os.WriteFile(ed, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("EDITOR", ed)
		if _, _, err := runMooctlIO(t, home, home, nil, nil, "-c", "prod", "--key", key, "secret", "edit", "cluster"); err == nil || !strings.Contains(err.Error(), "cluster.enc.yaml") || !strings.Contains(err.Error(), "cluster.enc.yml") {
			t.Fatalf("secret edit after mid-wait conflict = %v, want conflict refusal", err)
		}
	})

	t.Run("secret edit refuses secrets dir symlink created while editor is open", func(t *testing.T) {
		home := newHome(t)
		key := sshKey(t, home)
		if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if out, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		dir := filepath.Join(home, "clusters", "default", "prod")
		secDir := filepath.Join(dir, "secrets")
		outside := t.TempDir()
		orig, err := os.ReadFile(filepath.Join(secDir, "cluster.enc.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		outsideFile := filepath.Join(outside, "cluster.enc.yaml")
		if err := os.WriteFile(outsideFile, orig, 0o644); err != nil {
			t.Fatal(err)
		}

		ed := filepath.Join(t.TempDir(), "sym-ed.sh")
		script := "#!/bin/sh\nrm -rf '" + secDir + "'\nln -s '" + outside + "' '" + secDir + "'\nprintf 'NEW_KEY:\\n  value: \"v\"\\n' >> \"$1\"\n"
		if err := os.WriteFile(ed, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("EDITOR", ed)
		if _, _, err := runMooctlIO(t, home, home, nil, nil, "-c", "prod", "--key", key, "secret", "edit", "cluster"); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("secret edit after mid-wait secrets symlink = %v, want symlink refusal", err)
		}
		if got, _ := os.ReadFile(outsideFile); !bytes.Equal(got, orig) {
			t.Errorf("secret edit wrote through symlink to outside file")
		}
	})

	t.Run("secret init refuses sibling .enc.yml created while waiting for --from passphrase", func(t *testing.T) {
		home := newHome(t)
		passKey := filepath.Join(t.TempDir(), "pass_ed25519")
		if out, err := exec.Command("ssh-keygen", "-t", "ed25519", "-N", "testpass", "-f", passKey, "-q").CombinedOutput(); err != nil {
			t.Fatalf("ssh-keygen: %v\n%s", err, out)
		}
		if out, err := mooctl(t, home, home, "cluster", "init", "prod"); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		srcStore := filepath.Join(t.TempDir(), "src.enc.yaml")
		if _, errOut, err := runMooctlSplit(t, home, home, "secret", "init", "--recipient", passKey+".pub", srcStore); err != nil {
			t.Fatalf("init src: %v\n%s", err, errOut)
		}
		dir := filepath.Join(home, "clusters", "default", "prod")
		ymlPath := filepath.Join(dir, "secrets", "cluster.enc.yml")
		yamlPath := filepath.Join(dir, "secrets", "cluster.enc.yaml")
		srcBytes, err := os.ReadFile(srcStore)
		if err != nil {
			t.Fatal(err)
		}

		var asked bytes.Buffer
		pt := &probeTerminal{
			out: &asked,
			readPassword: func() ([]byte, error) {
				if err := os.MkdirAll(filepath.Dir(ymlPath), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(ymlPath, srcBytes, 0o644); err != nil {
					t.Fatal(err)
				}
				return []byte("testpass"), nil
			},
		}
		var stdout, stderr bytes.Buffer
		env := Env{
			Stdout:   &stdout,
			Stderr:   &stderr,
			Dir:      home,
			Root:     filepath.Join(home, "clusters"),
			Home:     home,
			Terminal: func(func(int)) (terminal.Terminal, io.Closer) { return pt, io.NopCloser(nil) },
		}
		err = New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", passKey, "secret", "init", "--from", srcStore, "cluster"})
		if err == nil || !errors.Is(err, os.ErrExist) {
			t.Fatalf("secret init after mid-wait sibling .enc.yml = %v, want ErrExist", err)
		}
		if _, err := os.Lstat(yamlPath); !os.IsNotExist(err) {
			t.Errorf("secret init created cluster.enc.yaml alongside cluster.enc.yml")
		}
	})
}

func TestDeployPostPullReResolutionRefusesConflictSymlinkAndRename(t *testing.T) {
	cases := []struct {
		name    string
		extra   []string
		mutate  func(t *testing.T, other string)
		wantErr []string
	}{
		{
			name: "auto: remote introduces conflicting .enc.yml",
			mutate: func(t *testing.T, other string) {
				src := filepath.Join(other, "secrets", "acme", "main", "shop.enc.yaml")
				dst := filepath.Join(other, "secrets", "acme", "main", "shop.enc.yml")
				data, err := os.ReadFile(src)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(dst, data, 0o644); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: []string{"shop.enc.yaml", "shop.enc.yml"},
		},
		{
			name: "auto: remote replaces store with symlink",
			mutate: func(t *testing.T, other string) {
				src := filepath.Join(other, "secrets", "acme", "main", "shop.enc.yaml")
				dst := filepath.Join(other, "secrets", "acme", "main", "shop.enc.yml")
				if err := os.Remove(src); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("../../cluster.enc.yaml", dst); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: []string{"symlink"},
		},
		{
			name: "auto: remote renames .enc.yaml to .enc.yml",
			mutate: func(t *testing.T, other string) {
				src := filepath.Join(other, "secrets", "acme", "main", "shop.enc.yaml")
				dst := filepath.Join(other, "secrets", "acme", "main", "shop.enc.yml")
				if err := os.Rename(src, dst); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: []string{"resolved secret store changed in the remote meanwhile"},
		},
		{
			name:  "override cluster: remote introduces conflicting .enc.yml",
			extra: []string{"--secrets", "cluster:acme/main/shop"},
			mutate: func(t *testing.T, other string) {
				src := filepath.Join(other, "secrets", "acme", "main", "shop.enc.yaml")
				dst := filepath.Join(other, "secrets", "acme", "main", "shop.enc.yml")
				data, err := os.ReadFile(src)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(dst, data, 0o644); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: []string{"shop.enc.yaml", "shop.enc.yml"},
		},
		{
			name:  "override cluster: remote renames .enc.yaml to .enc.yml",
			extra: []string{"--secrets", "cluster:acme/main/shop"},
			mutate: func(t *testing.T, other string) {
				src := filepath.Join(other, "secrets", "acme", "main", "shop.enc.yaml")
				dst := filepath.Join(other, "secrets", "acme", "main", "shop.enc.yml")
				if err := os.Rename(src, dst); err != nil {
					t.Fatal(err)
				}
			},
			wantErr: []string{"resolved secret store changed in the remote meanwhile"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, home := prodWithANode(t)
			remote := withRemote(t, c, home)
			keyPath := filepath.Join(home, "id_ed25519")

			if out, err := mooctl(t, home, home, "-c", "prod", "--key", keyPath, "secret", "init", "cluster:acme/main/shop"); err != nil {
				t.Fatalf("init: %v\n%s", err, out)
			}
			if _, errOut, err := runMooctlIO(t, home, home, strings.NewReader("v1\n"), nil, "-c", "prod", "--key", keyPath, "secret", "set", "cluster:acme/main/shop", "DB_PASS"); err != nil {
				t.Fatalf("set: %v\n%s", err, errOut)
			}

			appDir := t.TempDir()
			writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      DB_PASS: \"${secrets.DB_PASS}\"\n")

			var asked bytes.Buffer
			pt := &probeTerminal{
				out: &asked,
				readLine: func() (string, error) {
					other := filepath.Join(t.TempDir(), "other")
					git(t, home, "clone", "--quiet", remote, other)
					git(t, other, "config", "user.name", "Other")
					git(t, other, "config", "user.email", "other@example.com")
					tc.mutate(t, other)
					git(t, other, "add", "-A")
					git(t, other, "commit", "--quiet", "-m", tc.name)
					git(t, other, "push", "--quiet")
					return "y", nil
				},
			}
			var stdout, stderr bytes.Buffer
			env := fakeEnvFor(c, home, &stderr)
			env.Dir = appDir
			env.Stdout = &stdout
			env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return pt, io.NopCloser(nil) }

			args := append([]string{"mooctl", "-c", "prod", "--key", keyPath, "deploy"}, tc.extra...)
			err := New(env).Run(t.Context(), args)
			if err == nil {
				t.Fatalf("deploy succeeded despite %s", tc.name)
			}
			for _, sub := range tc.wantErr {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("err = %q, want %q", err.Error(), sub)
				}
			}
			if _, deployed := c.orch.deployed["shop"]; deployed || c.locked {
				t.Errorf("deployed=%t locked=%t, want false/false", deployed, c.locked)
			}
		})
	}

	t.Run("local-only store rename between confirmPlan and lock does not blame remote", func(t *testing.T) {
		c, home := prodWithANode(t)
		keyPath := filepath.Join(home, "id_ed25519")
		appDir := t.TempDir()
		writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      DB_PASS: \"${secrets.DB_PASS}\"\n")
		if _, errOut, err := runMooctlSplit(t, home, appDir, "--key", keyPath, "secret", "init", "secrets.main.enc.yaml"); err != nil {
			t.Fatalf("init: %v\n%s", err, errOut)
		}
		if _, errOut, err := runMooctlIO(t, home, appDir, strings.NewReader("v1\n"), nil, "--key", keyPath, "secret", "set", "secrets.main.enc.yaml", "DB_PASS"); err != nil {
			t.Fatalf("set: %v\n%s", err, errOut)
		}
		var asked bytes.Buffer
		pt := &probeTerminal{
			out: &asked,
			readLine: func() (string, error) {
				return "y", nil
			},
		}
		c.onLock = func() {
			_ = os.Rename(filepath.Join(appDir, "secrets.main.enc.yaml"), filepath.Join(appDir, "secrets.main.enc.yml"))
		}
		var stdout, stderr bytes.Buffer
		env := fakeEnvFor(c, home, &stderr)
		env.Dir = appDir
		env.Stdout = &stdout
		env.Terminal = func(func(int)) (terminal.Terminal, io.Closer) { return pt, io.NopCloser(nil) }

		err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", keyPath, "deploy"})
		if err == nil || !strings.Contains(err.Error(), "resolved secret store changed meanwhile") || strings.Contains(err.Error(), "in the remote") {
			t.Fatalf("local-only store rename err = %v, want local wording without remote", err)
		}
	})
}

func TestDeployLocalSecretStoreAllowsSingleSymlinkAndRefusesDangling(t *testing.T) {
	c, home := deployingProd(t)
	key := filepath.Join(home, "id_ed25519")
	appDir := t.TempDir()
	writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      DB_PASS: \"${secrets.DB_PASS}\"\n")

	targetDir := t.TempDir()
	targetPath := filepath.Join(targetDir, "real.enc.yml")
	if _, errOut, err := runMooctlSplit(t, home, targetDir, "--key", key, "secret", "init", "real.enc.yml"); err != nil {
		t.Fatalf("init: %v\n%s", err, errOut)
	}
	if _, errOut, err := runMooctlIO(t, home, targetDir, strings.NewReader("sym-pass\n"), nil, "--key", key, "secret", "set", "real.enc.yml", "DB_PASS"); err != nil {
		t.Fatalf("set: %v\n%s", err, errOut)
	}
	if err := os.Symlink(targetPath, filepath.Join(appDir, "secrets.main.enc.yml")); err != nil {
		t.Fatal(err)
	}

	var stderr bytes.Buffer
	env := fakeEnvFor(c, home, &stderr)
	env.Dir = appDir
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"}); err != nil {
		t.Fatalf("deploy with single local symlink secrets.main.enc.yml failed: %v\n%s", err, stderr.String())
	}
	if got := c.orch.deployed["shop"].Containers[0].Env["DB_PASS"].Value; got != "sym-pass" {
		t.Errorf("DB_PASS = %q, want sym-pass", got)
	}

	os.Remove(filepath.Join(appDir, "secrets.main.enc.yml"))
	if err := os.Symlink("does-not-exist.enc.yml", filepath.Join(appDir, "secrets.main.enc.yml")); err != nil {
		t.Fatal(err)
	}
	beforeRuns := len(c.runs)
	err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"})
	if err == nil || !strings.Contains(err.Error(), "broken symbolic link") {
		t.Fatalf("dangling local secret symlink = %v, want broken symbolic link", err)
	}
	if len(c.runs) != beforeRuns {
		t.Errorf("dangling symlink dialed cluster nodes")
	}
}

func TestYAMLConventionsOutputsGolden(t *testing.T) {
	c, home := deployingProd(t)
	key := filepath.Join(home, "id_ed25519")
	appDir := t.TempDir()
	cDir := prodDir(t, home).Path

	var out strings.Builder
	norm := func(s string) string {
		s = strings.ReplaceAll(s, appDir, "<app>")
		s = strings.ReplaceAll(s, cDir, "<cluster>")
		return s
	}

	if _, errOut, err := runMooctlSplit(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster"); err != nil {
		t.Fatalf("init cluster: %v\n%s", err, errOut)
	}
	if err := os.Rename(filepath.Join(cDir, "secrets", "cluster.enc.yaml"), filepath.Join(cDir, "secrets", "cluster.enc.yml")); err != nil {
		t.Fatal(err)
	}
	git(t, cDir, "add", "-A")
	git(t, cDir, "commit", "--quiet", "-m", "rename cluster store")
	setOut, _, err := runMooctlIO(t, home, home, strings.NewReader("v1\n"), nil, "-c", "prod", "--key", key, "secret", "set", "cluster", "API_KEY")
	if err != nil {
		t.Fatal(err)
	}
	out.WriteString("=== secret set cluster (.enc.yml) ===\n")
	out.WriteString(norm(setOut) + "\n")

	if _, err := mooctl(t, home, home, "-c", "prod", "--key", key, "secret", "init", "cluster"); err != nil {
		out.WriteString("=== secret init cluster (existing .enc.yml) ===\n")
		out.WriteString(norm(err.Error()) + "\n\n")
	}

	writeApp(t, appDir, "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      DB_PASS: \"${secrets.DB_PASS}\"\n")
	if _, _, err := runMooctlSplit(t, home, appDir, "--key", key, "secret", "init", "secrets.main.enc.yml"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMooctlIO(t, home, appDir, strings.NewReader("p1\n"), nil, "--key", key, "secret", "set", "secrets.main.enc.yml", "DB_PASS"); err != nil {
		t.Fatal(err)
	}
	var deployErr bytes.Buffer
	env := fakeEnvFor(c, home, &deployErr)
	env.Dir = appDir
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"}); err != nil {
		t.Fatal(err)
	}
	out.WriteString("=== deploy plan (secrets.main.enc.yml) ===\n")
	for _, line := range strings.Split(deployErr.String(), "\n") {
		if strings.HasPrefix(line, "  Secret store:") || strings.HasPrefix(line, "  Secrets:") {
			out.WriteString(line + "\n")
		}
	}
	out.WriteString("\n")

	if _, _, err := runMooctlSplit(t, home, appDir, "--key", key, "secret", "init", "secrets.main.enc.yaml"); err != nil {
		t.Fatal(err)
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y"}); err != nil {
		out.WriteString("=== deploy 2-way local ambiguity ===\n")
		out.WriteString(norm(err.Error()) + "\n\n")
	}

	os.Remove(filepath.Join(appDir, "secrets.main.enc.yaml"))
	os.Remove(filepath.Join(appDir, "secrets.main.enc.yml"))
	if err := os.Symlink("missing.enc.yml", filepath.Join(appDir, "secrets.main.enc.yml")); err != nil {
		t.Fatal(err)
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "--key", key, "deploy", "-y", "--secrets", "secrets.main.enc.yml"}); err != nil {
		out.WriteString("=== deploy --secrets dangling symlink ===\n")
		out.WriteString(norm(err.Error()) + "\n\n")
	}

	if err := os.WriteFile(filepath.Join(appDir, "app.yml"), []byte("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		out.WriteString("=== deploy app.yaml + app.yml conflict ===\n")
		out.WriteString(norm(err.Error()) + "\n\n")
	}
	os.Remove(filepath.Join(appDir, "app.yaml"))
	os.Remove(filepath.Join(appDir, "app.yml"))
	if err := os.WriteFile(filepath.Join(appDir, "deploy.yaml"), []byte("project: acme\nenvironment: main\nname: shop\ncontainers: {web: {image: nginx:1}}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "deploy", "-y"}); err != nil {
		out.WriteString("=== deploy with deploy.yaml alone ===\n")
		out.WriteString(norm(err.Error()) + "\n\n")
	}

	golden(t, "yaml-conventions.golden", out.String())
}

func checkClusterStoreRelState(t *testing.T, isApp, forInit bool, yMode, ymlMode uint8) {
	t.Helper()
	cDir := filepath.Join(t.TempDir(), "prod")
	if _, err := clusterdir.Init(cDir, clusterdir.Cluster{Ref: "prod", Engine: defaultEngine()}); err != nil {
		t.Fatal(err)
	}
	target := storeTarget{kind: storeCluster, raw: "cluster"}
	if isApp {
		target = storeTarget{kind: storeClusterApp, raw: "cluster:acme/main/shop", project: "acme", environment: "main", app: "shop"}
	}
	yamlRel, ymlRel := clusterStoreRelPaths(target)
	yamlPath := filepath.Join(cDir, yamlRel)
	ymlPath := filepath.Join(cDir, ymlRel)
	if err := os.MkdirAll(filepath.Dir(yamlPath), 0o755); err != nil {
		t.Fatal(err)
	}
	ext := filepath.Join(t.TempDir(), "ext.enc.yaml")
	if err := os.WriteFile(ext, []byte("version: 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	setup := func(p string, mode uint8) uint8 {
		m := mode % 4
		switch m {
		case 1:
			if err := os.WriteFile(p, []byte("version: 1\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		case 2:
			if err := os.Symlink(ext, p); err != nil {
				t.Fatal(err)
			}
		case 3:
			if err := os.Symlink("dangling", p); err != nil {
				t.Fatal(err)
			}
		}
		return m
	}
	m1 := setup(yamlPath, yMode)
	m2 := setup(ymlPath, ymlMode)

	rel, exists, err := resolveClusterStoreRel(cDir, target, forInit)
	switch {
	case m1 != 0 && m2 != 0:
		if err == nil || !strings.Contains(err.Error(), "ambiguous secret store") {
			t.Fatalf("dual conflict must fail ambiguous, got rel=%q exists=%t err=%v", rel, exists, err)
		}
	case m1 >= 2 || m2 >= 2:
		if err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("symlink must fail, got rel=%q exists=%t err=%v", rel, exists, err)
		}
	case forInit && (m1 == 1 || m2 == 1):
		if !errors.Is(err, os.ErrExist) {
			t.Fatalf("forInit with existing store must return ErrExist, got %v", err)
		}
	case m2 == 1:
		if err != nil || !exists || rel != ymlRel {
			t.Fatalf("existing .enc.yml = (%q, %t, %v), want (%q, true, nil)", rel, exists, err, ymlRel)
		}
	case m1 == 1:
		if err != nil || !exists || rel != yamlRel {
			t.Fatalf("existing .enc.yaml = (%q, %t, %v), want (%q, true, nil)", rel, exists, err, yamlRel)
		}
	default:
		if err != nil || exists || rel != yamlRel {
			t.Fatalf("absent = (%q, %t, %v), want (%q, false, nil)", rel, exists, err, yamlRel)
		}
	}
}

func checkDeployFourWayState(t *testing.T, lYAML, lYML, cYAML, cYML uint8) {
	t.Helper()
	appDir := t.TempDir()
	cDir := filepath.Join(t.TempDir(), "prod")
	d, err := clusterdir.Init(cDir, clusterdir.Cluster{Ref: "prod", Engine: defaultEngine()})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(cDir, "secrets", "acme", "main"), 0o755); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "real.enc.yaml")
	if err := os.WriteFile(target, []byte("version: 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	setup := func(p string, mode uint8) uint8 {
		m := mode % 4
		switch m {
		case 1:
			if err := os.WriteFile(p, []byte("version: 1\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		case 2:
			if err := os.Symlink(target, p); err != nil {
				t.Fatal(err)
			}
		case 3:
			if err := os.Symlink("dangling", p); err != nil {
				t.Fatal(err)
			}
		}
		return m
	}
	m0 := setup(filepath.Join(appDir, "secrets.main.enc.yaml"), lYAML)
	m1 := setup(filepath.Join(appDir, "secrets.main.enc.yml"), lYML)
	m2 := setup(filepath.Join(cDir, "secrets", "acme", "main", "shop.enc.yaml"), cYAML)
	m3 := setup(filepath.Join(cDir, "secrets", "acme", "main", "shop.enc.yml"), cYML)

	count := 0
	for _, m := range []uint8{m0, m1, m2, m3} {
		if m != 0 {
			count++
		}
	}

	ref := model.AppRef{Project: "acme", Environment: "main", Name: "shop"}
	got, err := deploy.ResolveSecretStore(appDir, d, ref, nil)
	switch {
	case count == 0:
		if err == nil {
			t.Fatalf("0 stores must fail")
		}
	case count >= 2:
		if err == nil || !strings.Contains(err.Error(), "ambiguous secret store") {
			t.Fatalf("%d stores must fail ambiguous, got %+v, %v", count, got, err)
		}
	case (m2 >= 2) || (m3 >= 2):
		if err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("cluster symlink must fail, got %+v, %v", got, err)
		}
	case m0 == 3 || m1 == 3:
		if err == nil || !strings.Contains(err.Error(), "broken symbolic link") {
			t.Fatalf("local dangling symlink must fail, got %+v, %v", got, err)
		}
	default:
		if err != nil {
			t.Fatalf("valid single store failed: %v", err)
		}
	}
}

func TestResolveClusterStoreRelAndDeployFourWayExhaustiveProperty(t *testing.T) {
	for _, isApp := range []bool{false, true} {
		for _, forInit := range []bool{false, true} {
			for y1 := range uint8(4) {
				for y2 := range uint8(4) {
					checkClusterStoreRelState(t, isApp, forInit, y1, y2)
				}
			}
		}
	}
	for l1 := range uint8(4) {
		for l2 := range uint8(4) {
			for c1 := range uint8(4) {
				for c2 := range uint8(4) {
					checkDeployFourWayState(t, l1, l2, c1, c2)
				}
			}
		}
	}
}

func FuzzResolveClusterStoreRel(f *testing.F) {
	f.Add(false, false, uint8(0), uint8(0))
	f.Add(false, true, uint8(0), uint8(1))
	f.Add(true, false, uint8(1), uint8(1))
	f.Add(true, false, uint8(0), uint8(2))
	f.Add(true, true, uint8(3), uint8(0))

	f.Fuzz(func(t *testing.T, isApp, forInit bool, yMode, ymlMode uint8) {
		checkClusterStoreRelState(t, isApp, forInit, yMode, ymlMode)
	})
}

func FuzzResolveDeploySecretStoreFourWay(f *testing.F) {
	f.Add(uint8(0), uint8(0), uint8(0), uint8(0))
	f.Add(uint8(1), uint8(1), uint8(0), uint8(0))
	f.Add(uint8(0), uint8(2), uint8(0), uint8(0))
	f.Add(uint8(0), uint8(3), uint8(0), uint8(0))
	f.Add(uint8(0), uint8(0), uint8(2), uint8(0))
	f.Add(uint8(1), uint8(0), uint8(0), uint8(1))
	f.Add(uint8(1), uint8(1), uint8(1), uint8(1))

	f.Fuzz(func(t *testing.T, lYAML, lYML, cYAML, cYML uint8) {
		checkDeployFourWayState(t, lYAML, lYML, cYAML, cYML)
	})
}
