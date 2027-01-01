package cli

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/orchestrator/k3s"
)

type preflightOverrideOrch struct {
	orchestrator.Orchestrator
	onPreflight func(context.Context, orchestrator.Host, orchestrator.NodeRequest) (model.Node, error)
}

func (p preflightOverrideOrch) Preflight(ctx context.Context, host orchestrator.Host, req orchestrator.NodeRequest) (model.Node, error) {
	return p.onPreflight(ctx, host, req)
}

type nodeStatesOverrideOrch struct {
	orchestrator.Orchestrator
	states []model.NodeState
}

func (n nodeStatesOverrideOrch) Nodes(context.Context) ([]model.NodeState, error) {
	return n.states, nil
}

func TestNodeAddAndRemoveUpdateClusterYAMLPreserveCommentsAndHandleStateOnlyNodes(t *testing.T) {
	t.Parallel()
	c, home := fakeProd(t)
	clusterPath := filepath.Join(home, "clusters", "default", "prod", "cluster.yaml")
	initial := "# Cluster header\nversion: \"1.0\"\nref: prod\n\n# Pinned engine\nengine:\n  type: k3s\n  version: " + k3s.DefaultVersion + "\n\n# Features block\nfeatures:\n  metrics_server: true\n"
	if err := os.WriteFile(clusterPath, []byte(initial), 0o644); err != nil {
		t.Fatal(err)
	}
	repo, err := gitrepo.Open(t.Context(), filepath.Dir(clusterPath))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Commit(t.Context(), "add comments"); err != nil {
		t.Fatal(err)
	}

	mustRun(t, c, home, "cluster", "node-add", "--private-address", "10.0.0.2", "root@h1")
	d := prodDir(t, home)
	decl1, ok := d.Cluster.Nodes["node1"]
	if !ok || decl1.Target != "root@h1" || !decl1.ControlPlane || decl1.PrivateAddress != netip.MustParseAddr("10.0.0.2") {
		t.Fatalf("cluster.yaml node1 = (%+v, %t), want target root@h1 cp=true priv=10.0.0.2", decl1, ok)
	}

	c.dns["console.c1.example.com"] = []netip.Addr{c.hosts["root@h1"].public}
	if _, stderr, err := setClusterDomain(t, t.Context(), c, home, "c1.example.com"); err != nil {
		t.Fatalf("setClusterDomain: %v\n%s", err, stderr)
	}
	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	d = prodDir(t, home)
	decl2, ok := d.Cluster.Nodes["node2"]
	if !ok || decl2.Target != "root@h2" || decl2.ControlPlane || decl2.PrivateAddress.IsValid() {
		t.Fatalf("cluster.yaml node2 = (%+v, %t), want worker target root@h2 without private_address", decl2, ok)
	}

	mustRun(t, c, home, "cluster", "node-remove", "node2")
	d = prodDir(t, home)
	if _, exists := d.Cluster.Nodes["node2"]; exists {
		t.Errorf("node2 still declared in cluster.yaml after node-remove: %+v", d.Cluster.Nodes)
	}

	mustRun(t, c, home, "cluster", "node-add", "root@h2")
	if err := prodDir(t, home).RemoveDeclaredNode("node2"); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Commit(t.Context(), "drop declared node2"); err != nil {
		t.Fatal(err)
	}
	if _, err := onFake(t, c, home, "cluster", "node-remove", "-y", "node2"); err == nil || !strings.Contains(err.Error(), "cluster apply") {
		t.Fatalf("node-remove with unapplied node removal drift = %v, want refusal pointing to cluster apply", err)
	}
	if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
		t.Fatalf("cluster apply removing node2: %v\n%s", err, stderr)
	}
	if _, ok := testServerNode(t, c, home, "node2"); ok {
		t.Error("node2 still in server state after cluster apply")
	}

	mustRun(t, c, home, "cluster", "node-remove", "node1")
	if _, err := os.Lstat(filepath.Join(filepath.Dir(clusterPath), "cluster.state.yaml")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("cluster.state.yaml exists after last node removed: %v", err)
	}
	if _, ok := testCPPin(t, home, "prod"); ok {
		t.Errorf("CP pin still exists after last node removed")
	}
	d = prodDir(t, home)
	if len(d.Cluster.Nodes) != 0 {
		t.Errorf("cluster.yaml still has nodes after removing last node: %+v", d.Cluster.Nodes)
	}
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"# Cluster header", "# Pinned engine", "# Features block", "domain: c1.example.com"} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("cluster.yaml lost %q after CLI edits:\n%s", want, raw)
		}
	}
}

func TestNodeAddRefusesDeclaredConflictsEngineMismatchAndPersistsFoundNow(t *testing.T) {
	t.Parallel()

	t.Run("refuses duplicate CP, duplicate target, and never overwrites hand-declared nodes", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		d := prodDir(t, home)
		if err := d.SetDeclaredNode("node1", clusterdir.DeclaredNode{Target: "root@h1", ControlPlane: true}); err != nil {
			t.Fatal(err)
		}
		repo, _ := gitrepo.Open(t.Context(), d.Path)
		_, _ = repo.Commit(t.Context(), "declare node1")

		if _, err := onFake(t, c, home, "cluster", "node-add", "-y", "--name", "node2", "root@h2"); err == nil || !strings.Contains(err.Error(), "cluster apply") {
			t.Fatalf("node-add over hand-declared CP = %v", err)
		}
		if len(c.orch.calls) != 0 {
			t.Errorf("node-add ran orchestrator calls before refusing unapplied drift: %v", c.orch.calls)
		}
		if _, err := onFake(t, c, home, "cluster", "node-add", "-y", "root@h2"); err == nil || !strings.Contains(err.Error(), "cluster apply") {
			t.Fatalf("node-add without --name over hand-declared CP = %v", err)
		}
		if got := prodDir(t, home).Cluster.Nodes["node1"].Target; got != "root@h1" {
			t.Errorf("hand-declared node1 target overwritten to %q", got)
		}
		if _, err := os.Lstat(filepath.Join(d.Path, "cluster.state.yaml")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("cluster.state.yaml created after refused node-add: %v", err)
		}

		if _, err := onFake(t, c, home, "cluster", "node-add", "-y", "--name", "node1", "root@h2"); err == nil || !strings.Contains(err.Error(), "cluster apply") {
			t.Fatalf("node-add different target over unapplied declared node1 = %v", err)
		}

		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
			t.Fatalf("cluster apply node1: %v\n%s", err, stderr)
		}
		if err := prodDir(t, home).SetDeclaredNode("node2", clusterdir.DeclaredNode{Target: "root@h2"}); err != nil {
			t.Fatal(err)
		}
		_, _ = repo.Commit(t.Context(), "declare node2")

		if _, err := onFake(t, c, home, "cluster", "node-add", "-y", "--name", "node3", "root@h2"); err == nil || !strings.Contains(err.Error(), "cluster apply") {
			t.Fatalf("node-add over unapplied declared node2 = %v", err)
		}
		if _, stderr, err := runPlanCmd(t, t.Context(), c, home, home, nil, "cluster", "apply", "-y"); err != nil {
			t.Fatalf("cluster apply node2: %v\n%s", err, stderr)
		}
		mustRun(t, c, home, "cluster", "node-add", "root@h3")
		d = prodDir(t, home)
		if d.Cluster.Nodes["node2"].Target != "root@h2" || d.Cluster.Nodes["node3"].Target != "root@h3" {
			t.Errorf("freeName did not pick node3 after node2 applied: %+v", d.Cluster.Nodes)
		}
	})

	t.Run("refuses when cluster.yaml engine differs from server cluster state engine", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		clusterPath := filepath.Join(home, "clusters", "default", "prod", "cluster.yaml")
		raw, err := os.ReadFile(clusterPath)
		if err != nil {
			t.Fatal(err)
		}
		updated := strings.Replace(string(raw), k3s.DefaultVersion, "v1.36.0+k3s1", 1)
		if err := os.WriteFile(clusterPath, []byte(updated), 0o644); err != nil {
			t.Fatal(err)
		}
		repo, _ := gitrepo.Open(t.Context(), filepath.Dir(clusterPath))
		_, _ = repo.Commit(t.Context(), "bump engine in cluster.yaml")

		if _, err := onFake(t, c, home, "cluster", "node-add", "-y", "root@h2"); err == nil || !strings.Contains(err.Error(), "unapplied engine drift") {
			t.Fatalf("node-add with engine mismatch = %v", err)
		}
		if st, _ := testServerState(t, c, home); len(st.Nodes) != 1 {
			t.Errorf("node-add mutated state on engine mismatch: %+v", st.Nodes)
		}
	})

	t.Run("post-confirmation remote engine change refuses before install and foundNow updates Interface and MemoryMiB", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		remote := withRemote(t, c, home)
		other := filepath.Join(t.TempDir(), "other")
		git(t, home, "clone", "--quiet", remote, other)
		git(t, other, "config", "user.name", "Other")
		git(t, other, "config", "user.email", "other@example.com")

		pt := &probeTerminal{
			out: &bytes.Buffer{},
			readLine: func() (string, error) {
				p := filepath.Join(other, "cluster.yaml")
				raw, err := os.ReadFile(p)
				if err != nil {
					return "", err
				}
				if err := os.WriteFile(p, []byte(strings.Replace(string(raw), k3s.DefaultVersion, "v1.36.0+k3s1", 1)), 0o644); err != nil {
					return "", err
				}
				git(t, other, "commit", "--quiet", "-am", "change engine")
				git(t, other, "push", "--quiet")
				return "y", nil
			},
		}
		_, _, err := runPlanCmd(t, t.Context(), c, home, home, pt, "cluster", "node-add", "root@h1")
		if err == nil || !strings.Contains(err.Error(), "engine changed in the remote meanwhile; run again") {
			t.Fatalf("post-confirm remote engine change = %v", err)
		}

		c2, home2 := fakeProd(t)
		calls := 0
		var out2 bytes.Buffer
		env2 := fakeEnvFor(c2, home2, &out2)
		baseOrch := env2.Orchestrator
		env2.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
			inner := baseOrch(h)
			return preflightOverrideOrch{
				Orchestrator: inner,
				onPreflight: func(ctx context.Context, host orchestrator.Host, req orchestrator.NodeRequest) (model.Node, error) {
					calls++
					m, err := inner.Preflight(ctx, host, req)
					if err != nil {
						return m, err
					}
					if calls == 2 {
						m.Interface = "eth9"
						m.MemoryMiB = 4096
					}
					return m, nil
				},
			}
		}
		if err := New(env2).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "node-add", "-y", "root@h1"}); err != nil {
			t.Fatalf("node-add with changed Interface/MemoryMiB: %v\n%s", err, out2.String())
		}
		got, ok := testServerNode(t, c2, home2, "node1")
		if !ok {
			t.Fatal("server state missing node1")
		}
		if got.Interface != "eth9" || got.MemoryMiB != 4096 {
			t.Errorf("server state saved (%q, %d), want foundNow (eth9, 4096)", got.Interface, got.MemoryMiB)
		}
	})
}

func TestNodeRemoveRefusesControlPlaneWhenClusterYAMLDeclaresUnprovisionedWorker(t *testing.T) {
	t.Parallel()
	for _, unreachable := range []bool{false, true} {
		name := "normal"
		if unreachable {
			name = "unreachable"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c, home := fakeProd(t)
			mustRun(t, c, home, "cluster", "node-add", "root@h1")
			d := prodDir(t, home)
			if err := d.SetDeclaredNode("node2", clusterdir.DeclaredNode{Target: "root@h2"}); err != nil {
				t.Fatal(err)
			}
			repo, _ := gitrepo.Open(t.Context(), d.Path)
			_, _ = repo.Commit(t.Context(), "declare unprovisioned worker")

			args := []string{"cluster", "node-remove", "-y", "node1"}
			if unreachable {
				c.hosts["root@h1"].unreachable = true
				args = []string{"cluster", "node-remove", "-y", "--unreachable", "node1"}
			}
			_, err := onFake(t, c, home, args...)
			if err == nil || !strings.Contains(err.Error(), "unapplied node node2") {
				t.Fatalf("node-remove CP with declared worker = %v", err)
			}
			if _, ok := testCPPin(t, home, "prod"); !ok {
				t.Errorf("local CP pin lost after refused node-remove")
			}
		})
	}

	t.Run("refuses removing state worker declared as control plane in cluster.yaml", func(t *testing.T) {
		t.Parallel()
		for _, unreachable := range []bool{false, true} {
			mode := "normal"
			if unreachable {
				mode = "unreachable"
			}
			t.Run(mode, func(t *testing.T) {
				t.Parallel()
				c, home := fakeProd(t)
				mustRun(t, c, home, "cluster", "node-add", "root@h1")
				mustRun(t, c, home, "cluster", "node-add", "root@h2")
				p := filepath.Join(home, "clusters", "default", "prod", "cluster.yaml")
				swapped := "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: " + k3s.DefaultVersion + "\nnodes:\n  node1:\n    target: root@h1\n  node2:\n    target: root@h2\n    control_plane: true\n"
				if err := os.WriteFile(p, []byte(swapped), 0o644); err != nil {
					t.Fatal(err)
				}
				repo, _ := gitrepo.Open(t.Context(), filepath.Dir(p))
				_, _ = repo.Commit(t.Context(), "swap declared CP")

				args := []string{"cluster", "node-remove", "-y", "node2"}
				if unreachable {
					c.hosts["root@h1"].unreachable = true
					args = []string{"cluster", "node-remove", "-y", "--unreachable", "node2"}
				}
				_, err := onFake(t, c, home, args...)
				if err == nil || !strings.Contains(err.Error(), "unapplied control_plane change") {
					t.Fatalf("node-remove state-worker declared as CP (%s) = %v", mode, err)
				}
				if _, ok := testServerNode(t, c, home, "node2"); !ok {
					t.Errorf("server state lost node2 after refused node-remove (%s)", mode)
				}
				if !c.hosts["root@h2"].k3s {
					t.Errorf("node2 was uninstalled before refusal (%s)", mode)
				}
			})

			t.Run("post-lock_"+mode, func(t *testing.T) {
				t.Parallel()
				c, home := fakeProd(t)
				mustRun(t, c, home, "cluster", "node-add", "root@h1")
				mustRun(t, c, home, "cluster", "node-add", "root@h2")
				remote := withRemote(t, c, home)
				other := filepath.Join(t.TempDir(), "other")
				git(t, home, "clone", "--quiet", remote, other)
				git(t, other, "config", "user.name", "Other")
				git(t, other, "config", "user.email", "other@example.com")

				pt := &probeTerminal{
					out: &bytes.Buffer{},
					readLine: func() (string, error) {
						swapped := "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: " + k3s.DefaultVersion + "\nnodes:\n  node1:\n    target: root@h1\n  node2:\n    target: root@h2\n    control_plane: true\n"
						if err := os.WriteFile(filepath.Join(other, "cluster.yaml"), []byte(swapped), 0o644); err != nil {
							return "", err
						}
						git(t, other, "commit", "--quiet", "-am", "swap declared CP")
						git(t, other, "push", "--quiet")
						if !unreachable {
							c.hosts["root@h1"].files[AppliedCommitFile] = git(t, other, "rev-parse", "HEAD") + "\n"
						}
						return "y", nil
					},
				}
				args := []string{"cluster", "node-remove", "node2"}
				if unreachable {
					c.hosts["root@h1"].unreachable = true
					args = []string{"cluster", "node-remove", "--unreachable", "node2"}
				}
				_, _, err := runPlanCmd(t, t.Context(), c, home, home, pt, args...)
				if err == nil || (!strings.Contains(err.Error(), "unapplied control_plane change") && !strings.Contains(err.Error(), "changed in the remote meanwhile")) {
					t.Fatalf("post-lock node-remove state-worker declared as CP (%s) = %v", mode, err)
				}
				if _, ok := testServerNode(t, c, home, "node2"); !ok {
					t.Errorf("server state lost node2 after post-lock refused node-remove (%s)", mode)
				}
				if !c.hosts["root@h2"].k3s {
					t.Errorf("node2 was uninstalled despite post-lock refusal (%s)", mode)
				}
			})
		}
	})
}

func TestClusterCloneRefusesBadStateAndCLIRefusesFutureVersionAndLegacySchema(t *testing.T) {
	t.Parallel()

	t.Run("cluster clone refuses future version and dual-extension cluster file and removes dir", func(t *testing.T) {
		t.Parallel()
		for name, writeBad := range map[string]func(dir string) error{
			"cluster version 1.1": func(dir string) error {
				return os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte("version: \"1.1\"\nref: prod\nengine:\n  type: k3s\n  version: v1\n"), 0o644)
			},
			"cluster dual extension": func(dir string) error {
				return os.WriteFile(filepath.Join(dir, "cluster.yml"), []byte("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1\n"), 0o644)
			},
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				src := filepath.Join(t.TempDir(), "src")
				if _, err := clusterdir.Init(src, clusterdir.Cluster{Ref: "prod", Engine: defaultEngine()}); err != nil {
					t.Fatal(err)
				}
				if err := writeBad(src); err != nil {
					t.Fatal(err)
				}
				repo, err := gitrepo.Init(t.Context(), src)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := repo.Commit(t.Context(), "init"); err != nil {
					t.Fatal(err)
				}

				home := newHome(t)
				_, err = mooctl(t, home, home, "cluster", "clone", "prod", src)
				if err == nil {
					t.Fatalf("cluster clone(%s) succeeded", name)
				}
				dst := filepath.Join(home, "clusters", "default", "prod")
				if _, statErr := os.Lstat(dst); !errors.Is(statErr, fs.ErrNotExist) {
					t.Errorf("cluster clone(%s) left directory behind: %v", name, statErr)
				}
			})
		}
	})

	t.Run("CLI commands refuse version 1.1 and legacy k3s schema without migration hints", func(t *testing.T) {
		t.Parallel()
		home := newHome(t)
		cDir := filepath.Join(home, "clusters", "default", "future")
		if err := os.MkdirAll(cDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cDir, "cluster.yaml"), []byte("version: \"1.1\"\nref: future\nengine:\n  type: k3s\n  version: v1\nfuture_key: true\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		for _, args := range [][]string{
			{"-c", "future", "cluster", "status"},
			{"cluster", "use", "future"},
			{"-c", "future", "cluster", "storage"},
		} {
			_, err := mooctl(t, home, home, args...)
			if err == nil || !strings.Contains(err.Error(), "requires a newer mooctl") {
				t.Errorf("mooctl %v = %v, want newer mooctl hint", args, err)
			}
		}

		lDir := filepath.Join(home, "clusters", "default", "legacy")
		if err := os.MkdirAll(lDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(lDir, "cluster.yml"), []byte("ref: legacy\nk3s: v1.37.2+k3s1\nemail: ops@example.com\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		_, err := mooctl(t, home, home, "-c", "legacy", "cluster", "status")
		if err == nil || !strings.Contains(err.Error(), "k3s") {
			t.Errorf("legacy cluster.yml status = %v, want strict rejection naming k3s", err)
		}
		if err != nil && strings.Contains(strings.ToLower(err.Error()), "migrate") {
			t.Errorf("legacy cluster.yml unexpectedly included migration hint: %v", err)
		}
	})

	t.Run("status drift line renders engine type dynamically and sanitizes ANSI", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		var out bytes.Buffer
		env := fakeEnvFor(c, home, &out)
		baseOrch := env.Orchestrator
		env.Orchestrator = func(h orchestrator.Host) orchestrator.Orchestrator {
			return nodeStatesOverrideOrch{
				Orchestrator: baseOrch(h),
				states: []model.NodeState{{
					Name:         "node1",
					ControlPlane: true,
					Readiness:    model.NodeReady,
					Version:      "v1.36.0+k3s1",
					Address:      "10.0.0.2",
					Architecture: "amd64",
				}},
			}
		}
		if err := New(env).Run(t.Context(), []string{"mooctl", "-c", "prod", "cluster", "status"}); err != nil {
			t.Fatalf("status: %v\n%s", err, out.String())
		}
		if !strings.Contains(out.String(), "node1 runs k3s v1.36.0+k3s1, the cluster directory pins "+k3s.DefaultVersion) {
			t.Errorf("status drift line:\n%s", out.String())
		}
		var buf bytes.Buffer
		(statusPrinter{out: &buf}).header("prod", clusterdir.Engine{Type: "custom\x1b[31m", Version: "2.0\nforged"}, "1 node")
		if strings.Contains(buf.String(), "\x1b") || strings.Count(buf.String(), "\n") != 1 {
			t.Errorf("status header did not sanitize engine ANSI/newline: %q", buf.String())
		}
		plan := formatClusterPlan(&cluster.Plan{
			Ref:    "prod",
			Engine: clusterdir.Engine{Type: "custom\x1b[31m", Version: "2.0\nforged"},
			AddCP: &cluster.PlannedNodeAdd{
				Node: cluster.Node{
					Name:           "node1",
					Target:         "root@h1",
					ControlPlane:   true,
					PrivateAddress: netip.MustParseAddr("10.0.0.2"),
					Architecture:   "amd64",
					MemoryMiB:      2048,
				},
			},
		})
		if strings.Contains(plan, "\x1b") || strings.Contains(plan, "\nforged") {
			t.Errorf("node-add plan did not sanitize engine ANSI/newline: %q", plan)
		}
	})

	t.Run("cluster.yml before first node-add keeps cluster.yml and writes no cluster.state.yaml", func(t *testing.T) {
		t.Parallel()
		c, home := fakeProd(t)
		dir := filepath.Join(home, "clusters", "default", "prod")
		if err := os.Rename(filepath.Join(dir, "cluster.yaml"), filepath.Join(dir, "cluster.yml")); err != nil {
			t.Fatal(err)
		}
		repo, _ := gitrepo.Open(t.Context(), dir)
		_, _ = repo.Commit(t.Context(), "rename to cluster.yml")

		mustRun(t, c, home, "cluster", "node-add", "root@h1")
		if _, err := os.Lstat(filepath.Join(dir, "cluster.yaml")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("node-add created cluster.yaml beside cluster.yml: %v", err)
		}
		for _, legacy := range []string{"cluster.state.yaml", "cluster.state.yml"} {
			if _, err := os.Lstat(filepath.Join(dir, legacy)); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("unexpected %s created: %v", legacy, err)
			}
		}
		if _, ok := testCPPin(t, home, "prod"); !ok {
			t.Errorf("expected local CP host-key pin after node-add")
		}
	})
}
