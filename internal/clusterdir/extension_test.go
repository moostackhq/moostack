package clusterdir_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/clusterdir"
)

func testHostKey(t testing.TB) ssh.PublicKey {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	k, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func testNode(t testing.TB, name string, cp bool) clusterdir.Node {
	t.Helper()
	return clusterdir.Node{
		Name:           name,
		Target:         "root@" + name + ".example.com",
		HostKey:        testHostKey(t),
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		Interface:      "eth0",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		GOMEMLIMIT:     "512MiB",
		ControlPlane:   cp,
	}
}

func TestInitAndWriteNodeCreateCanonicalYAML(t *testing.T) {
	if clusterdir.FileName != "cluster.yaml" {
		t.Fatalf("FileName = %q, want cluster.yaml", clusterdir.FileName)
	}
	path := filepath.Join(t.TempDir(), "prod")
	d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", K3s: "v1.37.2+k3s1"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(path, "cluster.yaml")); err != nil {
		t.Fatalf("expected cluster.yaml: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, "cluster.yml")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("unexpected cluster.yml: %v", err)
	}
	if err := d.WriteNode(testNode(t, "node1", true)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(path, "nodes", "node1.yaml")); err != nil {
		t.Fatalf("expected nodes/node1.yaml: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, "nodes", "node1.yml")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("unexpected nodes/node1.yml: %v", err)
	}
}

func TestYMLReadAndUpdateInPlaceWithMixedExtensions(t *testing.T) {
	path := t.TempDir()
	if err := os.WriteFile(filepath.Join(path, "cluster.yml"), []byte("ref: prod\nk3s: v1.37.2+k3s1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := clusterdir.Open(path)
	if err != nil {
		t.Fatalf("Open cluster.yml: %v", err)
	}
	if err := d.SetDomain("c1.example.com"); err != nil {
		t.Fatalf("SetDomain on cluster.yml: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, "cluster.yaml")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("SetDomain created cluster.yaml alongside cluster.yml: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(path, "cluster.yml"))
	if err != nil || !strings.Contains(string(raw), "domain: c1.example.com") {
		t.Fatalf("cluster.yml not updated in place: err=%v content=%q", err, raw)
	}
	if err := d.SetDomain(""); err != nil {
		t.Fatalf("SetDomain clear on cluster.yml: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, "cluster.yaml")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("SetDomain clear created cluster.yaml alongside cluster.yml: %v", err)
	}
	raw, err = os.ReadFile(filepath.Join(path, "cluster.yml"))
	if err != nil || strings.Contains(string(raw), "domain:") {
		t.Fatalf("cluster.yml domain not cleared in place: err=%v content=%q", err, raw)
	}

	n1 := testNode(t, "node1", true)
	if err := d.WriteNode(n1); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(path, "nodes", "node1.yaml"), filepath.Join(path, "nodes", "node1.yml")); err != nil {
		t.Fatal(err)
	}
	n2 := testNode(t, "node2", false)
	if err := d.WriteNode(n2); err != nil {
		t.Fatal(err)
	}

	nodes, err := d.Nodes()
	if err != nil {
		t.Fatalf("Nodes: %v", err)
	}
	if len(nodes) != 2 || nodes[0].Name != "node1" || nodes[1].Name != "node2" {
		t.Fatalf("Nodes = %+v", nodes)
	}
	cp, ok, err := d.ControlPlane()
	if err != nil || !ok || cp.Name != "node1" {
		t.Fatalf("ControlPlane = %+v, %t, %v", cp, ok, err)
	}
	got1, err := d.Node("node1")
	if err != nil || got1.Target != n1.Target {
		t.Fatalf("Node(node1) = %+v, %v", got1, err)
	}

	n1.Target = "root@updated.example.com"
	if err := d.WriteNode(n1); err != nil {
		t.Fatalf("WriteNode update on node1.yml: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, "nodes", "node1.yaml")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("WriteNode created node1.yaml alongside node1.yml: %v", err)
	}
	got1, err = d.Node("node1")
	if err != nil || got1.Target != "root@updated.example.com" {
		t.Fatalf("Node(node1) after in-place update = %+v, %v", got1, err)
	}

	if err := d.RemoveNode("node1"); err != nil {
		t.Fatalf("RemoveNode(node1.yml): %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, "nodes", "node1.yml")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("node1.yml still exists after RemoveNode")
	}
	if err := d.RemoveNode("node2"); err != nil {
		t.Fatalf("RemoveNode(node2.yaml): %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, "nodes", "node2.yaml")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("node2.yaml still exists after RemoveNode")
	}
	if err := d.RemoveNode("node2"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("RemoveNode missing node = %v, want ErrNotExist", err)
	}
}

func TestClusterAndNodeDualExtensionConflictsFailClosed(t *testing.T) {
	t.Run("cluster.yaml and cluster.yml conflict on Open and SetDomain", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "prod")
		d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", K3s: "v1.37.2+k3s1"})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, "cluster.yml"), []byte("ref: prod\nk3s: v1.37.2+k3s1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := clusterdir.Open(path); err == nil || errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "cluster.yaml") || !strings.Contains(err.Error(), "cluster.yml") {
			t.Errorf("Open conflict = %v", err)
		}
		if err := d.SetDomain("c1.example.com"); err == nil || !strings.Contains(err.Error(), "cluster.yaml") || !strings.Contains(err.Error(), "cluster.yml") {
			t.Errorf("SetDomain conflict = %v", err)
		}
	})

	t.Run("cluster.yml dangling symlink alongside cluster.yaml still conflicts", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "prod")
		if _, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", K3s: "v1.37.2+k3s1"}); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("missing.yaml", filepath.Join(path, "cluster.yml")); err != nil {
			t.Fatal(err)
		}
		if _, err := clusterdir.Open(path); err == nil || errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Open with dangling sibling symlink = %v", err)
		}
	})

	t.Run("nodes/node1.yaml and nodes/node1.yml conflict across all node operations", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "prod")
		d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", K3s: "v1.37.2+k3s1"})
		if err != nil {
			t.Fatal(err)
		}
		n1 := testNode(t, "node1", true)
		if err := d.WriteNode(n1); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(path, "nodes", "node1.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, "nodes", "node1.yml"), data, 0o644); err != nil {
			t.Fatal(err)
		}
		for name, err := range map[string]error{
			"Nodes":      func() error { _, e := d.Nodes(); return e }(),
			"Node":       func() error { _, e := d.Node("node1"); return e }(),
			"WriteNode":  d.WriteNode(n1),
			"RemoveNode": d.RemoveNode("node1"),
		} {
			if err == nil || !strings.Contains(err.Error(), "node1.yaml") || !strings.Contains(err.Error(), "node1.yml") {
				t.Errorf("%s conflict = %v, want both filenames", name, err)
			}
			if err != nil && strings.Index(err.Error(), "node1.yaml") > strings.Index(err.Error(), "node1.yml") {
				t.Errorf("%s conflict order not canonical (.yaml before .yml): %v", name, err)
			}
		}
	})

	t.Run("nodes/node1.yml directory alongside nodes/node1.yaml conflicts across all node operations", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "prod")
		d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", K3s: "v1.37.2+k3s1"})
		if err != nil {
			t.Fatal(err)
		}
		n1 := testNode(t, "node1", true)
		if err := d.WriteNode(n1); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(path, "nodes", "node1.yml"), 0o755); err != nil {
			t.Fatal(err)
		}
		for name, err := range map[string]error{
			"Nodes":      func() error { _, e := d.Nodes(); return e }(),
			"Node":       func() error { _, e := d.Node("node1"); return e }(),
			"WriteNode":  d.WriteNode(n1),
			"RemoveNode": d.RemoveNode("node1"),
		} {
			if err == nil || !strings.Contains(err.Error(), "node1.yaml") || !strings.Contains(err.Error(), "node1.yml") {
				t.Errorf("%s directory collision = %v, want both filenames", name, err)
			}
		}
	})
}

func TestUniformClusterDirectorySymlinkRefusal(t *testing.T) {
	t.Run("cluster.yaml and cluster.yml symlinks refused", func(t *testing.T) {
		for _, fname := range []string{"cluster.yaml", "cluster.yml"} {
			dir := t.TempDir()
			target := filepath.Join(t.TempDir(), "real.yaml")
			if err := os.WriteFile(target, []byte("ref: prod\nk3s: v1.37.2+k3s1\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, filepath.Join(dir, fname)); err != nil {
				t.Fatal(err)
			}
			if _, err := clusterdir.Open(dir); err == nil || !strings.Contains(err.Error(), "symbolic link") {
				t.Errorf("Open symlink %s = %v", fname, err)
			}
		}
	})

	t.Run("nodes/ symlink refused across Node, WriteNode, RemoveNode, Nodes", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "prod")
		d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", K3s: "v1.37.2+k3s1"})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(t.TempDir(), filepath.Join(path, "nodes")); err != nil {
			t.Fatal(err)
		}
		for name, err := range map[string]error{
			"Nodes":      func() error { _, e := d.Nodes(); return e }(),
			"Node":       func() error { _, e := d.Node("node1"); return e }(),
			"WriteNode":  d.WriteNode(testNode(t, "node1", true)),
			"RemoveNode": d.RemoveNode("node1"),
		} {
			if err == nil || !strings.Contains(err.Error(), "symbolic link") {
				t.Errorf("%s with symlinked nodes/ = %v", name, err)
			}
		}
	})

	t.Run("node file symlink (.yaml or .yml) refused across Node, WriteNode, RemoveNode, Nodes", func(t *testing.T) {
		for _, ext := range []string{".yaml", ".yml"} {
			path := filepath.Join(t.TempDir(), "prod")
			d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", K3s: "v1.37.2+k3s1"})
			if err != nil {
				t.Fatal(err)
			}
			n1 := testNode(t, "node1", true)
			if err := os.MkdirAll(filepath.Join(path, "nodes"), 0o755); err != nil {
				t.Fatal(err)
			}
			other := filepath.Join(t.TempDir(), "node1"+ext)
			if err := os.WriteFile(other, []byte("target: root@h\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(other, filepath.Join(path, "nodes", "node1"+ext)); err != nil {
				t.Fatal(err)
			}
			for name, err := range map[string]error{
				"Nodes":      func() error { _, e := d.Nodes(); return e }(),
				"Node":       func() error { _, e := d.Node("node1"); return e }(),
				"WriteNode":  d.WriteNode(n1),
				"RemoveNode": d.RemoveNode("node1"),
			} {
				if err == nil || !strings.Contains(err.Error(), "symbolic link") {
					t.Errorf("%s with symlinked node1%s = %v", name, ext, err)
				}
			}
		}
	})
}

func TestParseErrorNamesResolvedClusterOrNodeYML(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "cluster.yml"), []byte("ref: prod\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := clusterdir.Open(dir); err == nil || !strings.Contains(err.Error(), "cluster.yml") {
		t.Errorf("Open invalid cluster.yml = %v", err)
	}

	if err := os.WriteFile(filepath.Join(dir, "cluster.yml"), []byte("ref: prod\nk3s: v1.37.2+k3s1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "nodes"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "nodes", "node1.yml"), []byte("target: x\nhost_key: not-a-key\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Node("node1"); err == nil || !strings.Contains(err.Error(), "node1.yml") {
		t.Errorf("Node invalid node1.yml = %v", err)
	}
	if _, err := d.Nodes(); err == nil || !strings.Contains(err.Error(), "node1.yml") {
		t.Errorf("Nodes invalid node1.yml = %v", err)
	}
}

func TestRemoveNodeTraversalNodesRegularFileAndRefuseFirstInvariance(t *testing.T) {
	t.Run("RemoveNode refuses invalid and traversal names without touching cluster files", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "prod")
		d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", K3s: "v1.37.2+k3s1"})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(path, "nodes", "a"), 0o755); err != nil {
			t.Fatal(err)
		}
		upperNode := filepath.Join(path, "nodes", "Node1.yaml")
		nestedNode := filepath.Join(path, "nodes", "a", "b.yaml")
		if err := os.WriteFile(upperNode, []byte("target: x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(nestedNode, []byte("target: x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		for _, bad := range []string{"../cluster", "", "Node1", "a/b"} {
			err := d.RemoveNode(bad)
			if err == nil || errors.Is(err, fs.ErrNotExist) {
				t.Errorf("RemoveNode(%q) = %v, want non-ENOENT validation error", bad, err)
			}
		}
		for _, keep := range []string{filepath.Join(path, "cluster.yaml"), upperNode, nestedNode} {
			if _, err := os.Stat(keep); err != nil {
				t.Fatalf("%s removed by invalid RemoveNode: %v", keep, err)
			}
		}
	})

	t.Run("nodes as regular file refused across Nodes, Node, WriteNode, RemoveNode", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "prod")
		d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", K3s: "v1.37.2+k3s1"})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, "nodes"), []byte("not-a-dir"), 0o644); err != nil {
			t.Fatal(err)
		}
		n1 := testNode(t, "node1", true)
		for name, err := range map[string]error{
			"Nodes":      func() error { _, e := d.Nodes(); return e }(),
			"Node":       func() error { _, e := d.Node("node1"); return e }(),
			"WriteNode":  d.WriteNode(n1),
			"RemoveNode": d.RemoveNode("node1"),
		} {
			if err == nil || !strings.Contains(err.Error(), "isn't a directory") {
				t.Errorf("%s with regular-file nodes = %v", name, err)
			}
		}
	})

	t.Run("SetDomain refuses symlinks and read-only failure without mutating cluster.yml or Dir", func(t *testing.T) {
		path := t.TempDir()
		yml := filepath.Join(path, "cluster.yml")
		orig := []byte("ref: prod\nk3s: v1.37.2+k3s1\n")
		if err := os.WriteFile(yml, orig, 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(path, 0o755) })
		if err := d.SetDomain("c1.example.com"); err == nil {
			t.Fatal("SetDomain on read-only dir succeeded")
		}
		if d.Cluster.Domain != "" {
			t.Errorf("Dir.Cluster.Domain mutated to %q on failed write", d.Cluster.Domain)
		}
		if err := os.Chmod(path, 0o755); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(yml)
		if err != nil || !bytes.Equal(got, orig) {
			t.Errorf("cluster.yml changed after failed SetDomain: %q", got)
		}

		outside := filepath.Join(t.TempDir(), "outside.yml")
		if err := os.WriteFile(outside, orig, 0o644); err != nil {
			t.Fatal(err)
		}
		os.Remove(yml)
		if err := os.Symlink(outside, yml); err != nil {
			t.Fatal(err)
		}
		if err := d.SetDomain("c2.example.com"); err == nil || !strings.Contains(err.Error(), "symbolic link") {
			t.Errorf("SetDomain on symlinked cluster.yml = %v", err)
		}
		if gotOut, _ := os.ReadFile(outside); !bytes.Equal(gotOut, orig) {
			t.Errorf("SetDomain wrote through symlink to outside file")
		}
	})

	t.Run("standalone directory nodes/node1.yaml and uppercase node1.YAML", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "prod")
		d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", K3s: "v1.37.2+k3s1"})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(path, "nodes", "node1.yaml"), 0o755); err != nil {
			t.Fatal(err)
		}
		if _, err := d.Nodes(); err == nil {
			t.Errorf("Nodes accepted directory named nodes/node1.yaml")
		}
		os.Remove(filepath.Join(path, "nodes", "node1.yaml"))
		if err := os.WriteFile(filepath.Join(path, "nodes", "node1.YAML"), []byte("bad"), 0o644); err != nil {
			t.Fatal(err)
		}
		if nodes, err := d.Nodes(); err != nil || len(nodes) != 0 {
			t.Errorf("Nodes with uppercase node1.YAML = %v, %v", nodes, err)
		}
	})
}

func TestOpenAndWriteNodeRefuseConcurrentSymlinkSwap(t *testing.T) {
	t.Run("Open never follows symlink swapped concurrently", func(t *testing.T) {
		dir := t.TempDir()
		outside := filepath.Join(t.TempDir(), "evil.yaml")
		if err := os.WriteFile(outside, []byte("ref: hijacked\nk3s: v1.37.2+k3s1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		valid := filepath.Join(dir, "cluster.yaml")
		goodBytes := []byte("ref: prod\nk3s: v1.37.2+k3s1\n")
		if err := os.WriteFile(valid, goodBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		var stop atomic.Bool
		done := make(chan struct{})
		go func() {
			defer close(done)
			for !stop.Load() {
				_ = os.Remove(valid)
				_ = os.Symlink(outside, valid)
				_ = os.Remove(valid)
				_ = os.WriteFile(valid, goodBytes, 0o644)
			}
		}()
		deadline := time.Now().Add(150 * time.Millisecond)
		for time.Now().Before(deadline) {
			d, err := clusterdir.Open(dir)
			if err == nil && d.Cluster.Ref == "hijacked" {
				stop.Store(true)
				<-done
				t.Fatalf("Open followed concurrent symlink swap to outside file")
			}
		}
		stop.Store(true)
		<-done
	})

	t.Run("WriteNode never writes outside when nodes/ is swapped concurrently", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "prod")
		d, err := clusterdir.Init(dir, clusterdir.Cluster{Ref: "prod", K3s: "v1.37.2+k3s1"})
		if err != nil {
			t.Fatal(err)
		}
		outside := t.TempDir()
		nodesPath := filepath.Join(dir, "nodes")
		n1 := testNode(t, "node1", true)
		var stop atomic.Bool
		done := make(chan struct{})
		go func() {
			defer close(done)
			for !stop.Load() {
				_ = os.RemoveAll(nodesPath)
				_ = os.Symlink(outside, nodesPath)
				_ = os.Remove(nodesPath)
				_ = os.Mkdir(nodesPath, 0o755)
			}
		}()
		deadline := time.Now().Add(150 * time.Millisecond)
		for time.Now().Before(deadline) {
			_ = d.WriteNode(n1)
			if entries, _ := os.ReadDir(outside); len(entries) > 0 {
				stop.Store(true)
				<-done
				t.Fatalf("WriteNode wrote outside cluster dir through concurrent symlink: %v", entries[0].Name())
			}
		}
		stop.Store(true)
		<-done
	})
}

func TestYMLStateMachineAndCrashRecoveryWithLeftoverTmp(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "cluster.yml"), []byte("ref: prod\nk3s: v1.37.2+k3s1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cluster.yml.crashed.tmp"), []byte("corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatalf("Open with leftover cluster tmp: %v", err)
	}
	n1 := testNode(t, "node1", true)
	n2 := testNode(t, "node2", false)
	if err := d.WriteNode(n1); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, "nodes", "node1.yaml"), filepath.Join(dir, "nodes", "node1.yml")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "nodes", "node1.yml.crashed.tmp"), []byte("corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}

	modelDomain := ""
	modelNodes := map[string]string{"node1": n1.Target}
	steps := []func(){
		func() {
			if err := d.SetDomain("a.example.com"); err != nil {
				t.Fatal(err)
			}
			modelDomain = "a.example.com"
		},
		func() {
			if err := d.WriteNode(n2); err != nil {
				t.Fatal(err)
			}
			modelNodes["node2"] = n2.Target
		},
		func() {
			n1.Target = "root@10.0.0.99"
			if err := d.WriteNode(n1); err != nil {
				t.Fatal(err)
			}
			modelNodes["node1"] = n1.Target
		},
		func() {
			if err := d.SetDomain(""); err != nil {
				t.Fatal(err)
			}
			modelDomain = ""
		},
		func() {
			if err := d.RemoveNode("node2"); err != nil {
				t.Fatal(err)
			}
			delete(modelNodes, "node2")
		},
		func() {
			if err := d.WriteNode(n2); err != nil {
				t.Fatal(err)
			}
			modelNodes["node2"] = n2.Target
		},
	}

	for i, step := range steps {
		step()
		reopened, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("step %d Open: %v", i, err)
		}
		if reopened.Cluster.Domain != modelDomain {
			t.Fatalf("step %d domain = %q, want %q", i, reopened.Cluster.Domain, modelDomain)
		}
		if _, err := os.Lstat(filepath.Join(dir, "cluster.yaml")); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("step %d created cluster.yaml beside cluster.yml", i)
		}
		if _, err := os.Lstat(filepath.Join(dir, "nodes", "node1.yaml")); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("step %d created node1.yaml beside node1.yml", i)
		}
		gotNodes, err := reopened.Nodes()
		if err != nil {
			t.Fatalf("step %d Nodes: %v", i, err)
		}
		if len(gotNodes) != len(modelNodes) {
			t.Fatalf("step %d len(Nodes) = %d, want %d", i, len(gotNodes), len(modelNodes))
		}
		for _, gn := range gotNodes {
			if got, ok := modelNodes[gn.Name]; !ok || gn.Target != got {
				t.Fatalf("step %d node %s target = %q, want %q", i, gn.Name, gn.Target, got)
			}
		}
	}
}

func checkClusterExtensionState(t *testing.T, validNode string, n1 clusterdir.Node, cYAML, cYML, nYAML, nYML uint8) {
	t.Helper()
	validCluster := "ref: prod\nk3s: v1.37.2+k3s1\n"
	dir := t.TempDir()
	nodesDir := filepath.Join(dir, "nodes")
	if err := os.MkdirAll(nodesDir, 0o755); err != nil {
		t.Fatal(err)
	}
	targetDir := t.TempDir()
	cTarget := filepath.Join(targetDir, "c")
	nTarget := filepath.Join(targetDir, "n")
	if err := os.WriteFile(cTarget, []byte(validCluster), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nTarget, []byte(validNode), 0o644); err != nil {
		t.Fatal(err)
	}

	setup := func(p string, mode uint8, content, target string) uint8 {
		m := mode % 4
		switch m {
		case 1:
			if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
		case 2:
			if err := os.Symlink(target, p); err != nil {
				t.Fatal(err)
			}
		case 3:
			if err := os.Symlink("missing", p); err != nil {
				t.Fatal(err)
			}
		}
		return m
	}

	cm1 := setup(filepath.Join(dir, "cluster.yaml"), cYAML, validCluster, cTarget)
	cm2 := setup(filepath.Join(dir, "cluster.yml"), cYML, validCluster, cTarget)
	nm1 := setup(filepath.Join(nodesDir, "node1.yaml"), nYAML, validNode, nTarget)
	nm2 := setup(filepath.Join(nodesDir, "node1.yml"), nYML, validNode, nTarget)

	d, err := clusterdir.Open(dir)
	switch {
	case cm1 != 0 && cm2 != 0:
		if err == nil || errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("cluster conflict must fail non-ENOENT: %v", err)
		}
		return
	case cm1 == 0 && cm2 == 0:
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("missing cluster must return ErrNotExist: %v", err)
		}
		return
	case cm1 >= 2 || cm2 >= 2:
		if err == nil || errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("symlinked cluster file must fail: %v", err)
		}
		return
	default:
		if err != nil {
			t.Fatalf("valid cluster Open failed: %v", err)
		}
	}

	nodes, err := d.Nodes()
	_, nodeErr := d.Node("node1")
	switch {
	case nm1 != 0 && nm2 != 0:
		if err == nil || nodeErr == nil {
			t.Fatalf("node conflict must fail: Nodes=%v Node=%v", err, nodeErr)
		}
		if werr := d.WriteNode(n1); werr == nil {
			t.Fatalf("WriteNode must fail on conflict")
		}
		if rerr := d.RemoveNode("node1"); rerr == nil {
			t.Fatalf("RemoveNode must fail on conflict")
		}
	case nm1 == 0 && nm2 == 0:
		if err != nil || len(nodes) != 0 || nodeErr == nil {
			t.Fatalf("no nodes: Nodes=%v,%v Node=%v", nodes, err, nodeErr)
		}
		if rerr := d.RemoveNode("node1"); !errors.Is(rerr, fs.ErrNotExist) {
			t.Fatalf("RemoveNode missing = %v, want ErrNotExist", rerr)
		}
	case nm1 >= 2 || nm2 >= 2:
		if err == nil || nodeErr == nil {
			t.Fatalf("symlinked node must fail: Nodes=%v Node=%v", err, nodeErr)
		}
		if werr := d.WriteNode(n1); werr == nil {
			t.Fatalf("WriteNode must fail on symlinked node")
		}
		if rerr := d.RemoveNode("node1"); rerr == nil {
			t.Fatalf("RemoveNode must fail on symlinked node")
		}
	default:
		if err != nil || len(nodes) != 1 || nodeErr != nil {
			t.Fatalf("valid node: Nodes=%v,%v Node=%v", nodes, err, nodeErr)
		}
		if werr := d.WriteNode(n1); werr != nil {
			t.Fatalf("valid WriteNode failed: %v", werr)
		}
		if rerr := d.RemoveNode("node1"); rerr != nil {
			t.Fatalf("valid RemoveNode failed: %v", rerr)
		}
	}
	if err := d.SetDomain("ok.example.com"); err != nil {
		t.Fatalf("valid SetDomain failed: %v", err)
	}
}

func TestResolveClusterExtensionsExhaustiveProperty(t *testing.T) {
	n1 := testNode(t, "node1", true)
	validNode := "target: root@n1\nhost_key: " + strings.TrimSpace(string(ssh.MarshalAuthorizedKey(n1.HostKey))) + "\nprivate_address: 10.0.0.2\ninterface: eth0\narchitecture: amd64\nmemory_mib: 2048\ngomemlimit: 512MiB\ncontrol_plane: true\n"
	for c1 := range uint8(4) {
		for c2 := range uint8(4) {
			for nm1 := range uint8(4) {
				for nm2 := range uint8(4) {
					checkClusterExtensionState(t, validNode, n1, c1, c2, nm1, nm2)
				}
			}
		}
	}
}

func FuzzResolveClusterExtensions(f *testing.F) {
	f.Add(uint8(0), uint8(0), uint8(0), uint8(0))
	f.Add(uint8(1), uint8(1), uint8(1), uint8(0))
	f.Add(uint8(2), uint8(0), uint8(1), uint8(0))
	f.Add(uint8(1), uint8(0), uint8(1), uint8(3))
	f.Add(uint8(3), uint8(0), uint8(0), uint8(1))

	key := testHostKey(f)
	n1 := clusterdir.Node{
		Name:           "node1",
		Target:         "root@n1",
		HostKey:        key,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		Interface:      "eth0",
		Architecture:   "amd64",
		MemoryMiB:      2048,
		GOMEMLIMIT:     "512MiB",
		ControlPlane:   true,
	}
	validNode := "target: root@n1\nhost_key: " + strings.TrimSpace(string(ssh.MarshalAuthorizedKey(key))) + "\nprivate_address: 10.0.0.2\ninterface: eth0\narchitecture: amd64\nmemory_mib: 2048\ngomemlimit: 512MiB\ncontrol_plane: true\n"

	f.Fuzz(func(t *testing.T, cYAML, cYML, nYAML, nYML uint8) {
		checkClusterExtensionState(t, validNode, n1, cYAML, cYML, nYAML, nYML)
	})
}
