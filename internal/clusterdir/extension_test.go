package clusterdir_test

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moostackhq/moostack/internal/clusterdir"
)

const validClusterYAML = "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"

func TestInitCreatesCanonicalYAML(t *testing.T) {
	if clusterdir.FileName != "cluster.yaml" {
		t.Fatalf("FileName = %q, want cluster.yaml", clusterdir.FileName)
	}
	path := filepath.Join(t.TempDir(), "prod")
	if _, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", Engine: defaultTestEngine}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(path, "cluster.yaml")); err != nil {
		t.Fatalf("expected cluster.yaml: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, "cluster.yml")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("unexpected cluster.yml: %v", err)
	}
}

func TestYMLReadAndUpdateInPlace(t *testing.T) {
	path := t.TempDir()
	if err := os.WriteFile(filepath.Join(path, "cluster.yml"), []byte(validClusterYAML), 0o644); err != nil {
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
}

func TestClusterDualExtensionConflictsFailClosed(t *testing.T) {
	t.Run("cluster.yaml and cluster.yml conflict on Open and SetDomain", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "prod")
		d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", Engine: defaultTestEngine})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, "cluster.yml"), []byte(validClusterYAML), 0o644); err != nil {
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
		if _, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", Engine: defaultTestEngine}); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("missing.yaml", filepath.Join(path, "cluster.yml")); err != nil {
			t.Fatal(err)
		}
		if _, err := clusterdir.Open(path); err == nil || errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Open with dangling sibling symlink = %v", err)
		}
	})
}

func TestUniformClusterDirectorySymlinkRefusal(t *testing.T) {
	for _, fname := range []string{"cluster.yaml", "cluster.yml"} {
		dir := t.TempDir()
		target := filepath.Join(t.TempDir(), "real.yaml")
		if err := os.WriteFile(target, []byte(validClusterYAML), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(dir, fname)); err != nil {
			t.Fatal(err)
		}
		if _, err := clusterdir.Open(dir); err == nil || !strings.Contains(err.Error(), "symbolic link") {
			t.Errorf("Open symlink %s = %v", fname, err)
		}
	}
}

func TestParseErrorNamesResolvedClusterYML(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "cluster.yml"), []byte("ref: prod\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := clusterdir.Open(dir); err == nil || !strings.Contains(err.Error(), "cluster.yml") {
		t.Errorf("Open invalid cluster.yml = %v", err)
	}
}

func TestSetDomainAndDeclaredNodeSafety(t *testing.T) {
	path := t.TempDir()
	yml := filepath.Join(path, "cluster.yml")
	orig := []byte(validClusterYAML)
	if err := os.WriteFile(yml, orig, 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := clusterdir.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if os.Getuid() != 0 {
		if err := os.Chmod(path, 0o555); err != nil {
			t.Fatal(err)
		}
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
	if err := d.SetDeclaredNode("node1", clusterdir.DeclaredNode{Target: "root@h1", ControlPlane: true}); err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Errorf("SetDeclaredNode on symlinked cluster.yml = %v", err)
	}
	if err := d.RemoveDeclaredNode("node1"); err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Errorf("RemoveDeclaredNode on symlinked cluster.yml = %v", err)
	}
	if gotOut, _ := os.ReadFile(outside); !bytes.Equal(gotOut, orig) {
		t.Errorf("cluster.yml edit wrote through symlink to outside file")
	}
}

func TestOpenRefusesConcurrentSymlinkSwap(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "evil.yaml")
	if err := os.WriteFile(outside, []byte("version: \"1.0\"\nref: hijacked\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	valid := filepath.Join(dir, "cluster.yaml")
	goodBytes := []byte(validClusterYAML)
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
}

func TestYMLStateMachineAndCrashRecoveryWithLeftoverTmp(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "cluster.yml"), []byte(validClusterYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cluster.yml.crashed.tmp"), []byte("corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatalf("Open with leftover cluster tmp: %v", err)
	}
	modelDomain := ""
	steps := []func(){
		func() {
			if err := d.SetDomain("a.example.com"); err != nil {
				t.Fatal(err)
			}
			modelDomain = "a.example.com"
		},
		func() {
			if err := d.SetDeclaredNode("node1", clusterdir.DeclaredNode{Target: "root@h1", ControlPlane: true}); err != nil {
				t.Fatal(err)
			}
		},
		func() {
			if err := d.SetDomain(""); err != nil {
				t.Fatal(err)
			}
			modelDomain = ""
		},
		func() {
			if err := d.RemoveDeclaredNode("node1"); err != nil {
				t.Fatal(err)
			}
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
	}
}

func checkClusterExtensionState(t *testing.T, cYAML, cYML uint8) {
	t.Helper()
	dir := t.TempDir()
	targetDir := t.TempDir()
	cTarget := filepath.Join(targetDir, "c")
	if err := os.WriteFile(cTarget, []byte(validClusterYAML), 0o644); err != nil {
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

	cm1 := setup(filepath.Join(dir, "cluster.yaml"), cYAML, validClusterYAML, cTarget)
	cm2 := setup(filepath.Join(dir, "cluster.yml"), cYML, validClusterYAML, cTarget)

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

	if err := d.SetDomain("ok.example.com"); err != nil {
		t.Fatalf("valid SetDomain failed: %v", err)
	}
}

func TestResolveClusterExtensionsExhaustiveProperty(t *testing.T) {
	for c1 := range uint8(4) {
		for c2 := range uint8(4) {
			checkClusterExtensionState(t, c1, c2)
		}
	}
}

func FuzzResolveClusterExtensions(f *testing.F) {
	f.Add(uint8(0), uint8(0))
	f.Add(uint8(1), uint8(1))
	f.Add(uint8(2), uint8(0))
	f.Add(uint8(1), uint8(3))
	f.Add(uint8(3), uint8(0))
	f.Fuzz(func(t *testing.T, cYAML, cYML uint8) {
		checkClusterExtensionState(t, cYAML, cYML)
	})
}
