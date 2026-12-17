package clusterdir_test

import (
	"errors"
	"io/fs"
	"maps"
	mathrand "math/rand/v2"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/defaults"
)

func TestClusterStateFileLifecycleAndFormat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prod")
	engine := clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"}
	d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", Engine: engine})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := os.Lstat(filepath.Join(path, clusterdir.StateFileName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Init created %s prematurely: %v", clusterdir.StateFileName, err)
	}
	if _, ok, err := d.State(); err != nil || ok {
		t.Fatalf("State on empty cluster = (%t, %v), want (false, nil)", ok, err)
	}

	key := hostKey(t)
	n1 := clusterdir.Node{
		Name:           "node1",
		Target:         "root@203.0.113.10",
		ControlPlane:   true,
		HostKey:        key,
		PrivateAddress: netip.MustParseAddr("10.0.0.10"),
		Interface:      "eth1",
		Architecture:   "amd64",
		MemoryMiB:      2048,
	}
	if err := d.WriteNode(n1); err != nil {
		t.Fatalf("WriteNode(n1): %v", err)
	}

	raw, err := os.ReadFile(filepath.Join(path, clusterdir.StateFileName))
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, want := range []string{
		clusterdir.StateHeader,
		"version: \"1.0\"\n",
		"engine:\n  type: k3s\n  version: v1.37.2+k3s1\n",
		"control_plane: true\n",
		"host_key: ssh-ed25519 ",
		"private_address: 10.0.0.10\n",
		"interface: eth1\n",
		"architecture: amd64\n",
		"memory_mib: 2048\n",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("cluster.state.yaml missing %q:\n%s", want, text)
		}
	}
	for _, forbid := range []string{"public_address", "gogc", "gomemlimit"} {
		if strings.Contains(text, forbid) {
			t.Errorf("cluster.state.yaml unexpectedly contains %q:\n%s", forbid, text)
		}
	}
	if _, err := os.Lstat(filepath.Join(path, "nodes")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("legacy nodes/ directory created: %v", err)
	}

	n2 := clusterdir.Node{
		Name:           "node2",
		Target:         "root@203.0.113.11",
		HostKey:        key,
		PrivateAddress: netip.MustParseAddr("10.0.0.11"),
		Interface:      "eth1",
		PublicAddress:  netip.MustParseAddr("203.0.113.11"),
		Architecture:   "arm64",
		MemoryMiB:      4096,
	}
	if err := d.WriteNode(n2); err != nil {
		t.Fatalf("WriteNode(n2): %v", err)
	}
	st, ok, err := d.State()
	if err != nil || !ok {
		t.Fatalf("State: %t, %v", ok, err)
	}
	if st.Engine != engine || len(st.Nodes) != 2 || st.Nodes[0].Name != "node1" || st.Nodes[1].Name != "node2" {
		t.Fatalf("State = %+v", st)
	}
	if st.Nodes[1].PublicAddress != netip.MustParseAddr("203.0.113.11") {
		t.Errorf("node2 PublicAddress = %v", st.Nodes[1].PublicAddress)
	}

	if err := d.RemoveNode("node2"); err != nil {
		t.Fatalf("RemoveNode(node2): %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, clusterdir.StateFileName)); err != nil {
		t.Fatalf("state file missing with 1 node remaining: %v", err)
	}

	if err := d.RemoveNode("node1"); err != nil {
		t.Fatalf("RemoveNode(node1): %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, clusterdir.StateFileName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("state file still exists after removing last node: %v", err)
	}
	if _, ok, err := d.State(); err != nil || ok {
		t.Fatalf("State after last node removed = (%t, %v), want (false, nil)", ok, err)
	}
}

func TestClusterStateFileVersionCeilingAndValidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prod")
	d, err := clusterdir.Init(path, clusterdir.Cluster{
		Ref:    "prod",
		Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	keyStr := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(hostKey(t))))

	cases := map[string]struct {
		body string
		want string
	}{
		"higher 1.y minor before strict decode": {
			body: "version: \"1.2\"\nfuture_state_key: 1\nengine:\n  type: k3s\n  version: v1\n",
			want: "requires a newer mooctl",
		},
		"unquoted version": {
			body: "version: 1.0\nengine:\n  type: k3s\n  version: v1\n",
			want: `quoted "major.minor" string`,
		},
		"legacy gogc refused": {
			body: "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: " + keyStr + "\n    private_address: 10.0.0.1\n    gogc: \"25\"\n",
			want: "gogc",
		},
		"legacy gomemlimit refused": {
			body: "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: " + keyStr + "\n    private_address: 10.0.0.1\n    gomemlimit: 512MiB\n",
			want: "gomemlimit",
		},
		"bad host_key refused": {
			body: "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: not-a-key\n    private_address: 10.0.0.1\n",
			want: "host_key",
		},
		"negative memory_mib refused": {
			body: "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: " + keyStr + "\n    private_address: 10.0.0.1\n    memory_mib: -1\n",
			want: "memory_mib",
		},
		"two control planes refused": {
			body: "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: " + keyStr + "\n    private_address: 10.0.0.1\n  node2:\n    target: root@h2\n    control_plane: true\n    host_key: " + keyStr + "\n    private_address: 10.0.0.2\n",
			want: "only one node may set control_plane: true",
		},
		"duplicate target refused": {
			body: "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@same\n    control_plane: true\n    host_key: " + keyStr + "\n    private_address: 10.0.0.1\n  node2:\n    target: root@same\n    host_key: " + keyStr + "\n    private_address: 10.0.0.2\n",
			want: "already used",
		},
		"empty nodes map refused": {
			body: "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\nnodes: {}\n",
			want: "at least one node is required",
		},
		"omitted nodes refused": {
			body: "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\n",
			want: "at least one node is required",
		},
		"empty public_address string refused": {
			body: "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: " + keyStr + "\n    private_address: 10.0.0.1\n    public_address: \"\"\n",
			want: "public_address",
		},
		"invalid public_address refused": {
			body: "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: " + keyStr + "\n    private_address: 10.0.0.1\n    public_address: not-an-ip\n",
			want: "public_address",
		},
		"null node entry refused": {
			body: "version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\nnodes:\n  node1: null\n",
			want: "give a mapping",
		},
		"missing engine refused": {
			body: "version: \"1.0\"\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: " + keyStr + "\n    private_address: 10.0.0.1\n",
			want: "engine: type: required",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(filepath.Join(path, clusterdir.StateFileName), []byte(tc.body), 0o644); err != nil {
				t.Fatal(err)
			}
			_, _, err := d.State()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("State(%s) = %v, want error containing %q", name, err, tc.want)
			}
		})
	}

	t.Run("omitted version defaults to 1.0", func(t *testing.T) {
		body := "engine:\n  type: k3s\n  version: v1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n    host_key: " + keyStr + "\n    private_address: 10.0.0.1\n"
		if err := os.WriteFile(filepath.Join(path, clusterdir.StateFileName), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		st, ok, err := d.State()
		if err != nil || !ok || len(st.Nodes) != 1 {
			t.Fatalf("State(omitted version) = (%+v, %t, %v)", st, ok, err)
		}
	})
}

func TestWriteStateDeleteStateAndLoneDirectoryRefusal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prod")
	engine := clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"}
	d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.DeleteState(); err != nil {
		t.Fatalf("DeleteState when absent: %v", err)
	}

	n1 := testNode(t, "node1", true)
	n2 := testNode(t, "node2", false)
	n2.Target = "<<"
	n2.Interface = "\ta\nb"
	n2.Architecture = "\narm64"
	if err := d.WriteState(clusterdir.State{Engine: engine, Nodes: []clusterdir.Node{n2, n1}}); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	st, ok, err := d.State()
	if err != nil || !ok || len(st.Nodes) != 2 {
		t.Fatalf("State after WriteState = (%+v, %t, %v)", st, ok, err)
	}
	if st.Nodes[0].Name != "node1" || st.Nodes[1].Name != "node2" {
		t.Errorf("WriteState did not sort CP first: %+v", st.Nodes)
	}
	if st.Nodes[1].Target != "<<" || st.Nodes[1].Interface != "\ta\nb" || st.Nodes[1].Architecture != "\narm64" {
		t.Errorf("WriteState special scalars mangled: %+v", st.Nodes[1])
	}

	if err := d.WriteState(clusterdir.State{Engine: engine, Nodes: []clusterdir.Node{n1, n1}}); err == nil || !strings.Contains(err.Error(), "duplicate node") {
		t.Errorf("WriteState duplicate node = %v", err)
	}
	badUTF8 := n1
	badUTF8.Interface = "eth\xff"
	if err := d.WriteState(clusterdir.State{Engine: engine, Nodes: []clusterdir.Node{badUTF8}}); err == nil || !strings.Contains(err.Error(), "UTF-8") {
		t.Errorf("WriteState invalid UTF-8 interface = %v", err)
	}

	if err := d.WriteState(clusterdir.State{Engine: engine}); err != nil {
		t.Fatalf("WriteState(empty): %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, clusterdir.StateFileName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("WriteState(empty) did not delete state file: %v", err)
	}

	if err := d.WriteState(clusterdir.State{Engine: engine, Nodes: []clusterdir.Node{n1}}); err != nil {
		t.Fatal(err)
	}
	if err := d.DeleteState(); err != nil {
		t.Fatalf("DeleteState happy path: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, clusterdir.StateFileName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("DeleteState did not remove state file: %v", err)
	}

	stateDir := filepath.Join(path, clusterdir.StateFileName)
	if err := os.Mkdir(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := d.DeleteState(); err == nil || !strings.Contains(err.Error(), "is a directory") {
		t.Errorf("DeleteState on directory = %v, want is a directory", err)
	}
	if err := d.WriteState(clusterdir.State{Engine: engine}); err == nil || !strings.Contains(err.Error(), "is a directory") {
		t.Errorf("WriteState(empty) on directory = %v, want is a directory", err)
	}
	if info, err := os.Lstat(stateDir); err != nil || !info.IsDir() {
		t.Fatalf("state directory was removed or altered: info=%v err=%v", info, err)
	}
}

func FuzzParseState(f *testing.F) {
	f.Add("version: \"1.0\"\nengine:\n  type: k3s\n  version: v1\nnodes: {}\n")
	f.Add("version: \"1.1\"\nengine:\n  type: k3s\n  version: v1\n")
	f.Add("- seq\n")
	f.Add("<<: &a\n  ? [1]: x\n")
	f.Fuzz(func(t *testing.T, body string) {
		path := filepath.Join(t.TempDir(), "prod")
		d, err := clusterdir.Init(path, clusterdir.Cluster{
			Ref:    "prod",
			Engine: clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, clusterdir.StateFileName), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		st, ok, err := d.State()
		if err != nil {
			if strings.Contains(err.Error(), "struct {") {
				t.Fatalf("State error leaked anonymous struct: %v", err)
			}
			return
		}
		if !ok || len(st.Nodes) == 0 {
			t.Fatalf("State returned ok=%t nodes=%d without error", ok, len(st.Nodes))
		}
		if err := d.WriteState(st); err != nil {
			t.Fatalf("WriteState round-trip failed: %v", err)
		}
	})
}

func FuzzStateRoundTrip(f *testing.F) {
	f.Add("v1.37.2+k3s1", "root@h1", "eth0", "amd64", 2048, "block", "v2.25.0")
	f.Add("v1.37.2+k3s1", "<<", "\ta\nb", "\narm64", 0, "", "")
	f.Add("v1.37.2+k3s1", "op@host", "en0", "arm64", 4096, "vol-1", "v1.0.0-rc.1")
	f.Fuzz(func(t *testing.T, engVer, target, iface, arch string, mem int, storageProv, storageVer string) {
		if !defaults.IsValidVersion(engVer) ||
			strings.TrimSpace(target) == "" || !utf8.ValidString(target) ||
			!utf8.ValidString(iface) || !utf8.ValidString(arch) || mem < 0 {
			return
		}
		var storage map[string]string
		if storageProv != "" && storageProv != "local" && clusterdir.CheckName(storageProv) == nil && defaults.IsValidVersion(storageVer) {
			storage = map[string]string{storageProv: storageVer}
		}
		path := filepath.Join(t.TempDir(), "prod")
		eng := clusterdir.Engine{Type: "k3s", Version: engVer}
		d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", Engine: eng})
		if err != nil {
			t.Fatal(err)
		}
		n := clusterdir.Node{
			Name:           "node1",
			Target:         target,
			ControlPlane:   true,
			HostKey:        hostKey(t),
			PrivateAddress: netip.MustParseAddr("10.0.0.1"),
			Interface:      iface,
			Architecture:   arch,
			MemoryMiB:      mem,
		}
		if err := d.WriteState(clusterdir.State{Engine: eng, Storage: storage, Nodes: []clusterdir.Node{n}}); err != nil {
			t.Fatalf("WriteState: %v", err)
		}
		got, ok, err := d.State()
		if err != nil || !ok || len(got.Nodes) != 1 {
			t.Fatalf("State: (%+v, %t, %v)", got, ok, err)
		}
		g := got.Nodes[0]
		if got.Engine != eng || !maps.Equal(got.Storage, storage) || g.Target != n.Target || g.Interface != n.Interface || g.Architecture != n.Architecture || g.MemoryMiB != n.MemoryMiB {
			t.Fatalf("round-trip mismatch: got %+v want node=%+v storage=%+v", got, n, storage)
		}
	})
}

func TestStateMachineDurableWriteAndDelete(t *testing.T) {
	key := hostKey(t)
	engine := clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"}
	names := []string{"node1", "node2", "node3", "node10"}
	for seed := range uint64(15) {
		rng := mathrand.New(mathrand.NewPCG(seed, 42))
		path := filepath.Join(t.TempDir(), "c")
		d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "c", Engine: engine})
		if err != nil {
			t.Fatal(err)
		}
		modelNodes := map[string]clusterdir.Node{}
		for step := range 25 {
			name := names[rng.IntN(len(names))]
			switch rng.IntN(3) {
			case 0, 1:
				n := clusterdir.Node{
					Name:           name,
					Target:         "root@" + name + "-" + string(rune('a'+step%26)),
					ControlPlane:   name == "node1",
					HostKey:        key,
					PrivateAddress: netip.MustParseAddr("10.0.0." + string(rune('1'+rng.IntN(8)))),
					Interface:      "eth0",
					Architecture:   "amd64",
					MemoryMiB:      2048,
				}
				if err := d.WriteNode(n); err != nil {
					t.Fatalf("seed %d step %d WriteNode(%s): %v", seed, step, name, err)
				}
				modelNodes[name] = n
			case 2:
				err := d.RemoveNode(name)
				_, existed := modelNodes[name]
				if existed && err != nil {
					t.Fatalf("seed %d step %d RemoveNode(%s): %v", seed, step, name, err)
				}
				if !existed && !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("seed %d step %d RemoveNode(%s) missing: got %v, want ErrNotExist", seed, step, name, err)
				}
				delete(modelNodes, name)
			}

			entries, err := os.ReadDir(path)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				if strings.HasSuffix(e.Name(), ".tmp") {
					t.Fatalf("seed %d step %d left tmp file %s", seed, step, e.Name())
				}
			}
			_, statErr := os.Lstat(filepath.Join(path, clusterdir.StateFileName))
			if len(modelNodes) == 0 {
				if !errors.Is(statErr, fs.ErrNotExist) {
					t.Fatalf("seed %d step %d state file exists with 0 nodes", seed, step)
				}
			} else {
				if statErr != nil {
					t.Fatalf("seed %d step %d state file missing with %d nodes: %v", seed, step, len(modelNodes), statErr)
				}
			}
			got, err := d.Nodes()
			if err != nil {
				t.Fatalf("seed %d step %d Nodes: %v", seed, step, err)
			}
			if len(got) != len(modelNodes) {
				t.Fatalf("seed %d step %d len(Nodes)=%d, want %d", seed, step, len(got), len(modelNodes))
			}
			for _, gn := range got {
				wn, ok := modelNodes[gn.Name]
				if !ok || gn.Target != wn.Target || gn.ControlPlane != wn.ControlPlane || gn.PrivateAddress != wn.PrivateAddress {
					t.Fatalf("seed %d step %d node %s mismatch: got %+v want %+v", seed, step, gn.Name, gn, wn)
				}
			}
		}
	}
}

func TestWriteStateCrashPointsLeaveOldOrNewNeverTorn(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root writes to a read-only directory")
	}
	path := filepath.Join(t.TempDir(), "prod")
	engine := clusterdir.Engine{Type: "k3s", Version: "v1.37.2+k3s1"}
	d, err := clusterdir.Init(path, clusterdir.Cluster{Ref: "prod", Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	n1 := testNode(t, "node1", true)
	if err := d.WriteNode(n1); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(filepath.Join(path, clusterdir.StateFileName))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(path, 0o755) })

	if err := d.WriteNode(testNode(t, "node2", false)); err == nil {
		t.Fatal("WriteNode in read-only directory succeeded")
	}
	if err := d.RemoveNode("node1"); err == nil {
		t.Fatal("RemoveNode in read-only directory succeeded")
	}
	after, err := os.ReadFile(filepath.Join(path, clusterdir.StateFileName))
	if err != nil || string(after) != string(before) {
		t.Errorf("failed write modified state file: err=%v\ngot:\n%s\nwant:\n%s", err, after, before)
	}
	entries, _ := os.ReadDir(path)
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Errorf("failed write left tmp file %s", e.Name())
		}
	}
}
