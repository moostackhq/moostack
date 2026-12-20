package hostkeys_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"fmt"
	mrand "math/rand/v2"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/hostkeys"
)

func genKey(t *testing.T) ssh.PublicKey {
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

func TestHostKeysRoundTripPermissionsAndRemoval(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "moostack")

	empty, err := hostkeys.Load(dir)
	if err != nil {
		t.Fatalf("Load(missing) = %v, want nil", err)
	}
	if _, ok := empty.Lookup("prod"); ok {
		t.Fatal("Lookup(prod) on empty store = true, want false")
	}

	k1 := genKey(t)
	pin := hostkeys.ControlPlanePin{
		Ref:            "prod",
		NodeName:       "node1",
		Target:         "root@203.0.113.10",
		HostKey:        hostkeys.MarshalPublicKey(k1),
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		PublicAddress:  netip.MustParseAddr("203.0.113.10"),
	}
	if err := hostkeys.Update(dir, func(s *hostkeys.Store) error {
		return s.Set(pin)
	}); err != nil {
		t.Fatalf("Update(Set) = %v", err)
	}

	info, err := os.Stat(filepath.Join(dir, hostkeys.FileName))
	if err != nil {
		t.Fatalf("Stat(%s) = %v", hostkeys.FileName, err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("file mode = %04o, want 0600", perm)
	}

	loaded, err := hostkeys.Load(dir)
	if err != nil {
		t.Fatalf("Load = %v", err)
	}
	got, ok := loaded.Lookup("prod")
	if !ok {
		t.Fatal("Lookup(prod) = false, want true")
	}
	if got.NodeName != "node1" || got.Target != "root@203.0.113.10" || got.PrivateAddress != pin.PrivateAddress || got.PublicAddress != pin.PublicAddress {
		t.Fatalf("loaded pin = %+v, want %+v", got, pin)
	}
	parsed, err := got.PublicKey()
	if err != nil {
		t.Fatalf("PublicKey() = %v", err)
	}
	if ssh.FingerprintSHA256(parsed) != ssh.FingerprintSHA256(k1) {
		t.Fatalf("fingerprint = %s, want %s", ssh.FingerprintSHA256(parsed), ssh.FingerprintSHA256(k1))
	}

	var removed bool
	if err := hostkeys.Update(dir, func(s *hostkeys.Store) error {
		removed = s.Remove("prod")
		return nil
	}); err != nil {
		t.Fatalf("Update(Remove) = %v", err)
	}
	if !removed {
		t.Fatal("Remove(prod) = false, want true")
	}
	after, err := hostkeys.Load(dir)
	if err != nil {
		t.Fatalf("Load(after remove) = %v", err)
	}
	if _, ok := after.Lookup("prod"); ok {
		t.Fatal("Lookup(prod) after Remove = true, want false")
	}
}

func TestHostKeysValidationAndSymlinkRefusal(t *testing.T) {
	t.Parallel()
	k1 := genKey(t)
	validKey := hostkeys.MarshalPublicKey(k1)

	var s hostkeys.Store
	cases := []struct {
		name string
		pin  hostkeys.ControlPlanePin
	}{
		{"empty ref", hostkeys.ControlPlanePin{NodeName: "node1", Target: "root@h1", HostKey: validKey}},
		{"empty node name", hostkeys.ControlPlanePin{Ref: "prod", Target: "root@h1", HostKey: validKey}},
		{"empty target", hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", HostKey: validKey}},
		{"empty host key", hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", Target: "root@h1"}},
		{"invalid host key", hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: "not-a-key"}},
		{"multiline host key", hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: validKey + "\n" + validKey}},
	}
	for _, tc := range cases {
		if err := s.Set(tc.pin); err == nil {
			t.Errorf("Set(%s) = nil, want error", tc.name)
		}
	}

	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "secret.json")
	if err := os.WriteFile(outside, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, hostkeys.FileName)); err != nil {
		t.Fatal(err)
	}
	if _, err := hostkeys.Load(dir); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("Load(symlink) = %v, want symlink refusal", err)
	}
	if err := hostkeys.Save(dir, s); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("Save(symlink) = %v, want symlink refusal", err)
	}
}

func TestHostKeysConcurrentUpdates(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "moostack")
	const workers = 12
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ref := "cluster-" + string(rune('a'+idx))
			k := genKey(t)
			errs <- hostkeys.Update(dir, func(s *hostkeys.Store) error {
				return s.Set(hostkeys.ControlPlanePin{
					Ref:      ref,
					NodeName: "node1",
					Target:   "root@h1",
					HostKey:  hostkeys.MarshalPublicKey(k),
				})
			})
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Update failed: %v", err)
		}
	}
	loaded, err := hostkeys.Load(dir)
	if err != nil {
		t.Fatalf("Load = %v", err)
	}
	if len(loaded.Clusters) != workers {
		t.Fatalf("len(Clusters) = %d, want %d", len(loaded.Clusters), workers)
	}
}

func TestHostKeysPartitionsNoAliasingSaveAgreementAndLockSymlink(t *testing.T) {
	t.Parallel()
	k1 := genKey(t)
	k2 := genKey(t)
	validKey1 := hostkeys.MarshalPublicKey(k1)
	validKey2 := hostkeys.MarshalPublicKey(k2)

	if hostkeys.MarshalPublicKey(nil) != "" {
		t.Fatal("MarshalPublicKey(nil) != empty string")
	}

	var s hostkeys.Store
	invalidPins := []struct {
		name string
		pin  hostkeys.ControlPlanePin
	}{
		{"negative cp memory", hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: validKey1, MemoryMiB: -1}},
		{"multiline cp arch", hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: validKey1, Architecture: "amd64\nFAKE"}},
		{"control char cp arch", hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: validKey1, Architecture: "amd64\x1b[31m"}},
		{"empty node pin name", hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: validKey1, Nodes: map[string]hostkeys.NodePin{" ": {Target: "root@h2", HostKey: validKey2}}}},
		{"duplicate trimmed node pin", hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: validKey1, Nodes: map[string]hostkeys.NodePin{"node2": {Target: "root@h2", HostKey: validKey2}, " node2 ": {Target: "root@h3", HostKey: validKey2}}}},
		{"negative worker memory", hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: validKey1, Nodes: map[string]hostkeys.NodePin{"node2": {Target: "root@h2", HostKey: validKey2, MemoryMiB: -10}}}},
		{"multiline worker arch", hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: validKey1, Nodes: map[string]hostkeys.NodePin{"node2": {Target: "root@h2", HostKey: validKey2, Architecture: "arm64\nbad"}}}},
		{"invalid worker host key", hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: validKey1, Nodes: map[string]hostkeys.NodePin{"node2": {Target: "root@h2", HostKey: "bogus"}}}},
	}
	for _, tc := range invalidPins {
		if err := s.Set(tc.pin); err == nil {
			t.Errorf("Set(%s) = nil, want error", tc.name)
		}
	}

	if err := s.Set(hostkeys.ControlPlanePin{
		Ref:            "prod",
		NodeName:       "node1",
		Target:         "root@h1",
		HostKey:        validKey1,
		PrivateAddress: netip.MustParseAddr("10.0.0.2"),
		Architecture:   "amd64",
		MemoryMiB:      2048,
		Nodes: map[string]hostkeys.NodePin{
			"node2": {
				Target:         "root@h2",
				HostKey:        validKey2,
				PrivateAddress: netip.MustParseAddr("10.0.0.3"),
				Architecture:   "arm64",
				MemoryMiB:      1024,
			},
		},
	}); err != nil {
		t.Fatalf("Set(valid with worker): %v", err)
	}
	got, ok := s.Lookup("prod")
	if !ok {
		t.Fatal("Lookup(prod) = false")
	}
	got.Nodes["node2"] = hostkeys.NodePin{Target: "attacker@evil", HostKey: validKey1}
	gotAgain, _ := s.Lookup("prod")
	if gotAgain.Nodes["node2"].Target != "root@h2" {
		t.Fatalf("Lookup aliased Nodes map: target = %q, want root@h2", gotAgain.Nodes["node2"].Target)
	}

	dir := filepath.Join(t.TempDir(), "moostack")
	if err := hostkeys.Save(dir, hostkeys.Store{
		Clusters: map[string]hostkeys.ControlPlanePin{
			"wrong-key": {Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: validKey1},
		},
	}); err == nil {
		t.Fatal("Save(mismatched map key and ref) = nil, want error")
	}

	noopDir := filepath.Join(t.TempDir(), "noop")
	if err := hostkeys.Update(noopDir, func(st *hostkeys.Store) error {
		st.Remove("missing")
		return nil
	}); err != nil {
		t.Fatalf("Update(no-op remove) = %v", err)
	}
	if _, err := os.Lstat(filepath.Join(noopDir, hostkeys.FileName)); !os.IsNotExist(err) {
		t.Fatalf("no-op Update created %s: %v", hostkeys.FileName, err)
	}

	corruptDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(corruptDir, hostkeys.FileName), []byte("{bad-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := hostkeys.Load(corruptDir); err == nil {
		t.Fatal("Load(corrupt JSON) = nil, want error")
	}

	mismatchDir := t.TempDir()
	raw, _ := json.Marshal(hostkeys.Store{
		Clusters: map[string]hostkeys.ControlPlanePin{
			"wrong-key": {Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: validKey1},
		},
	})
	if err := os.WriteFile(filepath.Join(mismatchDir, hostkeys.FileName), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := hostkeys.Load(mismatchDir); err == nil {
		t.Fatal("Load(mismatched ref key) = nil, want error")
	}

	lockSymDir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.lock")
	if err := os.WriteFile(outside, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(lockSymDir, hostkeys.FileName+".lock")); err != nil {
		t.Fatal(err)
	}
	if err := hostkeys.Update(lockSymDir, func(st *hostkeys.Store) error {
		return st.Set(hostkeys.ControlPlanePin{Ref: "prod", NodeName: "node1", Target: "root@h1", HostKey: validKey1})
	}); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("Update(symlink lock) = %v, want symlink refusal", err)
	}
}

func TestHostKeysMultiProcessUpdates(t *testing.T) {
	if os.Getenv("MOOSTACK_HOSTKEYS_CHILD") == "1" {
		dir := os.Getenv("MOOSTACK_HOSTKEYS_DIR")
		ref := os.Getenv("MOOSTACK_HOSTKEYS_REF")
		k := genKey(t)
		if err := hostkeys.Update(dir, func(s *hostkeys.Store) error {
			return s.Set(hostkeys.ControlPlanePin{
				Ref:      ref,
				NodeName: "node1",
				Target:   "root@" + ref,
				HostKey:  hostkeys.MarshalPublicKey(k),
			})
		}); err != nil {
			t.Fatalf("child Update(%s): %v", ref, err)
		}
		return
	}

	t.Parallel()
	dir := filepath.Join(t.TempDir(), "mp")
	const procs = 8
	var wg sync.WaitGroup
	errs := make(chan error, procs)
	for i := range procs {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cmd := exec.Command(os.Args[0], "-test.run=^TestHostKeysMultiProcessUpdates$")
			cmd.Env = append(os.Environ(),
				"MOOSTACK_HOSTKEYS_CHILD=1",
				"MOOSTACK_HOSTKEYS_DIR="+dir,
				fmt.Sprintf("MOOSTACK_HOSTKEYS_REF=cluster-%d", idx),
			)
			if out, err := cmd.CombinedOutput(); err != nil {
				errs <- fmt.Errorf("proc %d: %v\n%s", idx, err, out)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	loaded, err := hostkeys.Load(dir)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(loaded.Clusters) != procs {
		t.Fatalf("len(Clusters) = %d, want %d", len(loaded.Clusters), procs)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".host-keys-") {
			t.Errorf("leftover temp file %s after clean writes", e.Name())
		}
	}
}

func TestHostKeysStateMachineAndCrashTempCleanup(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "sm")
	rng := mrand.New(mrand.NewPCG(42, 99))
	refs := []string{"alpha", "beta", "gamma", "delta"}
	model := map[string]hostkeys.ControlPlanePin{}
	keys := make([]string, len(refs))
	for i := range refs {
		keys[i] = hostkeys.MarshalPublicKey(genKey(t))
	}

	for step := range 40 {
		ref := refs[rng.IntN(len(refs))]
		switch rng.IntN(3) {
		case 0, 1:
			pin := hostkeys.ControlPlanePin{
				Ref:            ref,
				NodeName:       "node1",
				Target:         fmt.Sprintf("root@%s-%d", ref, step),
				HostKey:        keys[rng.IntN(len(keys))],
				PrivateAddress: netip.MustParseAddr("10.0.0.2"),
				Architecture:   "amd64",
				MemoryMiB:      1024 * (1 + rng.IntN(4)),
			}
			if err := hostkeys.Update(dir, func(s *hostkeys.Store) error {
				return s.Set(pin)
			}); err != nil {
				t.Fatalf("step %d Set(%s): %v", step, ref, err)
			}
			model[ref] = pin
		case 2:
			var gotRemoved bool
			if err := hostkeys.Update(dir, func(s *hostkeys.Store) error {
				gotRemoved = s.Remove(ref)
				return nil
			}); err != nil {
				t.Fatalf("step %d Remove(%s): %v", step, ref, err)
			}
			_, wantRemoved := model[ref]
			if gotRemoved != wantRemoved {
				t.Fatalf("step %d Remove(%s) = %t, want %t", step, ref, gotRemoved, wantRemoved)
			}
			delete(model, ref)
		}

		loaded, err := hostkeys.Load(dir)
		if err != nil {
			t.Fatalf("step %d Load: %v", step, err)
		}
		if len(loaded.Clusters) != len(model) {
			t.Fatalf("step %d len = %d, want %d", step, len(loaded.Clusters), len(model))
		}
		for k, want := range model {
			got, ok := loaded.Lookup(k)
			if !ok || got.Target != want.Target || got.HostKey != want.HostKey || got.MemoryMiB != want.MemoryMiB {
				t.Fatalf("step %d Lookup(%s) = (%+v, %t), want %+v", step, k, got, ok, want)
			}
		}
	}

	leftover := filepath.Join(dir, ".host-keys-crashed.tmp")
	if err := os.WriteFile(leftover, []byte("{truncated"), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := hostkeys.Load(dir)
	if err != nil {
		t.Fatalf("Load with leftover tmp file = %v", err)
	}
	if len(loaded.Clusters) != len(model) {
		t.Fatalf("Load with leftover tmp file len = %d, want %d", len(loaded.Clusters), len(model))
	}
}

func FuzzHostKeysLoadAndPublicKey(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"clusters":{"prod":{"ref":"prod","node_name":"node1","target":"root@h1","host_key":"ssh-ed25519 AAAA"}}}`))
	f.Add([]byte(`{"clusters":{"a":{"ref":"b"}}}`))
	f.Add([]byte(`not json`))
	f.Fuzz(func(t *testing.T, data []byte) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, hostkeys.FileName), data, 0o600); err != nil {
			return
		}
		st, err := hostkeys.Load(dir)
		if err != nil {
			return
		}
		for ref, pin := range st.Clusters {
			if pin.Ref != ref {
				t.Fatalf("Load returned mismatched ref %q != key %q", pin.Ref, ref)
			}
			if _, err := pin.PublicKey(); err != nil {
				t.Fatalf("Load accepted pin with unparseable PublicKey: %v", err)
			}
		}
		if err := hostkeys.Save(dir, st); err != nil {
			t.Fatalf("Save(Load(data)) failed: %v", err)
		}
	})
}
