package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/secretstore"
)

func TestInitFromVerifiedUnverifiedAndCrossTarget(t *testing.T) {
	home := newHome(t)
	wd := t.TempDir()

	sshPath := sshKey(t, home)
	ageKeyFile := filepath.Join(wd, "ci.key")
	agePub, _, err := runMooctlSplit(t, home, wd, "secret", "keygen", "-o", ageKeyFile, "--comment", "ci")
	if err != nil {
		t.Fatal(err)
	}
	agePub = strings.TrimSpace(agePub)

	// --unverified without --from is refused.
	if _, _, err := runMooctlSplit(t, home, wd, "--key", sshPath, "secret", "init", "bad.enc.yaml", "--unverified"); err == nil {
		t.Error("--unverified without --from succeeded")
	}

	// Create cluster and cluster store with SSH + age recipients.
	if out, err := mooctl(t, home, wd, "cluster", "init", "prod"); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if _, stderr, err := runMooctlSplit(t, home, wd, "-c", "prod", "secret", "init", "cluster:shop/prod/api",
		"--recipient", sshPath+".pub",
		"--recipient", agePub,
	); err != nil {
		t.Fatalf("init cluster source: %v\n%s", err, stderr)
	}

	// Local target with --from cluster... ALLOWS explicit -c and reads offline.
	extraKey, err := secretstore.GenerateAgeKey("extra")
	if err != nil {
		t.Fatal(err)
	}
	stdout, stderr, err := runMooctlSplit(t, home, wd, "-c", "prod", "--key", sshPath, "secret", "init", "secrets.staging.enc.yaml",
		"--from", "cluster:shop/prod/api",
		"--recipient", extraKey.Recipient.String(),
		"--recipient", agePub, // duplicate ignored
	)
	if err != nil {
		t.Fatalf("init local --from cluster: %v\nstderr=%s", err, stderr)
	}
	if !strings.Contains(stdout, "Not committed; commit with git when ready.") {
		t.Errorf("local init --from stdout:\n%s", stdout)
	}
	meta, err := secretstore.Inspect(filepath.Join(wd, "secrets.staging.enc.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(meta.Recipients) != 3 {
		t.Fatalf("len(recipients) = %d, want 3", len(meta.Recipients))
	}

	// Local target with --from local STILL refuses explicit -c.
	if _, _, err := runMooctlSplit(t, home, wd, "-c", "prod", "--key", sshPath, "secret", "init", "other.enc.yaml", "--from", "secrets.staging.enc.yaml"); err == nil {
		t.Error("-c accepted on local init with local --from")
	}

	// Tamper source plaintext recipients: verified --from refuses, --unverified copies with stderr warning.
	mallory, _ := secretstore.GenerateAgeKey("mallory")
	srcPath := filepath.Join(wd, "secrets.staging.enc.yaml")
	raw, _ := os.ReadFile(srcPath)
	tampered := strings.Replace(string(raw), "data_key:", "  - "+mallory.Recipient.String()+"\ndata_key:", 1)
	if err := os.WriteFile(srcPath, []byte(tampered), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runMooctlSplit(t, home, wd, "--key", sshPath, "secret", "init", "copy1.enc.yaml", "--from", "secrets.staging.enc.yaml"); err == nil {
		t.Fatal("verified --from accepted tampered source store")
	}
	_, stderr, err = runMooctlSplit(t, home, wd, "secret", "init", "copy2.enc.yaml", "--from", "secrets.staging.enc.yaml", "--unverified")
	if err != nil {
		t.Fatalf("--from --unverified failed: %v\nstderr=%s", err, stderr)
	}
	if !strings.Contains(stderr, "Warning: copying unverified recipient list from secrets.staging.enc.yaml (not checked against sealed data key)") {
		t.Errorf("missing unverified warning on stderr: %q", stderr)
	}
}

func TestRecipientsLsAddRmReplaceAndSelfNotices(t *testing.T) {
	home := newHome(t)
	wd := t.TempDir()

	aliceSSH := sshKey(t, home)
	bobKeyFile := filepath.Join(wd, "bob.key")
	bobPub, _, err := runMooctlSplit(t, home, wd, "secret", "keygen", "-o", bobKeyFile, "--comment", "bob-age")
	if err != nil {
		t.Fatal(err)
	}
	bobPub = strings.TrimSpace(bobPub)
	bobID := strings.Fields(bobPub)[0]

	carolKeyFile := filepath.Join(wd, "carol.key")
	carolPub, _, err := runMooctlSplit(t, home, wd, "secret", "keygen", "-o", carolKeyFile, "--comment", "carol-age")
	if err != nil {
		t.Fatal(err)
	}
	carolPub = strings.TrimSpace(carolPub)
	carolID := strings.Fields(carolPub)[0]

	store := "team.enc.yaml"
	if _, stderr, err := runMooctlSplit(t, home, wd, "secret", "init", store, "--recipient", aliceSSH+".pub", "--recipient", bobPub); err != nil {
		t.Fatalf("init: %v\n%s", err, stderr)
	}

	// recipients ls verified: headerless tab-aligned SSH + age rows.
	stdout, stderr, err := runMooctlSplit(t, home, wd, "--key", aliceSSH, "secret", "recipients", "ls", store)
	if err != nil {
		t.Fatalf("recipients ls: %v\n%s", err, stderr)
	}
	if stderr != "" {
		t.Errorf("unexpected stderr: %q", stderr)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 recipient lines, got:\n%s", stdout)
	}
	if !strings.Contains(lines[0], "SHA256:") || !strings.Contains(lines[0], "ssh-ed25519") || !strings.Contains(lines[0], "op@test") {
		t.Errorf("line 0 = %q", lines[0])
	}
	if !strings.Contains(lines[1], bobID) || !strings.Contains(lines[1], "age") || !strings.Contains(lines[1], "bob-age") {
		t.Errorf("line 1 = %q", lines[1])
	}

	// Non-recipient recipients ls hints --unverified; --unverified prints same stdout + stderr warning.
	_, _, err = runMooctlSplit(t, home, wd, "--key", carolKeyFile, "secret", "recipients", "ls", store)
	if err == nil || !strings.Contains(err.Error(), "--unverified") {
		t.Errorf("non-recipient recipients ls err = %v, want --unverified hint", err)
	}
	unvOut, unvErr, err := runMooctlSplit(t, home, wd, "--key", carolKeyFile, "secret", "recipients", "ls", store, "--unverified")
	if err != nil {
		t.Fatalf("recipients ls --unverified: %v\n%s", err, unvErr)
	}
	if unvOut != stdout {
		t.Errorf("--unverified stdout differs from verified:\ngot:\n%s\nwant:\n%s", unvOut, stdout)
	}
	if !strings.Contains(unvErr, "Warning: unverified recipient list (not checked against sealed data key)") {
		t.Errorf("missing unverified warning on stderr: %q", unvErr)
	}

	// Add a generated secret to test rotation marking on rm and replace.
	editorWriting(t, "DB_PASS:\n  generate: {type: hex, length: 8}\n")
	if _, stderr, err := runMooctlSplit(t, home, wd, "--key", aliceSSH, "secret", "edit", store); err != nil {
		t.Fatalf("edit: %v\n%s", err, stderr)
	}

	// Self-removal when >= 1 other recipient remains prints clear stderr notice.
	stdout, stderr, err = runMooctlSplit(t, home, wd, "--key", aliceSSH, "secret", "recipients", "rm", store, "op@test")
	if err != nil {
		t.Fatalf("self rm: %v\n%s", err, stderr)
	}
	if !strings.Contains(stderr, "your current key can no longer read this store") {
		t.Errorf("missing self-removal notice on stderr: %q", stderr)
	}
	if !strings.Contains(stdout, "Marked 1 secret for rotation") {
		t.Errorf("rm stdout missing marked count: %q", stdout)
	}

	// Rotate so DB_PASS rotate flag is cleared before testing replace without and with --mark-rotate.
	if _, stderr, err := runMooctlSplit(t, home, wd, "--key", bobKeyFile, "secret", "rotate", store); err != nil {
		t.Fatalf("rotate: %v\n%s", err, stderr)
	}

	// Atomic 1-recipient replace (bob -> carol) WITHOUT --mark-rotate: no rotation marking, self-replacement notice printed.
	stdout, stderr, err = runMooctlSplit(t, home, wd, "--key", bobKeyFile, "secret", "recipients", "replace", store, "bob-age", carolPub)
	if err != nil {
		t.Fatalf("1-recipient replace: %v\n%s", err, stderr)
	}
	if strings.Contains(stdout, "Marked") || strings.Contains(stderr, "copies of every current value") {
		t.Errorf("replace without --mark-rotate unexpectedly marked or warned:\nstdout=%q\nstderr=%q", stdout, stderr)
	}
	if !strings.Contains(stderr, "your current key can no longer read this store") {
		t.Errorf("missing self-replacement notice: %q", stderr)
	}
	// Verify DB_PASS rotate is still false and bob is cut off.
	if _, _, err := runMooctlSplit(t, home, wd, "--key", bobKeyFile, "secret", "view", store); err == nil {
		t.Error("old key still reads store after 1-recipient replace")
	}
	meta, _ := secretstore.Inspect(filepath.Join(wd, store))
	if meta.Secrets[0].Rotate {
		t.Error("replace without --mark-rotate set rotate=true")
	}

	// Atomic 1-recipient replace WITH --mark-rotate (carol -> aliceSSH) marks generated secrets and warns.
	stdout, stderr, err = runMooctlSplit(t, home, wd, "--key", carolKeyFile, "secret", "recipients", "replace", store, carolID, aliceSSH+".pub", "--mark-rotate")
	if err != nil {
		t.Fatalf("replace --mark-rotate: %v\n%s", err, stderr)
	}
	if !strings.Contains(stdout, "Marked 1 secret for rotation") {
		t.Errorf("replace --mark-rotate stdout missing marked count: %q", stdout)
	}
	if !strings.Contains(stderr, "Warning: the replaced recipient may have copies of every current value.") {
		t.Errorf("replace --mark-rotate missing compromise warning: %q", stderr)
	}
	meta, _ = secretstore.Inspect(filepath.Join(wd, store))
	if !meta.Secrets[0].Rotate {
		t.Error("replace --mark-rotate did not set rotate=true")
	}
}
