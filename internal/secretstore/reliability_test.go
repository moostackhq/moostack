package secretstore_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"filippo.io/age"

	"github.com/moostackhq/moostack/internal/secretstore"
)

func TestStoreStateMachineModel(t *testing.T) {
	seed := uint64(20261213)
	if env := os.Getenv("MOOSTACK_SEED"); env != "" {
		parsed, err := strconv.ParseUint(env, 10, 64)
		if err != nil {
			t.Fatalf("MOOSTACK_SEED=%q: %v", env, err)
		}
		seed = parsed
	}
	t.Logf("state-machine seed = %d", seed)
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))

	pool := []operator{
		newOperator(t, "ssh-alice"),
		newOperator(t, "ssh-bob"),
		newAgeOperator(t, "age-ci"),
		newAgeOperator(t, "age-ops"),
		newAgeOperator(t, "age-backup"),
	}
	secretNames := []string{"DB_PASS", "API_KEY", "JWT_SECRET", "WEBHOOK_TOKEN", "REDIS_PASS"}

	cacheDir := filepath.Join(t.TempDir(), "cache")
	path := filepath.Join(t.TempDir(), "secrets.staging.enc.yaml")

	modelRecs := []operator{pool[0]}
	modelSecrets := map[string]secretstore.Secret{}
	var modelOrder []string

	s, err := secretstore.Init(path, pool[0].recipient)
	if err != nil {
		t.Fatal(err)
	}
	s.SetCacheDir(cacheDir)

	openWith := func(op operator) *secretstore.Store {
		t.Helper()
		st, err := secretstore.Open(path, op.identity)
		if err != nil {
			t.Fatalf("Open(%s): %v", op.recipient.Comment, err)
		}
		st.SetCacheDir(cacheDir)
		return st
	}

	checkModel := func(step int) {
		t.Helper()
		// Inspect matches model without decrypting.
		meta, err := secretstore.Inspect(path)
		if err != nil {
			t.Fatalf("step %d Inspect: %v", step, err)
		}
		if len(meta.Recipients) != len(modelRecs) {
			t.Fatalf("step %d Inspect recipients len=%d, want %d", step, len(meta.Recipients), len(modelRecs))
		}
		for i, op := range modelRecs {
			if !meta.Recipients[i].SameKey(op.recipient) {
				t.Fatalf("step %d Inspect recipient[%d] = %s, want %s", step, i, meta.Recipients[i].ID(), op.recipient.ID())
			}
		}
		if len(meta.Secrets) != len(modelOrder) {
			t.Fatalf("step %d Inspect secrets len=%d, want %d", step, len(meta.Secrets), len(modelOrder))
		}
		for i, name := range modelOrder {
			want := modelSecrets[name]
			got := meta.Secrets[i]
			if got.Name != name || got.Rotate != want.Rotate || (got.Generate == nil) != (want.Generate == nil) {
				t.Fatalf("step %d Inspect secret[%d] = %+v, want name=%s rotate=%v", step, i, got, name, want.Rotate)
			}
		}

		// Every active recipient opens and reads exact model state.
		for _, op := range modelRecs {
			st := openWith(op)
			if !slices.Equal(st.Names(), modelOrder) {
				t.Fatalf("step %d Names = %v, want %v", step, st.Names(), modelOrder)
			}
			for _, name := range modelOrder {
				got, err := st.Get(name)
				if err != nil {
					t.Fatalf("step %d Get(%s): %v", step, name, err)
				}
				if !got.Equal(modelSecrets[name]) {
					t.Fatalf("step %d Get(%s) = %+v, want %+v", step, name, got, modelSecrets[name])
				}
			}
		}
		// Every non-recipient is refused with ErrNotRecipient.
		for _, op := range pool {
			active := slices.ContainsFunc(modelRecs, func(a operator) bool { return a.recipient.SameKey(op.recipient) })
			if !active {
				if _, err := secretstore.Open(path, op.identity); !errors.Is(err, secretstore.ErrNotRecipient) {
					t.Fatalf("step %d non-recipient %s Open err = %v, want ErrNotRecipient", step, op.recipient.Comment, err)
				}
			}
		}
	}

	for step := range 80 {
		actor := modelRecs[rng.IntN(len(modelRecs))]
		st := openWith(actor)
		op := rng.IntN(6)
		switch op {
		case 0: // put
			name := secretNames[rng.IntN(len(secretNames))]
			sec := secretstore.Secret{Value: fmt.Sprintf("val-%d-%d", step, rng.IntN(1000))}
			if rng.IntN(2) == 0 {
				sec.Generate = &secretstore.Generate{Type: "hex", Length: 8}
			}
			if err := st.Put(name, sec); err != nil {
				t.Fatalf("step %d Put: %v", step, err)
			}
			if err := st.Save(); err != nil {
				t.Fatalf("step %d Save(put): %v", step, err)
			}
			if _, exists := modelSecrets[name]; !exists {
				modelOrder = append(modelOrder, name)
			}
			modelSecrets[name] = sec
		case 1: // delete
			if len(modelOrder) == 0 {
				continue
			}
			idx := rng.IntN(len(modelOrder))
			name := modelOrder[idx]
			if err := st.Delete(name); err != nil {
				t.Fatalf("step %d Delete: %v", step, err)
			}
			if err := st.Save(); err != nil {
				t.Fatalf("step %d Save(delete): %v", step, err)
			}
			delete(modelSecrets, name)
			modelOrder = slices.Delete(modelOrder, idx, idx+1)
		case 2: // add recipient
			var candidates []operator
			for _, p := range pool {
				if !slices.ContainsFunc(modelRecs, func(a operator) bool { return a.recipient.SameKey(p.recipient) }) {
					candidates = append(candidates, p)
				}
			}
			if len(candidates) == 0 {
				continue
			}
			added := candidates[rng.IntN(len(candidates))]
			if err := st.AddRecipient(added.recipient); err != nil {
				t.Fatalf("step %d AddRecipient: %v", step, err)
			}
			if err := st.Save(); err != nil {
				t.Fatalf("step %d Save(add): %v", step, err)
			}
			modelRecs = append(modelRecs, added)
		case 3: // remove recipient
			if len(modelRecs) == 1 {
				if _, err := st.RemoveRecipient(modelRecs[0].recipient); err == nil {
					t.Fatalf("step %d RemoveRecipient removed last recipient", step)
				}
				continue
			}
			idx := rng.IntN(len(modelRecs))
			if _, err := st.RemoveRecipient(modelRecs[idx].recipient); err != nil {
				t.Fatalf("step %d RemoveRecipient: %v", step, err)
			}
			if err := st.Save(); err != nil {
				t.Fatalf("step %d Save(rm): %v", step, err)
			}
			modelRecs = slices.Delete(modelRecs, idx, idx+1)
			for name, sec := range modelSecrets {
				if sec.Generate != nil {
					sec.Rotate = true
					modelSecrets[name] = sec
				}
			}
		case 4: // replace recipient (works even at len==1)
			var candidates []operator
			for _, p := range pool {
				if !slices.ContainsFunc(modelRecs, func(a operator) bool { return a.recipient.SameKey(p.recipient) }) {
					candidates = append(candidates, p)
				}
			}
			if len(candidates) == 0 {
				continue
			}
			idx := rng.IntN(len(modelRecs))
			rep := candidates[rng.IntN(len(candidates))]
			mark := rng.IntN(2) == 0
			if _, err := st.ReplaceRecipient(modelRecs[idx].recipient, rep.recipient, mark); err != nil {
				t.Fatalf("step %d ReplaceRecipient: %v", step, err)
			}
			if err := st.Save(); err != nil {
				t.Fatalf("step %d Save(replace): %v", step, err)
			}
			modelRecs[idx] = rep
			if mark {
				for name, sec := range modelSecrets {
					if sec.Generate != nil {
						sec.Rotate = true
						modelSecrets[name] = sec
					}
				}
			}
		case 5: // rotate
			rotated, _, err := st.Rotate()
			if err != nil {
				t.Fatalf("step %d Rotate: %v", step, err)
			}
			if len(rotated) == 0 {
				continue
			}
			if err := st.Save(); err != nil {
				t.Fatalf("step %d Save(rotate): %v", step, err)
			}
			for _, name := range rotated {
				got, err := st.Get(name)
				if err != nil {
					t.Fatalf("step %d Get(rotated %s): %v", step, name, err)
				}
				modelSecrets[name] = got
			}
		}
		checkModel(step)
	}
}

func TestMultiProcessSaveContention(t *testing.T) {
	if os.Getenv("MOOSTACK_LOCK_HELPER") == "1" {
		id, err := age.ParseX25519Identity(os.Getenv("MOOSTACK_HELPER_KEY"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		storeFile := os.Getenv("MOOSTACK_HELPER_STORE")
		cacheDir := os.Getenv("MOOSTACK_HELPER_CACHE")
		name := os.Getenv("MOOSTACK_HELPER_NAME")
		readyFile := os.Getenv("MOOSTACK_HELPER_READY")
		goFile := os.Getenv("MOOSTACK_HELPER_GO")
		s, err := secretstore.Open(storeFile, id)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		s.SetCacheDir(cacheDir)
		if err := s.Put(name, secretstore.Secret{Value: name}); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		// Synchronize all workers right before Save so every worker opens the
		// exact same generation and races on the OS lock simultaneously.
		if err := os.WriteFile(readyFile, []byte("1"), 0o600); err != nil {
			os.Exit(2)
		}
		for {
			if _, err := os.Stat(goFile); err == nil {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		if err := s.Save(); err != nil {
			if errors.Is(err, secretstore.ErrChanged) {
				os.Exit(10)
			}
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		os.Exit(0)
	}

	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	realDir := t.TempDir()
	linkDir := filepath.Join(t.TempDir(), "symlink")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}
	cacheDir := filepath.Join(t.TempDir(), "cache")
	directPath := filepath.Join(realDir, "secrets.prod.enc.yaml")
	symlinkPath := filepath.Join(linkDir, "secrets.prod.enc.yaml")

	if _, err := secretstore.Init(directPath, secretstore.Recipient{Age: id.Recipient(), Comment: "ci"}); err != nil {
		t.Fatal(err)
	}

	// Run 5 rounds of 6 synchronized OS processes alternating direct and symlinked paths.
	// With real OS locking, EXACTLY 1 worker wins per round and its secret survives.
	const workers = 6
	for round := range 5 {
		barrierDir := t.TempDir()
		goFile := filepath.Join(barrierDir, "go")
		var wg sync.WaitGroup
		outcomes := make([]int, workers)
		errs := make([]string, workers)
		names := make([]string, workers)
		readyFiles := make([]string, workers)
		for i := range workers {
			names[i] = fmt.Sprintf("r%d_w%d", round, i)
			readyFiles[i] = filepath.Join(barrierDir, fmt.Sprintf("ready_%d", i))
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				target := directPath
				if idx%2 == 1 {
					target = symlinkPath
				}
				cmd := exec.Command(os.Args[0], "-test.run=^TestMultiProcessSaveContention$")
				cmd.Env = append(os.Environ(),
					"MOOSTACK_LOCK_HELPER=1",
					"MOOSTACK_HELPER_KEY="+id.String(),
					"MOOSTACK_HELPER_STORE="+target,
					"MOOSTACK_HELPER_CACHE="+cacheDir,
					"MOOSTACK_HELPER_NAME="+names[idx],
					"MOOSTACK_HELPER_READY="+readyFiles[idx],
					"MOOSTACK_HELPER_GO="+goFile,
				)
				out, err := cmd.CombinedOutput()
				if err == nil {
					outcomes[idx] = 0
					return
				}
				var exitErr *exec.ExitError
				if errors.As(err, &exitErr) {
					outcomes[idx] = exitErr.ExitCode()
					errs[idx] = string(out)
					return
				}
				outcomes[idx] = -1
				errs[idx] = err.Error()
			}(i)
		}
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			allReady := true
			for _, rf := range readyFiles {
				if _, err := os.Stat(rf); err != nil {
					allReady = false
					break
				}
			}
			if allReady {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if err := os.WriteFile(goFile, []byte("go"), 0o600); err != nil {
			t.Fatal(err)
		}
		wg.Wait()

		var wonNames []string
		for i, code := range outcomes {
			switch code {
			case 0:
				wonNames = append(wonNames, names[i])
			case 10:
			default:
				t.Fatalf("round %d worker %d unexpected exit %d: %s", round, i, code, errs[i])
			}
		}
		if len(wonNames) != 1 {
			t.Fatalf("round %d: %d workers won (%v), want exactly 1 (lock failed to serialize concurrent saves)", round, len(wonNames), wonNames)
		}
		reopened, err := secretstore.Open(directPath, id)
		if err != nil {
			t.Fatalf("round %d Open after contention: %v", round, err)
		}
		for _, wn := range wonNames {
			got, err := reopened.Get(wn)
			if err != nil || got.Value != wn {
				t.Fatalf("round %d winning secret %s missing/corrupt: %+v, %v", round, wn, got, err)
			}
		}
	}
}

func makeLargeStore(tb testing.TB, numSecrets, numRecipients int) (string, age.Identity, string) {
	tb.Helper()
	var recs []secretstore.Recipient
	var firstID age.Identity
	for i := range numRecipients {
		id, err := age.GenerateX25519Identity()
		if err != nil {
			tb.Fatal(err)
		}
		if i == 0 {
			firstID = id
		}
		recs = append(recs, secretstore.Recipient{Age: id.Recipient(), Comment: fmt.Sprintf("rec-%02d", i)})
	}
	cacheDir := filepath.Join(tb.TempDir(), "cache")
	path := filepath.Join(tb.TempDir(), "large.enc.yaml")
	s, err := secretstore.Init(path, recs...)
	if err != nil {
		tb.Fatal(err)
	}
	s.SetCacheDir(cacheDir)
	for i := range numSecrets {
		if err := s.Put(fmt.Sprintf("SECRET_%03d", i), secretstore.Secret{
			Value:    fmt.Sprintf("value-%03d-payload", i),
			Generate: &secretstore.Generate{Type: "password", Length: 32},
		}); err != nil {
			tb.Fatal(err)
		}
	}
	if err := s.Save(); err != nil {
		tb.Fatal(err)
	}
	return path, firstID, cacheDir
}

func TestInspect200Secrets25RecipientsZeroDecrypt(t *testing.T) {
	path, _, _ := makeLargeStore(t, 200, 25)
	f := readStoreFile(t, path)
	f.DataKey = "-----BEGIN AGE ENCRYPTED FILE-----\nundecryptable\n-----END AGE ENCRYPTED FILE-----\n"
	writeStoreFile(t, path, f)

	meta, err := secretstore.Inspect(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(meta.Secrets) != 200 || len(meta.Recipients) != 25 {
		t.Errorf("got %d secrets, %d recipients; want 200, 25", len(meta.Secrets), len(meta.Recipients))
	}
}

func BenchmarkInspect200Secrets25Recipients(b *testing.B) {
	path, _, _ := makeLargeStore(b, 200, 25)
	b.ResetTimer()
	for b.Loop() {
		if _, err := secretstore.Inspect(path); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkOpen200Secrets25Recipients(b *testing.B) {
	path, id, _ := makeLargeStore(b, 200, 25)
	b.ResetTimer()
	for b.Loop() {
		s, err := secretstore.Open(path, id)
		if err != nil {
			b.Fatal(err)
		}
		for _, name := range s.Names() {
			if _, err := s.Get(name); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkPut1MiBValue(b *testing.B) {
	id, err := age.GenerateX25519Identity()
	if err != nil {
		b.Fatal(err)
	}
	cacheDir := filepath.Join(b.TempDir(), "cache")
	path := filepath.Join(b.TempDir(), "big.enc.yaml")
	s, err := secretstore.Init(path, secretstore.Recipient{Age: id.Recipient(), Comment: "ci"})
	if err != nil {
		b.Fatal(err)
	}
	s.SetCacheDir(cacheDir)
	payload := strings.Repeat("A", 1<<20)
	b.ResetTimer()
	for b.Loop() {
		if err := s.Put("BIG", secretstore.Secret{Value: payload}); err != nil {
			b.Fatal(err)
		}
		if err := s.Save(); err != nil {
			b.Fatal(err)
		}
	}
}
