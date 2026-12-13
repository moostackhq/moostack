package secretstore

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"filippo.io/age"
)

func TestSaveCrashPoints(t *testing.T) {
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	rec := Recipient{Age: id.Recipient(), Comment: "crash-test"}
	steps := []string{"before-write", "after-write", "after-sync", "before-rename", "after-rename"}

	for _, step := range steps {
		t.Run(step, func(t *testing.T) {
			dir := t.TempDir()
			cacheDir := filepath.Join(t.TempDir(), "cache")
			path := filepath.Join(dir, "secrets.prod.enc.yaml")
			s, err := Init(path, rec)
			if err != nil {
				t.Fatal(err)
			}
			s.SetCacheDir(cacheDir)
			if err := s.Put("K", Secret{Value: "old"}); err != nil {
				t.Fatal(err)
			}
			if err := s.Save(); err != nil {
				t.Fatal(err)
			}

			s2, err := Open(path, id)
			if err != nil {
				t.Fatal(err)
			}
			s2.SetCacheDir(cacheDir)
			if err := s2.Put("K", Secret{Value: "new"}); err != nil {
				t.Fatal(err)
			}
			injected := errors.New("simulated crash at " + step)
			s2.fault = func(current string) error {
				if current == step {
					return injected
				}
				return nil
			}
			err = s2.Save()
			if !errors.Is(err, injected) {
				t.Fatalf("Save err = %v, want %v", err, injected)
			}

			// Directory holds no leftover temporary files.
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 || entries[0].Name() != "secrets.prod.enc.yaml" {
				t.Fatalf("dir entries after crash at %s: %v", step, entries)
			}

			// Store on disk is cleanly either old or new, never torn.
			reopened, err := Open(path, id)
			if err != nil {
				t.Fatalf("Open after crash at %s: %v", step, err)
			}
			reopened.SetCacheDir(cacheDir)
			got, err := reopened.Get("K")
			if err != nil {
				t.Fatalf("Get after crash at %s: %v", step, err)
			}
			want := "old"
			if step == "after-rename" {
				want = "new"
			}
			if got.Value != want {
				t.Errorf("value after crash at %s = %q, want %q", step, got.Value, want)
			}

			// Recovery save succeeds cleanly.
			if err := reopened.Put("K", Secret{Value: "recovered"}); err != nil {
				t.Fatal(err)
			}
			if err := reopened.Save(); err != nil {
				t.Fatalf("recovery Save after crash at %s: %v", step, err)
			}
			final, err := Open(path, id)
			if err != nil {
				t.Fatal(err)
			}
			if v, err := final.Get("K"); err != nil || v.Value != "recovered" {
				t.Errorf("final K = %+v, %v; want recovered", v, err)
			}
		})
	}
}
