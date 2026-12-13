package secretstore

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestAppendKeyFileCrashPoints(t *testing.T) {
	k1, err := GenerateAgeKey("existing")
	if err != nil {
		t.Fatal(err)
	}
	k2, err := GenerateAgeKey("appended")
	if err != nil {
		t.Fatal(err)
	}
	steps := []string{"after-mkdir", "before-write", "after-write", "after-sync", "before-rename", "after-rename"}

	for _, step := range steps {
		t.Run("existing/"+step, func(t *testing.T) {
			cfg := t.TempDir()
			keysPath, err := DefaultKeysFile(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := AppendKeyFile(keysPath, k1.FormatBlock()); err != nil {
				t.Fatal(err)
			}
			injected := errors.New("crash at " + step)
			err = appendKeyFile(keysPath, k2.FormatBlock(), func(current string) error {
				if current == step {
					return injected
				}
				return nil
			})
			if !errors.Is(err, injected) {
				t.Fatalf("err = %v, want %v", err, injected)
			}
			data, err := os.ReadFile(keysPath)
			if err != nil {
				t.Fatal(err)
			}
			ids, err := ParseAgeIdentities(data)
			if err != nil {
				t.Fatalf("corrupt keys.txt after crash at %s: %v", step, err)
			}
			wantCount := 1
			if step == "after-rename" {
				wantCount = 2
			}
			if len(ids) != wantCount {
				t.Errorf("identities after crash at %s = %d, want %d", step, len(ids), wantCount)
			}
			entries, _ := os.ReadDir(filepath.Dir(keysPath))
			for _, e := range entries {
				if e.Name() != "keys.txt" && e.Name() != "keys.txt.lock" {
					t.Errorf("leftover temp file after crash at %s: %s", step, e.Name())
				}
			}
		})
	}

	for _, step := range steps {
		t.Run("fresh/"+step, func(t *testing.T) {
			cfg := t.TempDir()
			keysPath, err := DefaultKeysFile(cfg)
			if err != nil {
				t.Fatal(err)
			}
			injected := errors.New("crash at " + step)
			err = appendKeyFile(keysPath, k1.FormatBlock(), func(current string) error {
				if current == step {
					return injected
				}
				return nil
			})
			if !errors.Is(err, injected) {
				t.Fatalf("err = %v, want %v", err, injected)
			}
			if step == "after-rename" {
				data, err := os.ReadFile(keysPath)
				if err != nil {
					t.Fatalf("fresh keys.txt missing after rename: %v", err)
				}
				if ids, err := ParseAgeIdentities(data); err != nil || len(ids) != 1 {
					t.Fatalf("fresh keys.txt invalid after rename: ids=%d err=%v", len(ids), err)
				}
			} else if _, err := os.Stat(keysPath); !os.IsNotExist(err) {
				t.Errorf("fresh keys.txt exists after crash at %s: %v", step, err)
			}
			// Retry succeeds cleanly.
			if err := AppendKeyFile(keysPath, k2.FormatBlock()); err != nil {
				t.Fatalf("retry after crash at %s: %v", step, err)
			}
			entries, _ := os.ReadDir(filepath.Dir(keysPath))
			for _, e := range entries {
				if e.Name() != "keys.txt" && e.Name() != "keys.txt.lock" {
					t.Errorf("leftover temp file after fresh crash+retry at %s: %s", step, e.Name())
				}
			}
		})
	}
}
