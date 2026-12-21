package faulttest_test

import (
	"errors"
	"slices"
	"sync"
	"testing"

	"pgregory.net/rapid"

	"github.com/moostackhq/moostack/internal/faulttest"
)

func TestEveryStepFaultsEachStepInOrder(t *testing.T) {
	t.Parallel()

	var (
		mu      sync.Mutex
		faulted []string
	)

	faulttest.EveryStep(t, func(t *testing.T, inj *faulttest.Injector) {
		steps := []string{"lock", "external.write", "store.commit"}
		var hit string
		for _, s := range steps {
			if err := inj.Step(s); err != nil {
				if !errors.Is(err, faulttest.ErrInjected) {
					t.Fatalf("Step(%q) error = %v, want ErrInjected", s, err)
				}
				hit = s
				break
			}
		}
		if inj.Target() == 0 {
			if hit != "" {
				t.Fatalf("baseline hit unexpected fault at %q", hit)
			}
			return
		}
		if hit == "" {
			t.Fatalf("target %d produced no fault", inj.Target())
		}
		mu.Lock()
		faulted = append(faulted, hit)
		mu.Unlock()
	})

	want := []string{"lock", "external.write", "store.commit"}
	if !slices.Equal(faulted, want) {
		t.Fatalf("faulted steps = %v, want %v", faulted, want)
	}
}

func TestEveryStepAndCompoundExercisesRollbackFailure(t *testing.T) {
	t.Parallel()

	var (
		mu              sync.Mutex
		singleCleaned   int
		compoundCleaned int
	)

	faulttest.EveryStepAndCompound(t, func(t *testing.T, inj *faulttest.Injector) {
		if err := inj.Step("write_a"); err != nil {
			if inj.Step("rollback_a") == nil {
				mu.Lock()
				singleCleaned++
				mu.Unlock()
			} else {
				mu.Lock()
				compoundCleaned++
				mu.Unlock()
			}
			return
		}
		if err := inj.Step("write_b"); err != nil {
			if inj.Step("rollback_b") == nil {
				mu.Lock()
				singleCleaned++
				mu.Unlock()
			} else {
				mu.Lock()
				compoundCleaned++
				mu.Unlock()
			}
		}
	})

	if singleCleaned != 2 {
		t.Fatalf("single mode rollback successes = %d, want 2", singleCleaned)
	}
	if compoundCleaned != 2 {
		t.Fatalf("compound mode rollback failures = %d, want 2", compoundCleaned)
	}
}

func TestInjectorModesProperty(t *testing.T) {
	t.Parallel()

	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 20).Draw(t, "steps")
		target := rapid.IntRange(0, n).Draw(t, "target")
		persistent := rapid.Bool().Draw(t, "persistent")
		mode := faulttest.Single
		if persistent {
			mode = faulttest.Persistent
		}

		inj := faulttest.New(target, mode)
		customErr := errors.New("custom boom")
		for i := 1; i <= n; i++ {
			err := inj.StepErr("s", customErr)
			wantErr := target > 0 && (i == target || (persistent && i >= target))
			if wantErr && !errors.Is(err, customErr) {
				t.Fatalf("step %d/%d (target=%d persistent=%v): err = %v, want customErr", i, n, target, persistent, err)
			}
			if !wantErr && err != nil {
				t.Fatalf("step %d/%d (target=%d persistent=%v): unexpected err %v", i, n, target, persistent, err)
			}
		}
		if inj.Triggered() != (target > 0) {
			t.Fatalf("Triggered = %v, want %v", inj.Triggered(), target > 0)
		}
		if len(inj.Steps()) != n {
			t.Fatalf("len(Steps) = %d, want %d", len(inj.Steps()), n)
		}
	})
}

func TestInjectorConcurrentSafety(t *testing.T) {
	t.Parallel()

	inj := faulttest.New(5, faulttest.Persistent)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 4 {
				_ = inj.Step("concurrent")
			}
		}()
	}
	wg.Wait()
	if !inj.Triggered() {
		t.Fatal("expected Triggered() to be true")
	}
	if got := len(inj.Steps()); got != 32 {
		t.Fatalf("len(Steps) = %d, want 32", got)
	}
}
