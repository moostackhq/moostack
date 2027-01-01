// Package faulttest provides deterministic step-level fault injection for tests.
package faulttest

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
)

// ErrInjected is the default error returned by Injector.Step when a fault fires.
var ErrInjected = errors.New("injected fault")

// Mode controls whether a fault fires once or persists for all later steps.
type Mode int

const (
	// Single fails only the target step.
	Single Mode = iota
	// Persistent fails the target step and every subsequent step in the run.
	Persistent
)

// Injector tracks step calls in one run and returns an error at its target step.
type Injector struct {
	mu          sync.Mutex
	target      int
	mode        Mode
	count       int
	steps       []string
	triggered   bool
	triggeredAt string
}

// New creates an Injector targeting the 1-based step target under mode.
// A target of 0 records steps without injecting a fault.
func New(target int, mode Mode) *Injector {
	return &Injector{
		target: target,
		mode:   mode,
	}
}

// Step records name and returns ErrInjected when the call hits the target step.
func (inj *Injector) Step(name string) error {
	return inj.StepErr(name, ErrInjected)
}

// StepErr records name and returns err when the call hits the target step.
// A nil err defaults to ErrInjected.
func (inj *Injector) StepErr(name string, err error) error {
	if inj == nil {
		return nil
	}
	if err == nil {
		err = ErrInjected
	}
	inj.mu.Lock()
	defer inj.mu.Unlock()

	inj.count++
	inj.steps = append(inj.steps, name)
	if inj.target <= 0 {
		return nil
	}
	fire := inj.count == inj.target || (inj.mode == Persistent && inj.count >= inj.target)
	if !fire {
		return nil
	}
	if !inj.triggered {
		inj.triggered = true
		inj.triggeredAt = name
	}
	return err
}

// Target returns the 1-based target step, or 0 for a baseline run.
func (inj *Injector) Target() int {
	inj.mu.Lock()
	defer inj.mu.Unlock()
	return inj.target
}

// Mode returns the injector's fault mode.
func (inj *Injector) Mode() Mode {
	inj.mu.Lock()
	defer inj.mu.Unlock()
	return inj.mode
}

// Triggered reports whether the injector returned a fault in this run.
func (inj *Injector) Triggered() bool {
	inj.mu.Lock()
	defer inj.mu.Unlock()
	return inj.triggered
}

// TriggeredStep returns the name of the first step that fired a fault.
func (inj *Injector) TriggeredStep() string {
	inj.mu.Lock()
	defer inj.mu.Unlock()
	return inj.triggeredAt
}

// Steps returns the recorded step names in call order.
func (inj *Injector) Steps() []string {
	inj.mu.Lock()
	defer inj.mu.Unlock()
	return slices.Clone(inj.steps)
}

// EveryStep runs a baseline pass to discover all steps recorded via inj.Step,
// then runs a subtest injecting a single fault at each step 1..N.
func EveryStep(t *testing.T, run func(t *testing.T, inj *Injector)) {
	t.Helper()
	steps := discoverSteps(t, run)
	for i, name := range steps {
		stepNum := i + 1
		sub := fmt.Sprintf("step_%d_%s", stepNum, sanitizeSubtestName(name))
		t.Run(sub, func(t *testing.T) {
			inj := New(stepNum, Single)
			run(t, inj)
			if !inj.Triggered() {
				t.Fatalf("faulttest: step %d (%s) was not reached", stepNum, name)
			}
		})
	}
}

// EveryStepAndCompound runs a baseline pass to discover all steps recorded via
// inj.Step, then runs both a single-step fault and a persistent (compound) fault
// starting at each step 1..N.
func EveryStepAndCompound(t *testing.T, run func(t *testing.T, inj *Injector)) {
	t.Helper()
	steps := discoverSteps(t, run)
	for i, name := range steps {
		stepNum := i + 1
		label := fmt.Sprintf("step_%d_%s", stepNum, sanitizeSubtestName(name))
		t.Run("single/"+label, func(t *testing.T) {
			inj := New(stepNum, Single)
			run(t, inj)
			if !inj.Triggered() {
				t.Fatalf("faulttest: single fault at step %d (%s) was not reached", stepNum, name)
			}
		})
		t.Run("compound/"+label, func(t *testing.T) {
			inj := New(stepNum, Persistent)
			run(t, inj)
			if !inj.Triggered() {
				t.Fatalf("faulttest: compound fault at step %d (%s) was not reached", stepNum, name)
			}
		})
	}
}

func discoverSteps(t *testing.T, run func(t *testing.T, inj *Injector)) []string {
	t.Helper()
	var steps []string
	t.Run("baseline", func(t *testing.T) {
		inj := New(0, Single)
		run(t, inj)
		steps = inj.Steps()
		if len(steps) == 0 {
			t.Fatal("faulttest: baseline run recorded zero steps")
		}
	})
	return steps
}

func sanitizeSubtestName(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return "unnamed"
	}
	var b strings.Builder
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}
