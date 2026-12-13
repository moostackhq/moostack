package orchestrator

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
)

type ExecOptions struct {
	Container string
	Instance  string
	Command   []string
	Stdin     io.Reader
	Stdout    io.Writer
	Stderr    io.Writer
	TTY       bool
	Resize    <-chan TerminalSize
	Ready     func() error
}

type ExecReplica struct {
	Instance    string
	Container   string
	Running     bool
	Ready       bool
	Terminating bool
	Cron        bool
	Started     time.Time
}

var ErrNoContainers = errors.New("the app has no containers")

type NoRunningReplicasError struct {
	Container string
}

func (e *NoRunningReplicasError) Error() string {
	return fmt.Sprintf("%s has no running replicas", e.Container)
}

func (e *NoRunningReplicasError) Unwrap() error {
	return ErrNoReplicas
}

type AmbiguousContainerError struct {
	Containers []string
}

func (e *AmbiguousContainerError) Error() string {
	return fmt.Sprintf("multiple containers: %s", strings.Join(e.Containers, ", "))
}

type UnknownContainerError struct {
	Container  string
	Containers []string
}

func (e *UnknownContainerError) Error() string {
	return fmt.Sprintf("no container %s (has %s)", e.Container, strings.Join(e.Containers, ", "))
}

type InstanceErrorReason int

const (
	InstanceNotFound InstanceErrorReason = iota
	InstanceIsCron
	InstanceTerminating
	InstanceNotRunning
	InstanceContainerMismatch
)

type InstanceError struct {
	Instance        string
	Container       string
	ActualContainer string
	Reason          InstanceErrorReason
}

func (e *InstanceError) Error() string {
	switch e.Reason {
	case InstanceNotFound:
		return fmt.Sprintf("no instance %s", e.Instance)
	case InstanceIsCron:
		return fmt.Sprintf("instance %s belongs to a cron job", e.Instance)
	case InstanceTerminating:
		return fmt.Sprintf("instance %s is stopping", e.Instance)
	case InstanceNotRunning:
		return fmt.Sprintf("instance %s is not running", e.Instance)
	case InstanceContainerMismatch:
		return fmt.Sprintf("instance %s runs container %s, not %s", e.Instance, e.ActualContainer, e.Container)
	default:
		return fmt.Sprintf("instance %s cannot be targeted", e.Instance)
	}
}

func SelectExecTarget(deployedContainers []string, replicas []ExecReplica, wantContainer, wantInstance string) (ExecReplica, error) {
	if wantInstance != "" {
		var matches []ExecReplica
		for _, r := range replicas {
			if r.Instance == wantInstance {
				matches = append(matches, r)
			}
		}
		if len(matches) == 0 {
			return ExecReplica{}, &InstanceError{Instance: wantInstance, Reason: InstanceNotFound}
		}
		for _, r := range matches {
			if r.Cron {
				return ExecReplica{}, &InstanceError{Instance: wantInstance, Reason: InstanceIsCron}
			}
		}
		chosen := matches[0]
		if wantContainer != "" {
			found := false
			for _, r := range matches {
				if r.Container == wantContainer {
					chosen = r
					found = true
					break
				}
			}
			if !found {
				return ExecReplica{}, &InstanceError{
					Instance:        wantInstance,
					Container:       wantContainer,
					ActualContainer: chosen.Container,
					Reason:          InstanceContainerMismatch,
				}
			}
		}
		if chosen.Terminating {
			return ExecReplica{}, &InstanceError{Instance: wantInstance, Reason: InstanceTerminating}
		}
		if !chosen.Running {
			return ExecReplica{}, &InstanceError{Instance: wantInstance, Reason: InstanceNotRunning}
		}
		return chosen, nil
	}

	deployed := uniqueSorted(deployedContainers)
	if len(deployed) == 0 {
		return ExecReplica{}, ErrNoContainers
	}
	target := wantContainer
	if target == "" {
		if len(deployed) > 1 {
			return ExecReplica{}, &AmbiguousContainerError{Containers: deployed}
		}
		target = deployed[0]
	} else if !slices.Contains(deployed, target) {
		return ExecReplica{}, &UnknownContainerError{Container: target, Containers: deployed}
	}

	var eligible []ExecReplica
	for _, r := range replicas {
		if !r.Cron && !r.Terminating && r.Running && r.Container == target {
			eligible = append(eligible, r)
		}
	}
	if len(eligible) == 0 {
		return ExecReplica{}, &NoRunningReplicasError{Container: target}
	}
	slices.SortFunc(eligible, func(a, b ExecReplica) int {
		if a.Ready != b.Ready {
			if a.Ready {
				return -1
			}
			return 1
		}
		if !a.Started.Equal(b.Started) {
			if a.Started.After(b.Started) {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.Instance, b.Instance)
	})
	return eligible[0], nil
}

func uniqueSorted(in []string) []string {
	var out []string
	for _, s := range in {
		if s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	slices.Sort(out)
	return out
}
