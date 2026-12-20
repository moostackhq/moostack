package cluster

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

func marshalSSHHostKey(key ssh.PublicKey) string {
	if key == nil {
		return ""
	}
	return strings.TrimSpace(string(ssh.MarshalAuthorizedKey(key)))
}

func (r *Reconciler) addWorkerViaServer(
	ctx context.Context,
	tell func(Event),
	orch Orchestrator,
	srv NodeLifecycleClient,
	workerConn Host,
	node Node,
	preflight model.Node,
	versions ResolvedVersions,
) error {
	hostKey := marshalSSHHostKey(node.HostKey)
	var privStr string
	if preflight.PrivateAddress.IsValid() {
		privStr = preflight.PrivateAddress.String()
	}

	var mu sync.Mutex
	activeStep := StepInstallEngine
	hasActive := true
	waitingStarted := false
	uninstallingStarted := false
	emit(tell, Event{Kind: EventStepStart, Step: StepInstallEngine, Subject: node.Name, EngineType: versions.Engine.Type, ControlPlane: false})

	tok, err := srv.CreateJoinToken(ctx, node.Name, privStr, node.Target, hostKey)
	if err != nil {
		emit(tell, Event{Kind: EventStepFail, Step: StepInstallEngine, Err: err})
		return fmt.Errorf("requesting join bundle for %s: %w", node.Name, err)
	}

	if err := srv.PrepareNodeJoin(ctx, tok.ID, tok.JoinSecret, preflight, node.Target, hostKey); err != nil {
		undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
		defer cancel()
		if ferr := srv.FailNodeJoin(undo, tok.ID, tok.JoinSecret, err.Error()); ferr != nil {
			err = errors.Join(err, fmt.Errorf("rolling back join token: %w", ferr))
		}
		emit(tell, Event{Kind: EventStepFail, Step: StepInstallEngine, Err: err})
		return fmt.Errorf("preparing %s join: %w", node.Name, err)
	}

	onOrch := func(p orchestrator.Progress) {
		mu.Lock()
		defer mu.Unlock()
		if p.Item != "" || p.State != "" {
			emit(tell, Event{
				Kind:     EventOrchProgress,
				Step:     activeStep,
				OrchStep: p.Step,
				Subject:  node.Name,
				Item:     p.Item,
				State:    p.State,
				Outcome:  p.Outcome,
			})
			return
		}
		switch p.Step {
		case orchestrator.Installing:
			if hasActive && activeStep == StepInstallEngine {
				return
			}
			if hasActive {
				emit(tell, Event{Kind: EventStepDone, Step: activeStep})
			}
			activeStep = StepInstallEngine
			hasActive = true
			emit(tell, Event{Kind: EventStepStart, Step: StepInstallEngine, Subject: node.Name, EngineType: versions.Engine.Type, ControlPlane: false})
		case orchestrator.Starting:
		case orchestrator.WaitingForNode:
			if hasActive && activeStep == StepWaitNodeReady {
				return
			}
			if hasActive {
				emit(tell, Event{Kind: EventStepDone, Step: activeStep})
			}
			activeStep = StepWaitNodeReady
			hasActive = true
			waitingStarted = true
			emit(tell, Event{Kind: EventStepStart, Step: StepWaitNodeReady, Subject: node.Name, Label: "Waiting for " + node.Name + " to be Ready"})
		case orchestrator.Uninstalling:
			if hasActive {
				emit(tell, Event{Kind: EventStepFail, Step: activeStep})
			}
			activeStep = StepUninstallNode
			hasActive = true
			uninstallingStarted = true
			emit(tell, Event{Kind: EventStepStart, Step: StepUninstallNode, Label: "Uninstalling"})
		}
	}

	if err := orch.JoinNode(ctx, workerConn, preflight, tok.Bundle, onOrch); err != nil {
		undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
		defer cancel()
		if ferr := srv.FailNodeJoin(undo, tok.ID, tok.JoinSecret, err.Error()); ferr != nil {
			err = errors.Join(err, fmt.Errorf("rolling back join token: %w", ferr))
		}
		if hasActive && !uninstallingStarted {
			emit(tell, Event{Kind: EventStepFail, Step: activeStep, Err: err})
		} else if uninstallingStarted {
			if strings.Contains(err.Error(), "uninstalling from") {
				emit(tell, Event{Kind: EventStepFail, Step: activeStep, Err: err})
			} else {
				emit(tell, Event{Kind: EventStepDone, Step: activeStep})
			}
		}
		return err
	}
	if hasActive && !waitingStarted {
		emit(tell, Event{Kind: EventStepDone, Step: activeStep})
		emit(tell, Event{Kind: EventStepStart, Step: StepWaitNodeReady, Subject: node.Name, Label: "Waiting for " + node.Name + " to be Ready"})
	} else if !hasActive {
		emit(tell, Event{Kind: EventStepStart, Step: StepWaitNodeReady, Subject: node.Name, Label: "Waiting for " + node.Name + " to be Ready"})
	}
	if err := srv.CompleteNodeJoin(ctx, tok.ID, tok.JoinSecret, func(p orchestrator.Progress) {
		if p.Item != "" || p.State != "" {
			emit(tell, Event{
				Kind:     EventOrchProgress,
				Step:     StepWaitNodeReady,
				OrchStep: p.Step,
				Subject:  node.Name,
				Item:     p.Item,
				State:    p.State,
				Outcome:  p.Outcome,
			})
		}
	}); err != nil {
		undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
		defer cancel()
		if ov, oerr := srv.NodesOverview(undo); oerr == nil {
			for _, sn := range ov.Nodes {
				if sn.Name == node.Name && sn.Managed && sn.Status == "active" {
					emit(tell, Event{Kind: EventStepDone, Step: StepWaitNodeReady})
					return nil
				}
			}
		}
		emit(tell, Event{Kind: EventStepFail, Step: StepWaitNodeReady, Err: err})
		emit(tell, Event{Kind: EventStepStart, Step: StepUninstallNode, Label: "Uninstalling"})
		uerr := orch.Uninstall(undo, workerConn, preflight)
		if uerr != nil {
			err = errors.Join(err, fmt.Errorf("uninstalling from %s: %w", node.Name, uerr))
		}
		if ferr := srv.FailNodeJoin(undo, tok.ID, tok.JoinSecret, err.Error()); ferr != nil {
			err = errors.Join(err, fmt.Errorf("rolling back join token: %w", ferr))
		}
		if uerr != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepUninstallNode, Err: uerr})
		} else {
			emit(tell, Event{Kind: EventStepDone, Step: StepUninstallNode})
		}
		return err
	}
	emit(tell, Event{Kind: EventStepDone, Step: StepWaitNodeReady})
	return nil
}

func (r *Reconciler) removeWorkerViaServer(
	ctx context.Context,
	tell func(Event),
	orch Orchestrator,
	srv NodeLifecycleClient,
	rm PlannedNodeRemove,
	workerConn Host,
	unreachable bool,
	loseVolumes bool,
) (error, orchestrator.Step, bool) {
	overview, err := srv.NodesOverview(ctx)
	if err != nil {
		return fmt.Errorf("reading cluster nodes: %w", err), 0, false
	}
	var srvNode *ServerNodeInfo
	for i := range overview.Nodes {
		if overview.Nodes[i].Name == rm.Name {
			srvNode = &overview.Nodes[i]
			break
		}
	}

	var extraConn Host
	if workerConn == nil && !unreachable && srvNode != nil && srvNode.Target != "" {
		if srvNode.HostKey == "" {
			return fmt.Errorf("node %s has an SSH target (%s) in server state without a pinned host key; pass --unreachable to remove without SSH", rm.Name, srvNode.Target), 0, false
		}
		pinned, _, _, _, perr := ssh.ParseAuthorizedKey([]byte(srvNode.HostKey))
		if perr != nil {
			return fmt.Errorf("node %s has an invalid pinned SSH host key in server state: %w; pass --unreachable to remove without SSH", rm.Name, perr), 0, false
		}
		emit(tell, Event{Kind: EventStepStart, Step: StepConnect, Label: "Connecting to " + srvNode.Target})
		conn, _, derr := r.deps.Hosts.Dial(ctx, srvNode.Target, pinned)
		if derr != nil {
			emit(tell, Event{Kind: EventStepFail, Step: StepConnect, Err: derr})
			return fmt.Errorf("connecting to %s: %w; pass --unreachable to remove without SSH", srvNode.Target, derr), 0, false
		}
		emit(tell, Event{Kind: EventStepDone, Step: StepConnect})
		workerConn = conn
		extraConn = conn
		defer extraConn.Close()
	}

	var (
		last             orchestrator.Step
		sshUninstalled   bool
		stoppedManagedUI bool
		uiRunningRefusal error
	)
	err = r.runOrchStage(tell, StepRemoveNode, func(p func(orchestrator.Progress)) error {
		track := func(prog orchestrator.Progress) {
			if prog.Item == "" && prog.State == "" && prog.Outcome == orchestrator.Waiting {
				last = prog.Step
			}
			p(prog)
		}

		wasManaged := srvNode != nil && srvNode.Managed
		alreadyDrained := srvNode != nil && srvNode.Status == "pending-uninstall"
		if rm.OnCluster && !unreachable && !alreadyDrained {
			if derr := srv.DrainNode(ctx, rm.Name, overview.ClusterRevision, loseVolumes, track); derr != nil {
				return derr
			}
			refreshed, rerr := srv.NodesOverview(ctx)
			if rerr != nil {
				return fmt.Errorf("refreshing cluster state after draining %s: %w", rm.Name, rerr)
			}
			overview = refreshed
			srvNode = nil
			for i := range overview.Nodes {
				if overview.Nodes[i].Name == rm.Name {
					srvNode = &overview.Nodes[i]
					break
				}
			}
		}

		if workerConn != nil {
			track(orchestrator.Progress{Step: orchestrator.Uninstalling})
			if uerr := orch.Uninstall(ctx, workerConn, model.Node{Name: rm.Name}); uerr != nil {
				if strings.HasPrefix(uerr.Error(), "uninstalling from ") {
					return uerr
				}
				return fmt.Errorf("uninstalling from %s: %w", rm.Name, uerr)
			}
			sshUninstalled = true
		} else if rm.OnCluster && !unreachable && wasManaged && srvNode != nil && srvNode.Readiness == model.NodeReady {
			uiRunningRefusal = fmt.Errorf("%s has no SSH target and is still running; run %q on the host and wait for it to stop, or pass --unreachable", rm.Name, overview.UninstallCommand)
			return nil
		} else if wasManaged && srvNode != nil && srvNode.Readiness != model.NodeReady {
			stoppedManagedUI = true
		}

		isStrayUnmanaged := !rm.InDir && !wasManaged
		force := unreachable || !rm.OnCluster || isStrayUnmanaged || (rm.InDir && workerConn == nil && !sshUninstalled && (srvNode == nil || srvNode.Readiness != model.NodeReady))
		if !rm.OnCluster && srvNode == nil {
			return nil
		}
		return srv.RemoveNode(ctx, rm.Name, overview.ClusterRevision, force, sshUninstalled, loseVolumes, track)
	}, rm.Name)
	if err != nil {
		return err, last, false
	}
	if uiRunningRefusal != nil {
		return uiRunningRefusal, last, false
	}
	return nil, last, sshUninstalled || stoppedManagedUI
}
