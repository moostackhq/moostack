package cli

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/urfave/cli/v3"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/apiclient"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/dnslookup"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/hostkeys"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/secretstore"
	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/sshclient"
	"github.com/moostackhq/moostack/internal/store"
	"github.com/moostackhq/moostack/internal/terminal"
	"github.com/moostackhq/moostack/internal/tui"
)

func newClusterReconciler(env Env, secretStore cluster.SecretStore) (*cluster.Reconciler, error) {
	clearedGen := &sync.Map{}
	deps := cluster.Deps{
		Orchestrator: clusterOrchestratorFactory(env),
		Hosts:        cliHostDialer{env: env},
		HostKeys:     cliHostKeyStore{env: env},
		Operations:   cliOperationStore{env: env, clearedGen: clearedGen},
		Secrets:      secretStore,
		Registry:     cliClusterRegistry{base: cluster.DefaultRegistry(), clearedGen: clearedGen},
		NodeServer:   clusterNodeServerFactory(env),
		Build: cluster.BuildConfig{
			Info:          env.buildInfo(),
			ReleaseURL:    env.Release,
			ReleaseURLSet: env.ReleaseSet,
		},
	}
	if env.Lookup != nil {
		deps.DNS = cliDNSResolver{env: env}
	}
	return cluster.New(deps)
}

func clusterNodeServerFactory(env Env) cluster.NodeServerFactory {
	return func(ctx context.Context, cpHost cluster.Host, cpNode cluster.Node, cl clusterdir.Cluster, orch cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
		ch, ok := cpHost.(cliClusterHost)
		if !ok {
			return nil, func() {}, errors.New("unexpected control-plane host adapter")
		}
		fullOrch, ok := orch.(orchestrator.Orchestrator)
		if !ok {
			return nil, func() {}, errors.New("unexpected orchestrator adapter")
		}
		client, cleanup, err := sshAPIClient(ctx, env, cl, cpNode, ch.r, fullOrch)
		if err != nil {
			return nil, func() {}, err
		}
		return &cliClusterNodeClient{client: client, cpConn: ch.r, env: env}, cleanup, nil
	}
}

type cliClusterNodeClient struct {
	client *apiclient.Client
	cpConn remote
	env    Env
}

var (
	_ cluster.NodeLifecycleClient = (*cliClusterNodeClient)(nil)
	_ cluster.UpgradeLockClient   = (*cliClusterNodeClient)(nil)
)

func (c *cliClusterNodeClient) AcquireClusterLock(ctx context.Context, kind string) (cluster.ClusterLockHandle, error) {
	lock, err := c.client.AcquireClusterLock(ctx, kind)
	if err != nil {
		if ctx.Err() != nil {
			return cluster.ClusterLockHandle{}, context.Cause(ctx)
		}
		if se, ok := errors.AsType[*apiclient.StatusError](err); ok && se.StatusCode == 404 {
			return cluster.ClusterLockHandle{}, cluster.ErrServerConfigUnsupported
		}
		return cluster.ClusterLockHandle{}, mapNodeAPIError("", err)
	}
	return cluster.ClusterLockHandle{
		Lost: lock.Lost(),
		Confirm: func(confirmCtx context.Context) error {
			err := lock.Confirm(confirmCtx)
			if err != nil {
				return mapNodeAPIError("", err)
			}
			return nil
		},
		Release: lock.Release,
		Close:   lock.Close,
	}, nil
}

func pendingJoinsFromSnapshot(in []server.PendingJoinSnapshot) []cluster.ServerPendingJoin {
	if len(in) == 0 {
		return nil
	}
	out := make([]cluster.ServerPendingJoin, 0, len(in))
	for _, p := range in {
		out = append(out, cluster.ServerPendingJoin{
			ID:              p.ID,
			NodeName:        p.NodeName,
			PrivateAddress:  p.PrivateAddress,
			Target:          p.Target,
			Status:          p.Status,
			Error:           p.Error,
			BundleFetchedAt: p.BundleFetchedAt,
			ExpiresAt:       p.ExpiresAt,
			RevokedAt:       p.RevokedAt,
		})
	}
	return out
}

func (c *cliClusterNodeClient) ClusterSnapshot(ctx context.Context) (cluster.State, bool, error) {
	snap, err := c.client.ClusterStateSnapshot(ctx)
	if err != nil {
		if se, ok := errors.AsType[*apiclient.StatusError](err); ok && se.StatusCode == 404 {
			return cluster.State{}, false, nil
		}
		return cluster.State{}, false, err
	}
	st, ok := cluster.StateFromServer(snap.ClusterState, snap.NodeRecords, nil, model.ClusterState{}, nil)
	st.PendingJoins = pendingJoinsFromSnapshot(snap.PendingJoins)
	if len(st.PendingJoins) > 0 {
		ok = true
	}
	return st, ok, nil
}

func (c *cliClusterNodeClient) AcquireUpgradeLock(ctx context.Context, kind string, ttl time.Duration) (cluster.UpgradeLockReservation, error) {
	resp, err := c.client.AcquireUpgradeLock(ctx, kind, ttl)
	if err != nil {
		if ctx.Err() != nil {
			return cluster.UpgradeLockReservation{}, context.Cause(ctx)
		}
		if se, ok := errors.AsType[*apiclient.StatusError](err); ok && se.StatusCode == 404 {
			return cluster.UpgradeLockReservation{}, cluster.ErrServerConfigUnsupported
		}
		return cluster.UpgradeLockReservation{}, mapNodeAPIError("", err)
	}
	return cluster.UpgradeLockReservation{
		OperationID: resp.OperationID,
		Token:       resp.Token,
		ExpiresAt:   resp.ExpiresAt,
		TTL:         time.Duration(resp.TTLSeconds) * time.Second,
	}, nil
}

func (c *cliClusterNodeClient) RenewUpgradeLock(ctx context.Context, opID, token string, ttl time.Duration) (cluster.UpgradeLockReservation, error) {
	resp, err := c.client.RenewUpgradeLock(ctx, opID, token, ttl)
	if err != nil {
		if ctx.Err() != nil {
			return cluster.UpgradeLockReservation{}, context.Cause(ctx)
		}
		return cluster.UpgradeLockReservation{}, mapNodeAPIError("", err)
	}
	return cluster.UpgradeLockReservation{
		OperationID: resp.OperationID,
		Token:       resp.Token,
		ExpiresAt:   resp.ExpiresAt,
		TTL:         time.Duration(resp.TTLSeconds) * time.Second,
	}, nil
}

func (c *cliClusterNodeClient) ReleaseUpgradeLock(ctx context.Context, opID, token string, failed bool, errMsg string) error {
	status := store.OpSucceeded
	if failed {
		status = store.OpFailed
	}
	return mapNodeAPIError("", c.client.ReleaseUpgradeLock(ctx, opID, token, status, errMsg))
}

func (c *cliClusterNodeClient) BootstrapCluster(ctx context.Context, ref string, engine clusterdir.Engine, comps clusterdir.Components, cp *cluster.Node) error {
	return c.BootstrapClusterWithLock(ctx, ref, engine, comps, cp, nil)
}

func (c *cliClusterNodeClient) BootstrapClusterWithLock(ctx context.Context, ref string, engine clusterdir.Engine, comps clusterdir.Components, cp *cluster.Node, lock *cluster.UpgradeLockReservation) error {
	compMap := map[string]string{}
	if comps.Server != "" {
		compMap["server"] = comps.Server
	}
	if comps.Zot != "" {
		compMap["zot"] = comps.Zot
	}
	if comps.CertManager != "" {
		compMap["cert_manager"] = comps.CertManager
	}
	if comps.MetricsServer != "" {
		compMap["metrics_server"] = comps.MetricsServer
	}
	req := server.BootstrapClusterRequest{
		Ref: ref,
		Engine: store.EngineSpec{
			Type:    engine.Type,
			Version: engine.Version,
		},
		Components:    compMap,
		CheckLockOnly: engine == (clusterdir.Engine{}) && comps == (clusterdir.Components{}) && cp == nil,
	}
	if lock != nil {
		req.UpgradeLockID = lock.OperationID
		req.UpgradeLockToken = lock.Token
	}
	if cp != nil {
		var priv, pub string
		if cp.PrivateAddress.IsValid() {
			priv = cp.PrivateAddress.String()
		}
		if cp.PublicAddress.IsValid() {
			pub = cp.PublicAddress.String()
		}
		req.ControlPlane = &server.BootstrapNode{
			Name:           cp.Name,
			Target:         cp.Target,
			HostKey:        hostkeys.MarshalPublicKey(cp.HostKey),
			PrivateAddress: priv,
			PublicAddress:  pub,
			Interface:      cp.Interface,
			Architecture:   cp.Architecture,
			MemoryMiB:      cp.MemoryMiB,
		}
	}
	if req.CheckLockOnly {
		if err := c.client.BootstrapCluster(ctx, req); err != nil {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			if se, ok := errors.AsType[*apiclient.StatusError](err); ok && se.StatusCode == 404 {
				return cluster.ErrServerConfigUnsupported
			}
			return mapNodeAPIError("", err)
		}
		return nil
	}
	var err error
	deadline := time.Now().Add(2 * time.Minute)
	for {
		err = c.client.BootstrapCluster(ctx, req)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if se, ok := errors.AsType[*apiclient.StatusError](err); ok {
			switch se.StatusCode {
			case 404, 502, 503, 504:
			default:
				return mapNodeAPIError("", err)
			}
		}
		if time.Now().After(deadline) {
			break
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return context.Cause(ctx)
		case <-timer.C:
		}
	}
	return mapNodeAPIError("", err)
}

func validateRefreshedConfigPlan(ref string, confirmed cluster.ConfirmedConfigPlan, refreshed server.ClusterPlanResponse) error {
	drift := func(detail string) error {
		return &cluster.ConcurrentChangeError{
			Ref:     ref,
			Subject: "configuration",
			Message: fmt.Sprintf("cluster %s configuration changed concurrently (%s); re-run mooctl cluster apply to review the updated plan", ref, detail),
		}
	}
	if refreshed.RequiresSSH {
		return drift("refreshed plan requires SSH changes")
	}
	if len(refreshed.MissingSecrets) > 0 {
		return drift("missing storage secrets: " + strings.Join(refreshed.MissingSecrets, ", "))
	}
	for _, ch := range refreshed.Changes {
		switch ch.Section {
		case "acme":
			if confirmed.ACME == nil {
				return drift("unexpected ACME change: " + ch.Detail)
			}
		case "features":
			if confirmed.Features == nil {
				return drift("unexpected feature change (" + ch.Kind + " " + ch.Target + ")")
			}
		case "domain":
			if confirmed.Domain == nil {
				return drift("unexpected domain change: " + ch.Detail)
			}
		case "storage":
			if confirmed.Storage == nil {
				return drift("unexpected storage change (" + ch.Kind + " " + ch.Target + ")")
			}
		default:
			return drift("unexpected " + ch.Section + " change (" + ch.Kind + " " + ch.Target + ")")
		}
	}
	if refreshed.ACME != nil {
		if confirmed.ACME == nil || refreshed.ACME.To != confirmed.ACME.To || refreshed.ACME.From != confirmed.ACME.From {
			return drift("ACME settings changed concurrently")
		}
	}
	if refreshed.Features != nil {
		if confirmed.Features == nil ||
			refreshed.Features.From != confirmed.Features.From ||
			refreshed.Features.To != confirmed.Features.To {
			return drift("cluster features changed concurrently")
		}
	}
	if refreshed.Domain != nil {
		if confirmed.Domain == nil ||
			refreshed.Domain.From != confirmed.Domain.From ||
			refreshed.Domain.To != confirmed.Domain.To {
			return drift("domain changed concurrently")
		}
	}
	if refreshed.Storage != nil {
		if confirmed.Storage == nil {
			return drift("storage configuration changed concurrently")
		}
		if refreshed.Storage.DefaultFrom != confirmed.Storage.DefaultFrom || refreshed.Storage.DefaultTo != confirmed.Storage.DefaultTo {
			return drift("default storage backend changed concurrently")
		}
		confirmedProvs := make(map[string]cluster.PlannedStorageProvider, len(confirmed.Storage.Providers))
		for _, p := range confirmed.Storage.Providers {
			confirmedProvs[p.Name] = p
		}
		for _, rp := range refreshed.Storage.Providers {
			cp, ok := confirmedProvs[rp.Name]
			if !ok {
				return drift("unexpected storage provider change for " + rp.Name)
			}
			wantAction := storageChangeKindName(cp.Kind)
			if rp.Action != wantAction {
				return drift("storage provider " + rp.Name + " action changed from " + wantAction + " to " + rp.Action)
			}
			if rp.Action == "add" && rp.VersionTo != "" && cp.VersionTo != "" && rp.VersionTo != cp.VersionTo {
				return drift("storage provider " + rp.Name + " version changed concurrently")
			}
			if rp.Action == "update" && rp.VersionTo != "" && rp.VersionFrom != rp.VersionTo && cp.VersionTo != rp.VersionTo {
				return drift("storage provider " + rp.Name + " version changed concurrently")
			}
			if rp.CredentialsChanged && !cp.CredentialsUpdated {
				return drift("unexpected credential update for storage provider " + rp.Name)
			}
			confirmedBackends := make(map[string]cluster.PlannedStorageBackend, len(cp.Backends))
			for _, b := range cp.Backends {
				confirmedBackends[b.Name] = b
			}
			for _, rb := range rp.Backends {
				cb, ok := confirmedBackends[rb.Name]
				if !ok {
					return drift("unexpected storage backend change for " + rp.Name + "." + rb.Name)
				}
				wantBackAction := storageChangeKindName(cb.Kind)
				if rb.Action != wantBackAction {
					return drift("storage backend " + rp.Name + "." + rb.Name + " action changed from " + wantBackAction + " to " + rb.Action)
				}
				if rb.Action == "add" && len(cb.Options) > 0 && !maps.Equal(nonEmptyStringMap(rb.Options), nonEmptyStringMap(cb.Options)) {
					return drift("storage backend " + rp.Name + "." + rb.Name + " options changed concurrently")
				}
				if rb.Action == "update" {
					if len(cb.OptionDiffs) == 0 && !cb.NotReady {
						return drift("unexpected option update for storage backend " + rp.Name + "." + rb.Name)
					}
					for _, d := range cb.OptionDiffs {
						if v, exists := rb.Options[d.Name]; exists && v != d.To {
							return drift("storage backend " + rp.Name + "." + rb.Name + " option " + d.Name + " changed concurrently")
						}
					}
				}
			}
			if rp.Action == "update" && len(rp.Backends) == 0 && !rp.CredentialsChanged &&
				(rp.VersionTo == "" || rp.VersionFrom == rp.VersionTo) &&
				rp.Detail != "secret reference updated" &&
				len(cp.OptionDiffs) == 0 && !cp.NotReady {
				return drift("unexpected option update for storage provider " + rp.Name)
			}
		}
		for _, ch := range refreshed.Changes {
			if ch.Section != "storage" || ch.Target == "default" {
				continue
			}
			provName, _, _ := strings.Cut(ch.Target, ".")
			cp, ok := confirmedProvs[provName]
			if !ok {
				return drift("unexpected storage provider change for " + provName)
			}
			switch ch.Kind {
			case "remove":
				if ch.Target == provName && cp.Kind != cluster.StorageChangeRemove {
					return drift("unexpected removal of storage provider " + provName)
				}
				if strings.Contains(ch.Target, ".") {
					_, backName, _ := strings.Cut(ch.Target, ".")
					foundRemove := false
					for _, b := range cp.Backends {
						if b.Name == backName && b.Kind == cluster.StorageChangeRemove {
							foundRemove = true
							break
						}
					}
					if !foundRemove {
						return drift("unexpected removal of storage backend " + ch.Target)
					}
				}
			case "add":
				if ch.Target == provName && cp.Kind != cluster.StorageChangeAdd {
					return drift("unexpected addition of storage provider " + provName)
				}
			}
		}
	}
	return nil
}

func storageChangeKindName(k cluster.StorageChangeKind) string {
	switch k {
	case cluster.StorageChangeAdd:
		return "add"
	case cluster.StorageChangeRemove:
		return "remove"
	default:
		return "update"
	}
}

func nonEmptyStringMap(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		if v != "" {
			out[k] = v
		}
	}
	return out
}

func (c *cliClusterNodeClient) ApplyClusterConfig(ctx context.Context, desired clusterdir.Cluster, creds map[string]map[string]string, confirmed cluster.ConfirmedConfigPlan, onProgress func(string, orchestrator.Progress)) error {
	var hashes map[string]string
	if len(creds) > 0 {
		hashes = make(map[string]string, len(creds))
		for prov, m := range creds {
			hashes[prov] = model.StorageSecretHash(m)
		}
	}
	plan, err := c.client.PlanCluster(ctx, server.ClusterPlanRequest{
		Spec:                server.ClusterDesiredSpecFromCluster(desired),
		StorageSecretHashes: hashes,
	})
	if err != nil {
		if se, ok := errors.AsType[*apiclient.StatusError](err); ok && se.StatusCode == 404 {
			return cluster.ErrServerConfigUnsupported
		}
		return mapNodeAPIError("", err)
	}
	if plan.Empty {
		return nil
	}
	if err := validateRefreshedConfigPlan(desired.Ref, confirmed, plan); err != nil {
		return err
	}
	domain := confirmed.Domain
	var probe *sshDomainProbe
	needProbeDomain := ""
	var probeResolved []netip.Addr
	if domain != nil && domain.To != "" && domain.To != domain.From {
		needProbeDomain = domain.To
		probeResolved = domain.Resolved
	} else if plan.Domain != nil && plan.Domain.To != "" && plan.Domain.To != plan.Domain.From {
		needProbeDomain = plan.Domain.To
		if domain != nil && domain.To == plan.Domain.To {
			probeResolved = domain.Resolved
		}
	}
	if needProbeDomain != "" {
		if len(probeResolved) == 0 {
			var nodes []cluster.Node
			if st, serr := c.client.ClusterStatus(ctx); serr == nil {
				nodes = nodesFromStatus(st.Nodes, st.NodeRecords)
			}
			resolved, _, derr := cluster.LookupDomain(ctx, cliDNSResolver{env: c.env}, needProbeDomain, nodes, nil)
			if derr != nil {
				return derr
			}
			probeResolved = resolved
		}
		if len(probeResolved) == 0 {
			return fmt.Errorf("console.%s doesn't resolve; create the wildcard DNS record and run again", needProbeDomain)
		}
		if c.cpConn == nil {
			return errors.New("control plane SSH connection is unavailable for domain reachability verification")
		}
		probe = &sshDomainProbe{
			cp:       cliClusterHost{r: c.cpConn},
			host:     clusterdir.ConsoleHost(needProbeDomain),
			resolved: probeResolved,
		}
	}
	op, replayed, err := c.client.ApplyCluster(ctx, server.ClusterApplyRequest{
		IdempotencyKey:          newIdempotencyKey(),
		Source:                  model.AppSourceCLI,
		Spec:                    server.ClusterDesiredSpecFromCluster(desired),
		ExpectedClusterRevision: plan.ClusterRevision,
		StorageCredentials:      creds,
		WaitForDomainProbe:      probe != nil,
	})
	if err != nil {
		return mapNodeAPIError("", err)
	}
	if replayed && op.Status != store.OpRunning {
		probe = nil
	}

	var (
		mu            sync.Mutex
		probeStarted  bool
		probeReported bool
		probeDone     bool
		opDone        bool
		probeCancel   context.CancelCauseFunc
		probeWG      sync.WaitGroup
		reportErr    error
		opErr        error
		streamCtx    = ctx
		cancelStream context.CancelFunc
		watchDone    chan struct{}
	)
	stopProbeLocked := func() {
		probeDone = true
		if probeCancel != nil {
			probeCancel(errProbeDetached)
			probeCancel = nil
		}
	}
	if probe != nil {
		streamCtx, cancelStream = context.WithCancel(context.WithoutCancel(ctx))
		watchDone = make(chan struct{})
		go func() {
			defer close(watchDone)
			select {
			case <-ctx.Done():
				cause := context.Cause(ctx)
				if cause == nil {
					cause = context.Canceled
				}
				mu.Lock()
				started := probeStarted
				done := probeDone
				pc := probeCancel
				if !started {
					probeDone = true
				}
				mu.Unlock()
				if done {
					cancelStream()
					return
				}
				if started && pc != nil {
					pc(cause)
				} else {
					repCtx, repCancel := context.WithTimeout(streamCtx, 15*time.Second)
					rerr := reportDomainReadyWithRetry(repCtx, c.client, op.ID, server.DomainReadyRequest{
						Ready: false,
						Error: cause.Error(),
					})
					repCancel()
					if rerr != nil {
						mu.Lock()
						if reportErr == nil {
							reportErr = rerr
						}
						mu.Unlock()
						cancelStream()
						return
					}
				}
				timer := time.NewTimer(45 * time.Second)
				select {
				case <-streamCtx.Done():
					timer.Stop()
				case <-timer.C:
					cancelStream()
				}
			case <-streamCtx.Done():
			}
		}()
	}
	defer func() {
		if cancelStream != nil {
			cancelStream()
		}
		mu.Lock()
		stopProbeLocked()
		mu.Unlock()
		probeWG.Wait()
		if watchDone != nil {
			<-watchDone
		}
	}()

	err = c.client.StreamOperationEvents(streamCtx, op.ID, 0, func(ev store.OperationEvent) error {
		switch ev.Type {
		case "stage":
			var st store.OperationStage
			if json.Unmarshal([]byte(ev.PayloadJSON), &st) != nil {
				return nil
			}
			mu.Lock()
			if st.Name == "domain_wait" {
				if st.Status == "running" {
					if onProgress != nil {
						onProgress("domain", orchestrator.Progress{
							Step:  orchestrator.WaitingForConsole,
							Item:  st.Target,
							State: "waiting for https://" + st.Target + "/console/login to answer",
						})
					}
					if probe != nil && !probeStarted && !probeDone && ctx.Err() == nil {
						probeStarted = true
						pCtx, pCancel := context.WithCancelCause(ctx)
						probeCancel = pCancel
						probeHost := cmp.Or(st.Target, probe.host)
						probeAddrs := probe.resolved
						probeCP := probe.cp
						probeWG.Add(1)
						go func() {
							defer probeWG.Done()
							defer pCancel(nil)
							var lastState string
							probeErr := cluster.DefaultConsoleProbe().WaitForLogin(pCtx, probeCP, probeHost, probeAddrs, func(retryErr error) {
								msg := retryErr.Error()
								mu.Lock()
								if onProgress != nil && !probeDone && msg != lastState {
									lastState = msg
									onProgress("domain", orchestrator.Progress{
										Step:  orchestrator.WaitingForConsole,
										Item:  probeHost,
										State: msg,
									})
								}
								mu.Unlock()
							})
							if errors.Is(context.Cause(pCtx), errProbeDetached) {
								return
							}
							if probeErr == nil && ctx.Err() != nil {
								probeErr = context.Cause(ctx)
							}
							mu.Lock()
							if probeReported || probeDone {
								mu.Unlock()
								return
							}
							probeReported = true
							mu.Unlock()
							req := server.DomainReadyRequest{Ready: probeErr == nil}
							if probeErr != nil {
								req.Error = probeErr.Error()
							}
							repCtx, repCancel := context.WithTimeout(streamCtx, 15*time.Second)
							defer repCancel()
							rerr := reportDomainReadyWithRetry(repCtx, c.client, op.ID, req)
							mu.Lock()
							probeDone = true
							if rerr != nil {
								if !opDone && reportErr == nil {
									reportErr = rerr
								}
								mu.Unlock()
								if cancelStream != nil {
									cancelStream()
								}
								return
							}
							mu.Unlock()
						}()
					}
				} else if st.Status == "done" || st.Status == "failed" {
					stopProbeLocked()
				}
				mu.Unlock()
				return nil
			}
			if onProgress != nil && st.Status == "running" {
				switch st.Name {
				case "domain":
					onProgress("domain", orchestrator.Progress{
						Step: orchestrator.Applying,
						Item: st.Target,
					})
				case "domain_default_hosts":
					onProgress("domain", orchestrator.Progress{
						Step:  orchestrator.Applying,
						Item:  st.Target,
						State: "updating default app hosts",
					})
				case "domain_rollback":
					onProgress("domain", orchestrator.Progress{
						Step:  orchestrator.RollingBack,
						Item:  st.Target,
						State: "restoring previous console route",
					})
				case "domain_default_hosts_rollback":
					onProgress("domain", orchestrator.Progress{
						Step:  orchestrator.RollingBack,
						Item:  st.Target,
						State: "restoring previous default app hosts",
					})
				}
			}
			mu.Unlock()
		case "progress":
			var p server.ProgressEventPayload
			if json.Unmarshal([]byte(ev.PayloadJSON), &p) != nil {
				return nil
			}
			mu.Lock()
			if onProgress != nil {
				onProgress(p.Phase, orchestrator.Progress{
					Step:    p.Step,
					Item:    p.Item,
					State:   p.State,
					Outcome: p.Outcome,
				})
			}
			mu.Unlock()
		case "done":
			mu.Lock()
			opDone = true
			stopProbeLocked()
			mu.Unlock()
		case "error":
			var payload struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal([]byte(ev.PayloadJSON), &payload)
			mu.Lock()
			stopProbeLocked()
			opErr = errors.New(cmp.Or(payload.Error, "cluster operation failed"))
			mu.Unlock()
		case "interrupted":
			var payload struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal([]byte(ev.PayloadJSON), &payload)
			mu.Lock()
			stopProbeLocked()
			opErr = errors.New(cmp.Or(payload.Error, "cluster operation was interrupted on the server"))
			mu.Unlock()
		}
		return nil
	})
	if cancelStream != nil {
		cancelStream()
	}
	mu.Lock()
	stopProbeLocked()
	mu.Unlock()
	probeWG.Wait()
	if watchDone != nil {
		<-watchDone
	}
	mu.Lock()
	curOpErr := opErr
	repErr := reportErr
	completed := opDone
	mu.Unlock()
	if curOpErr != nil {
		if ctx.Err() != nil {
			cause := context.Cause(ctx)
			if curOpErr.Error() == cause.Error() {
				return cause
			}
			return errors.Join(cause, curOpErr)
		}
		return curOpErr
	}
	if completed {
		return nil
	}
	if repErr != nil {
		if ctx.Err() != nil {
			return errors.Join(context.Cause(ctx), repErr)
		}
		return repErr
	}
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	return nil
}

func (c *cliClusterNodeClient) NodesOverview(ctx context.Context) (cluster.ServerNodesOverview, error) {
	resp, err := c.client.NodesOverview(ctx)
	if err != nil {
		return cluster.ServerNodesOverview{}, err
	}
	out := cluster.ServerNodesOverview{
		ClusterRevision:  resp.ClusterRevision,
		UninstallCommand: resp.UninstallCommand,
		Nodes:            make([]cluster.ServerNodeInfo, 0, len(resp.Nodes)),
	}
	for _, n := range resp.Nodes {
		out.Nodes = append(out.Nodes, cluster.ServerNodeInfo{
			Name:         n.Name,
			ControlPlane: n.ControlPlane,
			Managed:      n.Managed,
			Address:      n.Address,
			Target:       n.Target,
			HostKey:      n.HostKey,
			Status:       string(n.Status),
			Readiness:    n.Readiness,
		})
	}
	return out, nil
}

func (c *cliClusterNodeClient) SyncNodeSSH(ctx context.Context, name, target, hostKey string) error {
	return c.client.SyncNodeSSH(ctx, name, server.SyncNodeSSHRequest{
		Target:  target,
		HostKey: hostKey,
	})
}

func (c *cliClusterNodeClient) CreateJoinToken(ctx context.Context, name, privateAddr, target, hostKey string) (cluster.ServerJoinToken, error) {
	resp, err := c.client.CreateJoinToken(ctx, server.CreateJoinTokenRequest{
		Name:           name,
		PrivateAddress: privateAddr,
		Target:         target,
		HostKey:        hostKey,
	})
	if err != nil {
		return cluster.ServerJoinToken{}, mapNodeAPIError(name, err)
	}
	if resp.Bundle == nil {
		return cluster.ServerJoinToken{}, errors.New("server response omitted join bundle")
	}
	cpAddr, err := netip.ParseAddr(resp.Bundle.ControlPlane)
	if err != nil {
		return cluster.ServerJoinToken{}, fmt.Errorf("invalid control-plane address %q in join bundle: %w", resp.Bundle.ControlPlane, err)
	}
	bundle := model.JoinBundle{
		EngineVersion: resp.Bundle.EngineVersion,
		ControlPlane:  cpAddr.Unmap(),
		Token:         resp.Bundle.BootstrapToken,
		Registry:      resp.Bundle.Registry,
		RegistryPort:  resp.Bundle.RegistryPort,
	}
	if resp.Bundle.RegistryCACert != "" || resp.Bundle.RegistryNodeCert != "" || resp.Bundle.RegistryNodeKey != "" {
		bundle.RegistryTLS = &model.RegistryTLS{
			CACert:     []byte(resp.Bundle.RegistryCACert),
			ClientCert: []byte(resp.Bundle.RegistryNodeCert),
			ClientKey:  []byte(resp.Bundle.RegistryNodeKey),
		}
	}
	return cluster.ServerJoinToken{
		ID:         resp.ID,
		JoinSecret: resp.Bundle.JoinSecret,
		Bundle:     bundle,
	}, nil
}

func (c *cliClusterNodeClient) PrepareNodeJoin(ctx context.Context, id, joinSecret string, node model.Node, _, _ string) error {
	var pubStr string
	if node.PublicAddress.IsValid() {
		pubStr = node.PublicAddress.String()
	}
	_, err := c.client.PrepareNodeJoin(ctx, id, joinSecret, server.PrepareNodeJoinRequest{
		Name:           node.Name,
		PrivateAddress: node.PrivateAddress.String(),
		PublicAddress:  pubStr,
		Interface:      node.Interface,
		Architecture:   node.Architecture,
		MemoryMiB:      node.MemoryMiB,
		Mode:           "cli",
	})
	return mapNodeAPIError(node.Name, err)
}

func (c *cliClusterNodeClient) CompleteNodeJoin(ctx context.Context, id, joinSecret string, onProgress func(orchestrator.Progress)) error {
	_, err := c.client.CompleteNodeJoinStream(ctx, id, joinSecret, onProgress)
	if err == nil {
		return nil
	}
	if se, ok := errors.AsType[*apiclient.StatusError](err); ok {
		switch se.Code {
		case "join_failed", "conflict", "invalid_token", "invalid_request", "join_token_consumed":
			return fmt.Errorf("%w: %w", cluster.ErrJoinRejected, mapNodeAPIError("", err))
		}
	}
	return mapNodeAPIError("", err)
}

func (c *cliClusterNodeClient) FailNodeJoin(ctx context.Context, id, joinSecret, reason string) error {
	err := c.client.FailNodeJoin(ctx, id, joinSecret, reason)
	if err != nil {
		if se, ok := errors.AsType[*apiclient.StatusError](err); ok && se.Code == "join_token_used" {
			return fmt.Errorf("%w: %w", cluster.ErrJoinAlreadySucceeded, err)
		}
	}
	return err
}

func (c *cliClusterNodeClient) DrainNode(ctx context.Context, name string, expectedRev int64, loseVolumes bool, onProgress func(orchestrator.Progress)) (int64, error) {
	op, _, err := c.client.DrainNode(ctx, name, server.DrainNodeRequest{
		ExpectedClusterRevision: expectedRev,
		LoseVolumes:             loseVolumes,
		IdempotencyKey:          newIdempotencyKey(),
	})
	if err != nil {
		return 0, mapNodeAPIError(name, err)
	}
	return streamNodeOperation(ctx, c.client, op.ID, onProgress)
}

func (c *cliClusterNodeClient) BeginNodeUninstall(ctx context.Context, name string, expectedRev int64, target, hostKey, privateAddr string, force, loseVolumes bool) (int64, string, error) {
	resp, err := c.client.BeginNodeUninstall(ctx, name, server.BeginNodeUninstallRequest{
		ExpectedClusterRevision: expectedRev,
		ExpectedTarget:          target,
		ExpectedHostKey:         hostKey,
		ExpectedPrivateAddress:  privateAddr,
		Force:                   force,
		LoseVolumes:             loseVolumes,
	})
	if err != nil {
		return 0, "", mapNodeAPIError(name, err)
	}
	return resp.ClusterRevision, resp.ReservationID, nil
}

func (c *cliClusterNodeClient) RemoveNode(ctx context.Context, name string, expectedRev int64, force, uninstalled bool, uninstallToken string, loseVolumes bool, onProgress func(orchestrator.Progress)) error {
	req := server.RemoveNodeRequest{
		ExpectedClusterRevision: expectedRev,
		Force:                   force,
		Uninstalled:             uninstalled,
		UninstallToken:          uninstallToken,
		LoseVolumes:             loseVolumes,
		IdempotencyKey:          newIdempotencyKey(),
	}
	var (
		op  store.Operation
		err error
	)
	for attempt := range 6 {
		op, _, err = c.client.RemoveNode(ctx, name, req)
		if err == nil || ctx.Err() != nil {
			break
		}
		if _, ok := errors.AsType[*apiclient.StatusError](err); ok {
			break
		}
		if attempt < 5 {
			timer := time.NewTimer(500 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return context.Cause(ctx)
			case <-timer.C:
			}
		}
	}
	if err != nil {
		return mapNodeAPIError(name, err)
	}
	_, err = streamNodeOperation(ctx, c.client, op.ID, onProgress)
	return err
}

func mapNodeAPIError(name string, err error) error {
	if err == nil {
		return nil
	}
	if se, ok := errors.AsType[*apiclient.StatusError](err); ok {
		switch se.Code {
		case "node_has_volumes":
			return &orchestrator.VolumesError{Node: name, Volumes: se.Volumes}
		case "cluster_revision_mismatch":
			return errors.New("cluster configuration changed meanwhile; re-run the command")
		case "lock_held":
			return errors.New("another operation is currently running on the cluster; try again once it finishes")
		case "lock_lost", "lock_not_owned":
			return orchestrator.ErrLockLost
		}
	}
	return err
}

func streamNodeOperation(ctx context.Context, client *apiclient.Client, opID string, onProgress func(orchestrator.Progress)) (int64, error) {
	var (
		opErr        error
		resultRev    int64
		pendingOrder []string
	)
	pending := map[string]orchestrator.Progress{}
	err := client.StreamOperationEvents(ctx, opID, 0, func(ev store.OperationEvent) error {
		switch ev.Type {
		case "result":
			var payload struct {
				ClusterRevision int64 `json:"cluster_revision"`
			}
			if json.Unmarshal([]byte(ev.PayloadJSON), &payload) == nil && payload.ClusterRevision > 0 {
				resultRev = payload.ClusterRevision
			}
		case "progress":
			if onProgress == nil {
				return nil
			}
			var p server.ProgressEventPayload
			if json.Unmarshal([]byte(ev.PayloadJSON), &p) != nil {
				return nil
			}
			prog := orchestrator.Progress{
				Step:    p.Step,
				Item:    p.Item,
				State:   p.State,
				Outcome: p.Outcome,
			}
			if prog.Item != "" {
				if prog.Outcome == orchestrator.Waiting {
					if _, exists := pending[prog.Item]; !exists {
						pendingOrder = append(pendingOrder, prog.Item)
					}
					pending[prog.Item] = prog
				} else {
					delete(pending, prog.Item)
				}
			}
			onProgress(prog)
		case "error":
			var payload struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal([]byte(ev.PayloadJSON), &payload)
			opErr = errors.New(cmp.Or(payload.Error, "node operation failed"))
		case "interrupted":
			var payload struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal([]byte(ev.PayloadJSON), &payload)
			opErr = errors.New(cmp.Or(payload.Error, "node operation was interrupted on the server"))
		}
		return nil
	})
	if err != nil {
		opErr = err
	}
	if opErr != nil && onProgress != nil {
		for _, item := range pendingOrder {
			if p, still := pending[item]; still {
				p.Outcome = orchestrator.Failed
				onProgress(p)
			}
		}
	}
	return resultRev, opErr
}

type cliClusterHost struct {
	r remote
}

func (h cliClusterHost) Run(ctx context.Context, cmd string, stdin io.Reader) (string, error) {
	return orchestratorHost{h.r}.Run(ctx, cmd, stdin)
}

func (h cliClusterHost) RunStoppable(ctx context.Context, cmd string) (string, error) {
	return orchestratorHost{h.r}.RunStoppable(ctx, cmd)
}

func (h cliClusterHost) Upload(ctx context.Context, file string, r io.Reader, mode fs.FileMode) error {
	return orchestratorHost{h.r}.Upload(ctx, file, r, mode)
}

func (h cliClusterHost) DialTCP(ctx context.Context, addr string) (net.Conn, error) {
	return h.r.DialTCP(ctx, addr)
}

func (h cliClusterHost) Close() error {
	return h.r.Close()
}

type cliHostDialer struct {
	env Env
}

type hostKeyMismatchWrap struct {
	err error
}

func (e hostKeyMismatchWrap) Error() string   { return e.err.Error() }
func (e hostKeyMismatchWrap) Unwrap() []error { return []error{cluster.ErrHostKeyMismatch, e.err} }

func (d cliHostDialer) Dial(ctx context.Context, target string, pinnedKey ssh.PublicKey) (cluster.Host, ssh.PublicKey, error) {
	r, key, err := connect(ctx, d.env, target, pinnedKey)
	if err != nil {
		var mismatch *sshclient.HostKeyMismatchError
		if errors.As(err, &mismatch) {
			return nil, nil, hostKeyMismatchWrap{err: err}
		}
		return nil, nil, err
	}
	return cliClusterHost{r: r}, key, nil
}

type cliClusterRegistry struct {
	base       cluster.Registry
	clearedGen *sync.Map
}

func (r cliClusterRegistry) PrepareInstall(cpAddr netip.Addr) (cluster.RegistrySetup, error) {
	return r.base.PrepareInstall(cpAddr)
}

func (r cliClusterRegistry) ReadNodeTLS(ctx context.Context, cp cluster.Host) (*model.RegistryTLS, error) {
	return r.base.ReadNodeTLS(ctx, cp)
}

func (r cliClusterRegistry) ReadServerTLS(ctx context.Context, cp cluster.Host, cpAddr netip.Addr) (*model.ServerRegistryTLS, error) {
	type serverTLSReader interface {
		ReadServerTLS(ctx context.Context, cp cluster.Host, cpAddr netip.Addr) (*model.ServerRegistryTLS, error)
	}
	if sr, ok := r.base.(serverTLSReader); ok {
		return sr.ReadServerTLS(ctx, cp, cpAddr)
	}
	return nil, nil
}

func (r cliClusterRegistry) PushConsole(ctx context.Context, cp cluster.Host, node cluster.Node, tarballPath string, progress func(complete, total int64)) (string, string, error) {
	return r.base.PushConsole(ctx, cp, node, tarballPath, progress)
}

func (r cliClusterRegistry) TagConsoleLive(ctx context.Context, cp cluster.Host, node cluster.Node, digest string) error {
	return r.base.TagConsoleLive(ctx, cp, node, digest)
}

func (r cliClusterRegistry) Uninstall(ctx context.Context, cp cluster.Host) error {
	if h, ok := cp.(cliClusterHost); ok {
		if r.clearedGen != nil {
			r.clearedGen.Store(h.r, struct{}{})
		}
		_, err := run(ctx, h.r, ownUninstallScript, "")
		return err
	}
	return r.base.Uninstall(ctx, cp)
}

type cliDNSResolver struct {
	env Env
}

func (d cliDNSResolver) Lookup(ctx context.Context, host string, privateOnly bool) ([]netip.Addr, error) {
	return lookup(ctx, d.env, host, privateOnly)
}

func lookup(ctx context.Context, env Env, host string, privateOnly bool) ([]netip.Addr, error) {
	var resolved []netip.Addr
	var err error
	if env.Lookup != nil {
		resolved, err = env.Lookup(ctx, host)
	} else {
		resolved, err = dnslookup.DefaultResolver.Lookup(ctx, host, dnslookup.Options{PrivateOnly: privateOnly})
	}
	out := make([]netip.Addr, len(resolved))
	for i, a := range resolved {
		out[i] = a.Unmap()
	}
	return out, err
}

type cliOperationStore struct {
	env        Env
	clearedGen *sync.Map
}

func (s cliOperationStore) DirtyFiles(ctx context.Context, dir string) ([]string, error) {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return nil, err
	}
	return repo.DirtyFiles(ctx)
}

func (s cliOperationStore) HasRemote(ctx context.Context, dir string) (bool, error) {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return false, err
	}
	return repo.HasRemote(ctx)
}

func (s cliOperationStore) Sync(ctx context.Context, dir string) error {
	return updateFromRemote(ctx, dir)
}

func (s cliOperationStore) HeadCluster(ctx context.Context, dir string) (clusterdir.Cluster, bool) {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return clusterdir.Cluster{}, false
	}
	for _, name := range []string{"cluster.yaml", "cluster.yml"} {
		data, ok, err := repo.ShowFile(ctx, "HEAD", name)
		if err != nil || !ok {
			continue
		}
		c, err := clusterdir.ParseCluster(data)
		if err != nil {
			continue
		}
		return c, true
	}
	return clusterdir.Cluster{}, false
}

func (s cliOperationStore) ExpectedRef(ctx context.Context, dir string) string {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return ""
	}
	return expectedClusterRef(ctx, s.env, dir, repo)
}

func (s cliOperationStore) Begin(ctx context.Context, dir string, lock cluster.LockTarget) (cluster.Transaction, error) {
	var lh lockHost
	if lock.Host != nil {
		h, ok := lock.Host.(cliClusterHost)
		if !ok {
			return nil, errors.New("unexpected host adapter for operation lock")
		}
		lh = remoteHost{h.r}
	}
	op, opCtx, err := begin(ctx, s.env, dir, lh)
	if err != nil {
		return nil, err
	}
	return &cliClusterTx{op: op, ctx: opCtx}, nil
}

func (s cliOperationStore) MarkServerManaged(ctx context.Context, cp cluster.Host) error {
	if cp == nil {
		return nil
	}
	h, ok := cp.(cliClusterHost)
	if !ok {
		return errors.New("unexpected host adapter for server sentinel")
	}
	return markServerManaged(ctx, h.r)
}

func (s cliOperationStore) ClearGeneration(ctx context.Context, cp cluster.Host) error {
	if cp == nil {
		return nil
	}
	h, ok := cp.(cliClusterHost)
	if !ok {
		return errors.New("unexpected host adapter for clearing applied commit")
	}
	if s.clearedGen != nil {
		if _, already := s.clearedGen.LoadAndDelete(h.r); already {
			return nil
		}
	}
	_, err := run(ctx, h.r, "rm -f "+AppliedCommitFile, "")
	return err
}

type cliClusterTx struct {
	op  *operation
	ctx context.Context
}

func (t *cliClusterTx) Context() context.Context {
	return t.ctx
}

func (t *cliClusterTx) Commit(ctx context.Context, message string, paths []string) (cluster.CommitResult, error) {
	commit, pushErr, err := t.op.finishFilesResult(ctx, message, paths...)
	return cluster.CommitResult{CommitID: commit, PushErr: pushErr}, err
}

func (t *cliClusterTx) Release() {
	t.op.release()
}

type cliClusterSecretStore struct {
	env     Env
	cmd     *cli.Command
	term    terminal.Terminal
	termSet bool
	kCache  *secretstore.KeyCache
}

func newCLIClusterSecretStore(env Env, cmd *cli.Command, t terminal.Terminal, cache *secretstore.KeyCache) *cliClusterSecretStore {
	if cache == nil {
		cache = secretstore.NewKeyCache()
	}
	return &cliClusterSecretStore{
		env:     env,
		cmd:     cmd,
		term:    t,
		termSet: t != nil,
		kCache:  cache,
	}
}

func (s *cliClusterSecretStore) resolve(dir, ref string) (resolvedStore, bool, error) {
	target := storeTarget{kind: storeCluster, raw: "cluster"}
	rel, exists, err := resolveClusterStoreRel(dir, target, false)
	if err != nil {
		return resolvedStore{}, false, err
	}
	return resolvedStore{
		target:     target,
		path:       filepath.Join(dir, rel),
		relPath:    filepath.ToSlash(rel),
		clusterDir: dir,
		clusterRef: ref,
		label:      fmt.Sprintf("cluster %s: %s", ref, filepath.ToSlash(rel)),
	}, exists, nil
}

func (s *cliClusterSecretStore) Snapshot(dir, ref string) (cluster.SecretSnapshot, error) {
	resolved, exists, err := s.resolve(dir, ref)
	if err != nil {
		return cluster.SecretSnapshot{}, err
	}
	var raw []byte
	if exists {
		raw, err = os.ReadFile(resolved.path)
		if err != nil {
			return cluster.SecretSnapshot{}, err
		}
	}
	return cluster.SecretSnapshot{
		Path:    resolved.path,
		RelPath: resolved.relPath,
		Exists:  exists,
		Raw:     raw,
	}, nil
}

func (s *cliClusterSecretStore) Unlock(dir, ref string) (cluster.UnlockedSecretStore, error) {
	resolved, _, err := s.resolve(dir, ref)
	if err != nil {
		return nil, err
	}
	t := s.term
	var closeTerm func()
	if !s.termSet {
		t, closeTerm = openTerminal(s.env)
		defer closeTerm()
	}
	opts := keyOptions(s.env, s.cmd, t, s.kCache)
	st, err := secretstore.Unlock(resolved.path, opts)
	if err != nil {
		return nil, err
	}
	return &cliUnlockedSecretStore{store: st}, nil
}

type cliUnlockedSecretStore struct {
	store *secretstore.Store
}

func (u *cliUnlockedSecretStore) Get(key string) (string, bool, error) {
	sec, err := u.store.Get(key)
	if err != nil {
		if errors.Is(err, secretstore.ErrNotFound) {
			return "", false, nil
		}
		return "", false, err
	}
	return sec.Value, true, nil
}

func tuiEventAdapter(r *tui.Report) func(cluster.Event) {
	var mu sync.Mutex
	var currentStep *tui.Step
	var currentKind cluster.StepKind
	var orchTell func(orchestrator.Progress)
	var orchEnd func(error)
	var orchActive bool

	resetOrch := func() {
		orchTell = nil
		orchEnd = nil
		orchActive = false
	}

	stepTitleForOrch := func(kind cluster.StepKind, subject string) func(orchestrator.Step) string {
		switch kind {
		case cluster.StepReconcileACME:
			return func(s orchestrator.Step) string {
				switch s {
				case orchestrator.Applying:
					return "Applying ACME settings"
				case orchestrator.WaitingForReady:
					return "Waiting for certificate issuers to be ready"
				}
				return "Updating ACME settings"
			}
		case cluster.StepReconcileStorage:
			return func(s orchestrator.Step) string {
				switch s {
				case orchestrator.Applying:
					return "Applying storage"
				case orchestrator.WaitingForReady:
					return "Waiting for storage to be ready"
				case orchestrator.Removing:
					return "Removing storage"
				}
				return "Reconciling storage"
			}
		case cluster.StepReconcileFeatures:
			return func(s orchestrator.Step) string {
				switch s {
				case orchestrator.Applying:
					return "Applying cluster features"
				case orchestrator.WaitingForReady:
					return "Waiting for cluster features to be ready"
				case orchestrator.Removing:
					return "Removing cluster features"
				}
				return "Reconciling cluster features"
			}
		case cluster.StepReconcileDomain:
			return func(s orchestrator.Step) string {
				return "Routing domain"
			}
		case cluster.StepWaitConsoleReady:
			return func(orchestrator.Step) string {
				return "Waiting for the console to be ready"
			}
		case cluster.StepRemoveNode:
			return func(s orchestrator.Step) string {
				switch s {
				case orchestrator.Draining:
					return "Draining " + subject
				case orchestrator.Uninstalling:
					return "Uninstalling"
				}
				return "Removing " + subject + " from the cluster"
			}
		default:
			return func(orchestrator.Step) string { return "Working" }
		}
	}

	var directOn func(orchestrator.Progress)

	return func(e cluster.Event) {
		mu.Lock()
		defer mu.Unlock()

		switch e.Kind {
		case cluster.EventSay:
			r.Say("%s", e.Message)

		case cluster.EventWarn:
			switch e.WarningCode {
			case cluster.WarnUnreachableNodeLeftover:
				r.Warn("%s can't be reached; if %s still runs there, it registers again: run %s-agent-uninstall.sh on it.", e.Subject, e.EngineType, e.EngineType)
			case cluster.WarnStrayNodeLeftover:
				r.Warn("if %s still runs on %s's host, it registers again: run %s-agent-uninstall.sh there.", e.EngineType, e.Subject, e.EngineType)
			case cluster.WarnWithoutCPNodeLeftover:
				r.Warn("%s can't be reached; if %s still runs there, uninstall it there.", e.Subject, e.EngineType)
			default:
				if e.Message != "" {
					r.Warn("%s", e.Message)
				}
			}

		case cluster.EventStepStart:
			if orchActive {
				orchEnd(nil)
				resetOrch()
			}
			if currentStep != nil {
				currentStep.Done()
				currentStep = nil
				directOn = nil
			}
			label := e.Label
			if e.Step == cluster.StepInstallEngine {
				if e.ControlPlane {
					label = "Installing " + e.EngineType + " and zot"
				} else {
					label = "Installing " + e.EngineType
				}
			}
			currentStep = r.Step(label)
			currentKind = e.Step
			if e.Step == cluster.StepInstallEngine || e.Step == cluster.StepWaitNodeReady || e.Step == cluster.StepUninstallNode {
				directOn = tellingOn(currentStep)
			} else {
				directOn = nil
			}

		case cluster.EventStepState:
			if currentStep != nil {
				currentStep.State("%s", e.State)
			}

		case cluster.EventStepProgress:
			if currentStep != nil {
				currentStep.Progress(e.Complete, e.Total)
			}

		case cluster.EventOrchProgress:
			p := orchestrator.Progress{
				Step:    e.OrchStep,
				Item:    e.Item,
				State:   e.State,
				Outcome: e.Outcome,
			}
			if e.Step == cluster.StepInstallEngine || e.Step == cluster.StepWaitNodeReady || e.Step == cluster.StepUninstallNode {
				if directOn != nil {
					directOn(p)
				}
				return
			}
			if currentStep != nil {
				currentStep.Done()
				currentStep = nil
				directOn = nil
			}
			if orchActive && currentKind != e.Step {
				orchEnd(nil)
				resetOrch()
			}
			if !orchActive {
				orchTell, orchEnd = telling(r, stepTitleForOrch(e.Step, e.Subject))
				currentKind = e.Step
				orchActive = true
			}
			orchTell(p)

		case cluster.EventStepDone:
			if orchActive && currentKind == e.Step {
				orchEnd(nil)
				resetOrch()
				return
			}
			if currentStep != nil {
				currentStep.Done()
				currentStep = nil
				directOn = nil
			}

		case cluster.EventStepFail:
			if orchActive && currentKind == e.Step {
				orchEnd(cmp.Or(e.Err, errors.New("failed")))
				resetOrch()
				return
			}
			if currentStep != nil {
				currentStep.Fail()
				currentStep = nil
				directOn = nil
			}
		}
	}
}

func formatClusterError(err error) error {
	if err == nil {
		return nil
	}
	var stray *cluster.StrayNodeCollisionError
	if errors.As(err, &stray) {
		return fmt.Errorf("cluster %s has a Kubernetes node %s that isn't in the cluster directory; remove it with mooctl -c %s cluster node-remove %s, or choose another name", stray.Ref, stray.Node, stray.Ref, stray.Node)
	}
	return err
}

func formatApplyError(out cluster.Outcome, err error) error {
	err = formatClusterError(err)
	if err == nil || !out.Checkpointed {
		return err
	}
	if out.Failed != nil && out.Failed.Stage == cluster.StageCommit {
		return err
	}
	return fmt.Errorf("%w\nCompleted changes were recorded on %s; fix the error and re-run mooctl -c %s cluster apply to finish.", err, out.Ref, out.Ref)
}

func formatClusterDrift(ref string, d cluster.Drift) []string {
	applyHint := "run mooctl -c " + ref + " cluster apply"
	var out []string
	for _, item := range d.Items {
		switch item.Kind {
		case cluster.DriftMissingOnCluster:
			out = append(out, item.Subject+" is in the cluster directory but not on the cluster")
		case cluster.DriftMissingInDir:
			out = append(out, item.Subject+" is on "+ref+" but not in the cluster directory; remove it with mooctl -c "+ref+" cluster node-remove "+item.Subject)
		case cluster.DriftNodeEngineVersion:
			out = append(out, fmt.Sprintf("%s runs %s %s, the cluster directory pins %s", item.Subject, item.EngineType, item.Live, item.Desired))
		case cluster.DriftNodeRoleMismatch:
			out = append(out, item.Subject+" is a control plane on one side and not on the other")
		case cluster.DriftNodeAddressMismatch:
			out = append(out, fmt.Sprintf("%s is at %s on the cluster, and at %s in cluster state", item.Subject, item.Live, item.Recorded))
		case cluster.DriftNodeArchMismatch:
			out = append(out, fmt.Sprintf("%s is %s on the cluster, and %s in cluster state", item.Subject, item.Live, item.Recorded))
		case cluster.DriftUnprovisionedNodes:
			out = append(out, fmt.Sprintf("cluster.yaml declares %s not yet provisioned; %s", plural(item.Count, "node"), applyHint))
		case cluster.DriftEngineMismatch:
			out = append(out, fmt.Sprintf("engine in cluster.yaml (%s) differs from cluster state (%s; cannot change while provisioned)", item.Desired, item.Recorded))
		case cluster.DriftComponentImmutable:
			out = append(out, fmt.Sprintf("component %s in cluster.yaml (%s) differs from cluster state (%s; cannot change while provisioned)", item.Subject, item.Desired, item.Recorded))
		case cluster.DriftComponentDesiredDiff:
			out = append(out, fmt.Sprintf("component %s in cluster.yaml (%s) differs from cluster state; %s", item.Subject, item.Desired, applyHint))
		case cluster.DriftComponentLiveDiff:
			out = append(out, fmt.Sprintf("component %s on %s differs from cluster state (%s); %s", item.Subject, ref, item.Recorded, applyHint))
		case cluster.DriftComponentStateStale:
			out = append(out, fmt.Sprintf("component %s in cluster state (%s) is stale while disabled; %s", item.Subject, item.Recorded, applyHint))
		case cluster.DriftStorageVersionDesiredDiff:
			out = append(out, fmt.Sprintf("%s in cluster.yaml (%s) differs from cluster state; %s", item.Subject, item.Desired, applyHint))
		case cluster.DriftStorageVersionStateStale:
			out = append(out, fmt.Sprintf("%s in cluster state (%s) is stale while disabled; %s", item.Subject, item.Recorded, applyHint))
		case cluster.DriftStorageVersionLiveDiff:
			out = append(out, fmt.Sprintf("%s on %s differs from cluster state (%s); %s", item.Subject, ref, item.Recorded, applyHint))
		case cluster.DriftNodeDeclaredUnprovisioned:
			out = append(out, fmt.Sprintf("%s is declared in cluster.yaml but not provisioned; %s", item.Subject, applyHint))
		case cluster.DriftNodeControlPlaneChanged:
			out = append(out, fmt.Sprintf("%s control_plane changed in cluster.yaml (cannot change while provisioned)", item.Subject))
		case cluster.DriftNodePrivateAddressChanged:
			out = append(out, fmt.Sprintf("%s private_address changed in cluster.yaml (%s -> %s; cannot change while provisioned)", item.Subject, item.Recorded, item.Desired))
		case cluster.DriftNodeTargetChanged:
			out = append(out, fmt.Sprintf("%s target changed in cluster.yaml (%s -> %s); %s", item.Subject, item.Recorded, item.Desired, applyHint))
		case cluster.DriftNodeRemovedFromDesired:
			out = append(out, fmt.Sprintf("%s is provisioned but removed from cluster.yaml; %s", item.Subject, applyHint))
		case cluster.DriftFeatureEnabledNotActive:
			out = append(out, fmt.Sprintf("feature %s is enabled in cluster.yaml but not active on %s; %s", item.Subject, ref, applyHint))
		case cluster.DriftFeatureActiveDisabled:
			out = append(out, fmt.Sprintf("feature %s is active on %s but disabled in cluster.yaml; %s", item.Subject, ref, applyHint))
		case cluster.DriftFeatureVersionMismatch:
			out = append(out, fmt.Sprintf("%s on %s (%s) differs from desired version (%s); %s", item.Subject, ref, item.Live, item.Desired, applyHint))
		case cluster.DriftDomainDeclaredNotActive:
			out = append(out, fmt.Sprintf("domain %s is declared in cluster.yaml but not active on %s; %s", item.Desired, ref, applyHint))
		case cluster.DriftDomainActiveRemoved:
			out = append(out, fmt.Sprintf("domain %s is active on %s but removed from cluster.yaml; %s", item.Live, ref, applyHint))
		case cluster.DriftDomainMismatch:
			out = append(out, fmt.Sprintf("domain is %s on %s, but cluster.yaml declares %s; %s", item.Live, ref, item.Desired, applyHint))
		case cluster.DriftACMEMismatch:
			out = append(out, fmt.Sprintf("ACME configuration on %s differs from cluster.yaml; %s", ref, applyHint))
		case cluster.DriftStorageProviderNotActive:
			out = append(out, fmt.Sprintf("storage provider %s is declared in cluster.yaml but not active on %s; %s", item.Subject, ref, applyHint))
		case cluster.DriftStorageProviderRemoved:
			out = append(out, fmt.Sprintf("storage provider %s is active on %s but removed from cluster.yaml; %s", item.Subject, ref, applyHint))
		case cluster.DriftStorageProviderDesiredVersion:
			out = append(out, fmt.Sprintf("%s on %s (%s) differs from desired version (%s); %s", item.Subject, ref, item.Live, item.Desired, applyHint))
		case cluster.DriftStorageProviderOptionsMismatch:
			out = append(out, fmt.Sprintf("storage provider %s on %s differs from cluster.yaml; %s", item.Subject, ref, applyHint))
		case cluster.DriftStorageBackendNotActive:
			out = append(out, fmt.Sprintf("storage backend %s is declared in cluster.yaml but not active on %s; %s", item.Subject, ref, applyHint))
		case cluster.DriftStorageBackendRemoved:
			out = append(out, fmt.Sprintf("storage backend %s is active on %s but removed from cluster.yaml; %s", item.Subject, ref, applyHint))
		case cluster.DriftStorageBackendOptionsMismatch:
			out = append(out, fmt.Sprintf("storage backend %s on %s differs from cluster.yaml; %s", item.Subject, ref, applyHint))
		case cluster.DriftStorageProviderNotReady:
			if item.Shorthand {
				out = append(out, fmt.Sprintf("storage backend %s is not ready on %s; %s", item.Subject, ref, applyHint))
			} else {
				out = append(out, fmt.Sprintf("storage provider %s is not ready on %s; %s", item.Subject, ref, applyHint))
			}
		case cluster.DriftStorageBackendNotReady:
			out = append(out, fmt.Sprintf("storage backend %s is not ready on %s; %s", item.Subject, ref, applyHint))
		}
	}
	return out
}
