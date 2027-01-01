package cluster_test

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/moostackhq/moostack/internal/buildinfo"
	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/store"
)

type expiringUpgradeLockServer struct {
	*fakeNodeServer

	leaseMu          sync.Mutex
	leaseTTL         time.Duration
	clockOffset      time.Duration
	sendTTL          bool
	expiresAt        time.Time
	active           bool
	renewCount       int
	failRenewLeft    int
	failRenewForever bool
	failRenewErr     error
	onRenew          func(ctx context.Context, attempt int) (cluster.UpgradeLockReservation, bool, error)
	expiredSaw       bool
}

func (s *expiringUpgradeLockServer) AcquireUpgradeLock(_ context.Context, _ string, _ time.Duration) (cluster.UpgradeLockReservation, error) {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	now := time.Now()
	s.active = true
	s.expiresAt = now.Add(s.leaseTTL)
	s.fakeNodeServer.mu.Lock()
	s.fakeNodeServer.upgradeAcquired++
	s.fakeNodeServer.mu.Unlock()
	res := cluster.UpgradeLockReservation{
		OperationID: "op-upg-exp",
		Token:       "tok-upg-exp",
		ExpiresAt:   s.expiresAt.Add(s.clockOffset),
	}
	if s.sendTTL {
		res.TTL = s.leaseTTL
	}
	return res, nil
}

func (s *expiringUpgradeLockServer) RenewUpgradeLock(ctx context.Context, opID, token string, _ time.Duration) (cluster.UpgradeLockReservation, error) {
	s.leaseMu.Lock()
	hook := s.onRenew
	s.renewCount++
	attempt := s.renewCount
	s.leaseMu.Unlock()

	if hook != nil {
		if res, handled, err := hook(ctx, attempt); handled {
			return res, err
		}
	}

	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	now := time.Now()
	if !s.active || now.After(s.expiresAt) {
		s.expiredSaw = true
		return cluster.UpgradeLockReservation{}, store.ErrLockNotOwned
	}
	if s.failRenewErr != nil {
		if s.failRenewForever {
			return cluster.UpgradeLockReservation{}, s.failRenewErr
		}
		if s.failRenewLeft > 0 {
			s.failRenewLeft--
			return cluster.UpgradeLockReservation{}, s.failRenewErr
		}
	}
	s.expiresAt = now.Add(s.leaseTTL)
	res := cluster.UpgradeLockReservation{
		OperationID: opID,
		Token:       token,
		ExpiresAt:   s.expiresAt.Add(s.clockOffset),
	}
	if s.sendTTL {
		res.TTL = s.leaseTTL
	}
	return res, nil
}

func (s *expiringUpgradeLockServer) ReleaseUpgradeLock(_ context.Context, _, _ string, _ bool, _ string) error {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	now := time.Now()
	if !s.active || now.After(s.expiresAt) {
		s.expiredSaw = true
		return store.ErrLockNotOwned
	}
	s.active = false
	s.fakeNodeServer.mu.Lock()
	s.fakeNodeServer.upgradeReleased++
	s.fakeNodeServer.mu.Unlock()
	return nil
}

func (s *expiringUpgradeLockServer) BootstrapClusterWithLock(ctx context.Context, ref string, engine clusterdir.Engine, comps clusterdir.Components, cp *cluster.Node, lock *cluster.UpgradeLockReservation) error {
	s.leaseMu.Lock()
	expired := !s.active || time.Now().After(s.expiresAt)
	if expired {
		s.expiredSaw = true
	}
	s.leaseMu.Unlock()
	if expired {
		return store.ErrLockNotOwned
	}
	return s.fakeNodeServer.BootstrapClusterWithLock(ctx, ref, engine, comps, cp, lock)
}

func (s *expiringUpgradeLockServer) isHeldNow() bool {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	return s.active && !time.Now().After(s.expiresAt)
}

type slowUpgradeOrch struct {
	*preflightOrch
	onRunConsole func(ctx context.Context) error
	onBackfill   func(ctx context.Context) error
}

func (o *slowUpgradeOrch) RunConsole(ctx context.Context, spec model.ConsoleSpec, addresses []netip.Addr, step func(orchestrator.Progress)) error {
	if o.onRunConsole != nil {
		if err := o.onRunConsole(ctx); err != nil {
			return err
		}
	}
	return o.preflightOrch.RunConsole(ctx, spec, addresses, step)
}

func (o *slowUpgradeOrch) BackfillAppExecAccess(ctx context.Context) error {
	if o.onBackfill != nil {
		if err := o.onBackfill(ctx); err != nil {
			return err
		}
	}
	return o.preflightOrch.BackfillAppExecAccess(ctx)
}

func TestUpgradeLockRenewsContinuouslyAcrossLongUpgradeAndTransientRestart(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		failRenewLeft int
		failRenewErr  error
	}{
		{name: "continuous renewal past initial TTL"},
		{name: "survives transient renewal failure during server restart", failRenewLeft: 2, failRenewErr: errors.New("connection refused")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			h := newTestHarness(t)
			srv := &expiringUpgradeLockServer{
				fakeNodeServer: &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}},
				leaseTTL:       180 * time.Millisecond,
				failRenewLeft:  tc.failRenewLeft,
				failRenewErr:   tc.failRenewErr,
			}

			newRec := func(ver string, slow bool) *cluster.Reconciler {
				rec, err := cluster.New(cluster.Deps{
					Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
						o := &slowUpgradeOrch{preflightOrch: &preflightOrch{Fake: h.orch}}
						if slow {
							o.onRunConsole = func(c context.Context) error {
								timer := time.NewTimer(420 * time.Millisecond)
								defer timer.Stop()
								select {
								case <-c.Done():
									return context.Cause(c)
								case <-timer.C:
									if !srv.isHeldNow() {
										return errors.New("upgrade lock expired during RunConsole")
									}
									return nil
								}
							}
							o.onBackfill = func(c context.Context) error {
								timer := time.NewTimer(240 * time.Millisecond)
								defer timer.Stop()
								select {
								case <-c.Done():
									return context.Cause(c)
								case <-timer.C:
									if !srv.isHeldNow() {
										return errors.New("upgrade lock expired during BackfillAppExecAccess")
									}
									return nil
								}
							}
						}
						return o, nil
					},
					Hosts:        h.dialer,
					HostKeys:     h.hostKeys,
					Operations:   h.ops,
					Secrets:      h.secrets,
					Registry:     h.reg,
					ConsoleProbe: h.probe,
					DNS:          h.dns,
					Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: ver, Channel: buildinfo.ChannelRelease, Release: true}},
					NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
						return srv, func() {}, nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				return rec
			}

			h.rec = newRec("v0.1.0", false)
			h.bootstrapCP(t)

			recUpg := newRec("v0.2.0", true)
			cd, err := clusterdir.Open(h.dir)
			if err != nil {
				t.Fatal(err)
			}
			cd.Cluster.Components.Server = "v0.2.0"
			rawCfg, err := clusterdir.MarshalCluster(cd.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), rawCfg, 0o600); err != nil {
				t.Fatal(err)
			}

			plan, err := recUpg.Plan(ctx, h.dir, nil)
			if err != nil {
				t.Fatalf("Plan: %v", err)
			}
			if _, err := recUpg.Apply(ctx, plan, nil); err != nil {
				t.Fatalf("Apply: %v", err)
			}

			srv.leaseMu.Lock()
			renews := srv.renewCount
			expired := srv.expiredSaw
			stillActive := srv.active
			srv.leaseMu.Unlock()
			if renews < 3 {
				t.Fatalf("renewCount = %d, want >= 3 background renewals", renews)
			}
			if expired {
				t.Fatal("server observed upgrade lock expiry during upgrade")
			}
			if stillActive {
				t.Fatal("upgrade lock remained active after Apply finished")
			}
		})
	}
}

func TestUpgradeLockExpiryOrLossCancelsInFlightUpgradeAndBlocksFurtherMutations(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		renewErr error
	}{
		{name: "persistent transient renewal failure expires lease and cancels upgrade", renewErr: errors.New("connection refused")},
		{name: "authoritative ErrLockNotOwned immediately cancels upgrade", renewErr: store.ErrLockNotOwned},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			h := newTestHarness(t)
			srv := &expiringUpgradeLockServer{
				fakeNodeServer:   &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}},
				leaseTTL:         120 * time.Millisecond,
				failRenewForever: true,
				failRenewErr:     tc.renewErr,
			}
			var backfillCalled atomic.Bool

			newRec := func(ver string, slow bool) *cluster.Reconciler {
				rec, err := cluster.New(cluster.Deps{
					Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
						o := &slowUpgradeOrch{preflightOrch: &preflightOrch{Fake: h.orch}}
						if slow {
							o.onRunConsole = func(c context.Context) error {
								timer := time.NewTimer(2 * time.Second)
								defer timer.Stop()
								select {
								case <-c.Done():
									return context.Cause(c)
								case <-timer.C:
									return errors.New("RunConsole was not canceled after upgrade lock loss")
								}
							}
							o.onBackfill = func(c context.Context) error {
								backfillCalled.Store(true)
								return nil
							}
						}
						return o, nil
					},
					Hosts:        h.dialer,
					HostKeys:     h.hostKeys,
					Operations:   h.ops,
					Secrets:      h.secrets,
					Registry:     h.reg,
					ConsoleProbe: h.probe,
					DNS:          h.dns,
					Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: ver, Channel: buildinfo.ChannelRelease, Release: true}},
					NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
						return srv, func() {}, nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				return rec
			}

			h.rec = newRec("v0.1.0", false)
			h.bootstrapCP(t)

			recUpg := newRec("v0.2.0", true)
			cd, err := clusterdir.Open(h.dir)
			if err != nil {
				t.Fatal(err)
			}
			cd.Cluster.Components.Server = "v0.2.0"
			rawCfg, err := clusterdir.MarshalCluster(cd.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), rawCfg, 0o600); err != nil {
				t.Fatal(err)
			}

			plan, err := recUpg.Plan(ctx, h.dir, nil)
			if err != nil {
				t.Fatalf("Plan: %v", err)
			}
			_, applyErr := recUpg.Apply(ctx, plan, nil)
			if !errors.Is(applyErr, orchestrator.ErrLockLost) {
				t.Fatalf("Apply = %v, want ErrLockLost", applyErr)
			}
			if backfillCalled.Load() {
				t.Fatal("BackfillAppExecAccess executed after upgrade lock was lost")
			}
		})
	}
}

func TestStandaloneBackfillUpgradeLockRenewsAndCancelsOnExpiry(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name             string
		failRenewForever bool
		wantErr          error
	}{
		{name: "renews continuously across long backfill"},
		{name: "cancels backfill when lock expires", failRenewForever: true, wantErr: orchestrator.ErrLockLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			h := newTestHarness(t)
			srv := &expiringUpgradeLockServer{
				fakeNodeServer:   &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}},
				leaseTTL:         120 * time.Millisecond,
				failRenewForever: tc.failRenewForever,
				failRenewErr:     errors.New("connection refused"),
			}

			newRec := func(backfillHook func(context.Context) error) *cluster.Reconciler {
				rec, err := cluster.New(cluster.Deps{
					Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
						return &slowUpgradeOrch{
							preflightOrch: &preflightOrch{Fake: h.orch},
							onBackfill:    backfillHook,
						}, nil
					},
					Hosts:        h.dialer,
					HostKeys:     h.hostKeys,
					Operations:   h.ops,
					Secrets:      h.secrets,
					Registry:     h.reg,
					ConsoleProbe: h.probe,
					DNS:          h.dns,
					Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: "v0.1.0", Channel: buildinfo.ChannelRelease, Release: true}},
					NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
						return srv, func() {}, nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				return rec
			}

			h.rec = newRec(nil)
			h.bootstrapCP(t)

			h.orch.SetAppExecAccessIncomplete(true)
			recBackfill := newRec(func(c context.Context) error {
				wait := 320 * time.Millisecond
				if tc.failRenewForever {
					wait = 2 * time.Second
				}
				timer := time.NewTimer(wait)
				defer timer.Stop()
				select {
				case <-c.Done():
					return context.Cause(c)
				case <-timer.C:
					if tc.failRenewForever {
						return errors.New("BackfillAppExecAccess was not canceled after lock expiry")
					}
					if !srv.isHeldNow() {
						return errors.New("backfill lock expired while BackfillAppExecAccess was running")
					}
					return nil
				}
			})

			plan, err := recBackfill.Plan(ctx, h.dir, nil)
			if err != nil {
				t.Fatalf("Plan: %v", err)
			}
			if !plan.BackfillAppExec || plan.Console != nil {
				t.Fatalf("unexpected plan: BackfillAppExec=%v Console=%v", plan.BackfillAppExec, plan.Console)
			}
			_, applyErr := recBackfill.Apply(ctx, plan, nil)
			if tc.wantErr != nil {
				if !errors.Is(applyErr, tc.wantErr) {
					t.Fatalf("Apply = %v, want %v", applyErr, tc.wantErr)
				}
				return
			}
			if applyErr != nil {
				t.Fatalf("Apply = %v, want nil", applyErr)
			}
			srv.leaseMu.Lock()
			renews := srv.renewCount
			expired := srv.expiredSaw
			stillActive := srv.active
			srv.leaseMu.Unlock()
			if renews < 2 {
				t.Fatalf("renewCount = %d, want >= 2", renews)
			}
			if expired || stillActive {
				t.Fatalf("expired=%v stillActive=%v, want false/false", expired, stillActive)
			}
		})
	}
}

func TestUpgradeLockRenewNowAdvancesBackgroundDeadlineAndClockSkewIsIgnored(t *testing.T) {
	t.Parallel()

	t.Run("RenewNow extends background deadline past hanging stale renewal", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		h := newTestHarness(t)
		firstRenewStarted := make(chan struct{})
		releaseFirstRenew := make(chan struct{})
		var renewNowDone atomic.Bool
		srv := &expiringUpgradeLockServer{
			fakeNodeServer: &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}},
			leaseTTL:       220 * time.Millisecond,
			sendTTL:        true,
		}
		srv.onRenew = func(c context.Context, attempt int) (cluster.UpgradeLockReservation, bool, error) {
			if attempt == 1 {
				close(firstRenewStarted)
				select {
				case <-releaseFirstRenew:
					return cluster.UpgradeLockReservation{}, true, errors.New("stale pre-restart connection timeout")
				case <-c.Done():
					return cluster.UpgradeLockReservation{}, true, c.Err()
				}
			}
			renewNowDone.Store(true)
			return cluster.UpgradeLockReservation{}, false, nil
		}

		newRec := func(ver string, slow bool) *cluster.Reconciler {
			rec, err := cluster.New(cluster.Deps{
				Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
					o := &slowUpgradeOrch{preflightOrch: &preflightOrch{Fake: h.orch}}
					if slow {
						o.onRunConsole = func(c context.Context) error {
							select {
							case <-firstRenewStarted:
								return nil
							case <-c.Done():
								return context.Cause(c)
							}
						}
						o.onBackfill = func(c context.Context) error {
							select {
							case <-releaseFirstRenew:
							default:
								close(releaseFirstRenew)
							}
							timer := time.NewTimer(180 * time.Millisecond)
							defer timer.Stop()
							select {
							case <-c.Done():
								return context.Cause(c)
							case <-timer.C:
								return nil
							}
						}
					}
					return o, nil
				},
				Hosts:        h.dialer,
				HostKeys:     h.hostKeys,
				Operations:   h.ops,
				Secrets:      h.secrets,
				Registry:     h.reg,
				ConsoleProbe: h.probe,
				DNS:          h.dns,
				Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: ver, Channel: buildinfo.ChannelRelease, Release: true}},
				NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
					return srv, func() {}, nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			return rec
		}

		h.rec = newRec("v0.1.0", false)
		h.bootstrapCP(t)
		recUpg := newRec("v0.2.0", true)
		cd, err := clusterdir.Open(h.dir)
		if err != nil {
			t.Fatal(err)
		}
		cd.Cluster.Components.Server = "v0.2.0"
		rawCfg, err := clusterdir.MarshalCluster(cd.Cluster)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), rawCfg, 0o600); err != nil {
			t.Fatal(err)
		}
		plan, err := recUpg.Plan(ctx, h.dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := recUpg.Apply(ctx, plan, nil); err != nil {
			t.Fatalf("Apply failed despite RenewNow extending server lease: %v", err)
		}
		if !renewNowDone.Load() {
			t.Fatal("expected RenewNow to succeed")
		}
	})

	for _, tc := range []struct {
		name        string
		clockOffset time.Duration
		leaseTTL    time.Duration
		workDur     time.Duration
	}{
		{name: "client ahead of server clock by 4m59s", clockOffset: -4*time.Minute - 59*time.Second, leaseTTL: 200 * time.Millisecond, workDur: 320 * time.Millisecond},
		{name: "client behind server clock by 2m with short server TTL", clockOffset: 2 * time.Minute, leaseTTL: 150 * time.Millisecond, workDur: 300 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			h := newTestHarness(t)
			srv := &expiringUpgradeLockServer{
				fakeNodeServer: &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}},
				leaseTTL:       tc.leaseTTL,
				clockOffset:    tc.clockOffset,
				sendTTL:        true,
			}

			newRec := func(ver string, slow bool) *cluster.Reconciler {
				rec, err := cluster.New(cluster.Deps{
					Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
						o := &slowUpgradeOrch{preflightOrch: &preflightOrch{Fake: h.orch}}
						if slow {
							o.onRunConsole = func(c context.Context) error {
								timer := time.NewTimer(tc.workDur)
								defer timer.Stop()
								select {
								case <-c.Done():
									return context.Cause(c)
								case <-timer.C:
									return nil
								}
							}
						}
						return o, nil
					},
					Hosts:        h.dialer,
					HostKeys:     h.hostKeys,
					Operations:   h.ops,
					Secrets:      h.secrets,
					Registry:     h.reg,
					ConsoleProbe: h.probe,
					DNS:          h.dns,
					Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: ver, Channel: buildinfo.ChannelRelease, Release: true}},
					NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
						return srv, func() {}, nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				return rec
			}

			h.rec = newRec("v0.1.0", false)
			h.bootstrapCP(t)
			recUpg := newRec("v0.2.0", true)
			cd, err := clusterdir.Open(h.dir)
			if err != nil {
				t.Fatal(err)
			}
			cd.Cluster.Components.Server = "v0.2.0"
			rawCfg, err := clusterdir.MarshalCluster(cd.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), rawCfg, 0o600); err != nil {
				t.Fatal(err)
			}
			plan, err := recUpg.Plan(ctx, h.dir, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := recUpg.Apply(ctx, plan, nil); err != nil {
				t.Fatalf("Apply failed under clock skew (%s): %v", tc.clockOffset, err)
			}
			srv.leaseMu.Lock()
			expired := srv.expiredSaw
			renews := srv.renewCount
			srv.leaseMu.Unlock()
			if expired || renews < 2 {
				t.Fatalf("clock skew broke renewal: expired=%v renews=%d", expired, renews)
			}
		})
	}
}

func TestUpgradeLockConcurrentLossDuringRenewNowSurfacesErrLockLost(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newTestHarness(t)
	srv := &expiringUpgradeLockServer{
		fakeNodeServer: &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}},
		leaseTTL:       120 * time.Millisecond,
		sendTTL:        true,
	}
	var renewCalls atomic.Int32
	srv.onRenew = func(c context.Context, _ int) (cluster.UpgradeLockReservation, bool, error) {
		n := renewCalls.Add(1)
		if n == 1 {
			<-c.Done()
			return cluster.UpgradeLockReservation{}, true, c.Err()
		}
		return cluster.UpgradeLockReservation{}, true, store.ErrLockNotOwned
	}

	newRec := func(ver string) *cluster.Reconciler {
		rec, err := cluster.New(cluster.Deps{
			Orchestrator: func(orchestrator.Host, cluster.OrchestratorSpec) (cluster.Orchestrator, error) {
				return &preflightOrch{Fake: h.orch}, nil
			},
			Hosts:        h.dialer,
			HostKeys:     h.hostKeys,
			Operations:   h.ops,
			Secrets:      h.secrets,
			Registry:     h.reg,
			ConsoleProbe: h.probe,
			DNS:          h.dns,
			Build:        cluster.BuildConfig{Info: buildinfo.Info{Version: ver, Channel: buildinfo.ChannelRelease, Release: true}},
			NodeServer: func(context.Context, cluster.Host, cluster.Node, clusterdir.Cluster, cluster.Orchestrator) (cluster.NodeLifecycleClient, func(), error) {
				return srv, func() {}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return rec
	}

	h.rec = newRec("v0.1.0")
	h.bootstrapCP(t)
	recUpg := newRec("v0.2.0")
	cd, err := clusterdir.Open(h.dir)
	if err != nil {
		t.Fatal(err)
	}
	cd.Cluster.Components.Server = "v0.2.0"
	rawCfg, err := clusterdir.MarshalCluster(cd.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h.dir, "cluster.yaml"), rawCfg, 0o600); err != nil {
		t.Fatal(err)
	}
	plan, err := recUpg.Plan(ctx, h.dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, applyErr := recUpg.Apply(ctx, plan, nil)
	if !errors.Is(applyErr, orchestrator.ErrLockLost) {
		t.Fatalf("Apply = %v, want ErrLockLost", applyErr)
	}
}

func TestUpgradeLockReleaseNormalizesErrLockNotOwnedToErrLockLost(t *testing.T) {
	t.Parallel()
	srv := &expiringUpgradeLockServer{
		fakeNodeServer: &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}},
		leaseTTL:       5 * time.Second,
		sendTTL:        true,
	}
	_, lease, err := cluster.StartUpgradeLockLeaseForTest(t.Context(), srv, "cluster.upgrade", 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	srv.leaseMu.Lock()
	srv.active = false
	srv.leaseMu.Unlock()

	relErr := lease.Release(false, "")
	if !errors.Is(relErr, orchestrator.ErrLockLost) {
		t.Fatalf("Release(false) on lost lock = %v, want ErrLockLost", relErr)
	}
	if !lease.Lost() {
		t.Fatal("lease.Lost() = false after Release received ErrLockNotOwned")
	}
}

func TestUpgradeLockLeaseStateMachine(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(rt *rapid.T) {
		ttlMs := rapid.IntRange(40, 120).Draw(rt, "ttlMs")
		skewMs := rapid.IntRange(-60000, 60000).Draw(rt, "skewMs")
		srv := &expiringUpgradeLockServer{
			fakeNodeServer: &fakeNodeServer{rev: 1, nodes: map[string]cluster.ServerNodeInfo{}},
			leaseTTL:       time.Duration(ttlMs) * time.Millisecond,
			clockOffset:    time.Duration(skewMs) * time.Millisecond,
			sendTTL:        true,
		}
		opCtx, lease, err := cluster.StartUpgradeLockLeaseForTest(t.Context(), srv, "cluster.upgrade", 5*time.Minute)
		if err != nil {
			rt.Fatalf("start lease: %v", err)
		}
		defer lease.Stop()

		released := false
		lostExpected := false
		rt.Repeat(map[string]func(*rapid.T){
			"sleep_short": func(rt *rapid.T) {
				d := time.Duration(rapid.IntRange(10, ttlMs/2+15).Draw(rt, "sleepMs")) * time.Millisecond
				time.Sleep(d)
				if !released && !lostExpected && lease.Lost() {
					rt.Fatalf("lease spuriously lost during healthy renewal (ttl=%dms skew=%dms)", ttlMs, skewMs)
				}
			},
			"renew_now": func(rt *rapid.T) {
				if released {
					return
				}
				before := lease.Reservation().ExpiresAt
				err := lease.RenewNow(opCtx)
				if lostExpected {
					if err != nil && !errors.Is(err, orchestrator.ErrLockLost) {
						rt.Fatalf("RenewNow after loss = %v, want ErrLockLost", err)
					}
					return
				}
				if err != nil {
					rt.Fatalf("RenewNow on healthy lease = %v", err)
				}
				after := lease.Reservation().ExpiresAt
				if after.Before(before) {
					rt.Fatalf("reservation ExpiresAt regressed: %v -> %v", before, after)
				}
			},
			"inject_authoritative_loss": func(rt *rapid.T) {
				if released || lostExpected {
					return
				}
				srv.leaseMu.Lock()
				srv.failRenewForever = true
				srv.failRenewErr = store.ErrLockNotOwned
				srv.leaseMu.Unlock()
				lostExpected = true
				deadline := time.Now().Add(time.Duration(ttlMs*3) * time.Millisecond)
				for time.Now().Before(deadline) {
					if lease.Lost() && opCtx.Err() != nil {
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
				if !lease.Lost() || !errors.Is(context.Cause(opCtx), orchestrator.ErrLockLost) {
					rt.Fatalf("lease did not cancel with ErrLockLost after ErrLockNotOwned (lost=%v cause=%v)", lease.Lost(), context.Cause(opCtx))
				}
			},
			"release": func(rt *rapid.T) {
				if released {
					return
				}
				err := lease.Release(false, "")
				released = true
				if lostExpected && !errors.Is(err, orchestrator.ErrLockLost) {
					rt.Fatalf("Release(false) after loss = %v, want ErrLockLost", err)
				}
				if !lostExpected && err != nil {
					rt.Fatalf("Release(false) on healthy lease = %v", err)
				}
			},
		})
	})
}
