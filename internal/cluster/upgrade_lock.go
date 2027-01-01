package cluster

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/store"
)

const (
	upgradeLockTTL          = 5 * time.Minute
	backfillUpgradeLockTTL  = 2 * time.Minute
	upgradeLockRenewTimeout = 15 * time.Second
	upgradeLockMaxMargin    = 5 * time.Second
	upgradeLockMaxRetryWait = 2 * time.Second
	upgradeLockMinWait      = 5 * time.Millisecond
)

type upgradeLockLease struct {
	parent     context.Context
	client     UpgradeLockClient
	ttl        time.Duration
	lostCh     chan struct{}
	opCancel   context.CancelCauseFunc
	keepCancel context.CancelFunc
	done       chan struct{}
	resetCh    chan struct{}

	stopOnce sync.Once
	lostOnce sync.Once

	mu           sync.Mutex
	res          UpgradeLockReservation
	lastStart    time.Time
	effTTL       time.Duration
	safeDeadline time.Time
	lost         bool
}

func startUpgradeLockLease(parent context.Context, client UpgradeLockClient, kind string, ttl time.Duration) (context.Context, *upgradeLockLease, error) {
	reqStart := time.Now()
	res, err := client.AcquireUpgradeLock(parent, kind, ttl)
	if err != nil {
		return parent, nil, err
	}
	effTTL := effectiveUpgradeLockTTL(ttl, res.TTL, reqStart, res.ExpiresAt)
	_, margin, _ := upgradeLockSchedule(effTTL)
	lostCh := make(chan struct{})
	opCtx, opCancel := context.WithCancelCause(parent)
	opCtx = orchestrator.WithLock(opCtx, lostCh)
	keepCtx, keepCancel := context.WithCancel(context.Background())

	lease := &upgradeLockLease{
		parent:       parent,
		client:       client,
		ttl:          ttl,
		lostCh:       lostCh,
		opCancel:     opCancel,
		keepCancel:   keepCancel,
		done:         make(chan struct{}),
		resetCh:      make(chan struct{}, 1),
		res:          res,
		lastStart:    reqStart,
		effTTL:       effTTL,
		safeDeadline: reqStart.Add(effTTL - margin),
	}
	go lease.run(keepCtx)
	return opCtx, lease, nil
}

func effectiveUpgradeLockTTL(requested, granted time.Duration, reqStart, expiresAt time.Time) time.Duration {
	if granted > 0 {
		return granted
	}
	eff := requested
	if eff <= 0 {
		eff = upgradeLockTTL
	}
	if !expiresAt.IsZero() {
		if rem := expiresAt.Sub(reqStart); rem > 0 && rem < eff {
			eff = rem
		}
	}
	return eff
}

func upgradeLockSchedule(effTTL time.Duration) (renewAfter, margin, retryDelay time.Duration) {
	margin = min(effTTL/10, upgradeLockMaxMargin)
	if margin <= 0 {
		margin = time.Millisecond
	}
	renewAfter = max(effTTL/3, upgradeLockMinWait)
	if renewAfter >= effTTL-margin {
		renewAfter = max((effTTL-margin)/2, time.Millisecond)
	}
	retryDelay = min(max(effTTL/10, upgradeLockMinWait), upgradeLockMaxRetryWait)
	return renewAfter, margin, retryDelay
}

func (l *upgradeLockLease) scheduleSnapshot() (renewAt, safeDeadline time.Time, retryDelay time.Duration) {
	l.mu.Lock()
	lastStart := l.lastStart
	effTTL := l.effTTL
	safeDeadline = l.safeDeadline
	l.mu.Unlock()
	renewAfter, _, retryDelay := upgradeLockSchedule(effTTL)
	return lastStart.Add(renewAfter), safeDeadline, retryDelay
}

func (l *upgradeLockLease) currentSafeDeadline() time.Time {
	l.mu.Lock()
	d := l.safeDeadline
	l.mu.Unlock()
	return d
}

func (l *upgradeLockLease) run(keepCtx context.Context) {
	defer close(l.done)

	for {
		renewAt, safeDeadline, retryDelay := l.scheduleSnapshot()

		ok, reset := waitUntilOrReset(keepCtx, l.parent, l.resetCh, renewAt)
		if !ok {
			return
		}
		if reset {
			continue
		}

		for {
			safeDeadline = l.currentSafeDeadline()
			remaining := time.Until(safeDeadline)
			if remaining <= 0 {
				l.markLost()
				return
			}
			callTimeout := min(upgradeLockRenewTimeout, remaining)
			if callTimeout < time.Millisecond {
				callTimeout = time.Millisecond
			}
			callCtx, callCancel := context.WithTimeout(keepCtx, callTimeout)
			attemptStart := time.Now()
			cur := l.Reservation()
			renewed, err := l.client.RenewUpgradeLock(callCtx, cur.OperationID, cur.Token, l.ttl)
			callCancel()

			if keepCtx.Err() != nil || l.parent.Err() != nil {
				return
			}
			if err == nil {
				l.updateReservation(renewed, attemptStart)
				break
			}
			if isUpgradeLockLostError(err) {
				l.markLost()
				return
			}
			latestDeadline := l.currentSafeDeadline()
			if latestDeadline.After(safeDeadline) {
				break
			}
			remAfter := time.Until(latestDeadline)
			if remAfter <= 0 {
				l.markLost()
				return
			}
			wait := min(retryDelay, remAfter)
			ok, reset := waitUntilOrReset(keepCtx, l.parent, l.resetCh, time.Now().Add(wait))
			if !ok {
				return
			}
			if reset {
				break
			}
		}
	}
}

func waitUntilOrReset(keepCtx, parentCtx context.Context, resetCh <-chan struct{}, target time.Time) (ok, reset bool) {
	d := time.Until(target)
	if d <= 0 {
		select {
		case <-resetCh:
			return keepCtx.Err() == nil && parentCtx.Err() == nil, true
		default:
			return keepCtx.Err() == nil && parentCtx.Err() == nil, false
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-keepCtx.Done():
		return false, false
	case <-parentCtx.Done():
		return false, false
	case <-resetCh:
		return keepCtx.Err() == nil && parentCtx.Err() == nil, true
	case <-timer.C:
		return keepCtx.Err() == nil && parentCtx.Err() == nil, false
	}
}

func (l *upgradeLockLease) updateReservation(renewed UpgradeLockReservation, attemptStart time.Time) {
	effTTL := effectiveUpgradeLockTTL(l.ttl, renewed.TTL, attemptStart, renewed.ExpiresAt)
	_, margin, _ := upgradeLockSchedule(effTTL)
	newSafeDeadline := attemptStart.Add(effTTL - margin)

	advanced := false
	l.mu.Lock()
	if renewed.OperationID == "" {
		renewed.OperationID = l.res.OperationID
	}
	if renewed.Token == "" {
		renewed.Token = l.res.Token
	}
	if !l.res.ExpiresAt.IsZero() && (renewed.ExpiresAt.IsZero() || !renewed.ExpiresAt.After(l.res.ExpiresAt)) {
		renewed.ExpiresAt = l.res.ExpiresAt
	}
	l.res = renewed
	if newSafeDeadline.After(l.safeDeadline) {
		l.lastStart = attemptStart
		l.effTTL = effTTL
		l.safeDeadline = newSafeDeadline
		advanced = true
	}
	l.mu.Unlock()
	if advanced {
		select {
		case l.resetCh <- struct{}{}:
		default:
		}
	}
}

func (l *upgradeLockLease) markLost() {
	l.lostOnce.Do(func() {
		l.mu.Lock()
		l.lost = true
		l.mu.Unlock()
		close(l.lostCh)
		l.opCancel(orchestrator.ErrLockLost)
	})
}

func (l *upgradeLockLease) Lost() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	lost := l.lost
	l.mu.Unlock()
	return lost
}

func (l *upgradeLockLease) Reservation() UpgradeLockReservation {
	l.mu.Lock()
	res := l.res
	l.mu.Unlock()
	return res
}

func (l *upgradeLockLease) RenewNow(ctx context.Context) error {
	if l == nil {
		return nil
	}
	if l.Lost() {
		return orchestrator.ErrLockLost
	}
	attemptStart := time.Now()
	cur := l.Reservation()
	renewed, err := l.client.RenewUpgradeLock(ctx, cur.OperationID, cur.Token, l.ttl)
	if err != nil {
		if l.Lost() || isUpgradeLockLostError(err) {
			l.markLost()
			return orchestrator.ErrLockLost
		}
		return err
	}
	l.updateReservation(renewed, attemptStart)
	return nil
}

func (l *upgradeLockLease) Stop() {
	if l == nil {
		return
	}
	l.stopOnce.Do(func() {
		l.keepCancel()
		<-l.done
		l.opCancel(nil)
	})
}

func (l *upgradeLockLease) Release(failed bool, errMsg string) error {
	if l == nil {
		return nil
	}
	l.Stop()
	if l.Lost() {
		if !failed {
			return orchestrator.ErrLockLost
		}
		return nil
	}
	res := l.Reservation()
	relCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err := l.client.ReleaseUpgradeLock(relCtx, res.OperationID, res.Token, failed, errMsg)
	if err != nil && isUpgradeLockLostError(err) {
		l.markLost()
		if !failed {
			return orchestrator.ErrLockLost
		}
		return nil
	}
	return err
}

func isUpgradeLockLostError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, store.ErrLockNotOwned) || errors.Is(err, store.ErrNotFound) || errors.Is(err, orchestrator.ErrLockLost) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "lock is no longer held") ||
		strings.Contains(msg, "lock not owned") ||
		strings.Contains(msg, "lock_not_owned") ||
		strings.Contains(msg, "lock_lost")
}
