package operations

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
	"github.com/moostackhq/moostack/internal/store"
)

const (
	defaultLeaseTTL              = 30 * time.Second
	defaultHeartbeatInterval     = 10 * time.Second
	finishStoreTimeout           = 10 * time.Second
	flushPassTimeout             = 5 * time.Second
	minFlushEntryTimeout         = 250 * time.Millisecond
	callFlushTimeout             = 2 * time.Second
	maxSubscribers               = 64
	maxPendingFinalizations      = 64
	defaultEventReplayPageSize   = 128
	defaultMaxBuildLogBytesPerOp = 2 << 20
	defaultMaxTotalBuildLogBytes = 32 << 20
	defaultKeepRecentBuildLogOps = 25
	defaultDurableLockTTL        = 5 * time.Minute
	maxDurableLockTTL            = 15 * time.Minute
)

var (
	ErrManagerClosed      = errors.New("operation manager is closed")
	ErrTooManySubscribers = errors.New("too many concurrent operation subscribers")
)

type opIDContextKey struct{}

func withOperationID(ctx context.Context, opID string) context.Context {
	return context.WithValue(ctx, opIDContextKey{}, opID)
}

func OperationID(ctx context.Context) string {
	id, _ := ctx.Value(opIDContextKey{}).(string)
	return id
}

type activeOperation struct {
	lostCh          <-chan struct{}
	loseLock        func()
	renewSem        chan struct{}
	mu              sync.Mutex
	latestExpiresAt time.Time
	renewed         chan struct{}
}

func newActiveOperation(expiresAt time.Time, lostCh <-chan struct{}, loseLock func()) *activeOperation {
	return &activeOperation{
		lostCh:          lostCh,
		loseLock:        loseLock,
		renewSem:        make(chan struct{}, 1),
		latestExpiresAt: expiresAt,
		renewed:         make(chan struct{}, 1),
	}
}

func (a *activeOperation) isLost() bool {
	if a.lostCh == nil {
		return false
	}
	select {
	case <-a.lostCh:
		return true
	default:
		return false
	}
}

func (a *activeOperation) recordRenewal(exp time.Time) {
	a.mu.Lock()
	if exp.After(a.latestExpiresAt) {
		a.latestExpiresAt = exp
	}
	a.mu.Unlock()
	select {
	case a.renewed <- struct{}{}:
	default:
	}
}

func (a *activeOperation) syncExpiresAt(cur time.Time) time.Time {
	a.mu.Lock()
	if a.latestExpiresAt.After(cur) {
		cur = a.latestExpiresAt
	}
	a.mu.Unlock()
	return cur
}

func (m *Manager) ConfirmOperationLock(ctx context.Context, opID string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if strings.TrimSpace(opID) == "" {
		return store.ErrLockNotOwned
	}
	m.lifeMu.Lock()
	if m.closed {
		m.lifeMu.Unlock()
		return ErrManagerClosed
	}
	m.wg.Add(1)
	m.lifeMu.Unlock()
	defer m.wg.Done()

	m.activeMu.Lock()
	active, ok := m.active[opID]
	m.activeMu.Unlock()
	if !ok || active.isLost() {
		return store.ErrLockNotOwned
	}

	callCtx, cancelCall := context.WithCancel(ctx)
	stopBase := context.AfterFunc(m.baseCtx, cancelCall)
	select {
	case active.renewSem <- struct{}{}:
	case <-active.lostCh:
		stopBase()
		cancelCall()
		return store.ErrLockNotOwned
	case <-callCtx.Done():
		stopBase()
		cancelCall()
		if m.baseCtx.Err() != nil {
			return ErrManagerClosed
		}
		return context.Cause(callCtx)
	}
	if active.isLost() {
		<-active.renewSem
		stopBase()
		cancelCall()
		return store.ErrLockNotOwned
	}
	updated, err := m.store.RenewOperationLock(callCtx, opID, m.bootID, m.now(), m.leaseTTL)
	if err == nil {
		active.recordRenewal(updated.ExpiresAt)
	} else if errors.Is(err, store.ErrLockNotOwned) {
		active.loseLock()
	}
	<-active.renewSem
	stopBase()
	cancelCall()
	if m.baseCtx.Err() != nil {
		return ErrManagerClosed
	}
	if err != nil {
		if errors.Is(err, store.ErrLockNotOwned) {
			return store.ErrLockNotOwned
		}
		return err
	}
	m.activeMu.Lock()
	cur, still := m.active[opID]
	m.activeMu.Unlock()
	if !still || cur != active || active.isLost() {
		return store.ErrLockNotOwned
	}
	if m.baseCtx.Err() != nil {
		return ErrManagerClosed
	}
	return nil
}

type Option func(*Manager)

func WithLeaseTTL(d time.Duration) Option {
	return func(m *Manager) {
		if d > 0 {
			m.leaseTTL = d
		}
	}
}

func WithHeartbeatInterval(d time.Duration) Option {
	return func(m *Manager) {
		if d > 0 {
			m.heartbeatInterval = d
		}
	}
}

func WithClock(fn func() time.Time) Option {
	return func(m *Manager) {
		if fn != nil {
			m.now = fn
		}
	}
}

func WithEventReplayPageSize(size int) Option {
	return func(m *Manager) {
		if size > 0 {
			m.eventReplayPageSize = size
		}
	}
}

func WithBuildLogLimits(perOpBytes, totalBytes int64, keepRecentOps int) Option {
	return func(m *Manager) {
		if perOpBytes > 0 {
			m.maxBuildLogBytesPerOp = perOpBytes
		}
		if totalBytes >= 0 {
			m.maxTotalBuildLogBytes = totalBytes
		}
		if keepRecentOps >= 0 {
			m.keepRecentBuildLogOps = keepRecentOps
		}
	}
}

func WithFlushPassTimeout(d time.Duration) Option {
	return func(m *Manager) {
		if d > 0 {
			m.flushPassTimeout = d
		}
	}
}

type StartRequest struct {
	Kind                string
	Target              string
	RequestHash         string
	IdempotencyKey      string
	ExpectedRevision    *int64
	AppRef              *model.AppRef
	ExpectedAppRevision *int64
}

type RunFunc func(ctx context.Context, op *Handle) error

type subscriber struct {
	notify chan struct{}
}

type pendingFinalization struct {
	id     string
	status store.OperationStatus
	opErr  string
	stages []store.OperationStage
	at     time.Time
}

// Manager coordinates Moostack server's single cluster-wide mutation lock,
// lease heartbeat renewal, durable operation log, crash recovery, and event
// stream replay.
type Manager struct {
	store                 store.Store
	bootID                string
	leaseTTL              time.Duration
	heartbeatInterval     time.Duration
	flushPassTimeout      time.Duration
	eventReplayPageSize   int
	maxBuildLogBytesPerOp int64
	maxTotalBuildLogBytes int64
	keepRecentBuildLogOps int
	now                   func() time.Time

	baseCtx    context.Context
	cancelBase context.CancelFunc
	lifeMu     sync.Mutex
	closed     bool
	wg         sync.WaitGroup

	subMu    sync.Mutex
	subCount int
	subs     map[string]map[*subscriber]struct{}

	pendingMu        sync.Mutex
	flushSem         chan struct{}
	hasFlushCursor   bool
	flushAfterAt     time.Time
	flushAfterID     string
	hasFocusCursor   bool
	focusAfterAt     time.Time
	focusAfterID     string
	focusNextFlush   bool
	pending          map[string]pendingFinalization
	finalizerRunning bool

	activeMu sync.Mutex
	active   map[string]*activeOperation
}

func New(st store.Store, bootID string, opts ...Option) *Manager {
	baseCtx, cancelBase := context.WithCancel(context.Background())
	m := &Manager{
		store:                 st,
		bootID:                bootID,
		leaseTTL:              defaultLeaseTTL,
		heartbeatInterval:     defaultHeartbeatInterval,
		flushPassTimeout:      flushPassTimeout,
		eventReplayPageSize:   defaultEventReplayPageSize,
		maxBuildLogBytesPerOp: defaultMaxBuildLogBytesPerOp,
		maxTotalBuildLogBytes: defaultMaxTotalBuildLogBytes,
		keepRecentBuildLogOps: defaultKeepRecentBuildLogOps,
		now:                   func() time.Time { return time.Now().UTC() },
		baseCtx:               baseCtx,
		cancelBase:            cancelBase,
		subs:                  map[string]map[*subscriber]struct{}{},
		flushSem:              make(chan struct{}, 1),
		pending:               map[string]pendingFinalization{},
		active:                map[string]*activeOperation{},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	if m.heartbeatInterval >= m.leaseTTL {
		m.heartbeatInterval = max(m.leaseTTL/3, time.Millisecond)
	}
	return m
}

func (m *Manager) BootID() string {
	return m.bootID
}

// Recover marks stale running operations from previous server boots as
// interrupted and releases any dead lock left behind by a crash.
func (m *Manager) Recover(ctx context.Context) (int, error) {
	n, err := m.store.RecoverInterruptedOperations(ctx, m.bootID, m.now())
	if err == nil && (m.maxTotalBuildLogBytes > 0 || m.keepRecentBuildLogOps > 0) {
		pruneCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_ = m.store.PruneOperationBuildLogs(pruneCtx, m.maxTotalBuildLogBytes, m.keepRecentBuildLogOps)
		cancel()
	}
	return n, err
}

// ClampDurableLockTTL clamps a requested durable lock TTL to the server's
// default and maximum bounds.
func ClampDurableLockTTL(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		return defaultDurableLockTTL
	}
	if ttl > maxDurableLockTTL {
		return maxDurableLockTTL
	}
	return ttl
}

func (m *Manager) AcquireDurableLock(ctx context.Context, kind string, ttl time.Duration) (store.OperationLock, error) {
	if kind == "" {
		return store.OperationLock{}, errors.New("operation kind is required")
	}
	if ctx.Err() != nil {
		return store.OperationLock{}, context.Cause(ctx)
	}
	ttl = ClampDurableLockTTL(ttl)
	m.lifeMu.Lock()
	if m.closed {
		m.lifeMu.Unlock()
		return store.OperationLock{}, ErrManagerClosed
	}
	m.wg.Add(1)
	m.lifeMu.Unlock()
	defer m.wg.Done()

	m.flushPendingForCall(ctx)
	if m.baseCtx.Err() != nil {
		return store.OperationLock{}, ErrManagerClosed
	}

	opID := "op_" + randomHex(8)
	ownerToken := randomHex(24)
	lk, interruptedOpID, err := m.store.AcquireDurableLock(ctx, opID, kind, m.bootID, ownerToken, m.now(), ttl)
	if err != nil {
		return store.OperationLock{}, err
	}
	if interruptedOpID != "" {
		m.broadcast(interruptedOpID)
	}
	return lk, nil
}

func (m *Manager) RenewDurableLock(ctx context.Context, opID, ownerToken string, ttl time.Duration) (store.OperationLock, error) {
	if ctx.Err() != nil {
		return store.OperationLock{}, context.Cause(ctx)
	}
	ttl = ClampDurableLockTTL(ttl)
	m.lifeMu.Lock()
	if m.closed {
		m.lifeMu.Unlock()
		return store.OperationLock{}, ErrManagerClosed
	}
	m.wg.Add(1)
	m.lifeMu.Unlock()
	defer m.wg.Done()

	return m.store.RenewDurableLock(ctx, opID, ownerToken, m.now(), ttl)
}

func (m *Manager) VerifyDurableLock(ctx context.Context, opID, ownerToken string) (store.OperationLock, error) {
	if ctx.Err() != nil {
		return store.OperationLock{}, context.Cause(ctx)
	}
	return m.store.VerifyDurableLock(ctx, opID, ownerToken, m.now())
}

func (m *Manager) FinishDurableLock(ctx context.Context, opID, ownerToken string, status store.OperationStatus, opErr string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	m.lifeMu.Lock()
	if m.closed {
		m.lifeMu.Unlock()
		return ErrManagerClosed
	}
	m.wg.Add(1)
	m.lifeMu.Unlock()
	defer m.wg.Done()

	err := m.store.FinishDurableLock(ctx, opID, ownerToken, status, opErr, m.now())
	if err == nil {
		m.broadcast(opID)
	}
	return err
}

// Start atomically validates ExpectedRevision, deduplicates on IdempotencyKey,
// acquires the cluster-wide operation lock, and runs fn detached from ctx;
// cancelling ctx does not cancel fn.
func (m *Manager) Start(ctx context.Context, req StartRequest, fn RunFunc) (store.Operation, bool, error) {
	if fn == nil {
		return store.Operation{}, false, errors.New("operation runner is required")
	}
	if req.Kind == "" {
		return store.Operation{}, false, errors.New("operation kind is required")
	}
	if ctx.Err() != nil {
		return store.Operation{}, false, context.Cause(ctx)
	}

	m.lifeMu.Lock()
	if m.closed {
		m.lifeMu.Unlock()
		return store.Operation{}, false, ErrManagerClosed
	}
	m.wg.Add(1)
	m.lifeMu.Unlock()

	m.flushPendingForCall(ctx)
	if m.baseCtx.Err() != nil {
		m.wg.Done()
		return store.Operation{}, false, ErrManagerClosed
	}

	opID := "op_" + randomHex(8)
	res, err := m.store.StartOperation(ctx, store.StartOperationParams{
		ID:                  opID,
		IdempotencyKey:      req.IdempotencyKey,
		Kind:                req.Kind,
		Target:              req.Target,
		RequestHash:         req.RequestHash,
		BootID:              m.bootID,
		ExpectedRevision:    req.ExpectedRevision,
		AppRef:              req.AppRef,
		ExpectedAppRevision: req.ExpectedAppRevision,
		Now:                 m.now(),
		LeaseTTL:            m.leaseTTL,
	})
	if err != nil {
		m.wg.Done()
		return store.Operation{}, false, err
	}
	if res.InterruptedOperationID != "" {
		m.broadcast(res.InterruptedOperationID)
	}
	if res.Deduplicated {
		m.wg.Done()
		return res.Operation, true, nil
	}

	go m.runOperation(res.Operation, res.Lock, fn)
	return res.Operation, false, nil
}

// RunSync acquires the cluster-wide operation lock, runs fn synchronously, and
// records the terminal operation status before returning.
func (m *Manager) RunSync(ctx context.Context, kind string, fn func(context.Context) error) error {
	return m.RunSyncRequest(ctx, StartRequest{Kind: kind}, fn)
}

// RunSyncRequest acquires the cluster-wide operation lock with req's revision
// preconditions, runs fn synchronously, and releases the lock before returning.
func (m *Manager) RunSyncRequest(ctx context.Context, req StartRequest, fn func(context.Context) error) error {
	if fn == nil {
		return errors.New("operation runner is required")
	}
	if req.Kind == "" {
		return errors.New("operation kind is required")
	}
	if req.IdempotencyKey != "" {
		return errors.New("idempotency key is not supported for synchronous operations")
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	m.lifeMu.Lock()
	if m.closed {
		m.lifeMu.Unlock()
		return ErrManagerClosed
	}
	m.wg.Add(1)
	m.lifeMu.Unlock()
	defer m.wg.Done()

	m.flushPendingForCall(ctx)
	if m.baseCtx.Err() != nil {
		return ErrManagerClosed
	}

	opID := "op_" + randomHex(8)
	res, err := m.store.StartOperation(ctx, store.StartOperationParams{
		ID:                  opID,
		Kind:                req.Kind,
		Target:              req.Target,
		RequestHash:         req.RequestHash,
		ExpectedRevision:    req.ExpectedRevision,
		AppRef:              req.AppRef,
		ExpectedAppRevision: req.ExpectedAppRevision,
		BootID:              m.bootID,
		Now:                 m.now(),
		LeaseTTL:            m.leaseTTL,
	})
	if err != nil {
		return err
	}
	if res.InterruptedOperationID != "" {
		m.broadcast(res.InterruptedOperationID)
	}

	lostCh := make(chan struct{})
	var loseOnce sync.Once
	runCtx, cancelRun := context.WithCancelCause(orchestrator.WithLock(withOperationID(ctx, res.Operation.ID), lostCh))
	defer cancelRun(nil)
	stopOnBase := context.AfterFunc(m.baseCtx, func() { cancelRun(ErrManagerClosed) })
	defer stopOnBase()

	loseLock := func() {
		loseOnce.Do(func() {
			close(lostCh)
			cancelRun(orchestrator.ErrLockLost)
		})
	}

	active := newActiveOperation(res.Lock.ExpiresAt, lostCh, loseLock)
	m.activeMu.Lock()
	m.active[res.Operation.ID] = active
	m.activeMu.Unlock()

	hbStop := make(chan struct{})
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		m.heartbeatLoop(res.Operation.ID, res.Lock.ExpiresAt, active, hbStop, loseLock)
	}()

	var runErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				runErr = fmt.Errorf("operation panicked: %v", r)
			}
		}()
		runErr = fn(runCtx)
	}()

	m.activeMu.Lock()
	delete(m.active, res.Operation.ID)
	m.activeMu.Unlock()

	close(hbStop)
	<-hbDone

	finalStatus := store.OpSucceeded
	finalErr := ""
	switch {
	case orchestrator.IsLockLost(runCtx, runErr):
		finalStatus = store.OpFailed
		finalErr = orchestrator.ErrLockLost.Error()
		if runErr == nil {
			runErr = orchestrator.ErrLockLost
		}
	case runErr != nil && m.baseCtx.Err() != nil && errors.Is(context.Cause(runCtx), ErrManagerClosed):
		finalStatus = store.OpInterrupted
		if !errors.Is(runErr, ErrManagerClosed) {
			finalErr = runErr.Error()
		} else {
			finalErr = "server shutting down"
		}
	case runErr != nil:
		finalStatus = store.OpFailed
		finalErr = runErr.Error()
	}

	finishErr := m.finishOperation(res.Operation.ID, finalStatus, finalErr, nil)
	m.broadcast(res.Operation.ID)
	if finishErr != nil && !(errors.Is(finishErr, store.ErrOperationNotRunning) && orchestrator.IsLockLost(runCtx, runErr)) {
		slog.Error("finalizing synchronous operation", "id", res.Operation.ID, "kind", req.Kind, "err", finishErr)
		wrapped := fmt.Errorf("finalizing operation %s: %w", res.Operation.ID, finishErr)
		if runErr == nil {
			return wrapped
		}
		return errors.Join(runErr, wrapped)
	}
	return runErr
}

func (m *Manager) runOperation(op store.Operation, lock store.OperationLock, fn RunFunc) {
	defer m.wg.Done()

	lostCh := make(chan struct{})
	var loseOnce sync.Once
	opCtx, cancelOp := context.WithCancelCause(orchestrator.WithLock(withOperationID(m.baseCtx, op.ID), lostCh))
	defer cancelOp(nil)

	loseLock := func() {
		loseOnce.Do(func() {
			close(lostCh)
			cancelOp(orchestrator.ErrLockLost)
		})
	}

	active := newActiveOperation(lock.ExpiresAt, lostCh, loseLock)
	m.activeMu.Lock()
	m.active[op.ID] = active
	m.activeMu.Unlock()

	hbStop := make(chan struct{})
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		m.heartbeatLoop(op.ID, lock.ExpiresAt, active, hbStop, loseLock)
	}()

	handle := &Handle{
		mgr: m,
		id:  op.ID,
	}

	var runErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				runErr = fmt.Errorf("operation panicked: %v", r)
			}
		}()
		runErr = fn(opCtx, handle)
	}()

	m.activeMu.Lock()
	delete(m.active, op.ID)
	m.activeMu.Unlock()

	close(hbStop)
	<-hbDone

	finalStatus := store.OpSucceeded
	finalErr := ""
	switch {
	case orchestrator.IsLockLost(opCtx, runErr):
		finalStatus = store.OpFailed
		finalErr = orchestrator.ErrLockLost.Error()
	case runErr != nil && m.baseCtx.Err() != nil && errors.Is(runErr, context.Canceled):
		finalStatus = store.OpInterrupted
		if runErr == context.Canceled || runErr.Error() == context.Canceled.Error() {
			finalErr = "server shutting down"
		} else {
			finalErr = runErr.Error()
		}
	case runErr != nil:
		finalStatus = store.OpFailed
		finalErr = runErr.Error()
	}

	stages := handle.snapshotStages()
	if finishErr := m.finishOperation(op.ID, finalStatus, finalErr, stages); finishErr != nil && !(errors.Is(finishErr, store.ErrOperationNotRunning) && orchestrator.IsLockLost(opCtx, runErr)) {
		slog.Error("finalizing operation", "id", op.ID, "kind", op.Kind, "err", finishErr)
	} else if op.Kind == "app.git_deploy" && (m.maxTotalBuildLogBytes > 0 || m.keepRecentBuildLogOps > 0) {
		pruneCtx, cancelPrune := context.WithTimeout(context.Background(), 2*time.Second)
		_ = m.store.PruneOperationBuildLogs(pruneCtx, m.maxTotalBuildLogBytes, m.keepRecentBuildLogOps)
		cancelPrune()
	}
	m.broadcast(op.ID)
}

func (m *Manager) finishOperation(id string, status store.OperationStatus, opErr string, stages []store.OperationStage) error {
	finishCtx, cancelFinish := context.WithTimeout(context.Background(), finishStoreTimeout)
	defer cancelFinish()

	backoffs := []time.Duration{
		25 * time.Millisecond,
		75 * time.Millisecond,
		200 * time.Millisecond,
	}
	var err error
	for attempt := 0; ; attempt++ {
		err = m.store.FinishOperation(finishCtx, id, m.bootID, status, opErr, stages, m.now())
		if err == nil || errors.Is(err, store.ErrOperationNotRunning) || errors.Is(err, store.ErrNotFound) {
			return err
		}
		if attempt >= len(backoffs) || finishCtx.Err() != nil {
			break
		}
		timer := time.NewTimer(backoffs[attempt])
		select {
		case <-finishCtx.Done():
			timer.Stop()
		case <-timer.C:
			continue
		}
		break
	}
	relCtx, cancelRel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRel()
	_ = m.store.ReleaseOperationLock(relCtx, id, m.bootID)
	m.enqueuePendingFinalization(pendingFinalization{
		id:     id,
		status: status,
		opErr:  opErr,
		stages: slices.Clone(stages),
		at:     m.now(),
	})
	return err
}

func (m *Manager) enqueuePendingFinalization(p pendingFinalization) {
	m.pendingMu.Lock()
	if m.pending == nil {
		m.pending = map[string]pendingFinalization{}
	}
	if _, exists := m.pending[p.id]; !exists && len(m.pending) >= maxPendingFinalizations {
		var oldestID string
		var oldestAt time.Time
		first := true
		for id, cur := range m.pending {
			if first || cur.at.Before(oldestAt) || (cur.at.Equal(oldestAt) && id < oldestID) {
				oldestID = id
				oldestAt = cur.at
				first = false
			}
		}
		if !first {
			delete(m.pending, oldestID)
		}
	}
	m.pending[p.id] = p
	startWorker := false
	m.lifeMu.Lock()
	if !m.closed && !m.finalizerRunning {
		m.finalizerRunning = true
		m.wg.Add(1)
		startWorker = true
	}
	m.lifeMu.Unlock()
	m.pendingMu.Unlock()

	if startWorker {
		go m.runPendingFinalizer()
	}
}

func (m *Manager) flushPendingForCall(ctx context.Context) {
	flushCtx, cancelFlush := context.WithTimeout(ctx, callFlushTimeout)
	stopOnBase := context.AfterFunc(m.baseCtx, cancelFlush)
	m.flushPendingFinalizationsWithMode(flushCtx, false)
	stopOnBase()
	cancelFlush()
}

func (m *Manager) runPendingFinalizer() {
	defer m.wg.Done()
	const initialDelay = 50 * time.Millisecond
	const maxDelay = 2 * time.Second
	delay := initialDelay
	for {
		timer := time.NewTimer(delay)
		select {
		case <-m.baseCtx.Done():
			timer.Stop()
			m.pendingMu.Lock()
			m.finalizerRunning = false
			m.pendingMu.Unlock()
			return
		case <-timer.C:
		}

		empty, progressed := m.flushPendingFinalizations(m.baseCtx)
		if empty {
			m.pendingMu.Lock()
			if len(m.pending) == 0 {
				m.finalizerRunning = false
				m.pendingMu.Unlock()
				return
			}
			m.pendingMu.Unlock()
			delay = initialDelay
			continue
		}
		if progressed {
			delay = initialDelay
		} else {
			delay = min(delay*2, maxDelay)
		}
	}
}

func (m *Manager) flushPendingFinalizations(ctx context.Context) (bool, bool) {
	return m.flushPendingFinalizationsWithMode(ctx, true)
}

func (m *Manager) flushPendingFinalizationsWithMode(ctx context.Context, allowFocus bool) (bool, bool) {
	if ctx.Err() != nil {
		return false, false
	}
	m.pendingMu.Lock()
	if len(m.pending) == 0 {
		m.pendingMu.Unlock()
		return true, false
	}
	m.pendingMu.Unlock()

	select {
	case m.flushSem <- struct{}{}:
	case <-ctx.Done():
		return false, false
	}
	defer func() { <-m.flushSem }()

	m.pendingMu.Lock()
	if len(m.pending) == 0 {
		m.pendingMu.Unlock()
		return true, false
	}
	snapshot := make([]pendingFinalization, 0, len(m.pending))
	for _, p := range m.pending {
		snapshot = append(snapshot, p)
	}
	m.pendingMu.Unlock()

	slices.SortFunc(snapshot, func(a, b pendingFinalization) int {
		if a.at.Before(b.at) {
			return -1
		}
		if a.at.After(b.at) {
			return 1
		}
		if a.id < b.id {
			return -1
		}
		if a.id > b.id {
			return 1
		}
		return 0
	})

	passTimeout := m.flushPassTimeout
	if passTimeout <= 0 {
		passTimeout = flushPassTimeout
	}
	passCtx, cancelPass := context.WithTimeout(ctx, passTimeout)
	defer cancelPass()
	passDeadline, _ := passCtx.Deadline()

	focusMode := allowFocus && m.focusNextFlush && len(snapshot) > 1
	start := 0
	var (
		hasCursor bool
		cursorAt  time.Time
		cursorID  string
	)
	if focusMode && m.hasFocusCursor {
		hasCursor = true
		cursorAt = m.focusAfterAt
		cursorID = m.focusAfterID
	} else if m.hasFlushCursor {
		hasCursor = true
		cursorAt = m.flushAfterAt
		cursorID = m.flushAfterID
	}
	if hasCursor {
		for idx, p := range snapshot {
			if p.at.After(cursorAt) || (p.at.Equal(cursorAt) && p.id > cursorID) {
				start = idx
				break
			}
		}
	}
	attempted := 0
	var lastAttempted pendingFinalization
	progressed := false
	for i := range len(snapshot) {
		if passCtx.Err() != nil {
			break
		}
		remTime := time.Until(passDeadline)
		if remTime <= 0 {
			break
		}
		p := snapshot[(start+i)%len(snapshot)]
		attempted++
		lastAttempted = p
		remainingEntries := len(snapshot) - i
		var entryBudget time.Duration
		if focusMode && i == 0 {
			entryBudget = remTime
		} else {
			entryBudget = remTime / time.Duration(remainingEntries)
			if remainingEntries > 1 {
				minBudget := min(remTime, minFlushEntryTimeout)
				if entryBudget < minBudget {
					entryBudget = minBudget
				}
			}
		}
		entryCtx, cancelEntry := context.WithTimeout(passCtx, entryBudget)
		err := m.store.FinishOperation(entryCtx, p.id, m.bootID, p.status, p.opErr, p.stages, p.at)
		if err == nil || errors.Is(err, store.ErrOperationNotRunning) || errors.Is(err, store.ErrNotFound) {
			cancelEntry()
			m.pendingMu.Lock()
			delete(m.pending, p.id)
			m.pendingMu.Unlock()
			progressed = true
			m.broadcast(p.id)
			continue
		}
		if entryCtx.Err() == nil && passCtx.Err() == nil {
			relCtx, cancelRel := context.WithTimeout(entryCtx, min(2*time.Second, entryBudget))
			_ = m.store.ReleaseOperationLock(relCtx, p.id, m.bootID)
			cancelRel()
		}
		cancelEntry()
		if passCtx.Err() != nil {
			break
		}
	}
	if attempted > 0 {
		if focusMode && !progressed {
			m.hasFocusCursor = true
			m.focusAfterAt = snapshot[start].at
			m.focusAfterID = snapshot[start].id
		} else {
			if progressed {
				m.hasFocusCursor = false
			}
			m.hasFlushCursor = true
			if attempted >= len(snapshot) {
				m.flushAfterAt = snapshot[start].at
				m.flushAfterID = snapshot[start].id
			} else {
				m.flushAfterAt = lastAttempted.at
				m.flushAfterID = lastAttempted.id
			}
		}
	}
	if allowFocus {
		if progressed || len(snapshot) <= 1 {
			m.focusNextFlush = false
		} else {
			m.focusNextFlush = !focusMode
		}
	}

	m.pendingMu.Lock()
	empty := len(m.pending) == 0
	m.pendingMu.Unlock()
	return empty, progressed
}

func (m *Manager) heartbeatLoop(opID string, expiresAt time.Time, active *activeOperation, stop <-chan struct{}, loseLock func()) {
	ticker := time.NewTicker(m.heartbeatInterval)
	defer ticker.Stop()

	hbCtx, cancelHB := context.WithCancel(context.Background())
	defer cancelHB()
	go func() {
		select {
		case <-stop:
			cancelHB()
		case <-hbCtx.Done():
		}
	}()

	resetExpiry := func(t *time.Timer, next time.Time) {
		if !t.Stop() {
			select {
			case <-t.C:
			default:
			}
		}
		t.Reset(max(next.Sub(m.now()), time.Millisecond))
	}

	expiryTimer := time.NewTimer(max(expiresAt.Sub(m.now()), 0))
	defer expiryTimer.Stop()

	for {
		select {
		case <-stop:
			return
		case <-active.lostCh:
			return
		case <-active.renewed:
			if next := active.syncExpiresAt(expiresAt); next.After(expiresAt) {
				expiresAt = next
				resetExpiry(expiryTimer, expiresAt)
			}
		case <-expiryTimer.C:
			expiresAt = active.syncExpiresAt(expiresAt)
			if !expiresAt.After(m.now()) {
				loseLock()
				return
			}
			expiryTimer.Reset(max(expiresAt.Sub(m.now()), time.Millisecond))
		case <-ticker.C:
			if active.isLost() {
				return
			}
			expiresAt = active.syncExpiresAt(expiresAt)
			rem := expiresAt.Sub(m.now())
			if rem <= 0 {
				loseLock()
				return
			}
			renewTimeout := min(m.heartbeatInterval, 5*time.Second, rem)
			renewCtx, cancel := context.WithTimeout(hbCtx, renewTimeout)
			var (
				updated store.OperationLock
				err     error
			)
			select {
			case active.renewSem <- struct{}{}:
				if active.isLost() {
					<-active.renewSem
					cancel()
					return
				}
				expiresAt = active.syncExpiresAt(expiresAt)
				if !expiresAt.After(m.now()) {
					loseLock()
					<-active.renewSem
					cancel()
					return
				}
				updated, err = m.store.RenewOperationLock(renewCtx, opID, m.bootID, m.now(), m.leaseTTL)
				if errors.Is(err, store.ErrLockNotOwned) {
					loseLock()
					<-active.renewSem
					cancel()
					return
				}
				if err == nil {
					active.recordRenewal(updated.ExpiresAt)
				}
				<-active.renewSem
			case <-active.lostCh:
				cancel()
				return
			case <-renewCtx.Done():
				err = renewCtx.Err()
			}
			cancel()
			if err == nil {
				expiresAt = active.syncExpiresAt(updated.ExpiresAt)
				resetExpiry(expiryTimer, expiresAt)
			} else {
				expiresAt = active.syncExpiresAt(expiresAt)
				if !expiresAt.After(m.now()) {
					loseLock()
					return
				}
			}
		}
	}
}

func (m *Manager) Get(ctx context.Context, id string) (store.Operation, error) {
	return m.store.GetOperation(ctx, id)
}

func (m *Manager) List(ctx context.Context, limit int) ([]store.Operation, error) {
	return m.store.ListOperations(ctx, limit)
}

func (m *Manager) ListRecentEvents(ctx context.Context, opID, eventType string, limit int) ([]store.OperationEvent, error) {
	return m.store.ListRecentOperationEvents(ctx, opID, eventType, limit)
}

// Subscribe replays persisted operation events with seq > afterSeq and streams
// live updates until the operation reaches a terminal state or ctx is cancelled.
// Cancelling ctx detaches the subscriber without affecting the running operation.
func (m *Manager) Subscribe(ctx context.Context, opID string, afterSeq int64) (<-chan store.OperationEvent, func(), error) {
	if _, err := m.store.GetOperation(ctx, opID); err != nil {
		return nil, nil, err
	}
	m.lifeMu.Lock()
	if m.closed {
		m.lifeMu.Unlock()
		return nil, nil, ErrManagerClosed
	}
	m.wg.Add(1)
	m.lifeMu.Unlock()

	sub := &subscriber{notify: make(chan struct{}, 1)}
	if !m.addSubscriber(opID, sub) {
		m.wg.Done()
		return nil, nil, ErrTooManySubscribers
	}

	subCtx, cancelSub := context.WithCancel(ctx)
	stopOnBase := context.AfterFunc(m.baseCtx, cancelSub)
	out := make(chan store.OperationEvent, 16)

	pageSize := m.eventReplayPageSize
	if pageSize <= 0 {
		pageSize = defaultEventReplayPageSize
	}

	go func() {
		defer m.wg.Done()
		defer stopOnBase()
		defer cancelSub()
		defer close(out)
		defer m.removeSubscriber(opID, sub)

		cursor := afterSeq
		drainPages := func() bool {
			for {
				events, err := m.store.ListOperationEventsPage(subCtx, opID, cursor, pageSize)
				if err != nil {
					return false
				}
				for _, ev := range events {
					cursor = ev.Seq
					select {
					case out <- ev:
					case <-subCtx.Done():
						return false
					}
				}
				if len(events) < pageSize {
					return true
				}
			}
		}

		for {
			if !drainPages() {
				return
			}

			op, err := m.store.GetOperation(subCtx, opID)
			if err != nil {
				return
			}
			if op.Status.Terminal() {
				// Drain any events written before the terminal status update.
				_ = drainPages()
				return
			}

			select {
			case <-sub.notify:
			case <-subCtx.Done():
				return
			}
		}
	}()

	var once sync.Once
	unsub := func() {
		once.Do(cancelSub)
	}
	return out, unsub, nil
}

func (m *Manager) Shutdown(ctx context.Context) {
	m.lifeMu.Lock()
	m.closed = true
	m.lifeMu.Unlock()

	m.cancelBase()
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}

	flushCtx, cancelFlush := context.WithTimeout(ctx, 2*time.Second)
	m.flushPendingFinalizations(flushCtx)
	cancelFlush()
}

func (m *Manager) addSubscriber(opID string, sub *subscriber) bool {
	m.subMu.Lock()
	defer m.subMu.Unlock()
	if m.subCount >= maxSubscribers {
		return false
	}
	if m.subs[opID] == nil {
		m.subs[opID] = map[*subscriber]struct{}{}
	}
	m.subs[opID][sub] = struct{}{}
	m.subCount++
	return true
}

func (m *Manager) removeSubscriber(opID string, sub *subscriber) {
	m.subMu.Lock()
	defer m.subMu.Unlock()
	if set := m.subs[opID]; set != nil {
		if _, ok := set[sub]; ok {
			delete(set, sub)
			m.subCount--
		}
		if len(set) == 0 {
			delete(m.subs, opID)
		}
	}
}

func (m *Manager) broadcast(opID string) {
	m.subMu.Lock()
	defer m.subMu.Unlock()
	for sub := range m.subs[opID] {
		select {
		case sub.notify <- struct{}{}:
		default:
		}
	}
}

// Handle is passed to a running operation to persist events and stage checkpoints.
type Handle struct {
	mgr                *Manager
	id                 string
	mu                 sync.Mutex
	stages             []store.OperationStage
	buildLogBytes      int64
	buildLogTruncated  bool
	buildLogTruncating bool
}

func (h *Handle) ID() string {
	return h.id
}

func (h *Handle) Emit(ctx context.Context, eventType string, payload any) error {
	raw := "{}"
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("encoding operation event payload: %w", err)
		}
		raw = string(b)
	}
	var (
		isTruncMarker bool
		addedBytes    int64
	)
	if eventType == "build_log" && h.mgr.maxBuildLogBytesPerOp > 0 {
		h.mu.Lock()
		if h.buildLogTruncated || h.buildLogTruncating {
			h.mu.Unlock()
			return nil
		}
		if h.buildLogBytes+int64(len(raw)) > h.mgr.maxBuildLogBytesPerOp {
			h.buildLogTruncating = true
			isTruncMarker = true
			h.mu.Unlock()
			marker, _ := json.Marshal(struct {
				Line      string `json:"line"`
				Truncated bool   `json:"truncated"`
			}{
				Line:      "[build log truncated: output exceeded log size limit]",
				Truncated: true,
			})
			raw = string(marker)
		} else {
			addedBytes = int64(len(raw))
			h.buildLogBytes += addedBytes
			h.mu.Unlock()
		}
	}
	_, err := h.mgr.store.AppendOperationEvent(ctx, store.OperationEvent{
		OperationID: h.id,
		Type:        eventType,
		PayloadJSON: raw,
		CreatedAt:   h.mgr.now(),
	})
	if err != nil {
		if isTruncMarker || addedBytes > 0 {
			h.mu.Lock()
			if isTruncMarker {
				h.buildLogTruncating = false
			}
			if addedBytes > 0 {
				h.buildLogBytes = max(0, h.buildLogBytes-addedBytes)
			}
			h.mu.Unlock()
		}
		return err
	}
	if isTruncMarker {
		h.mu.Lock()
		h.buildLogTruncated = true
		h.buildLogTruncating = false
		h.mu.Unlock()
	}
	h.mgr.broadcast(h.id)
	return nil
}

func (h *Handle) Checkpoint(ctx context.Context, stage store.OperationStage) error {
	now := h.mgr.now()
	if stage.UpdatedAt.IsZero() {
		stage.UpdatedAt = now
	}
	h.mu.Lock()
	next := make([]store.OperationStage, len(h.stages))
	copy(next, h.stages)
	updated := false
	for i := range next {
		if next[i].Name == stage.Name && next[i].Target == stage.Target {
			next[i] = stage
			updated = true
			break
		}
	}
	if !updated {
		next = append(next, stage)
	}
	if err := h.mgr.store.UpdateOperationStages(ctx, h.id, next, now); err != nil {
		h.mu.Unlock()
		return err
	}
	h.stages = next
	h.mu.Unlock()
	return h.Emit(ctx, "stage", stage)
}

func (h *Handle) snapshotStages() []store.OperationStage {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.stages) == 0 {
		return nil
	}
	out := make([]store.OperationStage, len(h.stages))
	copy(out, h.stages)
	return out
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
