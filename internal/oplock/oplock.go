package oplock

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

const LockReady = "operation-lock-held"

const LockScript = `mkdir -p /run/moostack
exec 9>>/run/moostack/operation.lock
flock -n 9 || {
	echo "another mooctl operation is running on this cluster; wait for it to finish" >&2
	exit 1
}
echo ` + LockReady + `
while timeout 45 sh -c 'IFS= read -r _' 9>&-; do :; done`

const AppliedCommitFile = "/var/lib/moostack/applied-commit"

const ServerManagedSentinel = "managed-by-moostack-server"

const finishTimeout = 2 * time.Minute

type Held interface {
	Done() <-chan struct{}
	Close() error
}

type Locker interface {
	Lock(ctx context.Context) (Held, error)
}

type Lease struct {
	ctx  context.Context
	stop func()
	once sync.Once
}

func (l *Lease) Context() context.Context {
	if l == nil || l.ctx == nil {
		return context.Background()
	}
	return l.ctx
}

func (l *Lease) Release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		if l.stop != nil {
			l.stop()
		}
	})
}

type noLock struct{}

func (noLock) Done() <-chan struct{} { return nil }
func (noLock) Close() error          { return nil }

func Acquire(ctx context.Context, locker Locker) (*Lease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	var held Held = noLock{}
	if locker != nil {
		var err error
		held, err = locker.Lock(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, fmt.Errorf("taking the operation lock: %w", err)
		}
		if held == nil {
			return nil, errors.New("taking the operation lock: locker returned nil lock")
		}
		if ctx.Err() != nil {
			_ = held.Close()
			return nil, context.Cause(ctx)
		}
	}
	done := held.Done()
	opCtx, cancel := context.WithCancelCause(orchestrator.WithLock(ctx, done))
	if done != nil {
		select {
		case <-done:
			cancel(orchestrator.ErrLockLost)
		default:
			go func() {
				select {
				case <-done:
					cancel(orchestrator.ErrLockLost)
				case <-opCtx.Done():
				}
			}()
		}
	}
	return &Lease{
		ctx: opCtx,
		stop: func() {
			cancel(context.Canceled)
			_ = held.Close()
		},
	}, nil
}

type Options struct {
	Locker        Locker
	CheckIdentity bool
}

type CommitResult struct {
	CommitID string
	PushErr  error
}

type Operation struct {
	lease  *Lease
	repo   gitrepo.Repo
	remote bool
}

func Sync(ctx context.Context, dir string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	remote, err := repo.HasRemote(ctx)
	if err != nil || !remote {
		if err != nil && ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return err
	}
	return updateRepo(ctx, repo, dir)
}

func Begin(ctx context.Context, dir string, opts Options) (*Operation, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, err
	}
	if opts.CheckIdentity {
		if err := repo.CheckIdentity(ctx); err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, err
		}
	}
	remote, err := repo.HasRemote(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, err
	}
	lease, err := Acquire(ctx, opts.Locker)
	if err != nil {
		return nil, err
	}
	opCtx := lease.Context()
	if opCtx.Err() != nil {
		lease.Release()
		return nil, context.Cause(opCtx)
	}
	if remote {
		if err := updateRepo(opCtx, repo, dir); err != nil {
			lease.Release()
			return nil, err
		}
	}
	return &Operation{
		lease:  lease,
		repo:   repo,
		remote: remote,
	}, nil
}

func (o *Operation) Context() context.Context {
	if o == nil || o.lease == nil {
		return context.Background()
	}
	return o.lease.Context()
}

func (o *Operation) HasRemote() bool {
	return o != nil && o.remote
}

func (o *Operation) Release() {
	if o == nil || o.lease == nil {
		return
	}
	o.lease.Release()
}

func (o *Operation) Commit(ctx context.Context, message string) (CommitResult, error) {
	if o == nil || o.repo.Dir == "" {
		return CommitResult{}, errors.New("operation is not active")
	}
	return o.CommitWith(ctx, func(ctx context.Context) (string, error) {
		return o.repo.Commit(ctx, message)
	})
}

func (o *Operation) CommitFiles(ctx context.Context, message string, paths ...string) (CommitResult, error) {
	if o == nil || o.repo.Dir == "" {
		return CommitResult{}, errors.New("operation is not active")
	}
	return o.CommitWith(ctx, func(ctx context.Context) (string, error) {
		return o.repo.CommitFiles(ctx, message, paths...)
	})
}

func (o *Operation) CommitWith(ctx context.Context, commitFn func(context.Context) (string, error)) (CommitResult, error) {
	if o == nil || o.repo.Dir == "" {
		return CommitResult{}, errors.New("operation is not active")
	}
	if commitFn == nil {
		return CommitResult{}, errors.New("commit function is required")
	}
	finishCtx, cancel := finishing(ctx)
	defer cancel()
	commit, err := commitFn(finishCtx)
	if err != nil {
		return CommitResult{}, fmt.Errorf("the cluster changed, but committing it failed: %w; commit %s yourself", err, o.repo.Dir)
	}
	var pushErr error
	if o.remote {
		if err := o.repo.Push(finishCtx); err != nil {
			pushErr = err
		}
	}
	return CommitResult{CommitID: commit, PushErr: pushErr}, nil
}

func finishing(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
}

func updateRepo(ctx context.Context, repo gitrepo.Repo, dir string) error {
	if err := repo.Update(ctx); err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if errors.Is(err, gitrepo.ErrDiverged) {
			return fmt.Errorf("%w; merge the remote's commits into %s with git pull --no-rebase, then run again", err, dir)
		}
		return err
	}
	return nil
}
