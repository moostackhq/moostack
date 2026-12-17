package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/gitrepo"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

type operation struct {
	env    Env
	repo   gitrepo.Repo
	remote bool
	lock   held
	stop   context.CancelFunc
}

type held interface {
	Done() <-chan struct{}
	Close() error
}

const LockScript = `mkdir -p /run/moostack
exec 9>>/run/moostack/operation.lock
flock -n 9 || {
	echo "another mooctl operation is running on this cluster; wait for it to finish" >&2
	exit 1
}
echo ` + LockReady + `
while timeout 45 sh -c 'IFS= read -r _' 9>&-; do :; done`

const LockReady = "operation-lock-held"

const AppliedCommitFile = "/var/lib/moostack/applied-commit"

const AppliedCommitScript = `if [ -e ` + AppliedCommitFile + ` ]; then c=$(cat ` + AppliedCommitFile + `) || exit 1; echo "${c:-empty}"; fi`

type lockHost interface {
	lock(ctx context.Context) (held, error)
	appliedCommit(ctx context.Context) (string, error)
	recordCommit(ctx context.Context, commit string) error
}

type remoteHost struct{ r remote }

func (h remoteHost) lock(ctx context.Context) (held, error) { return h.r.Lock(ctx) }

func (h remoteHost) appliedCommit(ctx context.Context) (string, error) {
	out, err := run(ctx, h.r, AppliedCommitScript, "")
	if err != nil {
		return "", fmt.Errorf("reading the commit the cluster applied: %w", err)
	}
	return strings.TrimSpace(out), nil
}

func (h remoteHost) recordCommit(ctx context.Context, commit string) error {
	return upload(ctx, h.r, AppliedCommitFile, commit+"\n", 0o644)
}

var commitID = regexp.MustCompile(`^([0-9a-f]{40}|[0-9a-f]{64})$`)

const finishTimeout = 2 * time.Minute

var errLockLost = orchestrator.ErrLockLost

func begin(ctx context.Context, env Env, dir string, lockOn lockHost, checkApplied bool) (*operation, context.Context, error) {
	repo, err := gitrepo.Open(ctx, dir)
	if err != nil {
		return nil, nil, err
	}
	if err := repo.CheckIdentity(ctx); err != nil {
		return nil, nil, err
	}
	remote, err := repo.HasRemote(ctx)
	if err != nil {
		return nil, nil, err
	}
	var lock held = noLock{}
	if lockOn != nil {
		if lock, err = lockOn.lock(ctx); err != nil {
			return nil, nil, fmt.Errorf("taking the operation lock: %w", err)
		}
	}
	opCtx, cancel := context.WithCancelCause(orchestrator.WithLock(ctx, lock.Done()))
	go func() {
		select {
		case <-lock.Done():
			cancel(errLockLost)
		case <-opCtx.Done():
		}
	}()
	o := &operation{env: env, repo: repo, remote: remote, lock: lock, stop: func() { cancel(context.Canceled) }}
	if remote {
		if err := repo.Update(opCtx); err != nil {
			o.release()
			if errors.Is(err, gitrepo.ErrDiverged) {
				return nil, nil, fmt.Errorf("%w; merge the remote's commits into %s with git pull --no-rebase, then run again", err, dir)
			}
			return nil, nil, err
		}
	}
	if lockOn == nil || !checkApplied {
		return o, opCtx, nil
	}
	applied, err := lockOn.appliedCommit(opCtx)
	if err != nil {
		o.release()
		return nil, nil, err
	}
	if applied == "" {
		return o, opCtx, nil
	}
	if !commitID.MatchString(applied) {
		o.release()
		return nil, nil, fmt.Errorf("the control plane's %s doesn't hold a commit: %q", AppliedCommitFile, applied)
	}
	ok, err := repo.IsAncestor(opCtx, applied)
	if err != nil {
		o.release()
		return nil, nil, err
	}
	if !ok {
		o.release()
		return nil, nil, fmt.Errorf("the cluster last applied commit %.12s, which %s doesn't have: another machine changed the cluster; push from there, then run again", applied, dir)
	}
	return o, opCtx, nil
}

type noLock struct{}

func (noLock) Done() <-chan struct{} { return nil }
func (noLock) Close() error          { return nil }

func finishing(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
}

func (o *operation) finish(ctx context.Context, message string, recordOn lockHost) error {
	_, _, err := o.finishWithResult(ctx, func(ctx context.Context) (string, error) {
		return o.repo.Commit(ctx, message)
	}, recordOn)
	return err
}

func (o *operation) finishFiles(ctx context.Context, message string, recordOn lockHost, paths ...string) error {
	_, _, err := o.finishFilesResult(ctx, message, recordOn, paths...)
	return err
}

func (o *operation) finishFilesResult(ctx context.Context, message string, recordOn lockHost, paths ...string) (string, error, error) {
	return o.finishWithResult(ctx, func(ctx context.Context) (string, error) {
		return o.repo.CommitFiles(ctx, message, paths...)
	}, recordOn)
}

func (o *operation) finishWith(ctx context.Context, commitFn func(context.Context) (string, error), recordOn lockHost) error {
	_, _, err := o.finishWithResult(ctx, commitFn, recordOn)
	return err
}

func (o *operation) finishWithResult(ctx context.Context, commitFn func(context.Context) (string, error), recordOn lockHost) (string, error, error) {
	ctx, cancel := finishing(ctx)
	defer cancel()
	commit, err := commitFn(ctx)
	if err != nil {
		return "", nil, fmt.Errorf("the cluster changed, but committing it failed: %w; commit %s yourself", err, o.repo.Dir)
	}
	var recordErr error
	if recordOn != nil {
		if !commitID.MatchString(commit) {
			recordErr = fmt.Errorf("the cluster changed, but committing it produced no valid commit ID (%q)", commit)
		} else if err := recordOn.recordCommit(ctx, commit); err != nil {
			recordErr = fmt.Errorf("the cluster changed, but recording commit %.12s on the control plane failed: %w", commit, err)
		}
	}
	var pushErr error
	if o.remote {
		if err := o.repo.Push(ctx); err != nil {
			pushErr = err
			fmt.Fprintf(o.env.Stderr, "Warning: pushing the cluster directory failed: %v\nPush %s before anyone else operates the cluster.\n", err, o.repo.Dir)
		}
	}
	return commit, pushErr, recordErr
}

func (o *operation) release() {
	o.stop()
	o.lock.Close()
}

func sameControlPlane(d *clusterdir.Dir, want clusterdir.Node) error {
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	same := !ok && want.Name == "" ||
		ok && cp.Name == want.Name && cp.Target == want.Target && bytes.Equal(cp.HostKey.Marshal(), want.HostKey.Marshal())
	if !same {
		return errors.New("the cluster's control plane changed in the remote meanwhile; run again")
	}
	return nil
}
