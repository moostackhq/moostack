package cli

import (
	"bytes"
	"context"
	"fmt"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/oplock"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

type held = oplock.Held
type lockHost = oplock.Locker

const (
	LockScript            = oplock.LockScript
	LockReady             = oplock.LockReady
	AppliedCommitFile     = oplock.AppliedCommitFile
	ServerManagedSentinel = oplock.ServerManagedSentinel
)

var errLockLost = orchestrator.ErrLockLost

type remoteHost struct{ r remote }

func (h remoteHost) Lock(ctx context.Context) (held, error) { return h.r.Lock(ctx) }

func markServerManaged(ctx context.Context, r remote) error {
	return upload(ctx, r, AppliedCommitFile, ServerManagedSentinel+"\n", 0o644)
}

type operation struct {
	env Env
	dir string
	op  *oplock.Operation
}

func begin(ctx context.Context, env Env, dir string, lockOn lockHost) (*operation, context.Context, error) {
	op, err := oplock.Begin(ctx, dir, oplock.Options{
		Locker:        lockOn,
		CheckIdentity: true,
	})
	if err != nil {
		return nil, nil, err
	}
	return &operation{env: env, dir: dir, op: op}, op.Context(), nil
}

func (o *operation) finishFilesResult(ctx context.Context, message string, paths ...string) (string, error, error) {
	return o.finishResult(o.op.CommitFiles(ctx, message, paths...))
}

func (o *operation) finishResult(res oplock.CommitResult, err error) (string, error, error) {
	if res.PushErr != nil && o.env.Stderr != nil {
		fmt.Fprintf(o.env.Stderr, "Warning: pushing the cluster directory failed: %v\nPush %s before anyone else operates the cluster.\n", res.PushErr, o.dir)
	}
	return res.CommitID, res.PushErr, err
}

func (o *operation) release() {
	o.op.Release()
}

func sameHostKey(a, b ssh.PublicKey) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return bytes.Equal(a.Marshal(), b.Marshal())
}
