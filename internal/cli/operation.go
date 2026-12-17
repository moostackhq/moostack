package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/oplock"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

type held = oplock.Held
type lockHost = oplock.Host

const (
	LockScript          = oplock.LockScript
	LockReady           = oplock.LockReady
	AppliedCommitFile   = oplock.AppliedCommitFile
	AppliedCommitScript = oplock.AppliedCommitScript
)

var errLockLost = orchestrator.ErrLockLost

type remoteHost struct{ r remote }

func (h remoteHost) Lock(ctx context.Context) (held, error) { return h.r.Lock(ctx) }

func (h remoteHost) AppliedCommit(ctx context.Context) (string, error) {
	out, err := run(ctx, h.r, AppliedCommitScript, "")
	if err != nil {
		return "", fmt.Errorf("reading the commit the cluster applied: %w", err)
	}
	return strings.TrimSpace(out), nil
}

func (h remoteHost) RecordCommit(ctx context.Context, commit string) error {
	return upload(ctx, h.r, AppliedCommitFile, commit+"\n", 0o644)
}

type operation struct {
	env Env
	dir string
	op  *oplock.Operation
}

func begin(ctx context.Context, env Env, dir string, lockOn lockHost, checkApplied bool) (*operation, context.Context, error) {
	op, err := oplock.Begin(ctx, dir, oplock.Options{
		Host:          lockOn,
		CheckApplied:  checkApplied,
		CheckIdentity: true,
	})
	if err != nil {
		return nil, nil, err
	}
	return &operation{env: env, dir: dir, op: op}, op.Context(), nil
}

func (o *operation) finish(ctx context.Context, message string, recordOn lockHost) error {
	_, _, err := o.finishResult(o.op.Commit(ctx, message, recordOn))
	return err
}

func (o *operation) finishFiles(ctx context.Context, message string, recordOn lockHost, paths ...string) error {
	_, _, err := o.finishFilesResult(ctx, message, recordOn, paths...)
	return err
}

func (o *operation) finishFilesResult(ctx context.Context, message string, recordOn lockHost, paths ...string) (string, error, error) {
	return o.finishResult(o.op.CommitFiles(ctx, message, recordOn, paths...))
}

func (o *operation) finishWith(ctx context.Context, commitFn func(context.Context) (string, error), recordOn lockHost) error {
	_, _, err := o.finishResult(o.op.CommitWith(ctx, commitFn, recordOn))
	return err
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

func sameControlPlane(d *clusterdir.Dir, want clusterdir.Node) error {
	cp, ok, err := d.ControlPlane()
	if err != nil {
		return err
	}
	same := !ok && want.Name == "" ||
		ok && cp.Name == want.Name && cp.Target == want.Target && cp.PrivateAddress == want.PrivateAddress && cp.Architecture == want.Architecture && sameHostKey(cp.HostKey, want.HostKey)
	if !same {
		return errors.New("the cluster's control plane changed in the remote meanwhile; run again")
	}
	return nil
}

func sameHostKey(a, b ssh.PublicKey) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return bytes.Equal(a.Marshal(), b.Marshal())
}
