package cli

import (
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestCtrlCDuringFinishLetsThePushEnd(t *testing.T) {
	dir, other, remote := clusterRepos(t)
	hook := filepath.Join(remote, "hooks", "pre-receive")
	os.WriteFile(hook, []byte("#!/bin/sh\nsleep 3\n"), 0o755)
	env, stderr := testEnv()
	host := &fakeHost{}
	op, opCtx, err := begin(t.Context(), env, dir, host)
	if err != nil {
		t.Fatal(err)
	}
	defer op.release()
	os.WriteFile(filepath.Join(dir, "node1.yml"), []byte("x\n"), 0o644)

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt)
	defer signal.Stop(sigs)
	if err := syscall.Setpgid(0, 0); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(1500 * time.Millisecond)
		syscall.Kill(-os.Getpid(), syscall.SIGINT)
	}()
	if _, _, err := op.finishFilesResult(opCtx, "node-add node1", "node1.yml"); err != nil {
		t.Logf("finish = %v", err)
	}
	head := git(t, dir, "rev-parse", "HEAD")
	git(t, other, "fetch", "--quiet")
	if got := git(t, other, "rev-parse", "origin/main"); got != head {
		t.Errorf("Ctrl-C during finish: the commit wasn't pushed; stderr: %s", stderr)
	}
}

func TestFinishWaitsForAnotherGitCommand(t *testing.T) {
	dir, _, _ := clusterRepos(t)
	env, _ := testEnv()
	host := &fakeHost{}
	op, opCtx, err := begin(t.Context(), env, dir, host)
	if err != nil {
		t.Fatal(err)
	}
	defer op.release()
	os.WriteFile(filepath.Join(dir, "node1.yml"), []byte("x\n"), 0o644)
	lock := filepath.Join(dir, ".git", "index.lock")
	os.WriteFile(lock, nil, 0o644)
	go func() {
		time.Sleep(time.Second)
		os.Remove(lock)
	}()
	commitID, _, err := op.finishFilesResult(opCtx, "node-add node1", "node1.yml")
	if err != nil {
		t.Fatal(err)
	}
	if commitID == "" {
		t.Error("a busy index left the change uncommitted")
	}
}
