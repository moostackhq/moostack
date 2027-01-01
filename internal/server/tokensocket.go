package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/moostackhq/moostack/internal/auth"
	"github.com/moostackhq/moostack/internal/filelock"
)

const (
	tokenSocketKindLogin = "login"
	tokenSocketKindAPI   = "api"
)

func ListenTokenSocket(path string) (net.Listener, error) {
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("the token socket's path %q isn't absolute", path)
	}
	unlock, err := filelock.Lock(path + ".lock")
	if err != nil {
		return nil, err
	}
	defer unlock()
	if info, err := os.Lstat(path); err == nil && info.Mode().Type() != os.ModeSocket {
		return nil, fmt.Errorf("%s is no socket", path)
	}
	conn, err := net.DialTimeout("unix", path, time.Second)
	if err == nil {
		conn.Close()
		return nil, fmt.Errorf("a server is listening at %s already", path)
	}
	if !errors.Is(err, syscall.ECONNREFUSED) && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("the token socket at %s is in use: %w", path, err)
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	old := syscall.Umask(0o177)
	defer syscall.Umask(old)
	return net.Listen("unix", path)
}

func RequestLoginToken(ctx context.Context, path string) (string, error) {
	tok, err := requestToken(ctx, path, tokenSocketKindLogin)
	if err != nil {
		return "", err
	}
	if !auth.IsLoginToken(tok) {
		return "", fmt.Errorf("the server at %s gave no login token", path)
	}
	return tok, nil
}

func RequestAPIToken(ctx context.Context, path string) (string, error) {
	tok, err := requestToken(ctx, path, tokenSocketKindAPI)
	if err != nil {
		return "", err
	}
	if !auth.IsAPIToken(tok) {
		return "", fmt.Errorf("the server at %s gave no API token", path)
	}
	return tok, nil
}

func requestToken(ctx context.Context, path, kind string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", fmt.Errorf("the token socket's path %q isn't absolute", path)
	}
	deadline := time.Now().Add(5 * time.Second)
	dialer := net.Dialer{Deadline: deadline}
	conn, err := dialer.DialContext(ctx, "unix", path)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", fmt.Errorf("no server is listening at %s: %w", path, err)
	}
	defer conn.Close()
	defer context.AfterFunc(ctx, func() { conn.Close() })()
	conn.SetDeadline(deadline)
	if _, err := io.WriteString(conn, kind+"\n"); err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", fmt.Errorf("requesting token from %s: %w", path, err)
	}
	answer, err := io.ReadAll(io.LimitReader(conn, 256))
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil {
		return "", fmt.Errorf("reading the token from %s: %w", path, err)
	}
	return strings.TrimSuffix(string(answer), "\n"), nil
}

func (s *Server) ServeTokens(ctx context.Context, l net.Listener) {
	const maxConcurrentTokenConns = 16
	sem := make(chan struct{}, maxConcurrentTokenConns)
	var wg sync.WaitGroup
	defer wg.Wait()

	var wait time.Duration
	for {
		conn, err := l.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			slog.Error("accepting on the token socket", "err", err)
			wait = min(max(2*wait, 5*time.Millisecond), time.Second)
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			continue
		}
		wait = 0
		select {
		case sem <- struct{}{}:
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				defer func() { <-sem }()
				s.handleTokenConn(ctx, c)
			}(conn)
		case <-ctx.Done():
			_ = conn.Close()
			return
		}
	}
}

func (s *Server) handleTokenConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(io.LimitReader(conn, 64))
	line, err := r.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return
	}
	kind := strings.TrimSpace(line)
	switch kind {
	case "", tokenSocketKindLogin:
		_, _ = io.WriteString(conn, s.auth.IssueLoginToken()+"\n")
	case tokenSocketKindAPI:
		mintCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		tok, err := s.auth.MintSSHToken(mintCtx)
		if err != nil {
			slog.Error("minting ssh api token", "err", err)
			return
		}
		_, _ = io.WriteString(conn, tok+"\n")
	}
}
