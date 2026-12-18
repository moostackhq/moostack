//go:build unix

package apiclient

import (
	"context"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

func pumpExecStdin(ctx context.Context, r io.Reader, send func([]byte) error, sendEOF func()) (wait func()) {
	f, ok := r.(*os.File)
	if !ok || f == nil {
		go func() {
			buf := make([]byte, 32*1024)
			for {
				n, err := r.Read(buf)
				if n > 0 {
					if send(buf[:n]) != nil {
						return
					}
				}
				if err != nil {
					sendEOF()
					return
				}
			}
		}()
		return func() {}
	}

	wakeR, wakeW, err := os.Pipe()
	if err != nil {
		go func() {
			buf := make([]byte, 32*1024)
			for {
				n, rerr := f.Read(buf)
				if n > 0 {
					if send(buf[:n]) != nil {
						return
					}
				}
				if rerr != nil {
					sendEOF()
					return
				}
			}
		}()
		return func() {}
	}

	stopWake := context.AfterFunc(ctx, func() {
		_ = wakeW.Close()
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer stopWake()
		defer wakeR.Close()
		defer wakeW.Close()

		rawFd := f.Fd()
		if rawFd == ^uintptr(0) {
			sendEOF()
			return
		}
		fd := int32(rawFd)
		wfd := int32(wakeR.Fd())
		buf := make([]byte, 32*1024)
		for {
			if ctx.Err() != nil {
				return
			}
			fds := []unix.PollFd{
				{Fd: fd, Events: unix.POLLIN},
				{Fd: wfd, Events: unix.POLLIN},
			}
			nready, perr := unix.Poll(fds, -1)
			if perr != nil {
				if perr == unix.EINTR {
					continue
				}
				return
			}
			if nready == 0 {
				continue
			}
			if fds[1].Revents != 0 || ctx.Err() != nil {
				return
			}
			if fds[0].Revents&unix.POLLNVAL != 0 {
				sendEOF()
				return
			}
			if fds[0].Revents&(unix.POLLIN|unix.POLLHUP|unix.POLLERR) != 0 {
				n, rerr := f.Read(buf)
				if n > 0 {
					if send(buf[:n]) != nil {
						return
					}
				}
				if rerr != nil {
					sendEOF()
					return
				}
			}
		}
	}()
	return func() { <-done }
}
