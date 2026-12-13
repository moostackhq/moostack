//go:build !windows

package terminal

import (
	"math"
	"os"
	"os/signal"
	"sync"

	"golang.org/x/sys/unix"
	"golang.org/x/term"
)

func WatchResize(f *os.File) (sizes <-chan Size, stop func()) {
	fd := int(f.Fd())
	ch := make(chan Size, 1)
	push := func() {
		w, h, err := term.GetSize(fd)
		if err != nil || w <= 0 || h <= 0 {
			return
		}
		sz := Size{
			Width:  uint16(min(w, math.MaxUint16)),
			Height: uint16(min(h, math.MaxUint16)),
		}
		select {
		case ch <- sz:
		default:
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- sz:
			default:
			}
		}
	}

	winch := make(chan os.Signal, 1)
	signal.Notify(winch, unix.SIGWINCH)
	push()

	done := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		defer close(ch)
		for {
			select {
			case <-done:
				return
			case <-winch:
				push()
			}
		}
	}()

	var once sync.Once
	return ch, func() {
		once.Do(func() {
			signal.Stop(winch)
			close(done)
			<-finished
		})
	}
}
