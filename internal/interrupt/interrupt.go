// Package interrupt catches the signals that end a command.
package interrupt

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
)

// Guard catches the signals that end a command until Stop: SIGINT,
// SIGTERM and SIGHUP where the system has them. One of them runs the
// cleanup and then exits, except that SIGINT is left to the program Pass
// runs.
type Guard struct {
	signals  chan os.Signal
	done     chan struct{}
	finished chan struct{}
	passing  atomic.Bool
}

// Catch catches the signals until Stop, running cleanup and then exit
// with 128 plus the signal's number if one arrives.
func Catch(cleanup func(), exit func(code int)) *Guard {
	g := &Guard{
		signals:  make(chan os.Signal, 1),
		done:     make(chan struct{}),
		finished: make(chan struct{}),
	}
	signal.Notify(g.signals, stopSignals...)
	go func() {
		defer close(g.finished)
		for {
			select {
			case sig := <-g.signals:
				if sig == os.Interrupt && g.passing.Load() {
					continue
				}
				cleaned := make(chan struct{})
				go func() {
					cleanup()
					close(cleaned)
				}()
				select {
				case <-cleaned:
				case <-g.signals:
				}
				exit(exitCode(sig))
				return
			case <-g.done:
				return
			}
		}
	}()
	return g
}

// Pass runs f, during which SIGINT is left to the program f runs.
// SIGTERM and SIGHUP still run the cleanup.
func (g *Guard) Pass(f func() error) error {
	g.passing.Store(true)
	defer g.passing.Store(false)
	err := f()
	for {
		select {
		case sig := <-g.signals:
			if sig != os.Interrupt {
				select {
				case g.signals <- sig:
				default:
				}
				return err
			}
		default:
			return err
		}
	}
}

// Stop stops catching the signals.
func (g *Guard) Stop() {
	signal.Stop(g.signals)
	close(g.done)
	<-g.finished
}

// Context is parent, canceled when the first of the signals that end a
// command arrives, until stop is called. That signal doesn't end the
// program. A second signal calls exit with 128 plus its number, even if
// the undoing hangs.
func Context(parent context.Context, exit func(code int)) (ctx context.Context, stop func()) {
	return contextWithSignals(parent, false, nil, exit)
}

// SignalError is the cancellation cause recorded by ContextWithCode when
// a stop signal arrives.
type SignalError struct {
	Code int
}

func (e *SignalError) Error() string {
	return fmt.Sprintf("interrupted (exit %d)", e.Code)
}

func (e *SignalError) Unwrap() error {
	return context.Canceled
}

// ContextWithCode is parent, canceled with *SignalError{Code: 128+sig}
// when the first stop signal arrives, until stop is called. When non-nil,
// onFirst runs on the first signal before canceling ctx; a second signal
// calls onSecond even if onFirst or cleanup hangs.
func ContextWithCode(parent context.Context, onFirst func(code int), onSecond func(code int)) (ctx context.Context, stop func()) {
	return contextWithSignals(parent, true, onFirst, onSecond)
}

func contextWithSignals(parent context.Context, withCode bool, onFirst func(code int), onSecond func(code int)) (ctx context.Context, stop func()) {
	ctx, cancel := context.WithCancelCause(parent)
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, stopSignals...)
	done := make(chan struct{})
	finished := make(chan struct{})
	cancelCause := func(code int) {
		if withCode {
			cancel(&SignalError{Code: code})
			return
		}
		cancel(nil)
	}
	go func() {
		defer close(finished)
		select {
		case sig := <-signals:
			code := exitCode(sig)
			if onFirst != nil {
				ran := make(chan struct{})
				go func() {
					onFirst(code)
					close(ran)
				}()
				select {
				case <-ran:
				case sig2 := <-signals:
					code2 := exitCode(sig2)
					cancelCause(code2)
					if onSecond != nil {
						onSecond(code2)
					}
					return
				case <-done:
					<-ran
					return
				}
			}
			cancelCause(code)
		case <-done:
			return
		}
		select {
		case sig := <-signals:
			code := exitCode(sig)
			cancelCause(code)
			if onSecond != nil {
				onSecond(code)
			}
		case <-done:
		}
	}()
	var once sync.Once
	return ctx, func() {
		once.Do(func() {
			signal.Stop(signals)
			close(done)
			<-finished
			cancel(nil)
		})
	}
}
