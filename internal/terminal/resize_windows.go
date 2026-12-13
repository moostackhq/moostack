//go:build windows

package terminal

import "os"

func WatchResize(*os.File) (sizes <-chan Size, stop func()) {
	ch := make(chan Size)
	close(ch)
	return ch, func() {}
}
