//go:build !unix

package apiclient

import (
	"context"
	"io"
)

func pumpExecStdin(_ context.Context, r io.Reader, send func([]byte) error, sendEOF func()) (wait func()) {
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
