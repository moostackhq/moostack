package terminal

import (
	"os"
	"sync"

	"golang.org/x/term"
)

type Size struct {
	Width  uint16
	Height uint16
}

func EnterRaw(f *os.File) (restore func(), err error) {
	fd := int(f.Fd())
	state, err := term.MakeRaw(fd)
	if err != nil {
		return nil, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = term.Restore(fd, state)
		})
	}, nil
}
