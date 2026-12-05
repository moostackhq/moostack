package registry

import "time"

func SetTimeouts(dial, response time.Duration) (restore func()) {
	d, r := dialTimeout, responseTimeout
	dialTimeout, responseTimeout = dial, response
	return func() { dialTimeout, responseTimeout = d, r }
}
