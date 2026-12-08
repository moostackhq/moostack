package sshclient

import (
	"testing"
	"time"
)

// SetAgentTimeout sets how long ssh-agent has to answer a request, until
// the test ends.
func SetAgentTimeout(t *testing.T, d time.Duration) {
	old := agentTimeout
	agentTimeout = d
	t.Cleanup(func() { agentTimeout = old })
}

// SetReadyTimeout sets how long Hold waits for its command to be ready,
// until restore.
func SetReadyTimeout(d time.Duration) (restore func()) {
	old := readyTimeout
	readyTimeout = d
	return func() { readyTimeout = old }
}

// Defaults reports the production probe, heartbeat, release, and stoppable
// timeouts before tests scale them down.
func Defaults() (probe, heartbeat, release time.Duration, stoppable int) {
	return probeTimeout, heartbeatInterval, releaseTimeout, stoppableTimeout
}

// SetTestTimeouts scales the keepalive, heartbeat, release, and stoppable
// timeouts for faster test execution.
func SetTestTimeouts(probe, heartbeat, release time.Duration, stoppable int) {
	probeTimeout = probe
	heartbeatInterval = heartbeat
	releaseTimeout = release
	stoppableTimeout = stoppable
}
