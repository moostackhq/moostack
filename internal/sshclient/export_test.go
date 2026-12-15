package sshclient

import (
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/sshconfig"
)

// LoadJumpHostKeyCheck loads the configured known_hosts files for a jump hop
// and returns its host-key callback and KEX algorithms.
func LoadJumpHostKeyCheck(s sshconfig.Settings, now func() time.Time) (ssh.HostKeyCallback, []string, error) {
	c, err := jumpHostKeyCheck(s, now)
	if err != nil {
		return nil, nil, err
	}
	return c.callback, c.algorithms, nil
}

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
