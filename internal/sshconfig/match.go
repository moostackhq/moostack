package sshconfig

import (
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
)

// match reports whether a Match line's criteria all match. Criteria other
// than host, originalhost, user, exec and all are an error, as is a line
// without one. An exec criterion runs its command unless an earlier
// criterion has failed. A criterion that starts with "#", which only a
// quoted one can, ends the criteria. Without enabled, the line is in a file
// included from a block that doesn't apply: it is checked, never matches
// and runs no command.
func (r *resolver) match(criteria []string, enabled bool) (bool, error) {
	matched := enabled
	named := 0
	for i := 0; i < len(criteria) && !strings.HasPrefix(criteria[i], "#"); i++ {
		name, negated := strings.CutPrefix(criteria[i], "!")
		if strings.EqualFold(name, "all") {
			// all may follow one criterion at most, and only a comment
			// may follow it.
			if named > 1 || i+1 < len(criteria) && !strings.HasPrefix(criteria[i+1], "#") {
				return false, errors.New("Match all can't be combined with other criteria")
			}
			return matched && !negated, nil
		}
		named++
		// A criterion may be joined to its patterns, as in host=web*.
		name, patterns, joined := strings.Cut(name, "=")
		name = strings.ToLower(name)
		if name != "host" && name != "originalhost" && name != "user" && name != "exec" {
			return false, fmt.Errorf("unsupported Match criterion %q", name)
		}
		if joined && patterns == "" {
			return false, fmt.Errorf("missing argument for Match %s", name)
		}
		if !joined {
			if i+1 == len(criteria) {
				return false, fmt.Errorf("missing argument for Match %s", name)
			}
			i++
			patterns = criteria[i]
		}
		if strings.HasPrefix(patterns, "#") {
			return false, fmt.Errorf("missing argument for Match %s", name)
		}
		var ok bool
		switch name {
		case "host":
			ok = matchList(strings.ToLower(r.hostNameSoFar()), strings.ToLower(patterns))
		case "originalhost":
			ok = matchList(strings.ToLower(r.host), strings.ToLower(patterns))
		case "user":
			ok = matchList(r.userSoFar(), patterns)
		case "exec":
			command, err := r.expandExec(patterns)
			if err != nil {
				return false, err
			}
			if !matched {
				continue
			}
			if ok, err = r.runInShell(command); err != nil {
				return false, err
			}
		}
		if ok == negated {
			matched = false
		}
	}
	if named == 0 {
		return false, errors.New("Match has no criterion")
	}
	return matched, nil
}

// expandExec expands the tokens of a Match exec command from what the
// config has set so far.
func (r *resolver) expandExec(command string) (string, error) {
	host := r.hostNameSoFar()
	port := 22
	if r.port != nil {
		port = *r.port
	}
	alias := host
	if r.hostKeyAlias != nil {
		alias = *r.hostKeyAlias
	}
	tokens, err := r.connectionTokens("Match exec", host, port, r.userSoFar(), alias, r.jumpHostSoFar())
	if err != nil {
		return "", err
	}
	return expandTokens(command, "Match exec", tokens)
}

// connectionTokens builds the connection %-tokens for keyword from the
// resolved host, port, user, host-key alias and jump host values.
func (r *resolver) connectionTokens(keyword, host string, port int, user, alias, jump string) (map[byte]string, error) {
	local, err := os.Hostname()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", keyword, err)
	}
	short, _, _ := strings.Cut(local, ".")
	portStr := strconv.Itoa(port)
	hash := sha1.Sum([]byte(local + host + portStr + user + jump))
	return map[byte]string{
		'C': hex.EncodeToString(hash[:]),
		'L': short,
		'd': r.opts.Home,
		'h': host,
		'i': strconv.Itoa(os.Getuid()),
		'j': jump,
		'k': alias,
		'l': local,
		'n': r.host,
		'p': portStr,
		'r': user,
		'u': r.opts.LocalUser,
	}, nil
}

// jumpHostSoFar is the host of the last hop of the ProxyJump the config has
// set so far, before expanding its tokens. It is empty without one, and
// when that hop is none.
func (r *resolver) jumpHostSoFar() string {
	if r.proxy == nil || strings.EqualFold(r.proxy.lastHost, "none") {
		return ""
	}
	return r.proxy.lastHost
}

// runInShell runs command by $SHELL, or /bin/sh if that isn't set, in this
// process's process group, reading /dev/null and writing its output and
// errors there. It reports whether the command exited with status 0. A
// command that didn't exit, as when a signal ends it, is an error. When the
// context ends, the shell is killed, and what the shell started isn't.
func (r *resolver) runInShell(command string) (bool, error) {
	shell, ok := os.LookupEnv("SHELL")
	if !ok {
		shell = "/bin/sh"
	}
	if shell == "" {
		return false, fmt.Errorf("Match exec %q: SHELL is empty", command)
	}
	cmd := exec.CommandContext(r.ctx, shell, "-c", command)
	// The shell is run at its path as it stands, not looked up in PATH.
	cmd.Path, cmd.Err = shell, nil
	err := cmd.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.Exited() {
		return false, nil
	}
	if err != nil {
		if r.ctx.Err() != nil {
			err = r.ctx.Err()
		}
		return false, fmt.Errorf("Match exec %q: %w", command, err)
	}
	return true, nil
}

// matchList reports whether s matches a comma-separated pattern list: at
// least one pattern matches and no negated one does.
func matchList(s, list string) bool {
	return matchPatterns(s, strings.Split(list, ","))
}

// matchPatterns reports whether s matches patterns: at least one pattern
// matches and no negated one does.
func matchPatterns(s string, patterns []string) bool {
	matched := false
	for _, p := range patterns {
		if neg, ok := strings.CutPrefix(p, "!"); ok {
			if matchPattern(s, neg) {
				return false
			}
		} else if matchPattern(s, p) {
			matched = true
		}
	}
	return matched
}

// matchPattern reports whether s matches pattern, in which "*" matches any
// run of characters and "?" any one character. It is case-sensitive.
func matchPattern(s, pattern string) bool {
	return matchStars(pattern, s, func(pattern string, c byte) (int, bool) {
		return 1, pattern[0] == '?' || pattern[0] == c
	})
}

// matchStars reports whether s matches pattern, in which "*" matches any
// run of characters and one matches anything else, one character of s at
// a time: it says whether c matches what pattern starts with, and how much
// of pattern that is. On a mismatch, only the last "*" is retried with one
// more character. Matching takes polynomial time.
func matchStars(pattern, s string, one func(pattern string, c byte) (width int, ok bool)) bool {
	p, i := 0, 0
	star, starAt := -1, 0
	for i < len(s) {
		if p < len(pattern) && pattern[p] == '*' {
			star, starAt = p, i
			p++
			continue
		}
		if p < len(pattern) {
			if width, ok := one(pattern[p:], s[i]); ok {
				p += width
				i++
				continue
			}
		}
		if star < 0 {
			return false
		}
		starAt++
		p, i = star+1, starAt
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}
