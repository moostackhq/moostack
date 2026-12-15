package sshclient

import (
	"bufio"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/sshconfig"
)

// jumpCertAlgorithms are the host-certificate KEX algorithms promoted when at
// least one @cert-authority entry matches the jump hop's lookup target.
var jumpCertAlgorithms = []string{
	ssh.CertAlgoED25519v01,
	ssh.CertAlgoECDSA256v01,
	ssh.CertAlgoECDSA384v01,
	ssh.CertAlgoECDSA521v01,
	ssh.CertAlgoRSASHA512v01,
	ssh.CertAlgoRSASHA256v01,
}

type knownHostEntry struct {
	file string
	line int
	key  ssh.PublicKey
}

type jumpKnownHosts struct {
	target        string
	plain         []knownHostEntry
	certAuthority []knownHostEntry
	revoked       []knownHostEntry
}

// jumpHostKeyCheck loads the configured known_hosts files for a jump hop and
// returns its HostKeyCallback and promoted KEX HostKeyAlgorithms.
func jumpHostKeyCheck(s sshconfig.Settings, now func() time.Time) (hostKeyCheck, error) {
	files := make([]string, 0, len(s.UserKnownHostsFiles)+len(s.GlobalKnownHostsFiles))
	files = append(files, s.UserKnownHostsFiles...)
	files = append(files, s.GlobalKnownHostsFiles...)

	kh, err := loadJumpKnownHosts(files, jumpLookupTarget(s))
	if err != nil {
		return hostKeyCheck{}, err
	}
	return hostKeyCheck{
		callback: func(_ string, _ net.Addr, key ssh.PublicKey) error {
			return kh.verify(s, key, now)
		},
		algorithms: kh.hostKeyAlgorithms(),
	}, nil
}

// jumpLookupTarget formats the OpenSSH known_hosts lookup target for a jump
// hop: lowercased HostKeyAlias verbatim if set, else put_host_port(HostName,
// Port) (bare on port 22 including bare IPv6; [host]:port on non-22).
func jumpLookupTarget(s sshconfig.Settings) string {
	host := jumpCertPrincipal(s)
	if s.HostKeyAlias != "" || s.Port == 0 || s.Port == 22 {
		return host
	}
	return "[" + host + "]:" + strconv.Itoa(s.Port)
}

// jumpCertPrincipal returns the host certificate principal for a jump hop:
// lowercased HostKeyAlias if set, else lowercased bare HostName.
func jumpCertPrincipal(s sshconfig.Settings) string {
	if s.HostKeyAlias != "" {
		return strings.ToLower(s.HostKeyAlias)
	}
	host := strings.ToLower(s.HostName)
	return strings.TrimPrefix(strings.TrimSuffix(host, "]"), "[")
}

// loadJumpKnownHosts reads all existing files in order, collecting entries
// matching target. Missing files are skipped; unreadable existing files and
// directories fail closed.
func loadJumpKnownHosts(files []string, target string) (jumpKnownHosts, error) {
	kh := jumpKnownHosts{target: target}
	for _, path := range files {
		if path == "" {
			continue
		}
		if err := kh.loadFile(path); err != nil {
			return jumpKnownHosts{}, err
		}
	}
	return kh, nil
}

// maxKnownHostsLineBytes bounds a single known_hosts line.
const maxKnownHostsLineBytes = 4 << 20

func (kh *jumpKnownHosts) loadFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("reading known_hosts %s: %w", path, err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("reading known_hosts %s: %w", path, err)
	}
	if info.IsDir() {
		return fmt.Errorf("reading known_hosts %s: is a directory", path)
	}

	br := bufio.NewReader(f)
	lineNum := 0
	for {
		line, err := readLineBounded(br, maxKnownHostsLineBytes)
		if err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("reading known_hosts %s: %w", path, err)
		}
		if line != "" {
			lineNum++
			kh.parseLine(path, lineNum, line)
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
	}
}

func readLineBounded(br *bufio.Reader, max int) (string, error) {
	var buf []byte
	for {
		frag, err := br.ReadSlice('\n')
		if len(buf)+len(frag) > max {
			return "", fmt.Errorf("line exceeds %d bytes", max)
		}
		buf = append(buf, frag...)
		if err == nil || !errors.Is(err, bufio.ErrBufferFull) {
			return string(buf), err
		}
	}
}

func (kh *jumpKnownHosts) parseLine(path string, lineNum int, line string) {
	trimmed := strings.Trim(strings.TrimRight(line, "\r\n"), " \t")
	if trimmed == "" || strings.HasPrefix(trimmed, "#") {
		return
	}
	tok, rest := nextKnownHostField(trimmed)
	var marker, hostsField string
	if strings.HasPrefix(tok, "@") {
		if tok != "@revoked" && tok != "@cert-authority" {
			return
		}
		marker = tok
		hostsField, rest = nextKnownHostField(rest)
	} else {
		hostsField = tok
	}
	keyType, rest := nextKnownHostField(rest)
	keyB64, _ := nextKnownHostField(rest)
	if hostsField == "" || keyType == "" || keyB64 == "" {
		return
	}
	if !matchKnownHostsPattern(kh.target, hostsField) {
		return
	}
	raw, err := base64.StdEncoding.DecodeString(keyB64)
	if err != nil {
		return
	}
	pub, err := ssh.ParsePublicKey(raw)
	if err != nil || pub.Type() != keyType {
		return
	}
	if _, isCert := pub.(*ssh.Certificate); isCert && marker != "@revoked" {
		return
	}
	entry := knownHostEntry{file: path, line: lineNum, key: pub}
	switch marker {
	case "@revoked":
		kh.revoked = append(kh.revoked, entry)
	case "@cert-authority":
		kh.certAuthority = append(kh.certAuthority, entry)
	default:
		kh.plain = append(kh.plain, entry)
	}
}

func nextKnownHostField(s string) (field, rest string) {
	s = strings.TrimLeft(s, " \t")
	if s == "" {
		return "", ""
	}
	i := strings.IndexAny(s, " \t")
	if i < 0 {
		return s, ""
	}
	return s[:i], s[i:]
}

// matchKnownHostsPattern reports whether target (already lowercased) matches an
// OpenSSH known_hosts hostnames field (either HMAC-SHA1 |1|salt|hash or a
// comma-separated case-insensitive */?/! pattern list).
func matchKnownHostsPattern(target, hostsField string) bool {
	if strings.HasPrefix(hostsField, "|") {
		if !strings.HasPrefix(hostsField, "|1|") {
			return false
		}
		saltB64, hashB64, ok := strings.Cut(hostsField[3:], "|")
		if !ok || saltB64 == "" || hashB64 == "" || strings.Contains(hashB64, "|") {
			return false
		}
		salt, err := base64.StdEncoding.DecodeString(saltB64)
		if err != nil || len(salt) != sha1.Size {
			return false
		}
		wantHash, err := base64.StdEncoding.DecodeString(hashB64)
		if err != nil || len(wantHash) != sha1.Size {
			return false
		}
		mac := hmac.New(sha1.New, salt)
		mac.Write([]byte(target))
		return hmac.Equal(mac.Sum(nil), wantHash)
	}
	matched := false
	for _, p := range strings.Split(hostsField, ",") {
		if p == "" {
			continue
		}
		if neg, ok := strings.CutPrefix(p, "!"); ok {
			if matchWildcard(target, strings.ToLower(neg)) {
				return false
			}
		} else if matchWildcard(target, strings.ToLower(p)) {
			matched = true
		}
	}
	return matched
}

// matchWildcard reports whether s matches pattern with '*' (any run) and '?'
// (any byte) in polynomial time.
func matchWildcard(s, pattern string) bool {
	p, i := 0, 0
	star, starAt := -1, 0
	for i < len(s) {
		if p < len(pattern) && pattern[p] == '*' {
			star, starAt = p, i
			p++
			continue
		}
		if p < len(pattern) && (pattern[p] == '?' || pattern[p] == s[i]) {
			p++
			i++
			continue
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

// hostKeyAlgorithms orders KEX HostKeyAlgorithms for the jump hop:
//  1. host-certificate algorithms if any @cert-authority matches,
//  2. matching plain-key algorithms (mapping ssh-rsa to rsa-sha2-512/256),
//  3. remaining default algorithms (ssh-ed25519-first) as fallback.
func (kh jumpKnownHosts) hostKeyAlgorithms() []string {
	var algos []string
	seen := map[string]bool{}
	add := func(names ...string) {
		for _, name := range names {
			if !seen[name] {
				seen[name] = true
				algos = append(algos, name)
			}
		}
	}
	if len(kh.certAuthority) > 0 {
		add(jumpCertAlgorithms...)
	}
	for _, e := range kh.plain {
		add(keyTypeAlgorithms(e.key.Type())...)
	}
	add(fetchAlgorithms...)
	return algos
}

// verify checks key against the loaded known_hosts entries in strict
// precedence order: @revoked -> host certificate -> plain key -> unknown.
func (kh jumpKnownHosts) verify(s sshconfig.Settings, key ssh.PublicKey, now func() time.Time) error {
	if cert, ok := key.(*ssh.Certificate); ok {
		for _, e := range kh.revoked {
			if sameKey(e.key, cert.Key) || sameKey(e.key, cert) {
				return fmt.Errorf("host key for %s is revoked (%s:%d): presented %s %s",
					kh.target, e.file, e.line, key.Type(), ssh.FingerprintSHA256(cert.Key))
			}
			if sameKey(e.key, cert.SignatureKey) {
				return fmt.Errorf("host key signing CA for %s is revoked (%s:%d): CA %s %s",
					kh.target, e.file, e.line, cert.SignatureKey.Type(), ssh.FingerprintSHA256(cert.SignatureKey))
			}
		}
	} else {
		for _, e := range kh.revoked {
			if sameKey(e.key, key) {
				return fmt.Errorf("host key for %s is revoked (%s:%d): presented %s %s",
					kh.target, e.file, e.line, key.Type(), ssh.FingerprintSHA256(key))
			}
		}
	}

	if cert, ok := key.(*ssh.Certificate); ok {
		if cert.CertType != ssh.HostCert {
			return fmt.Errorf("host certificate for %s is invalid: expected host certificate, got certificate type %d",
				kh.target, cert.CertType)
		}
		trustedCA := false
		for _, ca := range kh.certAuthority {
			if sameKey(ca.key, cert.SignatureKey) {
				trustedCA = true
				break
			}
		}
		if !trustedCA {
			return fmt.Errorf("host certificate for %s is signed by an untrusted CA (%s %s)",
				kh.target, cert.SignatureKey.Type(), ssh.FingerprintSHA256(cert.SignatureKey))
		}
		checker := &ssh.CertChecker{Clock: now}
		if err := checker.CheckCert(jumpCertPrincipal(s), cert); err != nil {
			return fmt.Errorf("host certificate for %s is invalid: %w", kh.target, err)
		}
		return nil
	}

	for _, e := range kh.plain {
		if sameKey(e.key, key) {
			return nil
		}
	}
	if len(kh.plain) > 0 {
		expected := make([]string, len(kh.plain))
		for i, e := range kh.plain {
			expected[i] = fmt.Sprintf("%s:%d (%s %s)", e.file, e.line, e.key.Type(), ssh.FingerprintSHA256(e.key))
		}
		keygenCmd := fmt.Sprintf("ssh-keygen -R %s", shellArg(kh.target))
		if !isDefaultUserKnownHosts(kh.plain[0].file) {
			keygenCmd = fmt.Sprintf("ssh-keygen -f %s -R %s", shellArg(kh.plain[0].file), shellArg(kh.target))
		}
		return fmt.Errorf("host key mismatch for %s: presented %s %s, expected %s; if the host key changed intentionally, remove the old entry with: %s",
			kh.target, key.Type(), ssh.FingerprintSHA256(key), strings.Join(expected, ", "), keygenCmd)
	}

	if s.StrictHostKeyChecking == sshconfig.StrictHostKeyNo {
		return nil
	}
	return unknownJumpHostError(kh.target, s, key)
}

func unknownJumpHostError(target string, s sshconfig.Settings, key ssh.PublicKey) error {
	portFlag := ""
	if s.Port != 0 && s.Port != 22 {
		portFlag = " -p " + strconv.Itoa(s.Port)
	}
	host := strings.TrimPrefix(strings.TrimSuffix(s.HostName, "]"), "[")
	sshTarget := host
	if s.User != "" {
		sshTarget = s.User + "@" + host
	}
	sshCmd := fmt.Sprintf("ssh%s %s", portFlag, shellArg(sshTarget))
	aliasNote := ""
	if s.HostKeyAlias != "" {
		aliasNote = fmt.Sprintf(" (HostKeyAlias %s is set, so known_hosts must record this key under %s)", s.HostKeyAlias, s.HostKeyAlias)
	}
	if len(s.UserKnownHostsFiles) == 0 {
		return fmt.Errorf("unknown host key for %s: presented %s %s; UserKnownHostsFile is set to none, or add the host key with %q%s",
			target, key.Type(), ssh.FingerprintSHA256(key), sshCmd, aliasNote)
	}
	dest := "~/.ssh/known_hosts"
	if !isDefaultUserKnownHosts(s.UserKnownHostsFiles[0]) {
		dest = shellArg(s.UserKnownHostsFiles[0])
	}
	keyscanCmd := fmt.Sprintf("ssh-keyscan%s %s >> %s", portFlag, shellArg(host), dest)
	return fmt.Errorf("unknown host key for %s: presented %s %s; add the host key first with %q or %q%s",
		target, key.Type(), ssh.FingerprintSHA256(key), sshCmd, keyscanCmd, aliasNote)
}

func shellArg(s string) string {
	if s == "" || strings.ContainsAny(s, shellSpecial+`'"`) {
		return ShellQuote(s)
	}
	return s
}

func isDefaultUserKnownHosts(path string) bool {
	return strings.HasSuffix(path, string(filepath.Separator)+".ssh"+string(filepath.Separator)+"known_hosts")
}
