package sshclient_test

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/sshclient"
	"github.com/moostackhq/moostack/internal/sshconfig"
)

func newECDSAKey(t *testing.T, curve elliptic.Curve) ssh.Signer {
	t.Helper()
	priv, err := ecdsa.GenerateKey(curve, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	return signer
}

func newRSAKey(t *testing.T) ssh.Signer {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	return signer
}

func khLine(host string, pub ssh.PublicKey) string {
	return host + " " + strings.TrimSpace(string(ssh.MarshalAuthorizedKey(pub))) + "\n"
}

func writeKH(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "known_hosts")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func hashKnownHost(host string) string {
	salt := make([]byte, sha1.Size)
	if _, err := rand.Read(salt); err != nil {
		panic(err)
	}
	mac := hmac.New(sha1.New, salt)
	mac.Write([]byte(host))
	return "|1|" + base64.StdEncoding.EncodeToString(salt) + "|" + base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func signCert(t *testing.T, ca ssh.Signer, pub ssh.PublicKey, certType uint32, principals []string, validAfter, validBefore time.Time) *ssh.Certificate {
	t.Helper()
	cert := &ssh.Certificate{
		Key:             pub,
		Serial:          1,
		CertType:        certType,
		KeyId:           "test-cert",
		ValidPrincipals: principals,
		ValidAfter:      uint64(validAfter.Unix()),
		ValidBefore:     uint64(validBefore.Unix()),
	}
	if err := cert.SignCert(rand.Reader, ca); err != nil {
		t.Fatal(err)
	}
	return cert
}

func TestKnownHostsLookupTargetsAndMatching(t *testing.T) {
	t.Parallel()
	key1, _, _ := newKey(t)
	key2, _, _ := newKey(t)
	zeroAddr := &net.TCPAddr{IP: net.IPv4zero, Port: 0}

	cases := []struct {
		name     string
		settings sshconfig.Settings
		line     string
		wantOK   bool
	}{
		{
			name:     "bare hostname on port 22",
			settings: sshconfig.Settings{HostName: "jump.example.com", Port: 22},
			line:     khLine("Jump.Example.COM", key1.PublicKey()),
			wantOK:   true,
		},
		{
			name:     "bracketed host and port on non-22",
			settings: sshconfig.Settings{HostName: "jump.example.com", Port: 2222},
			line:     khLine("[jump.example.com]:2222", key1.PublicKey()),
			wantOK:   true,
		},
		{
			name:     "bare host entry does not match non-22 port",
			settings: sshconfig.Settings{HostName: "jump.example.com", Port: 2222},
			line:     khLine("jump.example.com", key1.PublicKey()),
			wantOK:   false,
		},
		{
			name:     "bare IPv6 on port 22",
			settings: sshconfig.Settings{HostName: "2001:db8::1", Port: 22},
			line:     khLine("2001:db8::1", key1.PublicKey()),
			wantOK:   true,
		},
		{
			name:     "bracketed IPv6 on non-22",
			settings: sshconfig.Settings{HostName: "2001:db8::1", Port: 2222},
			line:     khLine("[2001:db8::1]:2222", key1.PublicKey()),
			wantOK:   true,
		},
		{
			name:     "HostKeyAlias is bare even on non-22 port",
			settings: sshconfig.Settings{HostName: "127.0.0.1", Port: 2222, HostKeyAlias: "mybastion"},
			line:     khLine("mybastion", key1.PublicKey()),
			wantOK:   true,
		},
		{
			name:     "HostKeyAlias does not match bracketed alias:port",
			settings: sshconfig.Settings{HostName: "127.0.0.1", Port: 2222, HostKeyAlias: "mybastion"},
			line:     khLine("[mybastion]:2222", key1.PublicKey()),
			wantOK:   false,
		},
		{
			name:     "wildcard star matches non-22 port",
			settings: sshconfig.Settings{HostName: "jump.example.com", Port: 2222},
			line:     khLine("*", key1.PublicKey()),
			wantOK:   true,
		},
		{
			name:     "wildcard question and comma list with negation",
			settings: sshconfig.Settings{HostName: "jump1.example.com", Port: 22},
			line:     khLine("jump?.example.com,!jump2.example.com", key1.PublicKey()),
			wantOK:   true,
		},
		{
			name:     "negated pattern excludes matching host",
			settings: sshconfig.Settings{HostName: "jump2.example.com", Port: 22},
			line:     khLine("*,!jump2.example.com", key1.PublicKey()),
			wantOK:   false,
		},
		{
			name:     "hashed hostname on port 22",
			settings: sshconfig.Settings{HostName: "jump.example.com", Port: 22},
			line:     khLine(hashKnownHost("jump.example.com"), key1.PublicKey()),
			wantOK:   true,
		},
		{
			name:     "hashed hostname on non-22 port",
			settings: sshconfig.Settings{HostName: "127.0.0.1", Port: 2222},
			line:     khLine(hashKnownHost("[127.0.0.1]:2222"), key1.PublicKey()),
			wantOK:   true,
		},
		{
			name:     "hashed HostKeyAlias",
			settings: sshconfig.Settings{HostName: "127.0.0.1", Port: 2222, HostKeyAlias: "mybastion"},
			line:     khLine(hashKnownHost("mybastion"), key1.PublicKey()),
			wantOK:   true,
		},
		{
			name:     "other host key does not match",
			settings: sshconfig.Settings{HostName: "jump.example.com", Port: 22},
			line:     khLine("other.example.com", key2.PublicKey()),
			wantOK:   false,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			khPath := filepath.Join(dir, "known_hosts")
			if err := os.WriteFile(khPath, []byte(c.line), 0o644); err != nil {
				t.Fatal(err)
			}
			s := c.settings
			s.UserKnownHostsFiles = []string{khPath}
			s.StrictHostKeyChecking = sshconfig.StrictHostKeyYes
			cb, _, err := sshclient.LoadJumpHostKeyCheck(s, time.Now)
			if err != nil {
				t.Fatal(err)
			}
			err = cb("ignored:22", zeroAddr, key1.PublicKey())
			if c.wantOK && err != nil {
				t.Errorf("got error %v, want nil", err)
			}
			if !c.wantOK && err == nil {
				t.Errorf("got nil, want unknown-host error")
			}
		})
	}
}

func TestKnownHostsTolerantParsingAndFileHandling(t *testing.T) {
	t.Parallel()
	key, _, _ := newKey(t)
	dir := t.TempDir()

	// Line longer than 64 KiB.
	longHosts := strings.Repeat("h.example.com,", 6000) + "jump.example.com"
	content := strings.Join([]string{
		"",
		"   # comment line",
		"malformed-only-one-field",
		"jump.example.com ssh-ed25519 not-valid-base64!!!",
		"@unknown-marker jump.example.com " + strings.TrimSpace(string(ssh.MarshalAuthorizedKey(key.PublicKey()))),
		"other.example.com ssh-mldsa44-ed25519 AAAA",
		"other.example.com webauthn-sk-ecdsa-sha2-nistp256@openssh.com AAAA",
		"|2|invalid|hash " + strings.TrimSpace(string(ssh.MarshalAuthorizedKey(key.PublicKey()))),
		khLine(longHosts, key.PublicKey()),
	}, "\n")

	realFile := filepath.Join(dir, "real_known_hosts")
	if err := os.WriteFile(realFile, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	linkFile := filepath.Join(dir, "symlink_known_hosts")
	if err := os.Symlink(realFile, linkFile); err != nil {
		t.Fatal(err)
	}

	s := sshconfig.Settings{
		HostName:              "jump.example.com",
		Port:                  22,
		UserKnownHostsFiles:   []string{filepath.Join(dir, "does-not-exist"), linkFile},
		GlobalKnownHostsFiles: []string{filepath.Join(dir, "also-missing")},
		StrictHostKeyChecking: sshconfig.StrictHostKeyYes,
	}
	cb, _, err := sshclient.LoadJumpHostKeyCheck(s, time.Now)
	if err != nil {
		t.Fatalf("unexpected load error: %v", err)
	}
	if err := cb("", nil, key.PublicKey()); err != nil {
		t.Errorf("valid key after >64KiB and OpenSSH 10.x lines rejected: %v", err)
	}

	subDir := filepath.Join(dir, "khdir")
	if err := os.Mkdir(subDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sDir := s
	sDir.UserKnownHostsFiles = []string{subDir}
	if _, _, err := sshclient.LoadJumpHostKeyCheck(sDir, time.Now); err == nil {
		t.Errorf("expected directory known_hosts to fail closed")
	}

	if os.Geteuid() != 0 {
		noRead := filepath.Join(dir, "unreadable_kh")
		if err := os.WriteFile(noRead, []byte(khLine("jump.example.com", key.PublicKey())), 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(noRead, 0o600) })
		sNoRead := s
		sNoRead.UserKnownHostsFiles = []string{noRead}
		if _, _, err := sshclient.LoadJumpHostKeyCheck(sNoRead, time.Now); err == nil {
			t.Errorf("expected unreadable known_hosts to fail closed")
		}
	}

	// CRLF, no trailing newline, dangling symlink, and /dev/null.
	crlfFile := filepath.Join(dir, "crlf_kh")
	if err := os.WriteFile(crlfFile, []byte("# header\r\n"+strings.TrimSpace(khLine("jump.example.com", key.PublicKey()))), 0o600); err != nil {
		t.Fatal(err)
	}
	dangling := filepath.Join(dir, "dangling_kh")
	if err := os.Symlink(filepath.Join(dir, "missing-target"), dangling); err != nil {
		t.Fatal(err)
	}
	sEdge := s
	sEdge.UserKnownHostsFiles = []string{os.DevNull, dangling, crlfFile}
	cbEdge, _, err := sshclient.LoadJumpHostKeyCheck(sEdge, time.Now)
	if err != nil {
		t.Fatalf("unexpected error on /dev/null + dangling symlink + CRLF: %v", err)
	}
	if err := cbEdge("", nil, key.PublicKey()); err != nil {
		t.Errorf("valid key on CRLF/no-newline line rejected: %v", err)
	}

	// Short HMAC-SHA1 salt (4 bytes instead of 20) must not match.
	shortSalt := []byte{1, 2, 3, 4}
	mac := hmac.New(sha1.New, shortSalt)
	mac.Write([]byte("jump.example.com"))
	shortHashed := "|1|" + base64.StdEncoding.EncodeToString(shortSalt) + "|" + base64.StdEncoding.EncodeToString(mac.Sum(nil))
	shortFile := writeKH(t, khLine(shortHashed, key.PublicKey()))
	cbShort, _, err := sshclient.LoadJumpHostKeyCheck(sshconfig.Settings{
		HostName: "jump.example.com", Port: 22, UserKnownHostsFiles: []string{shortFile}, StrictHostKeyChecking: sshconfig.StrictHostKeyYes,
	}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if err := cbShort("", nil, key.PublicKey()); err == nil {
		t.Errorf("short 4-byte HMAC-SHA1 salt accepted, want rejection")
	}

	// Certificate blob on plain or @cert-authority line is skipped (never pollutes plain or CA lists).
	caKey, _, _ := newKey(t)
	cert := signCert(t, caKey, key.PublicKey(), ssh.HostCert, []string{"jump.example.com"}, time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
	certOnPlainFile := writeKH(t, khLine("jump.example.com", cert)+"@cert-authority "+khLine("jump.example.com", cert))
	cbCertPlain, algosCertPlain, err := sshclient.LoadJumpHostKeyCheck(sshconfig.Settings{
		HostName: "jump.example.com", Port: 22, UserKnownHostsFiles: []string{certOnPlainFile}, StrictHostKeyChecking: sshconfig.StrictHostKeyNo,
	}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if algosCertPlain[0] != ssh.KeyAlgoED25519 {
		t.Errorf("cert blob on plain/@cert-authority line promoted cert algorithms: %v", algosCertPlain)
	}
	if err := cbCertPlain("", nil, key.PublicKey()); err != nil {
		t.Errorf("cert blob on plain line caused false mismatch under StrictHostKeyChecking no: %v", err)
	}
}

func TestKnownHostsPrecedenceRevokedCertsPlainAndUnknown(t *testing.T) {
	t.Parallel()
	hostKey, _, _ := newKey(t)
	otherKey, _, _ := newKey(t)
	caKey, _, _ := newKey(t)
	untrustedCA, _, _ := newKey(t)
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	validHostCert := signCert(t, caKey, hostKey.PublicKey(), ssh.HostCert, []string{"jump.example.com"}, now.Add(-time.Hour), now.Add(time.Hour))
	expiredCert := signCert(t, caKey, hostKey.PublicKey(), ssh.HostCert, []string{"jump.example.com"}, now.Add(-2*time.Hour), now.Add(-time.Hour))
	wrongPrincipalCert := signCert(t, caKey, hostKey.PublicKey(), ssh.HostCert, []string{"other.example.com"}, now.Add(-time.Hour), now.Add(time.Hour))
	userCert := signCert(t, caKey, hostKey.PublicKey(), ssh.UserCert, []string{"jump.example.com"}, now.Add(-time.Hour), now.Add(time.Hour))
	untrustedCACert := signCert(t, untrustedCA, hostKey.PublicKey(), ssh.HostCert, []string{"jump.example.com"}, now.Add(-time.Hour), now.Add(time.Hour))
	aliasCert := signCert(t, caKey, hostKey.PublicKey(), ssh.HostCert, []string{"bastion-alias"}, now.Add(-time.Hour), now.Add(time.Hour))

	t.Run("revoked plain key rejected even under StrictHostKeyChecking no and alongside valid entry", func(t *testing.T) {
		p := writeKH(t, khLine("jump.example.com", hostKey.PublicKey())+"@revoked "+khLine("jump.example.com", hostKey.PublicKey()))
		s := sshconfig.Settings{
			HostName:              "jump.example.com",
			Port:                  22,
			UserKnownHostsFiles:   []string{p},
			StrictHostKeyChecking: sshconfig.StrictHostKeyNo,
		}
		cb, _, err := sshclient.LoadJumpHostKeyCheck(s, clock)
		if err != nil {
			t.Fatal(err)
		}
		err = cb("", nil, hostKey.PublicKey())
		if err == nil {
			t.Fatal("expected revoked key to be rejected")
		}
		if !strings.Contains(err.Error(), "revoked") || !strings.Contains(err.Error(), fmt.Sprintf("%s:2", p)) || !strings.Contains(err.Error(), ssh.FingerprintSHA256(hostKey.PublicKey())) {
			t.Errorf("unexpected revoked error: %v", err)
		}
	})

	t.Run("revoked certified key rejected even under StrictHostKeyChecking no", func(t *testing.T) {
		p := writeKH(t, "@cert-authority "+khLine("*", caKey.PublicKey())+"@revoked "+khLine("*", hostKey.PublicKey()))
		s := sshconfig.Settings{
			HostName:              "jump.example.com",
			Port:                  22,
			UserKnownHostsFiles:   []string{p},
			StrictHostKeyChecking: sshconfig.StrictHostKeyNo,
		}
		cb, _, err := sshclient.LoadJumpHostKeyCheck(s, clock)
		if err != nil {
			t.Fatal(err)
		}
		err = cb("", nil, validHostCert)
		if err == nil || !strings.Contains(err.Error(), "revoked") {
			t.Errorf("err = %v, want revoked error", err)
		}
	})

	t.Run("revoked signing CA rejected even under StrictHostKeyChecking no", func(t *testing.T) {
		p := writeKH(t, "@cert-authority "+khLine("*", caKey.PublicKey())+"@revoked "+khLine("*", caKey.PublicKey()))
		s := sshconfig.Settings{
			HostName:              "jump.example.com",
			Port:                  22,
			UserKnownHostsFiles:   []string{p},
			StrictHostKeyChecking: sshconfig.StrictHostKeyNo,
		}
		cb, _, err := sshclient.LoadJumpHostKeyCheck(s, clock)
		if err != nil {
			t.Fatal(err)
		}
		err = cb("", nil, validHostCert)
		if err == nil || !strings.Contains(err.Error(), "revoked") {
			t.Errorf("err = %v, want revoked CA error", err)
		}
	})

	t.Run("revoked entry for another host does not reject target", func(t *testing.T) {
		p := writeKH(t, "@revoked "+khLine("other.example.com", hostKey.PublicKey())+khLine("jump.example.com", hostKey.PublicKey()))
		s := sshconfig.Settings{
			HostName:              "jump.example.com",
			Port:                  22,
			UserKnownHostsFiles:   []string{p},
			StrictHostKeyChecking: sshconfig.StrictHostKeyYes,
		}
		cb, _, err := sshclient.LoadJumpHostKeyCheck(s, clock)
		if err != nil {
			t.Fatal(err)
		}
		if err := cb("", nil, hostKey.PublicKey()); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	})

	t.Run("valid host cert accepted with HostName and with HostKeyAlias", func(t *testing.T) {
		p := writeKH(t, "@cert-authority "+khLine("*", caKey.PublicKey()))
		s := sshconfig.Settings{HostName: "jump.example.com", Port: 2222, UserKnownHostsFiles: []string{p}, StrictHostKeyChecking: sshconfig.StrictHostKeyYes}
		cb, _, err := sshclient.LoadJumpHostKeyCheck(s, clock)
		if err != nil {
			t.Fatal(err)
		}
		if err := cb("", nil, validHostCert); err != nil {
			t.Errorf("valid host cert rejected: %v", err)
		}

		sAlias := sshconfig.Settings{HostName: "127.0.0.1", Port: 2222, HostKeyAlias: "bastion-alias", UserKnownHostsFiles: []string{p}, StrictHostKeyChecking: sshconfig.StrictHostKeyYes}
		cbAlias, _, err := sshclient.LoadJumpHostKeyCheck(sAlias, clock)
		if err != nil {
			t.Fatal(err)
		}
		if err := cbAlias("", nil, aliasCert); err != nil {
			t.Errorf("valid alias host cert rejected: %v", err)
		}
	})

	t.Run("invalid certs fail closed without plain-key fallback or StrictHostKeyChecking no bypass", func(t *testing.T) {
		p := writeKH(t, "@cert-authority "+khLine("*", caKey.PublicKey())+khLine("jump.example.com", hostKey.PublicKey()))
		s := sshconfig.Settings{
			HostName:              "jump.example.com",
			Port:                  22,
			UserKnownHostsFiles:   []string{p},
			StrictHostKeyChecking: sshconfig.StrictHostKeyNo,
		}
		cb, _, err := sshclient.LoadJumpHostKeyCheck(s, clock)
		if err != nil {
			t.Fatal(err)
		}
		notYetValid := signCert(t, caKey, hostKey.PublicKey(), ssh.HostCert, []string{"jump.example.com"}, now.Add(time.Second), now.Add(time.Hour))
		atExactBefore := signCert(t, caKey, hostKey.PublicKey(), ssh.HostCert, []string{"jump.example.com"}, now.Add(-time.Hour), now)
		forged := signCert(t, untrustedCA, hostKey.PublicKey(), ssh.HostCert, []string{"jump.example.com"}, now.Add(-time.Hour), now.Add(time.Hour))
		forged.SignatureKey = caKey.PublicKey()
		critOptCert := &ssh.Certificate{
			Key:             hostKey.PublicKey(),
			Serial:          2,
			CertType:        ssh.HostCert,
			KeyId:           "crit-opt",
			ValidPrincipals: []string{"jump.example.com"},
			ValidAfter:      uint64(now.Add(-time.Hour).Unix()),
			ValidBefore:     uint64(now.Add(time.Hour).Unix()),
			Permissions:     ssh.Permissions{CriticalOptions: map[string]string{"unknown-opt@example.com": "1"}},
		}
		if err := critOptCert.SignCert(rand.Reader, caKey); err != nil {
			t.Fatal(err)
		}
		for name, cert := range map[string]*ssh.Certificate{
			"expired":         expiredCert,
			"not yet valid":   notYetValid,
			"at ValidBefore":  atExactBefore,
			"wrong principal": wrongPrincipalCert,
			"user cert":       userCert,
			"untrusted CA":    untrustedCACert,
			"forged sig":      forged,
			"critical option": critOptCert,
		} {
			if err := cb("", nil, cert); err == nil {
				t.Errorf("%s: expected error, got nil", name)
			}
		}

		// Exact ValidAfter, ValidBefore-1, empty ValidPrincipals, and RSA cert/CA succeed.
		atExactAfter := signCert(t, caKey, hostKey.PublicKey(), ssh.HostCert, []string{"jump.example.com"}, now, now.Add(time.Second))
		emptyPrincipals := signCert(t, caKey, hostKey.PublicKey(), ssh.HostCert, nil, now.Add(-time.Hour), now.Add(time.Hour))
		if err := cb("", nil, atExactAfter); err != nil {
			t.Errorf("cert at exact ValidAfter rejected: %v", err)
		}
		if err := cb("", nil, emptyPrincipals); err != nil {
			t.Errorf("cert with empty ValidPrincipals rejected: %v", err)
		}
		rsaCA := newRSAKey(t)
		rsaHost := newRSAKey(t)
		rsaCert := signCert(t, rsaCA, rsaHost.PublicKey(), ssh.HostCert, []string{"jump.example.com"}, now.Add(-time.Hour), now.Add(time.Hour))
		pRSA := writeKH(t, "@cert-authority "+khLine("*", rsaCA.PublicKey()))
		cbRSA, _, err := sshclient.LoadJumpHostKeyCheck(sshconfig.Settings{
			HostName: "jump.example.com", Port: 22, UserKnownHostsFiles: []string{pRSA}, StrictHostKeyChecking: sshconfig.StrictHostKeyYes,
		}, clock)
		if err != nil {
			t.Fatal(err)
		}
		if err := cbRSA("", nil, rsaCert); err != nil {
			t.Errorf("valid RSA host cert signed by RSA CA rejected: %v", err)
		}
	})

	t.Run("cert-authority never accepted as plain key and never causes false mismatch", func(t *testing.T) {
		p := writeKH(t, "@cert-authority "+khLine("*", caKey.PublicKey()))
		sYes := sshconfig.Settings{
			HostName:              "jump.example.com",
			Port:                  2222,
			User:                  "admin",
			UserKnownHostsFiles:   []string{p},
			StrictHostKeyChecking: sshconfig.StrictHostKeyYes,
		}
		cbYes, _, err := sshclient.LoadJumpHostKeyCheck(sYes, clock)
		if err != nil {
			t.Fatal(err)
		}
		err = cbYes("", nil, caKey.PublicKey())
		if err == nil {
			t.Fatal("CA key accepted as plain host key")
		}
		if strings.Contains(err.Error(), "mismatch") || !strings.Contains(err.Error(), "ssh -p 2222 admin@jump.example.com") {
			t.Errorf("expected unknown-host error with ssh command, got: %v", err)
		}

		sNo := sYes
		sNo.StrictHostKeyChecking = sshconfig.StrictHostKeyNo
		cbNo, _, err := sshclient.LoadJumpHostKeyCheck(sNo, clock)
		if err != nil {
			t.Fatal(err)
		}
		if err := cbNo("", nil, hostKey.PublicKey()); err != nil {
			t.Errorf("expected unknown plain host allowed under StrictHostKeyChecking no even with @cert-authority *, got: %v", err)
		}
	})

	t.Run("plain key mismatch fails closed even under StrictHostKeyChecking no and emits shell-safe ssh-keygen command", func(t *testing.T) {
		p := writeKH(t, khLine("[jump.example.com]:2222", hostKey.PublicKey()))
		s := sshconfig.Settings{
			HostName:              "jump.example.com",
			Port:                  2222,
			UserKnownHostsFiles:   []string{p},
			StrictHostKeyChecking: sshconfig.StrictHostKeyNo,
		}
		cb, _, err := sshclient.LoadJumpHostKeyCheck(s, clock)
		if err != nil {
			t.Fatal(err)
		}
		err = cb("", nil, otherKey.PublicKey())
		if err == nil {
			t.Fatal("expected mismatch error")
		}
		var nodeMismatch *sshclient.HostKeyMismatchError
		if errors.As(err, &nodeMismatch) {
			t.Errorf("jump host mismatch must not wrap HostKeyMismatchError: %v", err)
		}
		wantCmd := fmt.Sprintf("ssh-keygen -f %s -R '[jump.example.com]:2222'", p)
		for _, want := range []string{
			"[jump.example.com]:2222",
			fmt.Sprintf("%s:1", p),
			ssh.FingerprintSHA256(otherKey.PublicKey()),
			ssh.FingerprintSHA256(hostKey.PublicKey()),
			wantCmd,
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("mismatch error %q missing %q", err, want)
			}
		}
		if _, lookErr := exec.LookPath("ssh-keygen"); lookErr == nil {
			cmd := exec.Command("/bin/sh", "-c", wantCmd)
			cmd.Dir = t.TempDir()
			if out, runErr := cmd.CombinedOutput(); runErr != nil {
				t.Fatalf("suggested command %q failed in sh: %v\n%s", wantCmd, runErr, out)
			}
			after, readErr := os.ReadFile(p)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if strings.Contains(string(after), "jump.example.com") {
				t.Errorf("suggested command %q did not remove entry:\n%s", wantCmd, after)
			}
		}
	})

	t.Run("unknown host error messages and StrictHostKeyChecking modes", func(t *testing.T) {
		dir := t.TempDir()
		kh := filepath.Join(dir, ".ssh", "known_hosts")
		for _, mode := range []sshconfig.StrictHostKeyChecking{
			sshconfig.StrictHostKeyYes,
			sshconfig.StrictHostKeyAsk,
			sshconfig.StrictHostKeyAcceptNew,
		} {
			s := sshconfig.Settings{
				HostName:              "bastion.example.com",
				Port:                  2222,
				User:                  "ops",
				HostKeyAlias:          "bastion-alias",
				UserKnownHostsFiles:   []string{kh},
				StrictHostKeyChecking: mode,
			}
			cb, _, err := sshclient.LoadJumpHostKeyCheck(s, clock)
			if err != nil {
				t.Fatal(err)
			}
			err = cb("", nil, hostKey.PublicKey())
			if err == nil {
				t.Fatalf("mode %s: expected unknown host error", mode)
			}
			for _, want := range []string{
				"bastion-alias",
				hostKey.PublicKey().Type(),
				ssh.FingerprintSHA256(hostKey.PublicKey()),
				"ssh -p 2222 ops@bastion.example.com",
				"ssh-keyscan -p 2222 bastion.example.com >> ~/.ssh/known_hosts",
				"HostKeyAlias",
			} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("mode %s: unknown error %q missing %q", mode, err, want)
				}
			}
			if strings.Contains(err.Error(), "ops@bastion.example.com:2222") {
				t.Errorf("mode %s: invalid ssh user@host:port syntax in error: %v", mode, err)
			}
			if _, statErr := os.Stat(kh); !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("mode %s: known_hosts was created/touched", mode)
			}
		}

		// Custom UserKnownHostsFile and space in User are shell-quoted and target the custom file.
		customKH := filepath.Join(dir, "my dir", "custom_kh")
		cbCustom, _, err := sshclient.LoadJumpHostKeyCheck(sshconfig.Settings{
			HostName:              "bastion.example.com",
			Port:                  2222,
			User:                  "ops admin",
			UserKnownHostsFiles:   []string{customKH},
			StrictHostKeyChecking: sshconfig.StrictHostKeyYes,
		}, clock)
		if err != nil {
			t.Fatal(err)
		}
		err = cbCustom("", nil, hostKey.PublicKey())
		if err == nil || !strings.Contains(err.Error(), "ssh -p 2222 'ops admin@bastion.example.com'") ||
			!strings.Contains(err.Error(), fmt.Sprintf("ssh-keyscan -p 2222 bastion.example.com >> '%s'", customKH)) {
			t.Errorf("custom/space-user error = %v", err)
		}

		// UserKnownHostsFile none notes none instead of suggesting >> ~/.ssh/known_hosts.
		cbNone, _, err := sshclient.LoadJumpHostKeyCheck(sshconfig.Settings{
			HostName:              "bastion.example.com",
			Port:                  22,
			UserKnownHostsFiles:   nil,
			StrictHostKeyChecking: sshconfig.StrictHostKeyYes,
		}, clock)
		if err != nil {
			t.Fatal(err)
		}
		err = cbNone("", nil, hostKey.PublicKey())
		if err == nil || !strings.Contains(err.Error(), "UserKnownHostsFile is set to none") || strings.Contains(err.Error(), ">> ~/.ssh/known_hosts") {
			t.Errorf("UserKnownHostsFile none error = %v", err)
		}
	})

	t.Run("cross-file precedence across UserKnownHostsFiles and GlobalKnownHostsFiles", func(t *testing.T) {
		userValid := writeKH(t, khLine("jump.example.com", hostKey.PublicKey()))
		globalRevoked := writeKH(t, "@revoked "+khLine("jump.example.com", hostKey.PublicKey()))
		globalValid := writeKH(t, khLine("jump.example.com", hostKey.PublicKey()))

		cb, _, err := sshclient.LoadJumpHostKeyCheck(sshconfig.Settings{
			HostName:              "jump.example.com",
			Port:                  22,
			UserKnownHostsFiles:   []string{userValid},
			GlobalKnownHostsFiles: []string{globalRevoked},
			StrictHostKeyChecking: sshconfig.StrictHostKeyNo,
		}, clock)
		if err != nil {
			t.Fatal(err)
		}
		if err := cb("", nil, hostKey.PublicKey()); err == nil || !strings.Contains(err.Error(), "revoked") {
			t.Errorf("global @revoked did not override user valid key: %v", err)
		}

		cb2, _, err := sshclient.LoadJumpHostKeyCheck(sshconfig.Settings{
			HostName:              "jump.example.com",
			Port:                  22,
			UserKnownHostsFiles:   []string{filepath.Join(t.TempDir(), "missing")},
			GlobalKnownHostsFiles: []string{globalValid},
			StrictHostKeyChecking: sshconfig.StrictHostKeyYes,
		}, clock)
		if err != nil {
			t.Fatal(err)
		}
		if err := cb2("", nil, hostKey.PublicKey()); err != nil {
			t.Errorf("valid key in GlobalKnownHostsFiles rejected: %v", err)
		}
	})
}

func TestKnownHostsKEXAlgorithmPromotion(t *testing.T) {
	t.Parallel()
	edKey, _, _ := newKey(t)
	ecdsaKey := newECDSAKey(t, elliptic.P256())
	rsaKey := newRSAKey(t)
	caKey, _, _ := newKey(t)

	t.Run("unknown host uses ed25519-first defaults", func(t *testing.T) {
		_, algos, err := sshclient.LoadJumpHostKeyCheck(sshconfig.Settings{
			HostName: "jump", Port: 22,
		}, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		if len(algos) == 0 || algos[0] != ssh.KeyAlgoED25519 {
			t.Errorf("algos = %v, want ssh-ed25519 first", algos)
		}
	})

	t.Run("known ECDSA key promoted ahead of ed25519 with fallback", func(t *testing.T) {
		p := writeKH(t, khLine("jump", ecdsaKey.PublicKey()))
		_, algos, err := sshclient.LoadJumpHostKeyCheck(sshconfig.Settings{
			HostName: "jump", Port: 22, UserKnownHostsFiles: []string{p},
		}, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		if algos[0] != ssh.KeyAlgoECDSA256 {
			t.Errorf("algos = %v, want %s first", algos, ssh.KeyAlgoECDSA256)
		}
		if !slices.Contains(algos, ssh.KeyAlgoED25519) {
			t.Errorf("algos = %v, missing fallback %s", algos, ssh.KeyAlgoED25519)
		}
	})

	t.Run("known RSA key promoted as rsa-sha2-512 and rsa-sha2-256 without legacy ssh-rsa", func(t *testing.T) {
		p := writeKH(t, khLine("jump", rsaKey.PublicKey()))
		_, algos, err := sshclient.LoadJumpHostKeyCheck(sshconfig.Settings{
			HostName: "jump", Port: 22, UserKnownHostsFiles: []string{p},
		}, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		if len(algos) < 2 || algos[0] != ssh.KeyAlgoRSASHA512 || algos[1] != ssh.KeyAlgoRSASHA256 {
			t.Errorf("algos = %v, want rsa-sha2-512, rsa-sha2-256 first", algos)
		}
		if slices.Contains(algos, ssh.KeyAlgoRSA) {
			t.Errorf("algos = %v, must omit legacy SHA-1 ssh-rsa", algos)
		}
		if !slices.Contains(algos, ssh.KeyAlgoED25519) {
			t.Errorf("algos = %v, missing fallback %s", algos, ssh.KeyAlgoED25519)
		}
	})

	t.Run("matching cert-authority promotes cert algorithms before plain keys", func(t *testing.T) {
		p := writeKH(t, khLine("jump", edKey.PublicKey())+"@cert-authority "+khLine("jump", caKey.PublicKey()))
		_, algos, err := sshclient.LoadJumpHostKeyCheck(sshconfig.Settings{
			HostName: "jump", Port: 22, UserKnownHostsFiles: []string{p},
		}, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		if algos[0] != ssh.CertAlgoED25519v01 {
			t.Errorf("algos = %v, want %s first", algos, ssh.CertAlgoED25519v01)
		}
		certIdx := slices.Index(algos, ssh.CertAlgoRSASHA256v01)
		plainIdx := slices.Index(algos, ssh.KeyAlgoED25519)
		if certIdx < 0 || plainIdx < 0 || certIdx > plainIdx {
			t.Errorf("algos = %v, want cert algorithms before plain algorithms", algos)
		}
	})
}

func TestKnownHostsPatternMatchingIsPolynomialTime(t *testing.T) {
	t.Parallel()
	key, _, _ := newKey(t)
	dir := t.TempDir()
	p := filepath.Join(dir, "known_hosts")
	stars := strings.Repeat("*", 25) + "b"
	long := strings.Repeat("a", 40)
	if err := os.WriteFile(p, []byte(khLine(stars, key.PublicKey())), 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, _, err := sshclient.LoadJumpHostKeyCheck(sshconfig.Settings{
			HostName: long, Port: 22, UserKnownHostsFiles: []string{p},
		}, time.Now)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("known_hosts wildcard matching took over 3s")
	}
}

// FuzzKnownHostsMatcher exercises the tolerant known_hosts parser and matcher
// on arbitrary file contents, lookup targets, and presented keys, verifying it
// never panics, never accepts a revoked key, and never accepts an unknown key
// under StrictHostKeyChecking yes.
func FuzzKnownHostsMatcher(f *testing.F) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		f.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(priv)
	if err != nil {
		f.Fatal(err)
	}
	pubLine := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(signer.PublicKey())))
	f.Add("jump "+pubLine+"\n", "jump", uint16(22), "")
	f.Add("@revoked * "+pubLine+"\n", "jump", uint16(2222), "")
	f.Add("@cert-authority * "+pubLine+"\n", "jump", uint16(2222), "alias1")
	f.Add("|1|AAAA|BBBB "+pubLine+"\n# comment\nmalformed\n", "2001:db8::1", uint16(22), "")
	f.Add("*,!jump "+pubLine+"\n", "jump", uint16(22), "")

	f.Fuzz(func(t *testing.T, content, host string, port uint16, alias string) {
		if len(content) > 128*1024 || len(host) > 256 || len(alias) > 256 {
			t.Skip()
		}
		p := filepath.Join(t.TempDir(), "known_hosts")
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		s := sshconfig.Settings{
			HostName:              host,
			Port:                  int(port),
			HostKeyAlias:          alias,
			UserKnownHostsFiles:   []string{p},
			StrictHostKeyChecking: sshconfig.StrictHostKeyYes,
		}
		cb, algos, err := sshclient.LoadJumpHostKeyCheck(s, time.Now)
		if err != nil {
			t.Fatalf("unexpected load error for regular readable file: %v", err)
		}
		if len(algos) == 0 {
			t.Fatalf("empty HostKeyAlgorithms")
		}
		_ = cb("", nil, signer.PublicKey())

		_, freshPriv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		freshSigner, err := ssh.NewSignerFromKey(freshPriv)
		if err != nil {
			t.Fatal(err)
		}
		if err := cb("", nil, freshSigner.PublicKey()); err == nil {
			t.Errorf("accepted unrelated fresh key under StrictHostKeyChecking yes")
		}

		// Appending @revoked * for signer must always reject signer even under StrictHostKeyChecking no.
		revFile := filepath.Join(t.TempDir(), "revoked_known_hosts")
		if err := os.WriteFile(revFile, []byte(content+"\n@revoked * "+pubLine+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		sRev := s
		sRev.UserKnownHostsFiles = []string{revFile}
		sRev.StrictHostKeyChecking = sshconfig.StrictHostKeyNo
		cbRev, _, err := sshclient.LoadJumpHostKeyCheck(sRev, time.Now)
		if err != nil {
			t.Fatalf("unexpected load error with @revoked line: %v", err)
		}
		if err := cbRev("", nil, signer.PublicKey()); err == nil || !strings.Contains(err.Error(), "revoked") {
			t.Errorf("revoked key not rejected under StrictHostKeyChecking no: %v", err)
		}
	})
}
