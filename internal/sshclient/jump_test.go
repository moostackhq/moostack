package sshclient_test

import (
	"context"
	"crypto/elliptic"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/sshclient"
)

func TestJumpHostVerificationModesFetchAndIsolation(t *testing.T) {
	t.Parallel()
	signer, file, _ := newKey(t)
	jump := startServer(t, signer.PublicKey())
	target := startServer(t, signer.PublicKey())
	wrongKey, _, _ := newKey(t)

	baseConfig := func(extra string) string {
		return fmt.Sprintf(`
Host node
  HostName 127.0.0.1
  Port %s
  User root
  ProxyJump jump
Host jump
  HostName 127.0.0.1
  Port %s
  User root
%s
Host *
  IdentityFile {home}/.ssh/key
  IdentitiesOnly yes
`, target.port, jump.port, extra)
	}

	t.Run("unknown jump host fails closed on Dial and FetchHostKey without creating known_hosts", func(t *testing.T) {
		h := newHome(t, baseConfig(""))
		h.write(t, ".ssh/key", file)

		_, err := sshclient.Dial(testContext(t), target.node(), h.options())
		if err == nil {
			t.Fatal("Dial succeeded with unknown jump host")
		}
		var nodeMismatch *sshclient.HostKeyMismatchError
		if errors.As(err, &nodeMismatch) {
			t.Errorf("jump host error must not be HostKeyMismatchError: %v", err)
		}
		for _, want := range []string{
			"connecting to jump host jump:",
			"[127.0.0.1]:" + jump.port,
			ssh.FingerprintSHA256(jump.hostKey.PublicKey()),
			"ssh -p " + jump.port + " root@127.0.0.1",
			"ssh-keyscan -p " + jump.port + " 127.0.0.1 >> ~/.ssh/known_hosts",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("Dial err = %q, missing %q", err, want)
			}
		}

		_, err = sshclient.FetchHostKey(testContext(t), "node", h.options())
		if err == nil || !strings.Contains(err.Error(), "connecting to jump host jump:") {
			t.Errorf("FetchHostKey err = %v, want jump host refusal", err)
		}

		if _, statErr := os.Stat(filepath.Join(h.dir, ".ssh", "known_hosts")); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("known_hosts was created on read-only unknown refusal")
		}
	})

	t.Run("StrictHostKeyChecking accept-new and yes fail closed read-only while no allows unknown silently", func(t *testing.T) {
		for _, mode := range []string{"yes", "ask", "accept-new"} {
			h := newHome(t, baseConfig("  StrictHostKeyChecking "+mode))
			h.write(t, ".ssh/key", file)
			if _, err := sshclient.Dial(testContext(t), target.node(), h.options()); err == nil {
				t.Errorf("mode %s: Dial succeeded with unknown jump host", mode)
			}
		}

		for _, mode := range []string{"no", "off", "false"} {
			h := newHome(t, baseConfig("  StrictHostKeyChecking "+mode))
			h.write(t, ".ssh/key", file)
			c, err := sshclient.Dial(testContext(t), target.node(), h.options())
			if err != nil {
				t.Fatalf("mode %s: Dial failed: %v", mode, err)
			}
			c.Close()
		}
	})

	t.Run("known jump host succeeds on FetchHostKey and Dial", func(t *testing.T) {
		h := newHome(t, baseConfig(""))
		h.write(t, ".ssh/key", file)
		h.write(t, ".ssh/known_hosts", []byte(khLine("[127.0.0.1]:"+jump.port, jump.hostKey.PublicKey())))

		fetched, err := sshclient.FetchHostKey(testContext(t), "node", h.options())
		if err != nil {
			t.Fatalf("FetchHostKey failed: %v", err)
		}
		if ssh.FingerprintSHA256(fetched) != ssh.FingerprintSHA256(target.hostKey.PublicKey()) {
			t.Errorf("fetched %s, want %s", ssh.FingerprintSHA256(fetched), ssh.FingerprintSHA256(target.hostKey.PublicKey()))
		}

		c, err := sshclient.Dial(testContext(t), target.node(), h.options())
		if err != nil {
			t.Fatalf("Dial failed: %v", err)
		}
		c.Close()
	})

	t.Run("target node StrictHostKeyChecking no never propagates to jump hop and never weakens target pinning", func(t *testing.T) {
		h := newHome(t, fmt.Sprintf(`
Host node
  HostName 127.0.0.1
  Port %s
  User root
  StrictHostKeyChecking no
  UserKnownHostsFile none
  ProxyJump jump
Host jump
  HostName 127.0.0.1
  Port %s
  User root
Host *
  IdentityFile {home}/.ssh/key
  IdentitiesOnly yes
`, target.port, jump.port))
		h.write(t, ".ssh/key", file)

		if _, err := sshclient.Dial(testContext(t), target.node(), h.options()); err == nil || !strings.Contains(err.Error(), "connecting to jump host jump:") {
			t.Errorf("err = %v, want jump host refusal despite target StrictHostKeyChecking no", err)
		}

		h.write(t, ".ssh/known_hosts", []byte(khLine("[127.0.0.1]:"+jump.port, jump.hostKey.PublicKey())))
		_, err := sshclient.Dial(testContext(t), sshclient.Node{
			Target:   "node",
			HostKeys: []ssh.PublicKey{wrongKey.PublicKey()},
		}, h.options())
		var mismatch *sshclient.HostKeyMismatchError
		if !errors.As(err, &mismatch) {
			t.Fatalf("err = %v, want HostKeyMismatchError for target node despite StrictHostKeyChecking no", err)
		}
	})

	t.Run("hop explicit :port expands %p in UserKnownHostsFile before resolution", func(t *testing.T) {
		h := newHome(t, fmt.Sprintf(`
Host node
  HostName 127.0.0.1
  Port %s
  User root
  ProxyJump root@127.0.0.1:%s
Host *
  UserKnownHostsFile {home}/.ssh/kh_%%p
  IdentityFile {home}/.ssh/key
  IdentitiesOnly yes
`, target.port, jump.port))
		h.write(t, ".ssh/key", file)
		h.write(t, ".ssh/kh_"+jump.port, []byte(khLine("[127.0.0.1]:"+jump.port, jump.hostKey.PublicKey())))

		c, err := sshclient.Dial(testContext(t), target.node(), h.options())
		if err != nil {
			t.Fatalf("Dial failed when UserKnownHostsFile used %%p from hop port: %v", err)
		}
		c.Close()
	})

	t.Run("known_hosts is reloaded fresh on reconnect", func(t *testing.T) {
		h := newHome(t, baseConfig(""))
		h.write(t, ".ssh/key", file)
		h.write(t, ".ssh/known_hosts", []byte(khLine("[127.0.0.1]:"+jump.port, jump.hostKey.PublicKey())))

		ctx := testContext(t)
		c, err := sshclient.Dial(ctx, target.node(), h.options())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		h.write(t, ".ssh/known_hosts", []byte("@revoked "+khLine("[127.0.0.1]:"+jump.port, jump.hostKey.PublicKey())))
		jump.drop(false)
		target.drop(false)

		_, err = c.Run(ctx, "true", nil)
		if err == nil || !strings.Contains(err.Error(), "revoked") {
			t.Fatalf("reconnect after revoking jump key: err = %v, want revoked error", err)
		}
	})

	t.Run("nested ProxyJump resolves outer hop independently without inheriting inner StrictHostKeyChecking no", func(t *testing.T) {
		outer := startServer(t, signer.PublicKey())
		h := newHome(t, fmt.Sprintf(`
Host node
  HostName 127.0.0.1
  Port %s
  User root
  ProxyJump inner
Host inner
  HostName 127.0.0.1
  Port %s
  User root
  StrictHostKeyChecking no
  ProxyJump outer
Host outer
  HostName 127.0.0.1
  Port %s
  User root
Host *
  IdentityFile {home}/.ssh/key
  IdentitiesOnly yes
`, target.port, jump.port, outer.port))
		h.write(t, ".ssh/key", file)

		if _, err := sshclient.Dial(testContext(t), target.node(), h.options()); err == nil || !strings.Contains(err.Error(), "connecting to jump host outer:") {
			t.Fatalf("err = %v, want outer jump host refusal", err)
		}

		h.write(t, ".ssh/known_hosts", []byte(khLine("[127.0.0.1]:"+outer.port, outer.hostKey.PublicKey())))
		c, err := sshclient.Dial(testContext(t), target.node(), h.options())
		if err != nil {
			t.Fatalf("nested ProxyJump failed after adding outer hop key: %v", err)
		}
		c.Close()
	})

	t.Run("cancelled context, multi-hop hop2 failure, FetchHostKey mismatch/revoked, and concurrent dials", func(t *testing.T) {
		h := newHome(t, baseConfig(""))
		h.write(t, ".ssh/key", file)
		khDir := filepath.Join(h.dir, ".ssh", "khdir")
		if err := os.Mkdir(khDir, 0o700); err != nil {
			t.Fatal(err)
		}
		hCancel := newHome(t, baseConfig("  GlobalKnownHostsFile "+khDir))
		hCancel.write(t, ".ssh/key", file)
		canceled, cancel := context.WithCancel(testContext(t))
		cancel()
		_, err := sshclient.Dial(canceled, target.node(), hCancel.options())
		if !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled Dial err = %v, want context.Canceled", err)
		}
		if _, err := sshclient.Dial(testContext(t), target.node(), hCancel.options()); err == nil || !strings.Contains(err.Error(), "is a directory") {
			t.Errorf("GlobalKnownHostsFile dir err = %v, want is a directory", err)
		}

		// FetchHostKey rejects mismatched and revoked jump hosts.
		h.write(t, ".ssh/known_hosts", []byte(khLine("[127.0.0.1]:"+jump.port, wrongKey.PublicKey())))
		if _, err := sshclient.FetchHostKey(testContext(t), "node", h.options()); err == nil || !strings.Contains(err.Error(), "host key mismatch") {
			t.Errorf("FetchHostKey mismatch err = %v", err)
		}
		h.write(t, ".ssh/known_hosts", []byte("@revoked "+khLine("[127.0.0.1]:"+jump.port, jump.hostKey.PublicKey())))
		if _, err := sshclient.FetchHostKey(testContext(t), "node", h.options()); err == nil || !strings.Contains(err.Error(), "revoked") {
			t.Errorf("FetchHostKey revoked err = %v", err)
		}

		// 2-hop failure on hop2 closes hop1 cleanly.
		hop2 := startServer(t, signer.PublicKey())
		h2 := newHome(t, fmt.Sprintf(`
Host node
  HostName 127.0.0.1
  Port %s
  User root
  ProxyJump hop1,hop2
Host hop1
  HostName 127.0.0.1
  Port %s
  User root
Host hop2
  HostName 127.0.0.1
  Port %s
  User root
Host *
  IdentityFile {home}/.ssh/key
  IdentitiesOnly yes
`, target.port, jump.port, hop2.port))
		h2.write(t, ".ssh/key", file)
		h2.write(t, ".ssh/known_hosts", []byte(khLine("[127.0.0.1]:"+jump.port, jump.hostKey.PublicKey())))
		if _, err := sshclient.Dial(testContext(t), target.node(), h2.options()); err == nil || !strings.Contains(err.Error(), "connecting to jump host hop2:") {
			t.Errorf("hop2 unknown err = %v, want hop2 refusal", err)
		}

		// Concurrent dials during atomic known_hosts rewrite succeed without races.
		h.write(t, ".ssh/known_hosts", []byte(khLine("[127.0.0.1]:"+jump.port, jump.hostKey.PublicKey())))
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c, dialErr := sshclient.Dial(testContext(t), target.node(), h.options())
				if dialErr != nil {
					errs <- dialErr
					return
				}
				c.Close()
			}()
		}
		tmp := filepath.Join(h.dir, ".ssh", "known_hosts.tmp")
		_ = os.WriteFile(tmp, []byte(khLine("[127.0.0.1]:"+jump.port, jump.hostKey.PublicKey())), 0o600)
		_ = os.Rename(tmp, filepath.Join(h.dir, ".ssh", "known_hosts"))
		wg.Wait()
		close(errs)
		for dialErr := range errs {
			t.Errorf("concurrent dial failed: %v", dialErr)
		}
	})
}

func TestJumpHostMultiKeyAndCertificatesWithOpenSSH(t *testing.T) {
	t.Parallel()
	signer, file, _ := newKey(t)
	d := startSSHD(t, signer.PublicKey())

	parseHostKey := func(path string) ssh.PublicKey {
		pub, _, _, _, err := ssh.ParseAuthorizedKey([]byte(d.exec(t, "cat", path)))
		if err != nil {
			t.Fatalf("parsing %s: %v", path, err)
		}
		return pub
	}
	edKey := parseHostKey("/etc/ssh/ssh_host_ed25519_key.pub")
	ecdsaKey := parseHostKey("/etc/ssh/ssh_host_ecdsa_key.pub")
	rsaKey := parseHostKey("/etc/ssh/ssh_host_rsa_key.pub")

	dialViaJump := func(t *testing.T, config, knownHosts string) error {
		t.Helper()
		h := newHome(t, config+`
Host *
  IdentityFile {home}/.ssh/key
  IdentitiesOnly yes
`)
		h.write(t, ".ssh/key", file)
		if knownHosts != "" {
			h.write(t, ".ssh/known_hosts", []byte(knownHosts))
		}
		c, err := sshclient.Dial(testContext(t), d.node(), h.options())
		if err == nil {
			c.Close()
		}
		return err
	}

	baseCfg := fmt.Sprintf(`
Host node
  HostName 127.0.0.2
  User op
  ProxyJump jump
Host jump
  HostName 127.0.0.1
  Port %s
  User root
`, d.port)

	t.Run("KEX promotes ed25519, ecdsa, and rsa-sha2 against multi-key sshd", func(t *testing.T) {
		for name, key := range map[string]ssh.PublicKey{
			"ed25519": edKey,
			"ecdsa":   ecdsaKey,
			"rsa":     rsaKey,
		} {
			t.Run(name, func(t *testing.T) {
				err := dialViaJump(t, baseCfg, khLine("[127.0.0.1]:"+d.port, key))
				if err != nil {
					t.Errorf("known %s key failed against multi-key sshd: %v", name, err)
				}
			})
		}
	})

	t.Run("key type rotation mismatch produces clear mismatch error", func(t *testing.T) {
		wrongECDSA := newECDSAKey(t, elliptic.P384())
		err := dialViaJump(t, baseCfg, khLine("[127.0.0.1]:"+d.port, wrongECDSA.PublicKey()))
		if err == nil || !strings.Contains(err.Error(), "host key mismatch") || !strings.Contains(err.Error(), "ssh-keygen -R '[127.0.0.1]:"+d.port+"'") {
			t.Errorf("err = %v, want clear mismatch error with ssh-keygen -R hint", err)
		}
	})

	t.Run("multi-hop independent per-hop resolution with HostKeyAlias and per-hop files", func(t *testing.T) {
		h := newHome(t, fmt.Sprintf(`
Host node
  HostName 127.0.0.2
  User op
  ProxyJump jump1,jump2
Host jump1
  HostName 127.0.0.1
  Port %s
  User root
  HostKeyAlias Bastion.ONE
  UserKnownHostsFile {home}/.ssh/kh_jump1
Host jump2
  HostName 127.0.0.2
  User nosudo
  UserKnownHostsFile {home}/.ssh/kh_jump2
Host *
  IdentityFile {home}/.ssh/key
  IdentitiesOnly yes
`, d.port))
		h.write(t, ".ssh/key", file)
		h.write(t, ".ssh/kh_jump1", []byte(khLine("bastion.one", edKey)))
		h.write(t, ".ssh/kh_jump2", []byte(khLine("127.0.0.2", rsaKey)))

		c, err := sshclient.Dial(testContext(t), d.node(), h.options())
		if err != nil {
			t.Fatalf("multi-hop independent verification failed: %v", err)
		}
		c.Close()
	})

	d.exec(t, "sh", "-c", `
ssh-keygen -q -t ed25519 -N '' -f /etc/ssh/host_ca
ssh-keygen -q -t ed25519 -N '' -f /etc/ssh/other_ca
ssh-keygen -q -s /etc/ssh/host_ca -I valid-host -h -n 127.0.0.1,jump-alias -V -5m:+1h /etc/ssh/ssh_host_ed25519_key.pub
cp /etc/ssh/ssh_host_ed25519_key-cert.pub /etc/ssh/cert_valid.pub
ssh-keygen -q -s /etc/ssh/host_ca -I expired-host -h -n 127.0.0.1 -V -2h:-1h /etc/ssh/ssh_host_ed25519_key.pub
cp /etc/ssh/ssh_host_ed25519_key-cert.pub /etc/ssh/cert_expired.pub
ssh-keygen -q -s /etc/ssh/host_ca -I wrong-principal -h -n wrong.example.com -V -5m:+1h /etc/ssh/ssh_host_ed25519_key.pub
cp /etc/ssh/ssh_host_ed25519_key-cert.pub /etc/ssh/cert_wrong_principal.pub
ssh-keygen -q -s /etc/ssh/other_ca -I untrusted-ca -h -n 127.0.0.1 -V -5m:+1h /etc/ssh/ssh_host_ed25519_key.pub
cp /etc/ssh/ssh_host_ed25519_key-cert.pub /etc/ssh/cert_untrusted.pub
cp /etc/ssh/cert_valid.pub /etc/ssh/active_host-cert.pub
echo 'HostCertificate /etc/ssh/active_host-cert.pub' >> /etc/ssh/sshd_config
kill -HUP 1
`)
	caPub := parseHostKey("/etc/ssh/host_ca.pub")

	reloadCert := func(t *testing.T, certFile string) {
		t.Helper()
		d.exec(t, "sh", "-c", fmt.Sprintf("cp /etc/ssh/%s /etc/ssh/active_host-cert.pub && kill -HUP 1", certFile))
	}

	// Wait until sshd finishes reloading the certificate config.
	eventually(t, 10*time.Second, func() error {
		return dialViaJump(t, baseCfg, "@cert-authority "+khLine("*", caPub))
	})

	t.Run("valid ssh-keygen host certificate accepted with HostKeyAlias", func(t *testing.T) {
		aliasCfg := baseCfg + "  HostKeyAlias Jump-Alias\n"
		if err := dialViaJump(t, aliasCfg, "@cert-authority "+khLine("jump-alias", caPub)); err != nil {
			t.Errorf("valid host cert with HostKeyAlias rejected: %v", err)
		}
	})

	t.Run("revoked certified host key rejected even under StrictHostKeyChecking no", func(t *testing.T) {
		cfg := baseCfg + "  StrictHostKeyChecking no\n"
		kh := "@cert-authority " + khLine("*", caPub) + "@revoked " + khLine("*", edKey)
		if err := dialViaJump(t, cfg, kh); err == nil || !strings.Contains(err.Error(), "revoked") {
			t.Errorf("err = %v, want revoked error", err)
		}
	})

	t.Run("revoked signing CA rejected even under StrictHostKeyChecking no", func(t *testing.T) {
		cfg := baseCfg + "  StrictHostKeyChecking no\n"
		kh := "@cert-authority " + khLine("*", caPub) + "@revoked " + khLine("*", caPub)
		if err := dialViaJump(t, cfg, kh); err == nil || !strings.Contains(err.Error(), "revoked") {
			t.Errorf("err = %v, want revoked CA error", err)
		}
	})

	t.Run("untrusted CA host certificate fails closed", func(t *testing.T) {
		reloadCert(t, "cert_untrusted.pub")
		eventually(t, 10*time.Second, func() error {
			err := dialViaJump(t, baseCfg+"  StrictHostKeyChecking no\n", "@cert-authority "+khLine("*", caPub)+khLine("[127.0.0.1]:"+d.port, edKey))
			if err != nil && strings.Contains(err.Error(), "untrusted CA") {
				return nil
			}
			return fmt.Errorf("got %v, waiting for untrusted CA error", err)
		})
	})

	t.Run("expired host certificate fails closed", func(t *testing.T) {
		reloadCert(t, "cert_expired.pub")
		eventually(t, 10*time.Second, func() error {
			err := dialViaJump(t, baseCfg+"  StrictHostKeyChecking no\n", "@cert-authority "+khLine("*", caPub))
			if err != nil && strings.Contains(err.Error(), "expired") {
				return nil
			}
			return fmt.Errorf("got %v, waiting for expired cert error", err)
		})
	})

	t.Run("wrong principal host certificate fails closed", func(t *testing.T) {
		reloadCert(t, "cert_wrong_principal.pub")
		eventually(t, 10*time.Second, func() error {
			err := dialViaJump(t, baseCfg+"  StrictHostKeyChecking no\n", "@cert-authority "+khLine("*", caPub))
			if err != nil && strings.Contains(err.Error(), "principal") {
				return nil
			}
			return fmt.Errorf("got %v, waiting for principal error", err)
		})
	})
}
