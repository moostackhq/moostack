package apiclient

import (
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/moostackhq/moostack/internal/filelock"
)

const credentialsFileName = "servers.json"

type ServerAuth struct {
	URL     string `json:"url"`
	Token   string `json:"token"`
	TokenID string `json:"token_id,omitempty"`
	CertPin string `json:"cert_pin,omitempty"`
}

type Credentials struct {
	Active  string                `json:"active,omitempty"`
	Servers map[string]ServerAuth `json:"servers,omitempty"`
}

func DefaultConfigDir() (string, error) {
	base, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(base, "moostack"), nil
}

func NormalizeURL(raw string) (string, error) {
	return normalizeURL(raw, false)
}

func normalizeURL(raw string, allowHTTP bool) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", errors.New("server URL is empty")
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid server URL %q: %w", raw, err)
	}
	if u.User != nil {
		return "", fmt.Errorf("server URL must not include credentials")
	}
	switch u.Scheme {
	case "https":
	case "http":
		if !allowHTTP {
			return "", fmt.Errorf("server URL %q must use https", raw)
		}
	default:
		return "", fmt.Errorf("server URL %q must use https", raw)
	}
	if u.Host == "" {
		return "", fmt.Errorf("server URL %q is missing a host", raw)
	}
	u.Host = strings.ToLower(u.Host)
	u.Path = strings.TrimRight(u.Path, "/")
	u.RawQuery = ""
	u.Fragment = ""
	return u.String(), nil
}

func (c *Credentials) Set(entry ServerAuth) {
	norm, err := NormalizeURL(entry.URL)
	if err == nil {
		entry.URL = norm
	}
	if c.Servers == nil {
		c.Servers = map[string]ServerAuth{}
	}
	c.Servers[entry.URL] = entry
	c.Active = entry.URL
}

func (c Credentials) Lookup(rawURL string) (ServerAuth, bool) {
	if rawURL == "" {
		if c.Active == "" {
			return ServerAuth{}, false
		}
		rawURL = c.Active
	}
	norm, err := NormalizeURL(rawURL)
	if err != nil {
		return ServerAuth{}, false
	}
	entry, ok := c.Servers[norm]
	return entry, ok
}

func (c *Credentials) Remove(rawURL string) bool {
	if rawURL == "" {
		rawURL = c.Active
	}
	norm, err := NormalizeURL(rawURL)
	if err != nil {
		return false
	}
	if _, ok := c.Servers[norm]; !ok {
		return false
	}
	delete(c.Servers, norm)
	if c.Active == norm {
		c.Active = ""
		for k := range c.Servers {
			if c.Active == "" || k < c.Active {
				c.Active = k
			}
		}
	}
	return true
}

func LoadCredentials(configDir string) (Credentials, error) {
	path := filepath.Join(configDir, credentialsFileName)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return Credentials{}, nil
	}
	if err != nil {
		return Credentials{}, err
	}
	var creds Credentials
	if err := json.Unmarshal(data, &creds); err != nil {
		return Credentials{}, fmt.Errorf("reading %s: %w", path, err)
	}
	return creds, nil
}

func UpdateCredentials(configDir string, fn func(*Credentials) error) error {
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		return err
	}
	unlock, err := filelock.LockMode(filepath.Join(configDir, credentialsFileName+".lock"), 0o600)
	if err != nil {
		return err
	}
	defer unlock()
	creds, err := LoadCredentials(configDir)
	if err != nil {
		return err
	}
	if err := fn(&creds); err != nil {
		return err
	}
	return SaveCredentials(configDir, creds)
}

func SaveCredentials(configDir string, creds Credentials) error {
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(creds, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(configDir, ".servers-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, filepath.Join(configDir, credentialsFileName)); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func NormalizeCertPin(pin string) (string, error) {
	s := strings.TrimSpace(pin)
	s = strings.TrimPrefix(strings.ToLower(s), "sha256:")
	s = strings.ReplaceAll(s, ":", "")
	if len(s) != 64 {
		return "", fmt.Errorf("certificate pin must be 64 hex characters (SHA-256), got %d", len(s))
	}
	if _, err := hex.DecodeString(s); err != nil {
		return "", fmt.Errorf("certificate pin is not valid hex: %w", err)
	}
	return s, nil
}

func CertFingerprint(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.Raw)
	return hex.EncodeToString(sum[:])
}

func VerifyPinnedCert(pin string) (func(tls.ConnectionState) error, error) {
	want, err := NormalizeCertPin(pin)
	if err != nil {
		return nil, err
	}
	return func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 {
			return errors.New("server presented no TLS certificate")
		}
		got := CertFingerprint(state.PeerCertificates[0])
		if subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
			return fmt.Errorf("server certificate fingerprint %s does not match pinned %s", got, want)
		}
		return nil
	}, nil
}
