package hostkeys

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/filelock"
)

const (
	FileName    = "host-keys.json"
	lockTimeout = 30 * time.Second
)

type NodePin struct {
	Target         string     `json:"target"`
	HostKey        string     `json:"host_key"`
	PrivateAddress netip.Addr `json:"private_address,omitempty"`
	Architecture   string     `json:"architecture,omitempty"`
	MemoryMiB      int        `json:"memory_mib,omitempty"`
}

func (p NodePin) PublicKey() (ssh.PublicKey, error) {
	return parseSingleHostKey(p.HostKey)
}

type ControlPlanePin struct {
	Ref            string             `json:"ref"`
	NodeName       string             `json:"node_name"`
	Target         string             `json:"target"`
	HostKey        string             `json:"host_key"`
	PrivateAddress netip.Addr         `json:"private_address,omitempty"`
	PublicAddress  netip.Addr         `json:"public_address,omitempty"`
	Architecture   string             `json:"architecture,omitempty"`
	MemoryMiB      int                `json:"memory_mib,omitempty"`
	Nodes          map[string]NodePin `json:"nodes,omitempty"`
}

func (p ControlPlanePin) PublicKey() (ssh.PublicKey, error) {
	return parseSingleHostKey(p.HostKey)
}

type Store struct {
	Clusters map[string]ControlPlanePin `json:"clusters,omitempty"`
}

func MarshalPublicKey(key ssh.PublicKey) string {
	if key == nil {
		return ""
	}
	return strings.TrimSpace(string(ssh.MarshalAuthorizedKey(key)))
}

func parseSingleHostKey(raw string) (ssh.PublicKey, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, errors.New("host_key is empty")
	}
	if strings.ContainsAny(trimmed, "\r\n") {
		return nil, errors.New("host_key must be a single line")
	}
	key, _, _, rest, err := ssh.ParseAuthorizedKey([]byte(trimmed))
	if err != nil {
		return nil, fmt.Errorf("invalid host_key: %w", err)
	}
	if len(strings.TrimSpace(string(rest))) > 0 {
		return nil, errors.New("host_key contains trailing data")
	}
	return key, nil
}

func hasControlOrInvalidUTF8(s string) bool {
	return !utf8.ValidString(s) || strings.ContainsFunc(s, unicode.IsControl)
}

func normalizePin(pin ControlPlanePin) (ControlPlanePin, error) {
	pin.Ref = strings.TrimSpace(pin.Ref)
	pin.NodeName = strings.TrimSpace(pin.NodeName)
	pin.Target = strings.TrimSpace(pin.Target)
	pin.Architecture = strings.TrimSpace(pin.Architecture)
	if pin.Ref == "" {
		return ControlPlanePin{}, errors.New("cluster ref is empty")
	}
	if hasControlOrInvalidUTF8(pin.Ref) {
		return ControlPlanePin{}, errors.New("cluster ref is invalid")
	}
	if pin.NodeName == "" {
		return ControlPlanePin{}, errors.New("node_name is empty")
	}
	if hasControlOrInvalidUTF8(pin.NodeName) {
		return ControlPlanePin{}, errors.New("node_name is invalid")
	}
	if pin.Target == "" {
		return ControlPlanePin{}, errors.New("target is empty")
	}
	if hasControlOrInvalidUTF8(pin.Target) {
		return ControlPlanePin{}, errors.New("target is invalid")
	}
	if hasControlOrInvalidUTF8(pin.Architecture) {
		return ControlPlanePin{}, errors.New("architecture is invalid")
	}
	if pin.MemoryMiB < 0 {
		return ControlPlanePin{}, errors.New("memory_mib cannot be negative")
	}
	key, err := parseSingleHostKey(pin.HostKey)
	if err != nil {
		return ControlPlanePin{}, err
	}
	pin.HostKey = MarshalPublicKey(key)
	if len(pin.Nodes) > 0 {
		cleanNodes := make(map[string]NodePin, len(pin.Nodes))
		for name, np := range pin.Nodes {
			name = strings.TrimSpace(name)
			np.Target = strings.TrimSpace(np.Target)
			np.Architecture = strings.TrimSpace(np.Architecture)
			if name == "" || hasControlOrInvalidUTF8(name) {
				return ControlPlanePin{}, errors.New("node pin name is invalid")
			}
			if _, dup := cleanNodes[name]; dup {
				return ControlPlanePin{}, fmt.Errorf("duplicate node pin %q", name)
			}
			if np.Target == "" || hasControlOrInvalidUTF8(np.Target) {
				return ControlPlanePin{}, fmt.Errorf("node %s: target is invalid", name)
			}
			if hasControlOrInvalidUTF8(np.Architecture) {
				return ControlPlanePin{}, fmt.Errorf("node %s: architecture is invalid", name)
			}
			if np.MemoryMiB < 0 {
				return ControlPlanePin{}, fmt.Errorf("node %s: memory_mib cannot be negative", name)
			}
			nkey, err := parseSingleHostKey(np.HostKey)
			if err != nil {
				return ControlPlanePin{}, fmt.Errorf("node %s: %w", name, err)
			}
			np.HostKey = MarshalPublicKey(nkey)
			cleanNodes[name] = np
		}
		pin.Nodes = cleanNodes
	} else {
		pin.Nodes = nil
	}
	return pin, nil
}

func (s *Store) Set(pin ControlPlanePin) error {
	norm, err := normalizePin(pin)
	if err != nil {
		return err
	}
	if s.Clusters == nil {
		s.Clusters = map[string]ControlPlanePin{}
	}
	s.Clusters[norm.Ref] = norm
	return nil
}

func (s Store) Lookup(ref string) (ControlPlanePin, bool) {
	ref = strings.TrimSpace(ref)
	if ref == "" || len(s.Clusters) == 0 {
		return ControlPlanePin{}, false
	}
	pin, ok := s.Clusters[ref]
	if ok && pin.Nodes != nil {
		pin.Nodes = maps.Clone(pin.Nodes)
	}
	return pin, ok
}

func (s *Store) Remove(ref string) bool {
	ref = strings.TrimSpace(ref)
	if ref == "" || len(s.Clusters) == 0 {
		return false
	}
	if _, ok := s.Clusters[ref]; !ok {
		return false
	}
	delete(s.Clusters, ref)
	return true
}

func rejectSymlink(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%s: refusing symlink", path)
	}
	return nil
}

func Load(configDir string) (Store, error) {
	path := filepath.Join(configDir, FileName)
	if err := rejectSymlink(path); err != nil {
		return Store{}, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return Store{}, nil
	}
	if err != nil {
		return Store{}, err
	}
	var s Store
	if err := json.Unmarshal(data, &s); err != nil {
		return Store{}, fmt.Errorf("reading %s: %w", path, err)
	}
	if len(s.Clusters) == 0 {
		return Store{}, nil
	}
	out := Store{Clusters: make(map[string]ControlPlanePin, len(s.Clusters))}
	for ref, pin := range s.Clusters {
		if pin.Ref == "" {
			pin.Ref = ref
		}
		norm, err := normalizePin(pin)
		if err != nil {
			return Store{}, fmt.Errorf("reading %s (%s): %w", path, ref, err)
		}
		if norm.Ref != ref {
			return Store{}, fmt.Errorf("reading %s: cluster key %q does not match entry ref %q", path, ref, norm.Ref)
		}
		out.Clusters[norm.Ref] = norm
	}
	return out, nil
}

func Update(configDir string, fn func(*Store) error) error {
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		return err
	}
	lockPath := filepath.Join(configDir, FileName+".lock")
	if err := rejectSymlink(lockPath); err != nil {
		return err
	}
	lockCtx, cancel := context.WithTimeout(context.Background(), lockTimeout)
	defer cancel()
	unlock, err := filelock.LockModeContext(lockCtx, lockPath, 0o600)
	if err != nil {
		return err
	}
	defer unlock()
	dst := filepath.Join(configDir, FileName)
	_, statErr := os.Lstat(dst)
	existed := statErr == nil
	s, err := Load(configDir)
	if err != nil {
		return err
	}
	if err := fn(&s); err != nil {
		return err
	}
	if !existed && len(s.Clusters) == 0 {
		return nil
	}
	return Save(configDir, s)
}

func Save(configDir string, s Store) error {
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		return err
	}
	dst := filepath.Join(configDir, FileName)
	if err := rejectSymlink(dst); err != nil {
		return err
	}
	validated := Store{}
	if len(s.Clusters) > 0 {
		validated.Clusters = make(map[string]ControlPlanePin, len(s.Clusters))
		for ref, pin := range s.Clusters {
			if pin.Ref == "" {
				pin.Ref = ref
			}
			norm, err := normalizePin(pin)
			if err != nil {
				return fmt.Errorf("validating %s: %w", ref, err)
			}
			if norm.Ref != ref {
				return fmt.Errorf("validating %s: cluster key %q does not match entry ref %q", ref, ref, norm.Ref)
			}
			validated.Clusters[norm.Ref] = norm
		}
	}
	data, err := json.MarshalIndent(validated, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(configDir, ".host-keys-*.tmp")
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
	if err := os.Rename(tmpName, dst); err != nil {
		return err
	}
	cleanup = false
	if dir, err := os.Open(configDir); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}
