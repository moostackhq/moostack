// Package secretstore keeps secrets in a file encrypted to its recipients'
// SSH and native age keys.
//
// A random 256-bit data key encrypts each value with XChaCha20-Poly1305.
// The data key is encrypted with age to every recipient together with a copy
// of the recipient list as the JSON object {"id", "key", "recipients"}.
// Secret names, generate settings, rotate flags, and recipients stay plaintext
// YAML.
package secretstore

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"unicode/utf8"

	"filippo.io/age"
	"filippo.io/age/armor"
	"go.yaml.in/yaml/v3"
	"golang.org/x/crypto/chacha20poly1305"

	"github.com/moostackhq/moostack/internal/filelock"
	"github.com/moostackhq/moostack/internal/strictyaml"
)

const formatVersion = 1

// ErrNotFound is returned for a secret or recipient that isn't in the store.
var ErrNotFound = errors.New("not found")

// ErrChanged is returned by Save when the file changed after the store
// was opened or last saved.
var ErrChanged = errors.New("changed since it was opened")

// ErrNotRecipient is returned when a key isn't one of the store's recipients.
var ErrNotRecipient = errors.New("not a recipient of the secret store")

// ErrConflict is returned when a store file contains git merge-conflict markers.
var ErrConflict = errors.New("contains git merge conflict markers")

// Secret is a secret's value and settings.
type Secret struct {
	Value    string    `yaml:"value"`
	Generate *Generate `yaml:"generate,omitempty"`
	// Rotate marks the value to be generated again.
	Rotate bool `yaml:"rotate,omitempty"`
}

// SecretInfo is a secret's plaintext metadata.
type SecretInfo struct {
	Name     string
	Generate *Generate
	Rotate   bool
}

// Metadata holds a store's plaintext recipients and secret metadata read
// without decrypting the data key or secret values.
type Metadata struct {
	Recipients []Recipient
	Secrets    []SecretInfo
}

// Generate holds the settings to generate a secret value.
type Generate struct {
	Type    string `yaml:"type" json:"type"`
	Length  int    `yaml:"length,omitempty" json:"length,omitempty"`
	Charset string `yaml:"charset,omitempty" json:"charset,omitempty"`
}

// Store is an opened secret store. Changes stay in memory until Save.
type Store struct {
	path       string
	cacheDir   string
	recipients []Recipient
	key        dataKey
	// sealedKey is the armored age ciphertext of key and recipients, or empty
	// when recipients or key changed and must be sealed again.
	sealedKey string
	secrets   []*entry
	// saved holds the file bytes as opened or last saved.
	saved []byte
	// fault injects a failure at a named write step.
	fault func(step string) error
}

type dataKey struct {
	id  string
	key []byte
}

type entry struct {
	Name     string    `yaml:"name"`
	Generate *Generate `yaml:"generate,omitempty"`
	Rotate   bool      `yaml:"rotate,omitempty"`
	// Value is enc:v1:<data key ID>:<base64 of nonce and ciphertext>.
	Value string `yaml:"value"`
}

type file struct {
	Version    int      `yaml:"version"`
	Recipients []string `yaml:"recipients"`
	DataKey    string   `yaml:"data_key"`
	Secrets    []*entry `yaml:"secrets"`
	raw        []byte
}

type sealed struct {
	ID         string   `json:"id"`
	Key        []byte   `json:"key"`
	Recipients []string `json:"recipients"`
}

// Init creates a new store at path with one or more recipients (deduplicated
// by public key material, keeping the first occurrence). It refuses 0
// recipients and refuses to overwrite an existing file.
func Init(path string, recipients ...Recipient) (*Store, error) {
	if len(recipients) == 0 {
		return nil, errors.New("at least one recipient is required")
	}
	var unique []Recipient
	for _, r := range recipients {
		if err := r.check(); err != nil {
			return nil, err
		}
		if recipientIndex(unique, r) >= 0 {
			continue
		}
		unique = append(unique, r)
	}
	key, err := newDataKey()
	if err != nil {
		return nil, err
	}
	s := &Store{path: path, recipients: unique, key: key}
	data, err := s.marshal()
	if err != nil {
		return nil, err
	}
	tmp, err := writeTemp(path, data, nil)
	if err != nil {
		return nil, err
	}
	defer os.Remove(tmp)
	if err := os.Link(tmp, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil, existsError(path)
		}
		return nil, err
	}
	s.saved = data
	return s, syncDir(path)
}

// Open reads and decrypts the store at path using identity.
func Open(path string, identity age.Identity) (*Store, error) {
	f, recipients, err := readStore(path)
	if err != nil {
		return nil, err
	}
	r, err := age.Decrypt(armor.NewReader(strings.NewReader(f.DataKey)), identity)
	var noMatch *age.NoIdentityMatchError
	if errors.As(err, &noMatch) {
		return nil, fmt.Errorf("%s: your key is %w", path, ErrNotRecipient)
	}
	if err != nil {
		return nil, fmt.Errorf("%s: decrypting the data key: %w", path, err)
	}
	plain, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("%s: decrypting the data key: %w", path, err)
	}
	var contents sealed
	if err := json.Unmarshal(plain, &contents); err != nil || len(contents.Key) != chacha20poly1305.KeySize {
		return nil, fmt.Errorf("%s: the data key is malformed", path)
	}
	if !slices.Equal(contents.Recipients, f.Recipients) {
		return nil, fmt.Errorf("%s: the recipient list doesn't match the copy sealed in the data key; the file may have been tampered with", path)
	}
	return &Store{
		path:       path,
		recipients: recipients,
		key:        dataKey{id: contents.ID, key: contents.Key},
		sealedKey:  f.DataKey,
		secrets:    f.Secrets,
		saved:      f.raw,
	}, nil
}

// Inspect reads the store's plaintext recipients and secret metadata without
// decrypting the data key or any secret values. It still runs merge-conflict
// marker detection, strict YAML decoding, required-field checks, and recipient
// validation.
func Inspect(path string) (Metadata, error) {
	f, recipients, err := readStore(path)
	if err != nil {
		return Metadata{}, err
	}
	secrets := make([]SecretInfo, len(f.Secrets))
	for i, e := range f.Secrets {
		secrets[i] = SecretInfo{
			Name:     e.Name,
			Generate: cloneGenerate(e.Generate),
			Rotate:   e.Rotate,
		}
	}
	return Metadata{Recipients: recipients, Secrets: secrets}, nil
}

// SetCacheDir overrides the base cache directory used by Save for its lock
// files. An empty dir selects os.UserCacheDir.
func (s *Store) SetCacheDir(dir string) {
	s.cacheDir = dir
}

func existsError(path string) error {
	return fmt.Errorf("%s: %w", path, os.ErrExist)
}

func readStore(path string) (*file, []Recipient, error) {
	f, err := readFile(path)
	if err != nil {
		return nil, nil, err
	}
	recipients, err := parseRecipients(path, f.Recipients)
	if err != nil {
		return nil, nil, err
	}
	return f, recipients, nil
}

func readFile(path string) (*file, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if hasConflictMarkers(data) {
		return nil, fmt.Errorf("%s: %w; encrypted secret stores cannot be line-merged — pick one side with git checkout --ours or git checkout --theirs and re-apply changes with mooctl secret", path, ErrConflict)
	}
	var f file
	if err := strictyaml.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	f.raw = data
	if f.Version != formatVersion {
		return nil, fmt.Errorf("%s: unsupported format version %d", path, f.Version)
	}
	if strings.TrimSpace(f.DataKey) == "" {
		return nil, fmt.Errorf("%s: missing data_key", path)
	}
	seen := map[string]bool{}
	for _, e := range f.Secrets {
		if e == nil || e.Name == "" {
			return nil, fmt.Errorf("%s: a secret has no name", path)
		}
		if e.Value == "" {
			return nil, fmt.Errorf("%s: secret %q has no value", path, e.Name)
		}
		if seen[e.Name] {
			return nil, fmt.Errorf("%s: secret %q appears more than once", path, e.Name)
		}
		seen[e.Name] = true
	}
	return &f, nil
}

// hasConflictMarkers reports whether data contains paired git merge-conflict
// markers (<<<<<<< followed by >>>>>>>) starting at column 0.
func hasConflictMarkers(data []byte) bool {
	sawStart := false
	for len(data) > 0 {
		var line []byte
		if i := bytes.IndexByte(data, '\n'); i >= 0 {
			line = data[:i]
			data = data[i+1:]
		} else {
			line = data
			data = nil
		}
		line = bytes.TrimSuffix(line, []byte("\r"))
		if !sawStart {
			if isConflictMarker(line, '<') {
				sawStart = true
			}
			continue
		}
		if isConflictMarker(line, '>') {
			return true
		}
	}
	return false
}

func isConflictMarker(line []byte, ch byte) bool {
	const minMarkers = 7
	if len(line) < minMarkers {
		return false
	}
	i := 0
	for i < len(line) && line[i] == ch {
		i++
	}
	if i < minMarkers {
		return false
	}
	return i == len(line) || line[i] == ' '
}

func parseRecipients(path string, lines []string) ([]Recipient, error) {
	if len(lines) == 0 {
		return nil, fmt.Errorf("%s: the store has no recipients", path)
	}
	var recipients []Recipient
	for _, line := range lines {
		r, ok, err := readBack(line)
		if err != nil {
			return nil, fmt.Errorf("%s: recipient %q: %w", path, line, err)
		}
		if !ok {
			return nil, fmt.Errorf("%s: recipient %q isn't written as the secret store writes it; the file may have been tampered with", path, line)
		}
		if _, err := r.ageRecipient(); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if recipientIndex(recipients, r) >= 0 {
			return nil, fmt.Errorf("%s: recipient %s appears more than once", path, r.ID())
		}
		recipients = append(recipients, r)
	}
	return recipients, nil
}

// Names returns the names of the secrets, in the file's order.
func (s *Store) Names() []string {
	var names []string
	for _, e := range s.secrets {
		names = append(names, e.Name)
	}
	return names
}

// Get decrypts the secret called name.
func (s *Store) Get(name string) (Secret, error) {
	e := s.find(name)
	if e == nil {
		return Secret{}, fmt.Errorf("secret %q: %w", name, ErrNotFound)
	}
	return s.key.decrypt(e)
}

// Settings returns the generate settings and rotate flag of the secret called
// name without decrypting its value.
func (s *Store) Settings(name string) (generate *Generate, rotate bool, err error) {
	e := s.find(name)
	if e == nil {
		return nil, false, fmt.Errorf("secret %q: %w", name, ErrNotFound)
	}
	return cloneGenerate(e.Generate), e.Rotate, nil
}

// Put sets the secret called name, adding it if it is new. An unchanged secret
// keeps its ciphertext; an unreadable value is replaced.
func (s *Store) Put(name string, secret Secret) error {
	if name == "" {
		return errors.New("a secret needs a name")
	}
	e := s.find(name)
	if e != nil {
		if old, err := s.key.decrypt(e); err == nil && old.Equal(secret) {
			return nil
		}
	}
	value, err := s.key.encrypt(name, secret)
	if err != nil {
		return err
	}
	if e == nil {
		e = &entry{Name: name}
		s.secrets = append(s.secrets, e)
	}
	e.Generate, e.Rotate, e.Value = cloneGenerate(secret.Generate), secret.Rotate, value
	return nil
}

// Delete removes the secret called name.
func (s *Store) Delete(name string) error {
	i := s.secretIndex(name)
	if i < 0 {
		return fmt.Errorf("secret %q: %w", name, ErrNotFound)
	}
	s.secrets = slices.Delete(s.secrets, i, i+1)
	return nil
}

// Recipients returns a copy of the store's recipient list.
func (s *Store) Recipients() []Recipient {
	return slices.Clone(s.recipients)
}

// FindRecipient finds the recipient matching id by SHA256 fingerprint (SSH),
// age1... public key (native age), or unique comment.
func (s *Store) FindRecipient(id string) (Recipient, error) {
	if strings.TrimSpace(id) == "" {
		return Recipient{}, fmt.Errorf("no recipient has the fingerprint, public key, or comment %q: %w", id, ErrNotFound)
	}
	var byComment []Recipient
	for _, r := range s.recipients {
		if r.ID() == id {
			return r, nil
		}
		if r.Comment != "" && r.Comment == id {
			byComment = append(byComment, r)
		}
	}
	switch len(byComment) {
	case 1:
		return byComment[0], nil
	case 0:
		return Recipient{}, fmt.Errorf("no recipient has the fingerprint, public key, or comment %q: %w", id, ErrNotFound)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "more than one recipient has the comment %q; use the fingerprint or public key instead:", id)
	for _, r := range byComment {
		fmt.Fprintf(&b, "\n  %s %s", r.ID(), r.Comment)
	}
	return Recipient{}, errors.New(b.String())
}

// AddRecipient adds a recipient and marks the data key for re-sealing. Secret
// value ciphertexts remain unchanged.
func (s *Store) AddRecipient(r Recipient) error {
	if err := r.check(); err != nil {
		return err
	}
	if recipientIndex(s.recipients, r) >= 0 {
		return fmt.Errorf("key %s is already a recipient", r.ID())
	}
	s.recipients = append(s.recipients, r)
	s.sealedKey = ""
	return nil
}

// RemoveRecipient removes target, replaces the data key, re-encrypts every
// secret value, and marks generated secrets for rotation. It refuses to remove
// the last recipient or to proceed when any secret value cannot be decrypted.
func (s *Store) RemoveRecipient(target Recipient) (marked []string, err error) {
	if err := target.check(); err != nil {
		return nil, err
	}
	i := recipientIndex(s.recipients, target)
	if i < 0 {
		return nil, fmt.Errorf("key %s is %w", target.ID(), ErrNotRecipient)
	}
	if len(s.recipients) == 1 {
		return nil, errors.New("the last recipient can't be removed")
	}
	next := slices.Delete(slices.Clone(s.recipients), i, i+1)
	return s.rekey(next, true)
}

// ReplaceRecipient atomically swaps old for replacement (including on a
// 1-recipient store), generates a fresh data key, re-encrypts every secret
// value, and marks generated secrets for rotation only when markRotate is true.
// It refuses if old is absent, replacement is invalid or already a recipient,
// or any secret value cannot be decrypted.
func (s *Store) ReplaceRecipient(old, replacement Recipient, markRotate bool) (marked []string, err error) {
	if err := old.check(); err != nil {
		return nil, err
	}
	if err := replacement.check(); err != nil {
		return nil, err
	}
	i := recipientIndex(s.recipients, old)
	if i < 0 {
		return nil, fmt.Errorf("key %s is %w", old.ID(), ErrNotRecipient)
	}
	if recipientIndex(s.recipients, replacement) >= 0 {
		return nil, fmt.Errorf("key %s is already a recipient", replacement.ID())
	}
	next := slices.Clone(s.recipients)
	next[i] = replacement
	return s.rekey(next, markRotate)
}

func (s *Store) rekey(nextRecipients []Recipient, markRotate bool) (marked []string, err error) {
	secrets := make([]Secret, len(s.secrets))
	for j, e := range s.secrets {
		secret, err := s.key.decrypt(e)
		if err != nil {
			return nil, err
		}
		if markRotate && !secret.Rotate && secret.Generate != nil {
			secret.Rotate = true
			marked = append(marked, e.Name)
		}
		secrets[j] = secret
	}
	newKey, err := newDataKey()
	if err != nil {
		return nil, err
	}
	values := make([]string, len(s.secrets))
	for j, e := range s.secrets {
		if values[j], err = newKey.encrypt(e.Name, secrets[j]); err != nil {
			return nil, err
		}
	}
	for j, e := range s.secrets {
		e.Rotate, e.Value = secrets[j].Rotate, values[j]
	}
	s.key = newKey
	s.recipients = nextRecipients
	s.sealedKey = ""
	return marked, nil
}

func recipientIndex(recipients []Recipient, target Recipient) int {
	return slices.IndexFunc(recipients, func(r Recipient) bool { return r.SameKey(target) })
}

// Save writes the store atomically, serializing concurrent saves with a file
// lock in <UserCacheDir>/moostack/locks/<sha256>.lock. It returns ErrChanged
// if the file changed after the store was opened or last saved.
func (s *Store) Save() error {
	data, err := s.marshal()
	if err != nil {
		return err
	}
	lp, err := lockFilePath(s.path, s.cacheDir)
	if err != nil {
		return err
	}
	unlock, err := filelock.LockMode(lp, 0o600)
	if err != nil {
		return err
	}
	defer unlock()
	if ok, err := s.Unchanged(); err != nil {
		return err
	} else if !ok {
		return fmt.Errorf("%s %w; nothing was saved", s.path, ErrChanged)
	}
	tmp, err := writeTemp(s.path, data, s.fault)
	if err != nil {
		return err
	}
	if err := s.inject("before-rename"); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := s.inject("after-rename"); err != nil {
		return err
	}
	s.saved = data
	return syncDir(s.path)
}

func (s *Store) inject(step string) error {
	if s.fault != nil {
		return s.fault(step)
	}
	return nil
}

// lockFilePath returns <cacheDir>/moostack/locks/<sha256(canonical(path))>.lock
// and ensures the locks directory exists with mode 0700.
func lockFilePath(storePath, cacheDir string) (string, error) {
	base := cacheDir
	if base == "" {
		var err error
		base, err = os.UserCacheDir()
		if err != nil {
			return "", fmt.Errorf("cannot locate user cache directory for secret store lock (set XDG_CACHE_HOME or HOME): %w", err)
		}
	}
	abs, err := filepath.Abs(storePath)
	if err != nil {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(abs))
	if err != nil {
		return "", err
	}
	canonical := filepath.Join(parent, filepath.Base(abs))
	sum := sha256.Sum256([]byte(canonical))
	locksDir := filepath.Join(base, "moostack", "locks")
	if err := os.MkdirAll(locksDir, 0o700); err != nil {
		return "", fmt.Errorf("creating lock directory %s: %w", locksDir, err)
	}
	return filepath.Join(locksDir, hex.EncodeToString(sum[:])+".lock"), nil
}

// Unchanged reports whether the store's file still matches the bytes as opened
// or last saved.
func (s *Store) Unchanged() (bool, error) {
	current, err := os.ReadFile(s.path)
	if err != nil {
		return false, err
	}
	return bytes.Equal(current, s.saved), nil
}

type yamlString string

func (s yamlString) MarshalYAML() (any, error) {
	if utf8.ValidString(string(s)) && strings.Contains(string(s), "\t") && strings.Contains(string(s), "\n") {
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Style: yaml.DoubleQuotedStyle, Value: string(s)}, nil
	}
	return string(s), nil
}

type yamlGenerate struct {
	Type    yamlString `yaml:"type"`
	Length  int        `yaml:"length,omitempty"`
	Charset yamlString `yaml:"charset,omitempty"`
}

type yamlEntry struct {
	Name     yamlString    `yaml:"name"`
	Generate *yamlGenerate `yaml:"generate,omitempty"`
	Rotate   bool          `yaml:"rotate,omitempty"`
	Value    yamlString    `yaml:"value"`
}

type yamlFile struct {
	Version    int         `yaml:"version"`
	Recipients []string    `yaml:"recipients"`
	DataKey    yamlString  `yaml:"data_key"`
	Secrets    []yamlEntry `yaml:"secrets"`
}

func (s *Store) marshal() ([]byte, error) {
	if s.sealedKey == "" {
		sealedKey, err := s.seal()
		if err != nil {
			return nil, err
		}
		s.sealedKey = sealedKey
	}
	f := yamlFile{Version: formatVersion, DataKey: yamlString(s.sealedKey), Secrets: make([]yamlEntry, 0, len(s.secrets))}
	for _, r := range s.recipients {
		f.Recipients = append(f.Recipients, r.String())
	}
	for _, e := range s.secrets {
		ye := yamlEntry{Name: yamlString(e.Name), Rotate: e.Rotate, Value: yamlString(e.Value)}
		if e.Generate != nil {
			ye.Generate = &yamlGenerate{
				Type:    yamlString(e.Generate.Type),
				Length:  e.Generate.Length,
				Charset: yamlString(e.Generate.Charset),
			}
		}
		f.Secrets = append(f.Secrets, ye)
	}
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(f); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (s *Store) seal() (string, error) {
	contents := sealed{ID: s.key.id, Key: s.key.key}
	var ageRecipients []age.Recipient
	for _, r := range s.recipients {
		contents.Recipients = append(contents.Recipients, r.String())
		ar, err := r.ageRecipient()
		if err != nil {
			return "", err
		}
		ageRecipients = append(ageRecipients, ar)
	}
	plain, err := json.Marshal(contents)
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	a := armor.NewWriter(&buf)
	w, err := age.Encrypt(a, ageRecipients...)
	if err != nil {
		return "", err
	}
	if _, err := w.Write(plain); err != nil {
		return "", err
	}
	if err := w.Close(); err != nil {
		return "", err
	}
	if err := a.Close(); err != nil {
		return "", err
	}
	return buf.String(), nil
}

func (s *Store) secretIndex(name string) int {
	return slices.IndexFunc(s.secrets, func(e *entry) bool { return e.Name == name })
}

func (s *Store) find(name string) *entry {
	i := s.secretIndex(name)
	if i < 0 {
		return nil
	}
	return s.secrets[i]
}

const valuePrefix = "enc:v1:"

func (k dataKey) encrypt(name string, secret Secret) (string, error) {
	aead, err := chacha20poly1305.NewX(k.key)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, aead.NonceSize(), aead.NonceSize()+len(secret.Value)+aead.Overhead())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	ad := associatedData(k.id, name, secret)
	ciphertext := aead.Seal(nonce, nonce, []byte(secret.Value), ad)
	return valuePrefix + k.id + ":" + base64.StdEncoding.EncodeToString(ciphertext), nil
}

func (k dataKey) decrypt(e *entry) (Secret, error) {
	id, raw, ok := parseValue(e.Value)
	if !ok || len(raw) < chacha20poly1305.NonceSizeX {
		return Secret{}, fmt.Errorf("secret %q: the value is malformed", e.Name)
	}
	if id != k.id {
		return Secret{}, fmt.Errorf("secret %q was encrypted with another data key, as when a git merge combines a recipient change with a new secret; remove it and set it again", e.Name)
	}
	aead, err := chacha20poly1305.NewX(k.key)
	if err != nil {
		return Secret{}, err
	}
	secret := Secret{Generate: cloneGenerate(e.Generate), Rotate: e.Rotate}
	ad := associatedData(id, e.Name, secret)
	plain, err := aead.Open(nil, raw[:aead.NonceSize()], raw[aead.NonceSize():], ad)
	if err != nil {
		return Secret{}, fmt.Errorf("secret %q can't be decrypted: its value, name, generate settings or rotate flag were changed without the key", e.Name)
	}
	secret.Value = string(plain)
	return secret, nil
}

func parseValue(value string) (id string, raw []byte, ok bool) {
	rest, prefixed := strings.CutPrefix(value, valuePrefix)
	id, encoded, hasID := strings.Cut(rest, ":")
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if !prefixed || !hasID || err != nil {
		return "", nil, false
	}
	return id, raw, true
}

func associatedData(keyID, name string, secret Secret) []byte {
	ad, _ := json.Marshal(struct {
		Key      string    `json:"key"`
		Name     string    `json:"name"`
		Generate *Generate `json:"generate"`
		Rotate   bool      `json:"rotate"`
	}{keyID, name, secret.Generate, secret.Rotate})
	return append([]byte("moostack secret store v1\n"), ad...)
}

// Equal reports whether s and o have the same value and settings.
func (s Secret) Equal(o Secret) bool {
	return s.Value == o.Value && s.SameSettings(o)
}

// SameSettings reports whether s and o have the same generate settings and
// rotate flag.
func (s Secret) SameSettings(o Secret) bool {
	return s.Rotate == o.Rotate && (s.Generate == nil) == (o.Generate == nil) &&
		(s.Generate == nil || *s.Generate == *o.Generate)
}

func cloneGenerate(g *Generate) *Generate {
	if g == nil {
		return nil
	}
	c := *g
	return &c
}

func newDataKey() (dataKey, error) {
	key := make([]byte, chacha20poly1305.KeySize)
	id := make([]byte, 8)
	if _, err := rand.Read(key); err != nil {
		return dataKey{}, err
	}
	if _, err := rand.Read(id); err != nil {
		return dataKey{}, err
	}
	return dataKey{id: hex.EncodeToString(id), key: key}, nil
}

func writeTemp(path string, data []byte, fault func(step string) error) (string, error) {
	return writeTempMode(path, data, 0, fault)
}

func writeTempMode(path string, data []byte, perm os.FileMode, fault func(step string) error) (string, error) {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return "", err
	}
	name := f.Name()
	if perm != 0 && runtime.GOOS != "windows" {
		if err := f.Chmod(perm); err != nil {
			f.Close()
			os.Remove(name)
			return "", err
		}
	}
	if fault != nil {
		if err := fault("before-write"); err != nil {
			f.Close()
			os.Remove(name)
			return "", err
		}
	}
	_, err = f.Write(data)
	if err == nil && fault != nil {
		err = fault("after-write")
	}
	if err == nil {
		err = f.Sync()
	}
	if err == nil && fault != nil {
		err = fault("after-sync")
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(name)
		return "", err
	}
	return name, nil
}

func syncDir(path string) error {
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
