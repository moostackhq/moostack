package secretstore

import (
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"

	"filippo.io/age"
	"filippo.io/age/agessh"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/terminal"
)

// KeyCache holds unlocked age.Identity values across calls; cached
// passphrase-protected keys do not prompt again.
type KeyCache struct {
	mu    sync.Mutex
	items map[string]age.Identity
}

func NewKeyCache() *KeyCache {
	return &KeyCache{items: map[string]age.Identity{}}
}

func (c *KeyCache) get(key string) (age.Identity, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	id, ok := c.items[key]
	return id, ok
}

func (c *KeyCache) put(key string, id age.Identity) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.items == nil {
		c.items = map[string]age.Identity{}
	}
	c.items[key] = id
}

// KeyOptions configure key discovery, explicit key selection, locking cache
// location, and terminal interaction.
type KeyOptions struct {
	// Home is the operator's home directory; SSH keys are discovered under
	// <Home>/.ssh.
	Home string
	// ConfigDir overrides os.UserConfigDir for discovering moostack/keys.txt.
	ConfigDir string
	// CacheDir overrides os.UserCacheDir for Save's lock files.
	CacheDir string
	// KeyFile is an explicit private key file path (--key or MOOCTL_KEY_FILE).
	KeyFile string
	// KeyFileSet distinguishes an explicit empty KeyFile from unset.
	KeyFileSet bool
	// KeyInline is explicit inline private key content (MOOCTL_KEY).
	KeyInline string
	// KeyInlineSet distinguishes an explicit empty KeyInline from unset.
	KeyInlineSet bool
	// KeyConflict reports that both MOOCTL_KEY_FILE and MOOCTL_KEY were set
	// without an explicit --key override.
	KeyConflict bool
	// Terminal interacts with the operator. Nil when no terminal is attached.
	Terminal terminal.Terminal
	// Out receives warnings and notices. Nil defaults to os.Stderr.
	Out io.Writer
	// Cache caches unlocked identities across calls.
	Cache *KeyCache
}

func (o KeyOptions) out() io.Writer {
	if o.Out != nil {
		return o.Out
	}
	return os.Stderr
}

func (o KeyOptions) explicitKeyFile() bool {
	return o.KeyFileSet || o.KeyFile != ""
}

func (o KeyOptions) explicitKeyInline() bool {
	return o.KeyInlineSet || o.KeyInline != ""
}

// Validate checks KeyOptions for conflicting or empty explicit key sources.
func (o KeyOptions) Validate() error {
	return o.validate()
}

func (o KeyOptions) validate() error {
	if o.KeyConflict {
		return errors.New("both MOOCTL_KEY_FILE and MOOCTL_KEY are set; set only one, or pass --key")
	}
	if o.explicitKeyFile() && strings.TrimSpace(o.KeyFile) == "" {
		return errors.New("--key / MOOCTL_KEY_FILE is empty; pass a key file path or unset it")
	}
	if o.explicitKeyInline() && strings.TrimSpace(o.KeyInline) == "" {
		return errors.New("MOOCTL_KEY is empty; set it to a private key or unset it")
	}
	if o.explicitKeyFile() && o.explicitKeyInline() {
		return errors.New("both a key file and MOOCTL_KEY are set; use only one")
	}
	return nil
}

// LossWarning is printed when a secret store is created with only one recipient.
const LossWarning = `The secret store can be read only with its recipients' keys. If every
recipient loses their key, the store is lost.
Adding a second recipient is the only backup.
`

// LocalKey is a discovered or explicitly supplied key candidate.
type LocalKey struct {
	Recipient      Recipient
	Source         string
	ageID          *age.X25519Identity
	sshPath        string
	sshRaw         []byte
	sshInteractive bool
	permMode       os.FileMode
	permWarn       bool
}

// SelectedKey is the recipient selected for initializing a new store.
type SelectedKey struct {
	Recipient    Recipient
	Source       string
	AutoSelected bool
}

// DiscoverRecipients returns all public keys available from opts (either the
// explicit key source or local discovery of keys.txt and ~/.ssh/*).
func DiscoverRecipients(opts KeyOptions) ([]Recipient, error) {
	keys, err := loadCandidateKeys(opts)
	if err != nil {
		return nil, err
	}
	out := make([]Recipient, len(keys))
	for i, k := range keys {
		out[i] = k.Recipient
	}
	return out, nil
}

// SelectKey selects a single recipient from opts for initializing a new store.
// With an explicit key source (or local discovery) containing exactly 1 key it
// auto-selects without prompting. With >1 keys it prompts on opts.Terminal or
// fails when no terminal is attached.
func SelectKey(opts KeyOptions) (SelectedKey, error) {
	if err := opts.validate(); err != nil {
		return SelectedKey{}, err
	}
	explicit := opts.explicitKeyFile() || opts.explicitKeyInline()
	keys, err := loadCandidateKeys(opts)
	if err != nil {
		return SelectedKey{}, err
	}
	if len(keys) == 0 {
		return SelectedKey{}, fmt.Errorf("no usable key found in %s or %s; create one with mooctl secret keygen --save or ssh-keygen -t ed25519, or pass --key / --recipient", keysFileHint(opts.ConfigDir), sshDir(opts.Home))
	}
	if len(keys) == 1 {
		return SelectedKey{
			Recipient:    keys[0].Recipient,
			Source:       keys[0].Source,
			AutoSelected: !explicit,
		}, nil
	}
	if opts.Terminal == nil {
		if explicit {
			return SelectedKey{}, errors.New("key source contains multiple keys and there is no terminal to choose one; pass --recipient or a single-key file")
		}
		return SelectedKey{}, errors.New("multiple local keys found and there is no terminal to choose one; pass --recipient or --key")
	}
	t := opts.Terminal
	fmt.Fprintln(t, "Which key protects the secret store?")
	for i, k := range keys {
		label := k.Recipient.ID()
		if k.Recipient.Comment != "" {
			label += " " + k.Recipient.Comment
		}
		fmt.Fprintf(t, "  %d) %s (%s)\n", i+1, label, k.Source)
	}
	for {
		fmt.Fprintf(t, "Key [1-%d]: ", len(keys))
		line, err := t.ReadLine()
		if err != nil {
			return SelectedKey{}, fmt.Errorf("asking which key protects the secret store: %w", err)
		}
		if n, err := strconv.Atoi(strings.TrimSpace(line)); err == nil && n >= 1 && n <= len(keys) {
			return SelectedKey{Recipient: keys[n-1].Recipient, Source: keys[n-1].Source}, nil
		}
	}
}

// ChooseKey chooses the initial recipient for a new store at path, refusing
// first if path exists, and prints LossWarning to opts.Out.
func ChooseKey(path string, opts KeyOptions) (Recipient, error) {
	if err := opts.validate(); err != nil {
		return Recipient{}, err
	}
	if _, err := os.Lstat(path); err == nil {
		return Recipient{}, existsError(path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return Recipient{}, err
	}
	sel, err := SelectKey(opts)
	if err != nil {
		return Recipient{}, err
	}
	fmt.Fprint(opts.out(), LossWarning)
	return sel.Recipient, nil
}

// FindKey locates and unlocks an identity for the store at path using opts.
// When an explicit key source (--key, MOOCTL_KEY_FILE, MOOCTL_KEY) is set,
// only that source is consulted. During local discovery, public keys are
// matched before reading private keys and native age keys are preferred over
// SSH keys.
func FindKey(path string, opts KeyOptions) (age.Identity, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	_, recipients, err := readStore(path)
	if err != nil {
		return nil, err
	}
	isRecipient := func(r Recipient) bool { return recipientIndex(recipients, r) >= 0 }

	if opts.explicitKeyFile() {
		keys, err := loadKeyFile(opts.KeyFile)
		if err != nil {
			return nil, err
		}
		for _, k := range keys {
			if isRecipient(k.Recipient) {
				warnPermissiveKeyFile(opts.out(), k)
				return unlockLocalKey(k, opts)
			}
		}
		var problem string
		if len(keys) == 1 {
			problem = fmt.Sprintf("key %s in %s is not a recipient of the secret store", keys[0].Recipient.ID(), opts.KeyFile)
		} else {
			problem = fmt.Sprintf("none of the keys in %s is a recipient of the secret store", opts.KeyFile)
		}
		return nil, noKeyError(path, problem, recipients, "")
	}

	if opts.explicitKeyInline() {
		keys, err := loadInlineKey(opts.KeyInline)
		if err != nil {
			return nil, err
		}
		for _, k := range keys {
			if isRecipient(k.Recipient) {
				return unlockLocalKey(k, opts)
			}
		}
		var problem string
		if len(keys) == 1 {
			problem = fmt.Sprintf("key %s in MOOCTL_KEY is not a recipient of the secret store", keys[0].Recipient.ID())
		} else {
			problem = "none of the keys in MOOCTL_KEY is a recipient of the secret store"
		}
		return nil, noKeyError(path, problem, recipients, "")
	}

	for _, k := range discoverAgeKeys(opts.ConfigDir, opts.out()) {
		if isRecipient(k.Recipient) {
			warnPermissiveKeyFile(opts.out(), k)
			return unlockLocalKey(k, opts)
		}
	}
	for _, k := range discoverSSHKeys(opts.Home) {
		if isRecipient(k.Recipient) {
			return unlockLocalKey(k, opts)
		}
	}
	problem := fmt.Sprintf("none of your keys in %s or %s is a recipient of the secret store", keysFileHint(opts.ConfigDir), sshDir(opts.Home))
	return nil, noKeyError(path, problem, recipients, "choose your key with --key")
}

// ErrNoStore is returned by Unlock when there is no store at its path.
var ErrNoStore = errors.New("there is no secret store")

// Unlock finds the operator's key for the store at path and opens it.
func Unlock(path string, opts KeyOptions) (*Store, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w at %s", ErrNoStore, path)
	}
	id, err := FindKey(path, opts)
	if err != nil {
		return nil, err
	}
	s, err := Open(path, id)
	if err != nil {
		return nil, err
	}
	s.SetCacheDir(opts.CacheDir)
	return s, nil
}

func loadCandidateKeys(opts KeyOptions) ([]LocalKey, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	if opts.explicitKeyFile() {
		return loadKeyFile(opts.KeyFile)
	}
	if opts.explicitKeyInline() {
		return loadInlineKey(opts.KeyInline)
	}
	keys := discoverAgeKeys(opts.ConfigDir, opts.out())
	keys = append(keys, discoverSSHKeys(opts.Home)...)
	return keys, nil
}

func warnPermissiveKeyFile(w io.Writer, k LocalKey) {
	if k.permWarn {
		fmt.Fprintf(w, "Warning: key file %s has permissive permissions (%04o); run chmod 600 %s\n", k.Source, k.permMode, k.Source)
	}
}

func checkPermissive(info os.FileInfo) (os.FileMode, bool) {
	if runtime.GOOS == "windows" || info == nil {
		return 0, false
	}
	perm := info.Mode().Perm()
	return perm, perm&0o077 != 0
}

func looksLikeAgeKeyMaterial(data []byte) bool {
	return strings.Contains(string(data), "AGE-SECRET-KEY-1")
}

func loadKeyFile(path string) ([]LocalKey, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	data, err := readBoundedFile(path, maxKeyFileBytes)
	if err != nil {
		return nil, err
	}
	perm, warn := checkPermissive(info)
	if looksLikeAgeKeyMaterial(data) {
		ids, err := ParseAgeIdentities(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		out := make([]LocalKey, len(ids))
		for i, id := range ids {
			out[i] = LocalKey{
				Recipient: id.Recipient,
				Source:    path,
				ageID:     id.Identity,
				permMode:  perm,
				permWarn:  warn,
			}
		}
		return out, nil
	}
	r, err := recipientForSSHKeyFile(path, data)
	if err != nil {
		return nil, err
	}
	return []LocalKey{{
		Recipient:      r,
		Source:         path,
		sshPath:        path,
		sshRaw:         data,
		sshInteractive: true,
		permMode:       perm,
		permWarn:       warn,
	}}, nil
}

func loadInlineKey(raw string) ([]LocalKey, error) {
	data := []byte(raw)
	if looksLikeAgeKeyMaterial(data) {
		ids, err := ParseAgeIdentities(data)
		if err != nil {
			return nil, errors.New("MOOCTL_KEY: invalid age private key")
		}
		out := make([]LocalKey, len(ids))
		for i, id := range ids {
			out[i] = LocalKey{
				Recipient: id.Recipient,
				Source:    "MOOCTL_KEY",
				ageID:     id.Identity,
			}
		}
		return out, nil
	}
	key, err := ssh.ParseRawPrivateKey(data)
	var missing *ssh.PassphraseMissingError
	if errors.As(err, &missing) {
		return nil, errors.New("MOOCTL_KEY contains a passphrase-protected SSH key; MOOCTL_KEY is non-interactive — use a native age key (mooctl secret keygen) or --key <file>")
	}
	if err != nil {
		return nil, errors.New("MOOCTL_KEY is not a valid age or SSH private key")
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		return nil, errors.New("MOOCTL_KEY is not a valid SSH private key")
	}
	r := Recipient{Key: signer.PublicKey()}
	if err := r.check(); err != nil {
		return nil, fmt.Errorf("MOOCTL_KEY: %w", err)
	}
	return []LocalKey{{
		Recipient: r,
		Source:    "MOOCTL_KEY",
		sshRaw:    data,
	}}, nil
}

func unlockLocalKey(k LocalKey, opts KeyOptions) (age.Identity, error) {
	if k.ageID != nil {
		return k.ageID, nil
	}
	if len(k.sshRaw) > 0 && !k.sshInteractive {
		return sshIdentityFromBytes("MOOCTL_KEY", k.sshRaw, k.Recipient, nil)
	}
	cacheKey := k.Recipient.ID()
	if id, ok := opts.Cache.get(cacheKey); ok {
		return id, nil
	}
	var (
		id  age.Identity
		err error
	)
	if len(k.sshRaw) > 0 {
		id, err = sshIdentityFromBytes(k.Source, k.sshRaw, k.Recipient, opts.Terminal)
	} else {
		id, err = sshKey{path: k.sshPath, recipient: k.Recipient}.identity(opts.Terminal)
	}
	if err != nil {
		return nil, err
	}
	opts.Cache.put(cacheKey, id)
	return id, nil
}

func noKeyError(path, problem string, recipients []Recipient, alternative string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "%s: %s. Its recipients are:\n", path, problem)
	for _, r := range recipients {
		fmt.Fprintf(&b, "  %s %s\n", r.ID(), r.Comment)
	}
	b.WriteString("ask one of them to add you")
	if alternative != "" {
		b.WriteString(", or " + alternative)
	}
	return &notRecipientError{msg: b.String()}
}

type notRecipientError struct{ msg string }

func (e *notRecipientError) Error() string        { return e.msg }
func (e *notRecipientError) Is(target error) bool { return target == ErrNotRecipient }

type sshKey struct {
	path      string
	recipient Recipient
}

func (k sshKey) identity(t terminal.Terminal) (age.Identity, error) {
	data, err := os.ReadFile(k.path)
	if err != nil {
		return nil, err
	}
	return sshIdentityFromBytes(k.path, data, k.recipient, t)
}

func sshIdentityFromBytes(label string, data []byte, expected Recipient, t terminal.Terminal) (age.Identity, error) {
	key, err := ssh.ParseRawPrivateKey(data)
	var missing *ssh.PassphraseMissingError
	if errors.As(err, &missing) {
		if t == nil {
			return nil, fmt.Errorf("%s is protected by a passphrase, and there is no terminal to ask for it", label)
		}
		fmt.Fprintf(t, "Passphrase for %s: ", label)
		passphrase, rerr := t.ReadPassword()
		fmt.Fprintln(t)
		if rerr != nil {
			return nil, fmt.Errorf("asking for the passphrase for %s: %w", label, rerr)
		}
		key, err = ssh.ParseRawPrivateKeyWithPassphrase(data, passphrase)
		if errors.Is(err, x509.IncorrectPasswordError) {
			return nil, fmt.Errorf("wrong passphrase for %s", label)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", label, err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", label, err)
	}
	if !sameKey(signer.PublicKey(), expected.Key) {
		return nil, fmt.Errorf("%s doesn't match its public key %s", label, expected.ID())
	}
	var id age.Identity
	switch key := key.(type) {
	case *ed25519.PrivateKey:
		id, err = agessh.NewEd25519Identity(*key)
	case ed25519.PrivateKey:
		id, err = agessh.NewEd25519Identity(key)
	case *rsa.PrivateKey:
		id, err = agessh.NewRSAIdentity(key)
	default:
		return nil, fmt.Errorf("%s: unexpected private key type %T", label, key)
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", label, err)
	}
	return id, nil
}

// ownComment normalizes a key file's comment for storage, dropping it if it
// still fails readBack.
func ownComment(r Recipient, comment string) string {
	comment = strings.TrimSpace(strings.ToValidUTF8(comment, "\uFFFD"))
	r.Comment = comment
	if _, ok, err := readBack(r.String()); err != nil || !ok {
		return ""
	}
	return comment
}

func sshDir(home string) string {
	return filepath.Join(home, ".ssh")
}

func keysFileHint(configDir string) string {
	if p, err := DefaultKeysFile(configDir); err == nil {
		return p
	}
	return "<UserConfigDir>/moostack/keys.txt"
}

func discoverAgeKeys(configDir string, warnOut io.Writer) []LocalKey {
	path, err := DefaultKeysFile(configDir)
	if err != nil {
		return nil
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return nil
	}
	data, err := readBoundedFile(path, maxKeyFileBytes)
	if err != nil {
		if warnOut != nil && strings.Contains(err.Error(), "exceeds maximum key file size") {
			fmt.Fprintf(warnOut, "Warning: %v\n", err)
		}
		return nil
	}
	ids, skipped := parseAgeIdentitiesTolerant(data)
	if skipped > 0 && warnOut != nil {
		fmt.Fprintf(warnOut, "Warning: skipped %d unsupported or malformed key line(s) in %s\n", skipped, path)
	}
	if len(ids) == 0 {
		return nil
	}
	perm, warn := checkPermissive(info)
	out := make([]LocalKey, len(ids))
	for i, id := range ids {
		out[i] = LocalKey{
			Recipient: id.Recipient,
			Source:    path,
			ageID:     id.Identity,
			permMode:  perm,
			permWarn:  warn,
		}
	}
	return out
}

func discoverSSHKeys(home string) []LocalKey {
	entries, err := os.ReadDir(sshDir(home))
	if err != nil {
		return nil
	}
	var keys []LocalKey
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".pub")
		if !ok {
			continue
		}
		private := filepath.Join(sshDir(home), name)
		if info, err := os.Stat(private); err != nil || !info.Mode().IsRegular() {
			continue
		}
		data, err := os.ReadFile(private)
		if err != nil {
			continue
		}
		r, err := recipientForSSHKeyFile(private, data)
		if err != nil {
			continue
		}
		keys = append(keys, LocalKey{Recipient: r, Source: private, sshPath: private})
	}
	return keys
}

func recipientForSSHKeyFile(path string, data []byte) (Recipient, error) {
	var key ssh.PublicKey
	signer, err := ssh.ParsePrivateKey(data)
	var missing *ssh.PassphraseMissingError
	switch {
	case err == nil:
		key = signer.PublicKey()
	case errors.As(err, &missing) && missing.PublicKey != nil:
		key = missing.PublicKey
	case errors.As(err, &missing):
		return Recipient{}, fmt.Errorf("%s: its public key can't be read without its passphrase; convert it to OpenSSH's format with ssh-keygen -p -f %s", path, path)
	default:
		return Recipient{}, fmt.Errorf("%s: invalid private key", path)
	}
	r := Recipient{Key: key}
	pub, err := os.ReadFile(path + ".pub")
	switch {
	case err == nil:
		pubKey, comment, _, _, err := ssh.ParseAuthorizedKey(pub)
		if err != nil {
			return Recipient{}, fmt.Errorf("%s.pub: %w", path, err)
		}
		if !sameKey(pubKey, key) {
			return Recipient{}, fmt.Errorf("%s doesn't match its public key in %s.pub", path, path)
		}
		r.Comment = ownComment(Recipient{Key: key}, comment)
	case !errors.Is(err, os.ErrNotExist):
		return Recipient{}, err
	}
	if err := r.check(); err != nil {
		return Recipient{}, fmt.Errorf("%s: %w", path, err)
	}
	return r, nil
}
