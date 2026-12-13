package secretstore

import (
	"bytes"
	"fmt"
	"os"
	"slices"
	"strings"
	"unicode/utf8"

	"filippo.io/age"
	"filippo.io/age/agessh"
	"golang.org/x/crypto/ssh"
)

// Recipient is an SSH or native age public key that can read the store,
// with an optional comment. Exactly one of Key or Age is non-nil.
type Recipient struct {
	Key     ssh.PublicKey
	Age     *age.X25519Recipient
	Comment string
}

// ParseRecipient parses a single SSH authorized_keys line or a native age
// public key line (age1<pubkey>[ <comment>]). Only ssh-ed25519, ssh-rsa,
// and X25519 age keys are accepted.
func ParseRecipient(line string) (Recipient, error) {
	if isAgeLine(line) {
		return parseAgeRecipient(line, false)
	}
	key, comment, _, rest, err := ssh.ParseAuthorizedKey([]byte(line))
	if err != nil {
		return Recipient{}, fmt.Errorf("parsing recipient %q: %w", line, err)
	}
	if len(bytes.TrimSpace(rest)) > 0 {
		return Recipient{}, fmt.Errorf("parsing recipient %q: more than one key", line)
	}
	r := Recipient{Key: key, Comment: comment}
	return r, r.check()
}

// ReadRecipient reads the recipient that arg names: an existing public-key
// file (SSH .pub or single-line age1... file), or an inline SSH or age1...
// public key string. File comments are normalized through ownComment.
func ReadRecipient(arg string) (Recipient, error) {
	if _, err := os.Stat(arg); err == nil || !looksLikeInlineKey(arg) {
		return readRecipientFile(arg)
	}
	return ParseRecipient(arg)
}

var keyTypes = []string{
	ssh.KeyAlgoRSA, "ssh-dss", ssh.KeyAlgoED25519, ssh.KeyAlgoSKED25519,
	ssh.KeyAlgoECDSA256, ssh.KeyAlgoECDSA384, ssh.KeyAlgoECDSA521, ssh.KeyAlgoSKECDSA256,
	ssh.CertAlgoRSAv01, "ssh-dss-cert-v01@openssh.com", ssh.CertAlgoED25519v01, ssh.CertAlgoSKED25519v01,
	ssh.CertAlgoECDSA256v01, ssh.CertAlgoECDSA384v01, ssh.CertAlgoECDSA521v01, ssh.CertAlgoSKECDSA256v01,
}

func looksLikeInlineKey(s string) bool {
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return false
	}
	if slices.ContainsFunc(fields, func(field string) bool {
		return slices.Contains(keyTypes, field)
	}) {
		return true
	}
	first := fields[0]
	return strings.HasPrefix(first, "age1") && len(first) > len("age1") && !strings.ContainsAny(first, "./\\")
}

func isAgeLine(line string) bool {
	trimmed := strings.TrimLeft(line, " \t")
	return strings.HasPrefix(trimmed, "age1")
}

func parseAgeRecipient(line string, cleanComment bool) (Recipient, error) {
	first, rest, hasNL := strings.Cut(line, "\n")
	if hasNL && len(strings.TrimSpace(rest)) > 0 {
		return Recipient{}, fmt.Errorf("parsing recipient %q: more than one key", line)
	}
	if hasNL {
		first = strings.TrimSuffix(first, "\r")
	}
	first = strings.TrimLeft(first, " \t")
	keyStr, comment, hasSpace := strings.Cut(first, " ")
	if strings.HasPrefix(keyStr, "age1pq1") {
		return Recipient{}, fmt.Errorf("parsing recipient %q: post-quantum age keys are not supported; only ssh-ed25519, ssh-rsa, and X25519 age keys (age1...) can be recipients", line)
	}
	ar, err := age.ParseX25519Recipient(keyStr)
	if err != nil {
		return Recipient{}, fmt.Errorf("parsing recipient %q: %w", line, err)
	}
	if cleanComment {
		comment = ownComment(Recipient{Age: ar}, comment)
	} else if hasSpace && comment == "" {
		return Recipient{}, fmt.Errorf("key %s: its comment %q doesn't read back as written; use UTF-8 with no line breaks or surrounding spaces", ar.String(), " ")
	}
	r := Recipient{Age: ar, Comment: comment}
	return r, r.check()
}

func readRecipientFile(path string) (Recipient, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Recipient{}, err
	}
	if isAgeLine(string(data)) {
		r, err := parseAgeRecipient(string(data), true)
		if err != nil {
			return Recipient{}, fmt.Errorf("%s: %w", path, err)
		}
		return r, nil
	}
	key, comment, _, rest, err := ssh.ParseAuthorizedKey(data)
	if err != nil {
		return Recipient{}, fmt.Errorf("%s: %w", path, err)
	}
	if len(bytes.TrimSpace(rest)) > 0 {
		return Recipient{}, fmt.Errorf("%s: more than one key", path)
	}
	r := Recipient{Key: key, Comment: ownComment(Recipient{Key: key}, comment)}
	if err := r.check(); err != nil {
		return Recipient{}, fmt.Errorf("%s: %w", path, err)
	}
	return r, nil
}

// Type is the recipient's key type: ssh-ed25519, ssh-rsa, or age.
func (r Recipient) Type() string {
	if r.Age != nil {
		return "age"
	}
	if r.Key != nil {
		return r.Key.Type()
	}
	return ""
}

// ID is the recipient's identifier: SHA256:... for SSH keys and age1... for
// native age keys.
func (r Recipient) ID() string {
	if r.Age != nil {
		return r.Age.String()
	}
	if r.Key != nil {
		return ssh.FingerprintSHA256(r.Key)
	}
	return ""
}

// Fingerprint is the recipient's identifier (SHA256:... for SSH keys,
// age1... for native age keys).
func (r Recipient) Fingerprint() string {
	return r.ID()
}

// SameKey reports whether r and o hold the same public key material.
func (r Recipient) SameKey(o Recipient) bool {
	if (r.Age != nil && r.Key != nil) || (o.Age != nil && o.Key != nil) {
		return false
	}
	if r.Age != nil && o.Age != nil {
		return r.Age.String() == o.Age.String()
	}
	if r.Key != nil && o.Key != nil {
		return sameKey(r.Key, o.Key)
	}
	return false
}

// String formats r as stored in a secret store's recipients list.
func (r Recipient) String() string {
	var s string
	switch {
	case r.Age != nil:
		s = r.Age.String()
	case r.Key != nil:
		s = strings.TrimSuffix(string(ssh.MarshalAuthorizedKey(r.Key)), "\n")
	default:
		return ""
	}
	if r.Comment != "" {
		s += " " + r.Comment
	}
	return s
}

func (r Recipient) check() error {
	if _, err := r.ageRecipient(); err != nil {
		return err
	}
	_, ok, err := readBack(r.String())
	if err != nil {
		return fmt.Errorf("key %s: %w", r.ID(), err)
	}
	if !ok {
		return fmt.Errorf("key %s: its comment %q doesn't read back as written; use UTF-8 with no line breaks or surrounding spaces", r.ID(), r.Comment)
	}
	return nil
}

func hasControlOrLineBreak(s string) bool {
	for _, r := range s {
		if r < 0x20 || (r >= 0x7f && r < 0xa0) || r == '\u2028' || r == '\u2029' {
			return true
		}
	}
	return false
}

// readBack parses a stored recipient line and reports whether formatting the
// parsed recipient reproduces line byte for byte.
func readBack(line string) (r Recipient, ok bool, err error) {
	if strings.HasPrefix(line, "age1") {
		first, _, _ := strings.Cut(line, "\n")
		keyStr, comment, _ := strings.Cut(first, " ")
		if strings.HasPrefix(keyStr, "age1pq1") {
			return Recipient{}, false, fmt.Errorf("post-quantum age key %s: only ssh-ed25519, ssh-rsa, and X25519 age keys (age1...) can be recipients", keyStr)
		}
		ar, err := age.ParseX25519Recipient(keyStr)
		if err != nil {
			return Recipient{}, false, err
		}
		r = Recipient{Age: ar, Comment: strings.TrimSpace(comment)}
		return r, r.String() == line && utf8.ValidString(line) && !hasControlOrLineBreak(line), nil
	}
	key, comment, _, _, err := ssh.ParseAuthorizedKey([]byte(line))
	if err != nil {
		return Recipient{}, false, err
	}
	r = Recipient{Key: key, Comment: comment}
	return r, r.String() == line && utf8.ValidString(line) && !hasControlOrLineBreak(line), nil
}

func (r Recipient) ageRecipient() (age.Recipient, error) {
	if r.Age != nil && r.Key != nil {
		return nil, fmt.Errorf("recipient has both an SSH key and an age key")
	}
	if r.Age != nil {
		return r.Age, nil
	}
	if r.Key == nil {
		return nil, fmt.Errorf("recipient has no key")
	}
	var (
		ar  age.Recipient
		err error
	)
	switch t := r.Key.Type(); t {
	case ssh.KeyAlgoED25519:
		ar, err = agessh.NewEd25519Recipient(r.Key)
	case ssh.KeyAlgoRSA:
		ar, err = agessh.NewRSARecipient(r.Key)
	default:
		return nil, fmt.Errorf("%s key %s: only ed25519, RSA, and age keys can be recipients", t, r.ID())
	}
	if err != nil {
		return nil, fmt.Errorf("key %s: %w", r.ID(), err)
	}
	return ar, nil
}

func sameKey(a, b ssh.PublicKey) bool {
	return bytes.Equal(a.Marshal(), b.Marshal())
}
