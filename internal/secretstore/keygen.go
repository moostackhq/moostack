package secretstore

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"filippo.io/age"

	"github.com/moostackhq/moostack/internal/filelock"
)

const maxKeyFileBytes = 1 << 20

func readBoundedFile(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%s exceeds maximum key file size (%d bytes)", path, maxBytes)
	}
	return data, nil
}

// GeneratedKey is a newly generated native age X25519 key pair.
type GeneratedKey struct {
	Identity  *age.X25519Identity
	Recipient Recipient
	Created   time.Time
}

// GenerateAgeKey creates a new native age X25519 identity with an optional
// comment validated against readBack.
func GenerateAgeKey(comment string) (GeneratedKey, error) {
	id, err := age.GenerateX25519Identity()
	if err != nil {
		return GeneratedKey{}, err
	}
	r := Recipient{Age: id.Recipient(), Comment: comment}
	if err := r.check(); err != nil {
		return GeneratedKey{}, err
	}
	return GeneratedKey{
		Identity:  id,
		Recipient: r,
		Created:   time.Now().UTC(),
	}, nil
}

// FormatBlock returns the age-keygen-compatible text block for k.
func (k GeneratedKey) FormatBlock() string {
	created := k.Created.UTC().Format(time.RFC3339)
	pubLine := k.Recipient.String()
	return fmt.Sprintf("# created: %s\n# public key: %s\n%s\n", created, pubLine, k.Identity.String())
}

// DefaultKeysFile returns <configDir>/moostack/keys.txt, falling back to
// os.UserConfigDir when configDir is empty.
func DefaultKeysFile(configDir string) (string, error) {
	base := configDir
	if base == "" {
		var err error
		base, err = os.UserConfigDir()
		if err != nil {
			return "", fmt.Errorf("cannot locate user config directory: %w", err)
		}
	}
	return filepath.Join(base, "moostack", "keys.txt"), nil
}

// AppendKeyFile creates the parent directory with mode 0700 and atomically
// creates or appends block to path with mode 0600. On Unix it refuses to
// append when an existing file is group- or world-readable (mode & 0077 != 0).
func AppendKeyFile(path, block string) error {
	return appendKeyFile(path, block, nil)
}

func appendKeyFile(path, block string, fault func(step string) error) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("creating key directory %s: %w", dir, err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(dir, 0o700); err != nil {
			return fmt.Errorf("setting permissions on key directory %s: %w", dir, err)
		}
	}
	if fault != nil {
		if err := fault("after-mkdir"); err != nil {
			return err
		}
	}
	unlock, err := filelock.LockMode(path+".lock", 0o600)
	if err != nil {
		return fmt.Errorf("locking key file %s: %w", path, err)
	}
	defer unlock()

	var existing []byte
	if info, err := os.Stat(path); err == nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s is not a regular file", path)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
			return fmt.Errorf("%s has permissive permissions (%04o); refusing to append — run chmod 600 %s", path, info.Mode().Perm(), path)
		}
		existing, err = readBoundedFile(path, maxKeyFileBytes)
		if err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	var buf bytes.Buffer
	buf.Write(existing)
	if len(existing) > 0 && existing[len(existing)-1] != '\n' {
		buf.WriteByte('\n')
	}
	buf.WriteString(block)

	tmp, err := writeTempMode(path, buf.Bytes(), 0o600, fault)
	if err != nil {
		return err
	}
	if fault != nil {
		if err := fault("before-rename"); err != nil {
			os.Remove(tmp)
			return err
		}
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	if fault != nil {
		if err := fault("after-rename"); err != nil {
			return err
		}
	}
	return syncDir(path)
}

// WriteKeyFileExclusive writes block to a new file at path using O_CREATE|O_EXCL
// with mode 0600, refusing to overwrite an existing file.
func WriteKeyFileExclusive(path, block string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.WriteString(block)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(path)
		return err
	}
	return syncDir(path)
}

// AgeIdentity is a parsed native age X25519 identity and its corresponding
// recipient (including any verified preceding "# public key:" comment).
type AgeIdentity struct {
	Identity  *age.X25519Identity
	Recipient Recipient
}

// ParseAgeIdentities parses one or more AGE-SECRET-KEY-1... lines in
// age-keygen format. If an identity line is immediately preceded by
// "# public key: <age1...> [comment]" whose public key matches the identity,
// the comment is sanitized via ownComment and attached to Recipient.
// Parse errors never include secret key material.
func ParseAgeIdentities(data []byte) ([]AgeIdentity, error) {
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 64*1024), maxKeyFileBytes+1)
	var (
		out      []AgeIdentity
		prevPub  string
		prevComm string
		lineNum  int
	)
	for scanner.Scan() {
		lineNum++
		line := strings.TrimSuffix(scanner.Text(), "\r")
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			prevPub, prevComm = "", ""
			continue
		}
		if strings.HasPrefix(trimmed, "#") {
			if rest, ok := strings.CutPrefix(trimmed, "# public key:"); ok {
				rest = strings.TrimSpace(rest)
				pub, comm, _ := strings.Cut(rest, " ")
				prevPub, prevComm = pub, comm
			} else {
				prevPub, prevComm = "", ""
			}
			continue
		}
		id, err := age.ParseX25519Identity(trimmed)
		if err != nil {
			return nil, fmt.Errorf("line %d: invalid age identity", lineNum)
		}
		rec := Recipient{Age: id.Recipient()}
		if prevPub == id.Recipient().String() && prevComm != "" {
			rec.Comment = ownComment(rec, prevComm)
		}
		prevPub, prevComm = "", ""
		out = append(out, AgeIdentity{Identity: id, Recipient: rec})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, errors.New("no age identities found")
	}
	return out, nil
}

func parseAgeIdentitiesTolerant(data []byte) ([]AgeIdentity, int) {
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 64*1024), maxKeyFileBytes+1)
	var out []AgeIdentity
	var prevPub, prevComm string
	skipped := 0
	for scanner.Scan() {
		trimmed := strings.TrimSpace(scanner.Text())
		if trimmed == "" {
			prevPub, prevComm = "", ""
			continue
		}
		if strings.HasPrefix(trimmed, "#") {
			if rest, ok := strings.CutPrefix(trimmed, "# public key:"); ok {
				rest = strings.TrimSpace(rest)
				pub, comm, _ := strings.Cut(rest, " ")
				prevPub = pub
				prevComm = strings.TrimSpace(comm)
			} else {
				prevPub, prevComm = "", ""
			}
			continue
		}
		id, err := age.ParseX25519Identity(trimmed)
		if err != nil {
			prevPub, prevComm = "", ""
			skipped++
			continue
		}
		rec := Recipient{Age: id.Recipient()}
		if prevPub == id.Recipient().String() && prevComm != "" {
			rec.Comment = ownComment(rec, prevComm)
		}
		prevPub, prevComm = "", ""
		out = append(out, AgeIdentity{Identity: id, Recipient: rec})
	}
	if scanner.Err() != nil {
		skipped++
	}
	return out, skipped
}
