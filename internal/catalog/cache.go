package catalog

import (
	"bytes"
	"cmp"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/moostackhq/moostack/internal/filelock"
)

const (
	DefaultCatalogURL  = "https://github.com/moostackhq/moostack/releases/download/catalog"
	cacheSubdir        = "moostack"
	catalogFileName    = "catalog.json"
	signatureFileName  = "catalog.json.sig"
	defaultHTTPTimeout = 30 * time.Second
)

type Source string

const (
	SourceEmbedded Source = "embedded"
	SourceCached   Source = "cached"
)

type LoadOptions struct {
	CacheDir    string
	TrustedKeys map[string]ed25519.PublicKey
	Embedded    []byte
}

type Loaded struct {
	Catalog Catalog
	Source  Source
	KeyID   string
}

type UpdateOptions struct {
	BaseURL     string
	CacheDir    string
	Client      *http.Client
	TrustedKeys map[string]ed25519.PublicKey
	Embedded    []byte
}

type UpdateResult struct {
	Catalog Catalog
	KeyID   string
	Changes []Change
	Updated bool
}

func CacheDir(override string) (string, error) {
	if override != "" {
		return filepath.Join(override, cacheSubdir), nil
	}
	base, err := os.UserCacheDir()
	if err != nil {
		return "", fmt.Errorf("resolving cache directory: %w", err)
	}
	return filepath.Join(base, cacheSubdir), nil
}

func ValidateBaseURL(raw string) (string, error) {
	return validateBaseURL(raw)
}

func resolveEmbedded(override []byte) (Catalog, error) {
	if override != nil {
		return Decode(override)
	}
	return Embedded()
}

func resolveKeys(override map[string]ed25519.PublicKey) (map[string]ed25519.PublicKey, error) {
	if override != nil {
		return override, nil
	}
	return DefaultTrustedKeys()
}

func Load(opts LoadOptions) (Loaded, error) {
	embedded, err := resolveEmbedded(opts.Embedded)
	if err != nil {
		return Loaded{}, fmt.Errorf("embedded component catalog: %w", err)
	}
	dir, err := CacheDir(opts.CacheDir)
	if err != nil {
		if opts.CacheDir == "" {
			return Loaded{Catalog: embedded, Source: SourceEmbedded}, nil
		}
		return Loaded{}, err
	}
	info, err := os.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return Loaded{Catalog: embedded, Source: SourceEmbedded}, nil
	}
	if err != nil {
		return Loaded{}, fmt.Errorf("inspecting catalog cache %s: %w", dir, err)
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		return Loaded{}, fmt.Errorf("cached component catalog directory %s is a symbolic link; remove it and run mooctl catalog update", dir)
	}
	if !info.IsDir() {
		return Loaded{}, fmt.Errorf("cached component catalog path %s is not a directory; remove it and run mooctl catalog update", dir)
	}

	hasFiles, err := hasAnyCachedCatalogFiles(dir)
	if err != nil {
		return Loaded{}, err
	}
	if !hasFiles {
		return Loaded{Catalog: embedded, Source: SourceEmbedded}, nil
	}

	if unlock, lockErr := lockCacheForRead(dir); lockErr == nil {
		defer unlock()
	} else if !isReadOnlyLockErr(lockErr) {
		return Loaded{}, lockErr
	}

	trusted, err := resolveKeys(opts.TrustedKeys)
	if err != nil {
		return Loaded{}, err
	}

	rec, present, err := readVerifiedCache(dir, trusted)
	if err != nil {
		return Loaded{}, err
	}
	if !present || rec.catalog.Serial < embedded.Serial {
		return Loaded{Catalog: embedded, Source: SourceEmbedded}, nil
	}
	return Loaded{
		Catalog: rec.catalog,
		Source:  SourceCached,
		KeyID:   rec.keyID,
	}, nil
}

func Update(ctx context.Context, opts UpdateOptions) (UpdateResult, error) {
	embedded, err := resolveEmbedded(opts.Embedded)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("embedded component catalog: %w", err)
	}
	trusted, err := resolveKeys(opts.TrustedKeys)
	if err != nil {
		return UpdateResult{}, err
	}
	baseURL, err := validateBaseURL(cmp.Or(opts.BaseURL, DefaultCatalogURL))
	if err != nil {
		return UpdateResult{}, err
	}
	dir, err := CacheDir(opts.CacheDir)
	if err != nil {
		return UpdateResult{}, err
	}

	client := catalogHTTPClient(opts.Client)
	rawCatalog, err := fetchBounded(ctx, client, baseURL+"/"+catalogFileName, MaxCatalogBytes, catalogFileName)
	if err != nil {
		return UpdateResult{}, err
	}
	rawSig, err := fetchBounded(ctx, client, baseURL+"/"+signatureFileName, MaxSignatureBytes, signatureFileName)
	if err != nil {
		return UpdateResult{}, err
	}

	keyID, err := Verify(rawCatalog, rawSig, trusted)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("verifying fetched component catalog: %w", err)
	}
	fetched, err := Decode(rawCatalog)
	if err != nil {
		return UpdateResult{}, fmt.Errorf("validating fetched component catalog: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return UpdateResult{}, context.Cause(ctx)
	}

	if err := ensureCacheDir(dir); err != nil {
		return UpdateResult{}, err
	}
	unlock, err := lockCache(ctx, dir)
	if err != nil {
		return UpdateResult{}, err
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return UpdateResult{}, context.Cause(ctx)
	}

	before := embedded
	floor := embedded.Serial
	prevValid := false
	var prevRec verifiedCache
	if rec, present, cerr := readVerifiedCache(dir, trusted); cerr == nil && present {
		if rec.catalog.Serial >= floor {
			floor = rec.catalog.Serial
			before = rec.catalog
			prevValid = true
			prevRec = rec
		}
	}

	if fetched.Serial < floor {
		return UpdateResult{}, fmt.Errorf("catalog rollback refused: fetched serial %d is older than current serial %d", fetched.Serial, floor)
	}

	if prevValid && !prevRec.recovered && bytes.Equal(prevRec.rawCatalog, rawCatalog) && bytes.Equal(prevRec.rawSig, rawSig) {
		sweepCacheTempFiles(dir, "", "")
		return UpdateResult{
			Catalog: fetched,
			KeyID:   keyID,
			Updated: false,
		}, nil
	}

	if err := writeCachePair(dir, rawCatalog, rawSig); err != nil {
		return UpdateResult{}, err
	}

	changes := Diff(before, fetched)
	return UpdateResult{
		Catalog: fetched,
		KeyID:   keyID,
		Changes: changes,
		Updated: true,
	}, nil
}

func hasAnyCachedCatalogFiles(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, fmt.Errorf("reading catalog cache %s: %w", dir, err)
	}
	for _, e := range entries {
		name := e.Name()
		if name == catalogFileName || name == signatureFileName || isTempSigName(name) {
			return true, nil
		}
	}
	return false, nil
}

func isTempCatalogName(name string) bool {
	return strings.HasPrefix(name, catalogFileName+".") && strings.HasSuffix(name, ".tmp")
}

func isTempSigName(name string) bool {
	return strings.HasPrefix(name, signatureFileName+".") && strings.HasSuffix(name, ".tmp")
}

func ensureCacheDir(dir string) error {
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		return fmt.Errorf("creating cache parent directory: %w", err)
	}
	info, err := os.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("creating catalog cache directory %s: %w", dir, err)
		}
		info, err = os.Lstat(dir)
	}
	if err != nil {
		return fmt.Errorf("inspecting catalog cache directory %s: %w", dir, err)
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		return fmt.Errorf("catalog cache directory %s is a symbolic link; remove it and run mooctl catalog update", dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("catalog cache path %s is not a directory; remove it and run mooctl catalog update", dir)
	}
	return nil
}

func lockCache(ctx context.Context, dir string) (func(), error) {
	locksDir := filepath.Join(dir, "locks")
	if info, err := os.Lstat(locksDir); err == nil {
		if info.Mode()&fs.ModeSymlink != 0 || !info.IsDir() {
			return nil, fmt.Errorf("catalog lock path %s is not a regular directory; remove it and run mooctl catalog update", locksDir)
		}
	} else if errors.Is(err, fs.ErrNotExist) {
		if err := os.Mkdir(locksDir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, fmt.Errorf("creating catalog lock directory: %w", err)
		}
	} else {
		return nil, err
	}
	return filelock.LockModeContext(ctx, filepath.Join(locksDir, "catalog.lock"), 0o600)
}

func lockCacheForRead(dir string) (func(), error) {
	return lockCache(context.Background(), dir)
}

func isReadOnlyLockErr(err error) bool {
	return errors.Is(err, fs.ErrPermission) || errors.Is(err, syscall.EROFS)
}

type verifiedCache struct {
	catalog    Catalog
	keyID      string
	rawCatalog []byte
	rawSig     []byte
	recovered  bool
}

func readVerifiedCache(dir string, trusted map[string]ed25519.PublicKey) (verifiedCache, bool, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return verifiedCache{}, false, fmt.Errorf("opening catalog cache %s: %w", dir, err)
	}
	defer root.Close()

	catRaw, hasCat, err := readRootBounded(root, dir, catalogFileName, MaxCatalogBytes)
	if err != nil {
		return verifiedCache{}, false, err
	}
	sigRaw, hasSig, err := readRootBounded(root, dir, signatureFileName, MaxSignatureBytes)
	if err != nil {
		return verifiedCache{}, false, err
	}
	if !hasCat && !hasSig {
		return verifiedCache{}, false, nil
	}
	if hasCat && hasSig {
		if keyID, verr := Verify(catRaw, sigRaw, trusted); verr == nil {
			cat, derr := Decode(catRaw)
			if derr != nil {
				return verifiedCache{}, false, fmt.Errorf("cached component catalog in %s is invalid (%w); run mooctl catalog update or remove %s and %s",
					dir, derr, filepath.Join(dir, catalogFileName), filepath.Join(dir, signatureFileName))
			}
			return verifiedCache{
				catalog:    cat,
				keyID:      keyID,
				rawCatalog: catRaw,
				rawSig:     sigRaw,
			}, true, nil
		}
	}
	if hasCat {
		if rec, ok := recoverPendingSig(root, dir, catRaw, trusted); ok {
			return rec, true, nil
		}
	}
	if hasCat != hasSig {
		return verifiedCache{}, false, fmt.Errorf("cached component catalog in %s is incomplete; run mooctl catalog update or remove %s and %s",
			dir, filepath.Join(dir, catalogFileName), filepath.Join(dir, signatureFileName))
	}
	_, verr := Verify(catRaw, sigRaw, trusted)
	return verifiedCache{}, false, fmt.Errorf("cached component catalog in %s failed verification (%w); run mooctl catalog update or remove %s and %s",
		dir, verr, filepath.Join(dir, catalogFileName), filepath.Join(dir, signatureFileName))
}

func recoverPendingSig(root *os.Root, dir string, catRaw []byte, trusted map[string]ed25519.PublicKey) (verifiedCache, bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return verifiedCache{}, false
	}
	for _, e := range entries {
		name := e.Name()
		if !isTempSigName(name) {
			continue
		}
		tmpSig, ok, err := readRootBounded(root, dir, name, MaxSignatureBytes)
		if err != nil || !ok {
			continue
		}
		keyID, err := Verify(catRaw, tmpSig, trusted)
		if err != nil {
			continue
		}
		cat, err := Decode(catRaw)
		if err != nil {
			continue
		}
		return verifiedCache{
			catalog:    cat,
			keyID:      keyID,
			rawCatalog: catRaw,
			rawSig:     tmpSig,
			recovered:  true,
		}, true
	}
	return verifiedCache{}, false
}

func readRootBounded(root *os.Root, displayDir, name string, maxBytes int64) ([]byte, bool, error) {
	full := filepath.Join(displayDir, name)
	li, err := root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("reading cached %s: %w", full, err)
	}
	if li.Mode()&fs.ModeSymlink != 0 {
		return nil, false, fmt.Errorf("cached %s is a symbolic link; remove it and run mooctl catalog update", full)
	}
	if !li.Mode().IsRegular() {
		return nil, false, fmt.Errorf("cached %s is not a regular file; remove it and run mooctl catalog update", full)
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, false, fmt.Errorf("reading cached %s: %w", full, err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, false, fmt.Errorf("reading cached %s: %w", full, err)
	}
	if int64(len(data)) > maxBytes {
		return nil, false, fmt.Errorf("cached %s exceeds maximum size of %d bytes; run mooctl catalog update or remove %s", full, maxBytes, full)
	}
	return data, true, nil
}

func writeCachePair(dir string, rawCatalog, rawSig []byte) error {
	return writeCachePairWithHook(dir, rawCatalog, rawSig, nil)
}

func writeCachePairWithHook(dir string, rawCatalog, rawSig []byte, afterStep func(step int) error) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("opening catalog cache %s: %w", dir, err)
	}
	defer root.Close()

	for _, name := range []string{catalogFileName, signatureFileName} {
		if li, err := root.Lstat(name); err == nil {
			if li.Mode()&fs.ModeSymlink != 0 {
				return fmt.Errorf("refusing to overwrite symbolic link %s; remove it and run mooctl catalog update", filepath.Join(dir, name))
			}
			if li.IsDir() {
				return fmt.Errorf("refusing to overwrite directory %s; remove it and run mooctl catalog update", filepath.Join(dir, name))
			}
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}

	tmpCat, err := writeTempInRoot(root, catalogFileName, rawCatalog)
	if err != nil {
		return fmt.Errorf("staging cached %s: %w", catalogFileName, err)
	}
	if afterStep != nil {
		if err := afterStep(1); err != nil {
			return err
		}
	}
	tmpSig, err := writeTempInRoot(root, signatureFileName, rawSig)
	if err != nil {
		root.Remove(tmpCat)
		return fmt.Errorf("staging cached %s: %w", signatureFileName, err)
	}
	if afterStep != nil {
		if err := afterStep(2); err != nil {
			return err
		}
	}
	if err := root.Rename(tmpCat, catalogFileName); err != nil {
		root.Remove(tmpCat)
		root.Remove(tmpSig)
		return fmt.Errorf("committing cached %s: %w", catalogFileName, err)
	}
	if afterStep != nil {
		if err := afterStep(3); err != nil {
			return err
		}
	}
	if err := root.Rename(tmpSig, signatureFileName); err != nil {
		return fmt.Errorf("committing cached %s: %w", signatureFileName, err)
	}
	if afterStep != nil {
		if err := afterStep(4); err != nil {
			return err
		}
	}
	sweepCacheTempFilesRoot(root, dir, "", "")
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func sweepCacheTempFiles(dir, keepA, keepB string) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return
	}
	defer root.Close()
	sweepCacheTempFilesRoot(root, dir, keepA, keepB)
}

func sweepCacheTempFilesRoot(root *os.Root, dir, keepA, keepB string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		if name == keepA || name == keepB {
			continue
		}
		if isTempCatalogName(name) || isTempSigName(name) {
			if li, err := root.Lstat(name); err == nil && li.Mode().IsRegular() {
				_ = root.Remove(name)
			}
		}
	}
}

func writeTempInRoot(root *os.Root, name string, data []byte) (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	tmp := name + "." + hex.EncodeToString(b[:]) + ".tmp"
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		root.Remove(tmp)
		return "", err
	}
	return tmp, nil
}

func redactParsedURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	cp := *u
	cp.User = nil
	cp.RawQuery = ""
	cp.ForceQuery = false
	cp.Fragment = ""
	cp.RawFragment = ""
	return cp.String()
}

func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Hostname() == "" {
		return "<redacted URL>"
	}
	return redactParsedURL(u)
}

func redactErrorURL(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("%s %q: %w", ue.Op, redactURL(ue.URL), ue.Err)
	}
	return err
}

func validateBaseURL(raw string) (string, error) {
	if raw == "" || len(raw) > 2048 {
		return "", errors.New("invalid catalog URL")
	}
	for _, r := range raw {
		if r < 0x21 || r > 0x7e {
			return "", errors.New("invalid catalog URL")
		}
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawFragment != "" {
		return "", fmt.Errorf("invalid catalog URL %q", redactURL(raw))
	}
	if !allowedSchemeHost(u) {
		return "", fmt.Errorf("catalog URL %q must use https (or http on localhost)", redactParsedURL(u))
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func allowedSchemeHost(u *url.URL) bool {
	switch u.Scheme {
	case "https":
		return true
	case "http":
		host := strings.ToLower(u.Hostname())
		if host == "localhost" {
			return true
		}
		if addr, err := netip.ParseAddr(host); err == nil && addr.IsLoopback() {
			return true
		}
		return false
	default:
		return false
	}
}

func catalogHTTPClient(base *http.Client) *http.Client {
	c := http.Client{Timeout: defaultHTTPTimeout}
	if base != nil {
		c = *base
		if c.Timeout == 0 {
			c.Timeout = defaultHTTPTimeout
		}
	}
	origCheck := c.CheckRedirect
	c.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		if req.URL == nil || req.URL.User != nil || !allowedSchemeHost(req.URL) {
			return fmt.Errorf("refusing redirect to disallowed URL %q", redactParsedURL(req.URL))
		}
		if len(via) > 0 && via[0].URL != nil && via[0].URL.Scheme == "https" && req.URL.Scheme != "https" {
			return fmt.Errorf("refusing redirect downgrade to %q", redactParsedURL(req.URL))
		}
		if origCheck != nil {
			return origCheck(req, via)
		}
		return nil
	}
	return &c
}

func fetchBounded(ctx context.Context, client *http.Client, targetURL string, maxBytes int64, label string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, fmt.Errorf("fetching %s: %w", label, redactErrorURL(err))
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetching %s: %w", label, redactErrorURL(err))
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		statusText := http.StatusText(resp.StatusCode)
		if statusText == "" {
			return nil, fmt.Errorf("fetching %s: HTTP %d", label, resp.StatusCode)
		}
		return nil, fmt.Errorf("fetching %s: HTTP %d %s", label, resp.StatusCode, statusText)
	}
	if resp.ContentLength > maxBytes {
		return nil, fmt.Errorf("fetching %s: response exceeds maximum size of %d bytes", label, maxBytes)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("fetching %s: %w", label, redactErrorURL(err))
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("fetching %s: response exceeds maximum size of %d bytes", label, maxBytes)
	}
	return data, nil
}
