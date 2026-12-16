// Package clusterdir reads and writes a cluster directory: the cluster
// file, the cluster state file, and where the directory of a cluster ref is.
package clusterdir

import (
	"bytes"
	"cmp"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/catalog"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/strictyaml"
)

// FileName is the cluster file's name in the cluster directory.
const FileName = "cluster.yaml"

// StateFileName is the cluster state file's name in the cluster directory.
const StateFileName = "cluster.state.yaml"

// StateHeader is written at the top of the cluster state file.
const StateHeader = "# Managed by mooctl — do not edit by hand.\n"

// Version is the highest cluster file and cluster state file format version
// supported by this package.
const (
	Version        = "1.0"
	supportedMajor = "1"
	supportedMinor = 0
)

// DefaultPrefix is the prefix of a cluster ref that has none.
const DefaultPrefix = "default"

// Ref is a cluster ref: a name, filed under a prefix.
type Ref struct {
	Prefix, Name string
}

// ParseRef parses name or prefix/name. Both parts are DNS labels.
func ParseRef(s string) (Ref, error) {
	prefix, name, ok := strings.Cut(s, "/")
	if !ok {
		prefix, name = DefaultPrefix, s
	}
	if err := CheckName(prefix); err != nil {
		return Ref{}, fmt.Errorf("cluster ref %q: prefix: %w", s, err)
	}
	if err := CheckName(name); err != nil {
		return Ref{}, fmt.Errorf("cluster ref %q: name: %w", s, err)
	}
	return Ref{Prefix: prefix, Name: name}, nil
}

// String is the ref as an operator writes it, without the default
// prefix.
func (r Ref) String() string {
	if r.Prefix == DefaultPrefix {
		return r.Name
	}
	return r.Prefix + "/" + r.Name
}

func (r Ref) Dir(root string) string { return filepath.Join(root, r.Prefix, r.Name) }

// Root is the directory that holds every cluster directory:
// moostack/clusters in the user's config directory.
func Root() (string, error) {
	config, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(config, "moostack", "clusters"), nil
}

// CheckName refuses a name that isn't a DNS label: 1 to 63 lowercase
// letters, digits and hyphens, not starting or ending with a hyphen.
func CheckName(name string) error {
	if name == "" || len(name) > 63 {
		return fmt.Errorf("%q must be 1 to 63 characters", name)
	}
	if name[0] == '-' || name[len(name)-1] == '-' {
		return fmt.Errorf("%q must not start or end with a hyphen", name)
	}
	for _, c := range name {
		if !('a' <= c && c <= 'z' || '0' <= c && c <= '9' || c == '-') {
			return fmt.Errorf("%q may hold only lowercase letters, digits and hyphens", name)
		}
	}
	return nil
}

// Engine identifies the cluster engine and its pinned version.
type Engine struct {
	Type                string            `yaml:"type"`
	Version             string            `yaml:"version"`
	InstallScriptSHA256 string            `yaml:"install_script_sha256,omitempty"`
	SHA256              map[string]string `yaml:"sha256,omitempty"`
}

func (e Engine) HasPin() bool {
	return e.InstallScriptSHA256 != "" || len(e.SHA256) > 0
}

func (e Engine) Equal(other Engine) bool {
	return e.Type == other.Type &&
		e.Version == other.Version &&
		e.InstallScriptSHA256 == other.InstallScriptSHA256 &&
		maps.Equal(e.SHA256, other.SHA256)
}

func (e Engine) SameVersion(other Engine) bool {
	return e.Type == other.Type && e.Version == other.Version
}

func (e Engine) MatchesProvisioned(provisioned Engine) bool {
	if !e.SameVersion(provisioned) {
		return false
	}
	if !provisioned.HasPin() {
		return true
	}
	if e.InstallScriptSHA256 != "" && e.InstallScriptSHA256 != provisioned.InstallScriptSHA256 {
		return false
	}
	if len(e.SHA256) > 0 && !maps.Equal(e.SHA256, provisioned.SHA256) {
		return false
	}
	return true
}

func (e Engine) Clone() Engine {
	e.SHA256 = maps.Clone(e.SHA256)
	return e
}

// ACME holds the cluster's ACME certificate issuer settings.
type ACME struct {
	Email  string `yaml:"email,omitempty"`
	Server string `yaml:"server,omitempty"`
	CA     string `yaml:"ca,omitempty"`
}

func (a ACME) IsZero() bool {
	return a.Email == "" && a.Server == "" && a.CA == ""
}

// DeclaredNode is a node's operator-declared intent in the cluster file.
type DeclaredNode struct {
	Target         string
	ControlPlane   bool
	PrivateAddress netip.Addr
}

// Features holds optional cluster feature toggles.
type Features struct {
	MetricsServer bool `yaml:"metrics_server,omitempty"`
}

func (f Features) IsZero() bool {
	return !f.MetricsServer
}

// HetznerStorage configures the Hetzner Cloud CSI storage backend.
type HetznerStorage struct {
	Token    string `yaml:"token"`
	FS       string `yaml:"fs,omitempty"`
	Endpoint string `yaml:"endpoint,omitempty"`
	CA       string `yaml:"ca,omitempty"`
}

// EffectiveFS returns the configured filesystem type, or "ext4" when omitted.
func (h HetznerStorage) EffectiveFS() string {
	if h.FS == "" {
		return "ext4"
	}
	return h.FS
}

func (h *HetznerStorage) Equal(other *HetznerStorage) bool {
	if h == nil || other == nil {
		return h == other
	}
	return h.Token == other.Token &&
		h.EffectiveFS() == other.EffectiveFS() &&
		h.Endpoint == other.Endpoint &&
		h.CA == other.CA
}

// Storage holds the cluster file's storage section.
type Storage struct {
	Default string          `yaml:"default,omitempty"`
	Hetzner *HetznerStorage `yaml:"hetzner,omitempty"`
}

// IsZero reports whether no non-default storage settings are configured.
func (s Storage) IsZero() bool {
	return (s.Default == "" || s.Default == "local") && s.Hetzner == nil
}

// EffectiveDefault returns the configured default storage backend, or "local"
// when storage.default is omitted.
func (s Storage) EffectiveDefault() string {
	if s.Default == "" {
		return "local"
	}
	return s.Default
}

// EnabledBackends returns the enabled storage backend names in canonical order.
func (s Storage) EnabledBackends() []string {
	out := []string{"local"}
	if s.Hetzner != nil {
		out = append(out, "hetzner")
	}
	return out
}

// DefaultVolumeSize returns the per-backend default volume size for backend,
// or "" if backend is unknown.
func DefaultVolumeSize(backend string) string {
	switch backend {
	case "local":
		return "1Gi"
	case "hetzner":
		return "10Gi"
	default:
		return ""
	}
}

// HetznerTokenSecret returns the secret name referenced by storage.hetzner.token.
func (s Storage) HetznerTokenSecret() (string, bool) {
	if s.Hetzner == nil {
		return "", false
	}
	tpl, err := ParseTemplate(s.Hetzner.Token)
	if err != nil {
		return "", false
	}
	return tpl.IsSingleSecretRef()
}

// SecretNames returns the sorted, deduplicated secret names referenced by storage.
func (s Storage) SecretNames() []string {
	if name, ok := s.HetznerTokenSecret(); ok {
		return []string{name}
	}
	return nil
}

func (s Storage) HasSecrets() bool {
	return len(s.SecretNames()) > 0
}

func (s Storage) Equal(other Storage) bool {
	return s.EffectiveDefault() == other.EffectiveDefault() && s.Hetzner.Equal(other.Hetzner)
}

// Cluster is what the cluster file holds.
type Cluster struct {
	Ref        string
	Engine     Engine
	Domain     string
	ACME       ACME
	Nodes      map[string]DeclaredNode
	Features   Features
	Storage    Storage
	Components ClusterComponents
}

func (c Cluster) Equal(other Cluster) bool {
	return c.Ref == other.Ref &&
		c.Engine.Equal(other.Engine) &&
		c.Domain == other.Domain &&
		c.ACME == other.ACME &&
		c.Features == other.Features &&
		c.Storage.Equal(other.Storage) &&
		c.Components.Equal(other.Components) &&
		maps.Equal(c.Nodes, other.Nodes)
}

func checkEngine(e Engine) error {
	if e.Type == "" {
		return errors.New("engine: type: required")
	}
	if e.Type != "k3s" {
		return fmt.Errorf("engine: type: unsupported engine %q (supported: k3s)", e.Type)
	}
	if strings.TrimSpace(e.Version) == "" {
		return errors.New("engine: version: required")
	}
	if !utf8.ValidString(e.Version) {
		return errors.New("engine: version: must be valid UTF-8")
	}
	hasScript := e.InstallScriptSHA256 != ""
	hasSums := len(e.SHA256) > 0
	if hasScript || hasSums {
		if !hasScript {
			return errors.New("engine: install_script_sha256 is required when sha256 is set")
		}
		if !hasSums {
			return errors.New("engine: sha256 is required when install_script_sha256 is set")
		}
		if !catalog.IsSHA256Hex(e.InstallScriptSHA256) {
			return fmt.Errorf("engine: install_script_sha256: %q must be 64 lowercase hex characters", e.InstallScriptSHA256)
		}
		if err := checkArchSHA256(e.SHA256); err != nil {
			return fmt.Errorf("engine: %w", err)
		}
	}
	return nil
}

func checkDeclaredNodes(nodes map[string]DeclaredNode) error {
	if len(nodes) == 0 {
		return nil
	}
	targets := make(map[string]string, len(nodes))
	controlPlanes := 0
	for _, name := range slices.Sorted(maps.Keys(nodes)) {
		if err := CheckName(name); err != nil {
			return fmt.Errorf("nodes: %w", err)
		}
		n := nodes[name]
		if strings.TrimSpace(n.Target) == "" {
			return fmt.Errorf("nodes: %s: target: required", name)
		}
		if !utf8.ValidString(n.Target) {
			return fmt.Errorf("nodes: %s: target: must be valid UTF-8", name)
		}
		if prev, dup := targets[n.Target]; dup {
			return fmt.Errorf("nodes: %s: target %q is already used by %s", name, n.Target, prev)
		}
		targets[n.Target] = name
		if n.ControlPlane {
			controlPlanes++
		}
		if n.PrivateAddress.IsValid() {
			if !n.PrivateAddress.Is4() || !n.PrivateAddress.IsPrivate() {
				return fmt.Errorf("nodes: %s: private_address: %q must be a private IPv4 address", name, n.PrivateAddress.String())
			}
		}
	}
	if controlPlanes == 0 {
		return errors.New("nodes: exactly one node must set control_plane: true")
	}
	if controlPlanes > 1 {
		return errors.New("nodes: only one node may set control_plane: true")
	}
	return nil
}

// checked returns c with ACME.CA normalized by ParseACMECA and empty Nodes
// normalized to nil, or an error if c violates the cluster file schema.
func (c Cluster) checked() (Cluster, error) {
	if _, err := ParseRef(c.Ref); err != nil {
		return c, err
	}
	if err := checkEngine(c.Engine); err != nil {
		return c, err
	}
	c.Engine = c.Engine.Clone()
	if c.Domain != "" {
		if err := CheckDomain(c.Domain); err != nil {
			return c, fmt.Errorf("domain: %w", err)
		}
	}
	if c.ACME.Email != "" && !utf8.ValidString(c.ACME.Email) {
		return c, errors.New("acme: email: must be valid UTF-8")
	}
	if c.ACME.Server == "" {
		if c.ACME.CA != "" {
			return c, errors.New("acme: ca is set without server")
		}
	} else {
		if err := CheckACMEServer(c.ACME.Server); err != nil {
			return c, fmt.Errorf("acme: server: %w", err)
		}
		if c.ACME.CA != "" {
			ca, err := ParseACMECA(c.ACME.CA)
			if err != nil {
				return c, fmt.Errorf("acme: ca: %w", err)
			}
			c.ACME.CA = ca
		}
	}
	if len(c.Nodes) == 0 {
		c.Nodes = nil
	} else {
		if err := checkDeclaredNodes(c.Nodes); err != nil {
			return c, err
		}
		c.Nodes = maps.Clone(c.Nodes)
	}
	storage, err := checkStorage(c.Storage)
	if err != nil {
		return c, err
	}
	c.Storage = storage
	components, err := checkClusterComponents(c.Components, c.Features, c.Storage)
	if err != nil {
		return c, err
	}
	c.Components = components
	return c, nil
}

func CheckStorageFS(fsType string) error {
	switch fsType {
	case "ext4", "xfs":
		return nil
	default:
		return fmt.Errorf("unsupported filesystem %q (expected ext4 or xfs)", fsType)
	}
}

// CheckStorageEndpoint reports why endpoint can't be a storage provider API URL.
// An endpoint with an @, or over maxACMEServer, is refused without being repeated.
func CheckStorageEndpoint(endpoint string) error {
	if err := CheckACMEServer(endpoint); err != nil {
		return err
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return fmt.Errorf("%q isn't a URL", endpoint)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("%q must not contain a query or fragment", endpoint)
	}
	return nil
}

func checkHetznerStorage(h HetznerStorage) (HetznerStorage, error) {
	if h.Token == "" {
		return h, errors.New("token: required (${secrets.<NAME>})")
	}
	tpl, err := ParseTemplate(h.Token)
	if err != nil {
		return h, errors.New("token: must be a single ${secrets.<NAME>} reference; raw tokens are not allowed in cluster.yaml")
	}
	if _, ok := tpl.IsSingleSecretRef(); !ok {
		return h, errors.New("token: must be a single ${secrets.<NAME>} reference; raw tokens are not allowed in cluster.yaml")
	}
	if h.FS == "" {
		h.FS = "ext4"
	} else if err := CheckStorageFS(h.FS); err != nil {
		return h, fmt.Errorf("fs: %w", err)
	}
	if h.Endpoint == "" {
		if h.CA != "" {
			return h, errors.New("ca is set without endpoint")
		}
	} else {
		if err := CheckStorageEndpoint(h.Endpoint); err != nil {
			return h, fmt.Errorf("endpoint: %w", err)
		}
		if h.CA != "" {
			ca, err := ParseACMECA(h.CA)
			if err != nil {
				return h, fmt.Errorf("ca: %w", err)
			}
			h.CA = ca
		}
	}
	return h, nil
}

func checkStorage(s Storage) (Storage, error) {
	if s.Hetzner != nil {
		h, err := checkHetznerStorage(*s.Hetzner)
		if err != nil {
			return s, fmt.Errorf("storage: hetzner: %w", err)
		}
		s.Hetzner = &h
	}
	switch s.Default {
	case "", "local":
	case "hetzner":
		if s.Hetzner == nil {
			return s, errors.New("storage: default: hetzner is not configured")
		}
	default:
		return s, fmt.Errorf("storage: default: unknown storage backend %q (enabled: %s)", s.Default, strings.Join(s.EnabledBackends(), ", "))
	}
	return s, nil
}

// ConsoleHost is the host the console answers at on a cluster whose
// cluster domain is domain.
func ConsoleHost(domain string) string { return "console." + domain }

const maxHostName = 253

// CheckDomain reports why domain can't be a cluster domain: it isn't a
// host name, its last label is digits alone, or ConsoleHost of it is
// longer than a host name may be. A domain over maxHostName is refused
// without being repeated.
func CheckDomain(domain string) error {
	if len(domain) > maxHostName {
		return fmt.Errorf("a domain of %d characters isn't a host name", len(domain))
	}
	last := domain[strings.LastIndex(domain, ".")+1:]
	if model.CheckHost(domain) != nil || strings.Trim(last, "0123456789") == "" {
		return fmt.Errorf("%q isn't a host name", domain)
	}
	if len(ConsoleHost(domain)) > maxHostName {
		return fmt.Errorf("%s leaves no room for console. in front of it", domain)
	}
	return nil
}

// maxACMEServer is the most bytes an ACME server's URL may be.
const maxACMEServer = 2048

// CheckACMEServer reports why server can't be an ACME server's
// directory URL. A server with an @, or over maxACMEServer, is refused
// without being repeated.
func CheckACMEServer(server string) error {
	if strings.Contains(server, "@") {
		return errors.New("the URL holds an @, which isn't taken")
	}
	if len(server) > maxACMEServer {
		return fmt.Errorf("the URL is longer than %d bytes", maxACMEServer)
	}
	u, err := url.Parse(server)
	if err != nil || !strings.HasPrefix(server, "https://") || strings.ContainsFunc(server, func(r rune) bool { return r <= ' ' || r >= unicode.MaxASCII }) {
		return fmt.Errorf("%q isn't a URL that starts https:// and holds only printable ASCII", server)
	}
	if u.Hostname() == "" {
		return fmt.Errorf("%q names no host", server)
	}
	return nil
}

// MaxACMECA is the most bytes of certificates, as the cluster file holds
// them, that an ACME server's authority may be.
const MaxACMECA = 64 << 10

// ParseACMECA is the certificates of text, which holds one or more in
// PEM, without headers, and nothing else but white space, as the cluster
// file holds them. It refuses a text over four times MaxACMECA unread,
// and certificates over MaxACMECA.
func ParseACMECA(text string) (string, error) {
	if len(text) > 4*MaxACMECA {
		return "", fmt.Errorf("more than %d KiB of text", 4*MaxACMECA>>10)
	}
	var ca []byte
	blocks := 0
	for rest := bytes.TrimSpace([]byte(text)); len(rest) > 0; rest = bytes.TrimSpace(rest) {
		if !bytes.HasPrefix(rest, []byte("-----BEGIN ")) {
			return "", errors.New("text that isn't a certificate in PEM")
		}
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			return "", errors.New("a block of PEM that isn't whole")
		}
		if block.Type != "CERTIFICATE" {
			return "", fmt.Errorf("a %q where a CERTIFICATE belongs", block.Type)
		}
		if len(block.Headers) > 0 {
			return "", errors.New("a certificate with headers")
		}
		if _, err := x509.ParseCertificate(block.Bytes); err != nil {
			return "", err
		}
		ca = append(ca, pem.EncodeToMemory(&pem.Block{Type: block.Type, Bytes: block.Bytes})...)
		blocks++
	}
	if blocks == 0 {
		return "", errors.New("no certificate in PEM")
	}
	if strings.Count(text, "-----BEGIN ") != blocks {
		return "", errors.New("a block of PEM that isn't whole")
	}
	if len(ca) > MaxACMECA {
		return "", fmt.Errorf("more than %d KiB of certificates", MaxACMECA>>10)
	}
	return string(ca), nil
}

// Dir is an open cluster directory.
type Dir struct {
	Path    string
	Cluster Cluster
}

// ErrExists is returned by Init for a directory that exists.
var ErrExists = errors.New("exists already")

// Init makes path a new cluster directory for c. It refuses a path that
// exists, even one made meanwhile, and a c that a cluster can't have. It
// holds and writes c's ACME.CA as ParseACMECA gives it.
func Init(path string, c Cluster) (*Dir, error) {
	c, err := c.checked()
	if err != nil {
		return nil, err
	}
	data, err := marshalCluster(c)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	if err := os.Mkdir(path, 0o755); errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("%s %w", path, ErrExists)
	} else if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		os.RemoveAll(path)
		return nil, err
	}
	defer root.Close()
	if err := writeFileInRoot(root, FileName, data); err != nil {
		os.RemoveAll(path)
		return nil, err
	}
	return &Dir{Path: path, Cluster: c}, nil
}

// Open reads the cluster file of the directory at path. It refuses one
// that holds what a cluster can't have, and holds its ACME.CA as
// ParseACMECA gives it.
func Open(path string) (*Dir, error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	rel, exists, err := resolveNoSymlinkRoot(root, path, "cluster")
	if err != nil {
		return nil, err
	}
	clusterPath := filepath.Join(path, rel)
	if !exists {
		return nil, &fs.PathError{Op: "open", Path: clusterPath, Err: fs.ErrNotExist}
	}
	data, err := readFileNoSymlink(root, path, rel)
	if err != nil {
		return nil, err
	}
	c, err := parseCluster(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", clusterPath, err)
	}
	return &Dir{Path: path, Cluster: c}, nil
}

type fileVersion struct {
	raw       string
	supported bool
}

func isCanonicalUint(s string) bool {
	if s == "" {
		return false
	}
	if len(s) > 1 && s[0] == '0' {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parseVersion(s string) (major, minor string, ok bool) {
	major, minor, found := strings.Cut(s, ".")
	if !found || !isCanonicalUint(major) || !isCanonicalUint(minor) {
		return "", "", false
	}
	return major, minor, true
}

func aliased(n *yaml.Node) *yaml.Node {
	seen := map[*yaml.Node]struct{}{}
	for n != nil && n.Kind == yaml.AliasNode {
		if _, loop := seen[n]; loop {
			return nil
		}
		seen[n] = struct{}{}
		n = n.Alias
	}
	return n
}

func checkVersionNode(n yaml.Node) (fileVersion, error) {
	if n.IsZero() {
		return fileVersion{raw: Version, supported: true}, nil
	}
	v := aliased(&n)
	var major, minorStr string
	var ok bool
	if v != nil && v.Kind == yaml.ScalarNode && v.Tag == "!!str" {
		major, minorStr, ok = parseVersion(v.Value)
	}
	if !ok {
		return fileVersion{}, fmt.Errorf(`version: give a quoted "major.minor" string, such as %q`, Version)
	}
	if major != supportedMajor {
		return fileVersion{}, fmt.Errorf("version: %q isn't a version this mooctl reads", v.Value)
	}
	minor, err := strconv.Atoi(minorStr)
	return fileVersion{raw: v.Value, supported: err == nil && minor <= supportedMinor}, nil
}

type versionHeader struct {
	Version yaml.Node `yaml:"version"`
}

func checkFileVersion(data []byte) error {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err == nil && doc.Kind == yaml.DocumentNode && len(doc.Content) == 1 && doc.Content[0].Kind != yaml.MappingNode {
		return nil
	}
	var head versionHeader
	if err := strictyaml.Fields(data, &head); err != nil {
		return err
	}
	ver, err := checkVersionNode(head.Version)
	if err != nil {
		return err
	}
	if !ver.supported {
		return fmt.Errorf("version: %q requires a newer mooctl; this mooctl supports up to %q", ver.raw, Version)
	}
	return nil
}

func safeTag(tag string) string {
	if tag == "" {
		return "empty"
	}
	if len(tag) > 100 || strings.ContainsFunc(tag, func(r rune) bool { return unicode.IsControl(r) || r > unicode.MaxASCII }) {
		return fmt.Sprintf("%.100q", tag)
	}
	return tag
}

func yamlLineError(line int, msg string) error {
	if line > 0 {
		return fmt.Errorf("line %d: %s", line, msg)
	}
	return errors.New(msg)
}

type strictString struct {
	set   bool
	value string
}

func (s *strictString) UnmarshalYAML(value *yaml.Node) error {
	line := value.Line
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*s = strictString{}
		return nil
	}
	if v.Kind != yaml.ScalarNode || v.Tag != "!!str" {
		return yamlLineError(line, fmt.Sprintf("cannot unmarshal %s into a string", safeTag(v.Tag)))
	}
	*s = strictString{set: true, value: v.Value}
	return nil
}

type strictBool struct {
	set   bool
	value bool
}

func (b *strictBool) UnmarshalYAML(value *yaml.Node) error {
	line := value.Line
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*b = strictBool{}
		return nil
	}
	if v.Kind != yaml.ScalarNode || v.Tag != "!!bool" {
		return yamlLineError(line, fmt.Sprintf("cannot unmarshal %s into a boolean", safeTag(v.Tag)))
	}
	var out bool
	if err := v.Decode(&out); err != nil {
		return err
	}
	*b = strictBool{set: true, value: out}
	return nil
}

type strictInt struct {
	set   bool
	value int
}

func (n *strictInt) UnmarshalYAML(value *yaml.Node) error {
	line := value.Line
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*n = strictInt{}
		return nil
	}
	if v.Kind != yaml.ScalarNode || v.Tag != "!!int" {
		return yamlLineError(line, fmt.Sprintf("cannot unmarshal %s into an integer", safeTag(v.Tag)))
	}
	var out int
	if err := v.Decode(&out); err != nil {
		return err
	}
	*n = strictInt{set: true, value: out}
	return nil
}

type engineFile struct {
	Type                strictString            `yaml:"type"`
	Version             strictString            `yaml:"version"`
	InstallScriptSHA256 strictString            `yaml:"install_script_sha256"`
	SHA256              map[string]strictString `yaml:"sha256"`
}

type acmeFile struct {
	Email  strictString `yaml:"email"`
	Server strictString `yaml:"server"`
	CA     strictString `yaml:"ca"`
}

type declaredNodeFile struct {
	Target         strictString `yaml:"target"`
	ControlPlane   strictBool   `yaml:"control_plane"`
	PrivateAddress strictString `yaml:"private_address"`
}

type featuresFile struct {
	MetricsServer strictBool `yaml:"metrics_server"`
}

type localStorageFile struct{}

type hetznerStorageFile struct {
	Token    strictString `yaml:"token"`
	FS       strictString `yaml:"fs"`
	Endpoint strictString `yaml:"endpoint"`
	CA       strictString `yaml:"ca"`
}

type storageFile struct {
	Default strictString        `yaml:"default"`
	Local   *localStorageFile   `yaml:"local"`
	Hetzner *hetznerStorageFile `yaml:"hetzner"`
}

type clusterFile struct {
	Version    yaml.Node                    `yaml:"version"`
	Ref        strictString                 `yaml:"ref"`
	Engine     *engineFile                  `yaml:"engine"`
	Domain     strictString                 `yaml:"domain"`
	ACME       *acmeFile                    `yaml:"acme"`
	Nodes      map[string]*declaredNodeFile `yaml:"nodes"`
	Features   *featuresFile                `yaml:"features"`
	Storage    *storageFile                 `yaml:"storage"`
	Components *clusterComponentsFile       `yaml:"components"`
}

// ParseCluster decodes and validates a cluster file.
func ParseCluster(data []byte) (Cluster, error) {
	return parseCluster(data)
}

func parseCluster(data []byte) (Cluster, error) {
	if err := checkFileVersion(data); err != nil {
		return Cluster{}, err
	}
	var f clusterFile
	if err := strictyaml.Unmarshal(data, &f); err != nil {
		return Cluster{}, err
	}
	c := Cluster{
		Ref: f.Ref.value,
	}
	if f.Engine != nil {
		if f.Engine.InstallScriptSHA256.set && f.Engine.InstallScriptSHA256.value == "" {
			return Cluster{}, errors.New("engine: install_script_sha256: must not be empty")
		}
		if f.Engine.SHA256 != nil && len(f.Engine.SHA256) == 0 {
			return Cluster{}, errors.New("engine: sha256: must not be empty")
		}
		c.Engine = Engine{
			Type:                f.Engine.Type.value,
			Version:             f.Engine.Version.value,
			InstallScriptSHA256: f.Engine.InstallScriptSHA256.value,
			SHA256:              decodeStrictStringMap(f.Engine.SHA256),
		}
	}
	if f.Domain.set {
		if f.Domain.value == "" {
			return Cluster{}, fmt.Errorf("domain: %w", CheckDomain(""))
		}
		c.Domain = f.Domain.value
	}
	if f.ACME != nil {
		if f.ACME.Server.set && f.ACME.Server.value == "" {
			return Cluster{}, fmt.Errorf("acme: server: %w", CheckACMEServer(""))
		}
		if f.ACME.CA.set && f.ACME.CA.value == "" {
			return Cluster{}, fmt.Errorf("acme: ca: %w", errors.New("no certificate in PEM"))
		}
		c.ACME = ACME{
			Email:  f.ACME.Email.value,
			Server: f.ACME.Server.value,
			CA:     f.ACME.CA.value,
		}
	}
	if len(f.Nodes) > 0 {
		c.Nodes = make(map[string]DeclaredNode, len(f.Nodes))
		for _, name := range slices.Sorted(maps.Keys(f.Nodes)) {
			if err := CheckName(name); err != nil {
				return Cluster{}, fmt.Errorf("nodes: %w", err)
			}
			nf := f.Nodes[name]
			if nf == nil {
				return Cluster{}, fmt.Errorf("nodes: %s: give a mapping with target", name)
			}
			var priv netip.Addr
			if nf.PrivateAddress.set {
				addr, err := netip.ParseAddr(nf.PrivateAddress.value)
				if err != nil || !addr.Is4() || !addr.IsPrivate() {
					return Cluster{}, fmt.Errorf("nodes: %s: private_address: %q must be a private IPv4 address", name, nf.PrivateAddress.value)
				}
				priv = addr
			}
			c.Nodes[name] = DeclaredNode{
				Target:         nf.Target.value,
				ControlPlane:   nf.ControlPlane.value,
				PrivateAddress: priv,
			}
		}
	}
	if f.Features != nil {
		c.Features = Features{
			MetricsServer: f.Features.MetricsServer.value,
		}
	}
	if f.Storage != nil {
		if f.Storage.Default.set && f.Storage.Default.value == "" {
			return Cluster{}, errors.New("storage: default: must not be empty")
		}
		c.Storage.Default = f.Storage.Default.value
		if hf := f.Storage.Hetzner; hf != nil {
			if hf.FS.set && hf.FS.value == "" {
				return Cluster{}, fmt.Errorf("storage: hetzner: fs: %w", CheckStorageFS(""))
			}
			if hf.Endpoint.set && hf.Endpoint.value == "" {
				return Cluster{}, fmt.Errorf("storage: hetzner: endpoint: %w", CheckStorageEndpoint(""))
			}
			if hf.CA.set && hf.CA.value == "" {
				return Cluster{}, errors.New("storage: hetzner: ca: no certificate in PEM")
			}
			c.Storage.Hetzner = &HetznerStorage{
				Token:    hf.Token.value,
				FS:       hf.FS.value,
				Endpoint: hf.Endpoint.value,
				CA:       hf.CA.value,
			}
		}
	}
	if f.Components != nil {
		comps, err := parseClusterComponents(f.Components)
		if err != nil {
			return Cluster{}, err
		}
		c.Components = comps
	}
	return c.checked()
}

func scalarNode(tag, val string, style yaml.Style) *yaml.Node {
	return &yaml.Node{
		Kind:  yaml.ScalarNode,
		Tag:   tag,
		Value: val,
		Style: style,
	}
}

func stringNode(val string) *yaml.Node {
	style := yaml.Style(0)
	switch {
	case val == "<<",
		strings.Contains(val, "\r"),
		strings.HasPrefix(val, "\n"),
		strings.Contains(val, "\t") && strings.Contains(val, "\n"):
		style = yaml.DoubleQuotedStyle
	case strings.Contains(val, "\n"):
		style = yaml.LiteralStyle
	}
	return scalarNode("!!str", val, style)
}

func quotedStringNode(val string) *yaml.Node {
	return scalarNode("!!str", val, yaml.DoubleQuotedStyle)
}

func boolNode(v bool) *yaml.Node {
	if v {
		return scalarNode("!!bool", "true", 0)
	}
	return scalarNode("!!bool", "false", 0)
}

func intNode(v int) *yaml.Node {
	return scalarNode("!!int", strconv.Itoa(v), 0)
}

func mapAppend(m *yaml.Node, key string, val *yaml.Node) {
	m.Content = append(m.Content, scalarNode("!!str", key, 0), val)
}

func engineNode(e Engine) *yaml.Node {
	m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	mapAppend(m, "type", stringNode(e.Type))
	mapAppend(m, "version", stringNode(e.Version))
	if e.InstallScriptSHA256 != "" {
		mapAppend(m, "install_script_sha256", stringNode(e.InstallScriptSHA256))
	}
	if len(e.SHA256) > 0 {
		mapAppend(m, "sha256", sha256MapNode(e.SHA256))
	}
	return m
}

func declaredNodeYAML(n DeclaredNode) *yaml.Node {
	m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	mapAppend(m, "target", stringNode(n.Target))
	if n.ControlPlane {
		mapAppend(m, "control_plane", boolNode(true))
	}
	if n.PrivateAddress.IsValid() {
		mapAppend(m, "private_address", stringNode(n.PrivateAddress.String()))
	}
	return m
}

func marshalCluster(c Cluster) ([]byte, error) {
	root := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	mapAppend(root, "version", quotedStringNode(Version))
	mapAppend(root, "ref", stringNode(c.Ref))
	mapAppend(root, "engine", engineNode(c.Engine))
	if c.Domain != "" {
		mapAppend(root, "domain", stringNode(c.Domain))
	}
	if !c.ACME.IsZero() {
		am := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		if c.ACME.Email != "" {
			mapAppend(am, "email", stringNode(c.ACME.Email))
		}
		if c.ACME.Server != "" {
			mapAppend(am, "server", stringNode(c.ACME.Server))
		}
		if c.ACME.CA != "" {
			mapAppend(am, "ca", stringNode(c.ACME.CA))
		}
		mapAppend(root, "acme", am)
	}
	if len(c.Nodes) > 0 {
		names := slices.Collect(maps.Keys(c.Nodes))
		slices.SortFunc(names, func(a, b string) int {
			if c.Nodes[a].ControlPlane != c.Nodes[b].ControlPlane {
				if c.Nodes[a].ControlPlane {
					return -1
				}
				return 1
			}
			return CompareNames(a, b)
		})
		nm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		for _, name := range names {
			mapAppend(nm, name, declaredNodeYAML(c.Nodes[name]))
		}
		mapAppend(root, "nodes", nm)
	}
	if !c.Features.IsZero() {
		fm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		if c.Features.MetricsServer {
			mapAppend(fm, "metrics_server", boolNode(true))
		}
		mapAppend(root, "features", fm)
	}
	if !c.Storage.IsZero() {
		sm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		if c.Storage.Default != "" && c.Storage.Default != "local" {
			mapAppend(sm, "default", stringNode(c.Storage.Default))
		}
		if c.Storage.Hetzner != nil {
			hm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			mapAppend(hm, "token", stringNode(c.Storage.Hetzner.Token))
			if c.Storage.Hetzner.FS != "" && c.Storage.Hetzner.FS != "ext4" {
				mapAppend(hm, "fs", stringNode(c.Storage.Hetzner.FS))
			}
			if c.Storage.Hetzner.Endpoint != "" {
				mapAppend(hm, "endpoint", stringNode(c.Storage.Hetzner.Endpoint))
			}
			if c.Storage.Hetzner.CA != "" {
				mapAppend(hm, "ca", stringNode(c.Storage.Hetzner.CA))
			}
			mapAppend(sm, "hetzner", hm)
		}
		mapAppend(root, "storage", sm)
	}
	if !c.Components.IsZero() {
		mapAppend(root, "components", clusterComponentsNode(c.Components))
	}
	doc := &yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{root}}
	return encodeYAMLNode(doc)
}

func encodeYAMLNode(doc *yaml.Node) ([]byte, error) {
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(doc); err != nil {
		enc.Close()
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func resolveNoSymlinkRoot(root *os.Root, displayDir, base string) (string, bool, error) {
	yamlRel := base + ".yaml"
	ymlRel := base + ".yml"
	yamlInfo, yamlErr := root.Lstat(yamlRel)
	if yamlErr != nil && !errors.Is(yamlErr, fs.ErrNotExist) {
		return "", false, yamlErr
	}
	ymlInfo, ymlErr := root.Lstat(ymlRel)
	if ymlErr != nil && !errors.Is(ymlErr, fs.ErrNotExist) {
		return "", false, ymlErr
	}
	hasYAML := yamlErr == nil
	hasYML := ymlErr == nil
	if hasYAML && hasYML {
		return "", false, fmt.Errorf("both %s and %s exist; remove one", filepath.Join(displayDir, yamlRel), filepath.Join(displayDir, ymlRel))
	}
	if hasYML {
		if ymlInfo.Mode()&fs.ModeSymlink != 0 {
			return "", false, fmt.Errorf("%s is a symbolic link", filepath.Join(displayDir, ymlRel))
		}
		if ymlInfo.IsDir() {
			return "", false, fmt.Errorf("%s is a directory", filepath.Join(displayDir, ymlRel))
		}
		return ymlRel, true, nil
	}
	if hasYAML {
		if yamlInfo.Mode()&fs.ModeSymlink != 0 {
			return "", false, fmt.Errorf("%s is a symbolic link", filepath.Join(displayDir, yamlRel))
		}
		if yamlInfo.IsDir() {
			return "", false, fmt.Errorf("%s is a directory", filepath.Join(displayDir, yamlRel))
		}
		return yamlRel, true, nil
	}
	return yamlRel, false, nil
}

func readFileNoSymlink(root *os.Root, displayDir, rel string) ([]byte, error) {
	full := filepath.Join(displayDir, rel)
	for range 3 {
		li, err := root.Lstat(rel)
		if err != nil {
			return nil, err
		}
		if li.Mode()&fs.ModeSymlink != 0 {
			return nil, fmt.Errorf("%s is a symbolic link", full)
		}
		f, err := root.Open(rel)
		if err != nil {
			if li2, lerr := root.Lstat(rel); lerr == nil && li2.Mode()&fs.ModeSymlink != 0 {
				return nil, fmt.Errorf("%s is a symbolic link", full)
			}
			return nil, err
		}
		fi, serr := f.Stat()
		if serr != nil {
			f.Close()
			return nil, serr
		}
		if !os.SameFile(li, fi) {
			li2, lerr := root.Lstat(rel)
			if lerr == nil && li2.Mode()&fs.ModeSymlink != 0 {
				f.Close()
				return nil, fmt.Errorf("%s is a symbolic link", full)
			}
			if lerr != nil || !os.SameFile(li2, fi) {
				f.Close()
				continue
			}
		}
		data, rerr := io.ReadAll(f)
		f.Close()
		return data, rerr
	}
	return nil, fmt.Errorf("%s changed while reading", full)
}

func nodeDigits(s string) (string, bool) {
	rest, ok := strings.CutPrefix(s, "node")
	if !ok || len(rest) == 0 {
		return "", false
	}
	for i := 0; i < len(rest); i++ {
		if rest[i] < '0' || rest[i] > '9' {
			return "", false
		}
	}
	trimmed := strings.TrimLeft(rest, "0")
	if trimmed == "" {
		trimmed = "0"
	}
	return trimmed, true
}

// CompareNames orders numbered node names numerically before other names
// ordered lexically.
func CompareNames(a, b string) int {
	ad, aOK := nodeDigits(a)
	bd, bOK := nodeDigits(b)
	switch {
	case aOK && bOK:
		if len(ad) != len(bd) {
			return cmp.Compare(len(ad), len(bd))
		}
		if c := strings.Compare(ad, bd); c != 0 {
			return c
		}
		return strings.Compare(a, b)
	case aOK:
		return -1
	case bOK:
		return 1
	default:
		return strings.Compare(a, b)
	}
}

func writeFileInRoot(root *os.Root, name string, data []byte) error {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return err
	}
	tmp := name + "." + hex.EncodeToString(b[:]) + ".tmp"
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = root.Rename(tmp, name)
	}
	if err != nil {
		root.Remove(tmp)
	}
	return err
}

// WriteFile writes data to path, whole or not at all: to a temporary
// file beside it, synced, then renamed over it.
func WriteFile(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if err := f.Chmod(0o644); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		os.Remove(tmp)
	}
	return err
}
