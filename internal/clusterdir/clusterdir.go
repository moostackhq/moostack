// Package clusterdir reads and writes a cluster directory: the cluster
// file, one file per node, and where the directory of a cluster ref is.
package clusterdir

import (
	"bytes"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"go.yaml.in/yaml/v3"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/strictyaml"
)

// FileName is the cluster file's name in the cluster directory.
const FileName = "cluster.yaml"

const nodesDir = "nodes"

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

// Cluster is what the cluster file holds.
type Cluster struct {
	Ref string `yaml:"ref"`
	// K3s is the pinned k3s version, such as v1.37.2+k3s1.
	K3s string `yaml:"k3s"`
	// Email is the ACME account's email; empty for an account without one.
	Email  string `yaml:"email,omitempty"`
	Domain string `yaml:"domain,omitempty"`
	// ACMEServer is the directory URL of the ACME server that
	// certificates are asked of; empty for Let's Encrypt's.
	ACMEServer string `yaml:"acme_server,omitempty"`
	// ACMECA is the certificates, in PEM, of the authority that signs
	// ACMEServer's own certificate; empty for the publicly trusted
	// authorities.
	ACMECA string `yaml:"acme_ca,omitempty"`
}

// checked is c with its ACMECA as ParseACMECA gives it, or what of c a
// cluster can't have.
func (c Cluster) checked() (Cluster, error) {
	if _, err := ParseRef(c.Ref); err != nil {
		return c, err
	}
	if c.K3s == "" {
		return c, errors.New("no k3s version")
	}
	if c.Domain != "" {
		if err := CheckDomain(c.Domain); err != nil {
			return c, fmt.Errorf("domain: %w", err)
		}
	}
	if c.ACMEServer == "" {
		if c.ACMECA != "" {
			return c, errors.New("acme_ca is set without acme_server")
		}
		return c, nil
	}
	if err := CheckACMEServer(c.ACMEServer); err != nil {
		return c, fmt.Errorf("acme_server: %w", err)
	}
	if c.ACMECA == "" {
		return c, nil
	}
	ca, err := ParseACMECA(c.ACMECA)
	if err != nil {
		return c, fmt.Errorf("acme_ca: %w", err)
	}
	c.ACMECA = ca
	return c, nil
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

// Node is what a node file holds.
type Node struct {
	Name string `yaml:"-"`
	// Target is the SSH target the node is reached at.
	Target string `yaml:"target"`
	// HostKey is the node's pinned SSH host key.
	HostKey ssh.PublicKey `yaml:"-"`
	PrivateAddress netip.Addr `yaml:"private_address"`
	// Interface is the network interface that has PrivateAddress.
	Interface string `yaml:"interface"`
	// PublicAddress is the zero Addr, written as an empty string, if the
	// node has no public address.
	PublicAddress netip.Addr `yaml:"public_address"`
	// Architecture is amd64 or arm64.
	Architecture string `yaml:"architecture"`
	MemoryMiB    int    `yaml:"memory_mib"`
	// GOGC is the orchestrator's GOGC, empty for Go's default, and
	// GOMEMLIMIT its GOMEMLIMIT.
	GOGC         string `yaml:"gogc,omitempty"`
	GOMEMLIMIT   string `yaml:"gomemlimit"`
	ControlPlane bool   `yaml:"control_plane,omitempty"`
}

type nodeFile struct {
	Node    `yaml:",inline"`
	HostKey string `yaml:"host_key"`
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
// holds and writes c's ACMECA as ParseACMECA gives it.
func Init(path string, c Cluster) (*Dir, error) {
	c, err := c.checked()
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
	d := &Dir{Path: path, Cluster: c}
	if err := d.write(FileName, c); err != nil {
		return nil, err
	}
	return d, nil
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
		return ymlRel, true, nil
	}
	if hasYAML {
		if yamlInfo.Mode()&fs.ModeSymlink != 0 {
			return "", false, fmt.Errorf("%s is a symbolic link", filepath.Join(displayDir, yamlRel))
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

func openNodesRoot(root *os.Root, clusterDir string, create bool) (*os.Root, string, error) {
	dir := filepath.Join(clusterDir, nodesDir)
	li, err := root.Lstat(nodesDir)
	if errors.Is(err, fs.ErrNotExist) {
		if !create {
			return nil, dir, fs.ErrNotExist
		}
		if mkErr := root.Mkdir(nodesDir, 0o755); mkErr != nil && !errors.Is(mkErr, fs.ErrExist) {
			return nil, "", mkErr
		}
		li, err = root.Lstat(nodesDir)
	}
	if err != nil {
		return nil, "", err
	}
	if li.Mode()&fs.ModeSymlink != 0 {
		return nil, "", fmt.Errorf("%s is a symbolic link", dir)
	}
	if !li.IsDir() {
		return nil, "", fmt.Errorf("%s isn't a directory", dir)
	}
	nr, err := root.OpenRoot(nodesDir)
	if err != nil {
		if li2, lerr := root.Lstat(nodesDir); lerr == nil && li2.Mode()&fs.ModeSymlink != 0 {
			return nil, "", fmt.Errorf("%s is a symbolic link", dir)
		}
		return nil, "", err
	}
	fi, serr := nr.Stat(".")
	if serr != nil {
		nr.Close()
		return nil, "", serr
	}
	if !os.SameFile(li, fi) {
		nr.Close()
		if li2, lerr := root.Lstat(nodesDir); lerr == nil && li2.Mode()&fs.ModeSymlink != 0 {
			return nil, "", fmt.Errorf("%s is a symbolic link", dir)
		}
		return nil, "", fmt.Errorf("%s changed while opening", dir)
	}
	return nr, dir, nil
}

func splitYAMLName(name string) (string, bool) {
	if base, ok := strings.CutSuffix(name, ".yaml"); ok {
		return base, true
	}
	return strings.CutSuffix(name, ".yml")
}

// Open reads the cluster file of the directory at path. It refuses one
// that holds what a cluster can't have, and holds its ACMECA as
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
	var c Cluster
	if err := strictyaml.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("%s: %w", clusterPath, err)
	}
	c, err = c.checked()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", clusterPath, err)
	}
	return &Dir{Path: path, Cluster: c}, nil
}

// SetDomain makes domain the cluster domain, or leaves the cluster
// without one if domain is empty, and writes the cluster file. It
// refuses a domain that CheckDomain does.
func (d *Dir) SetDomain(domain string) error {
	if domain != "" {
		if err := CheckDomain(domain); err != nil {
			return err
		}
	}
	root, err := os.OpenRoot(d.Path)
	if err != nil {
		return err
	}
	defer root.Close()
	rel, _, err := resolveNoSymlinkRoot(root, d.Path, "cluster")
	if err != nil {
		return err
	}
	c := d.Cluster
	c.Domain = domain
	if err := writeYAMLInRoot(root, rel, c); err != nil {
		return err
	}
	d.Cluster = c
	return nil
}

// Nodes are the cluster's nodes, the control plane first, then by name.
func (d *Dir) Nodes() ([]Node, error) {
	root, err := os.OpenRoot(d.Path)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	nr, dir, err := openNodesRoot(root, d.Path, false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer nr.Close()
	dirFile, err := nr.Open(".")
	if err != nil {
		return nil, err
	}
	entries, err := dirFile.ReadDir(-1)
	dirFile.Close()
	if err != nil {
		return nil, err
	}
	slices.SortFunc(entries, func(a, b fs.DirEntry) int {
		return strings.Compare(a.Name(), b.Name())
	})
	type candidate struct {
		name  string
		entry fs.DirEntry
	}
	var candidates []candidate
	seen := make(map[string]string, len(entries))
	for _, e := range entries {
		name, ok := splitYAMLName(e.Name())
		if !ok {
			continue
		}
		if prev, dup := seen[name]; dup {
			return nil, fmt.Errorf("both %s and %s exist; remove one", filepath.Join(dir, prev), filepath.Join(dir, e.Name()))
		}
		seen[name] = e.Name()
		candidates = append(candidates, candidate{name: name, entry: e})
	}
	var nodes []Node
	for _, c := range candidates {
		full := filepath.Join(dir, c.entry.Name())
		if c.entry.Type()&fs.ModeSymlink != 0 {
			return nil, fmt.Errorf("%s is a symbolic link", full)
		}
		if err := CheckName(c.name); err != nil {
			return nil, fmt.Errorf("%s: %w", full, err)
		}
		n, err := readNodeInRoot(nr, dir, c.name, c.entry.Name())
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, n)
	}
	slices.SortFunc(nodes, func(a, b Node) int {
		if a.ControlPlane != b.ControlPlane {
			if a.ControlPlane {
				return -1
			}
			return 1
		}
		return compareNames(a.Name, b.Name)
	})
	return nodes, nil
}

// compareNames orders node2 before node10.
func compareNames(a, b string) int {
	an, aErr := strconv.Atoi(strings.TrimPrefix(a, "node"))
	bn, bErr := strconv.Atoi(strings.TrimPrefix(b, "node"))
	if aErr == nil && bErr == nil && strings.HasPrefix(a, "node") && strings.HasPrefix(b, "node") {
		return an - bn
	}
	return strings.Compare(a, b)
}

// ControlPlane is the cluster's control plane, and false if it has none.
func (d *Dir) ControlPlane() (Node, bool, error) {
	nodes, err := d.Nodes()
	if err != nil {
		return Node{}, false, err
	}
	for _, n := range nodes {
		if n.ControlPlane {
			return n, true, nil
		}
	}
	return Node{}, false, nil
}

func (d *Dir) Node(name string) (Node, error) {
	if err := CheckName(name); err != nil {
		return Node{}, err
	}
	root, err := os.OpenRoot(d.Path)
	if err != nil {
		return Node{}, err
	}
	defer root.Close()
	nr, dir, err := openNodesRoot(root, d.Path, false)
	if errors.Is(err, fs.ErrNotExist) {
		return Node{}, fmt.Errorf("the cluster has no node %s", name)
	}
	if err != nil {
		return Node{}, err
	}
	defer nr.Close()
	rel, exists, err := resolveNoSymlinkRoot(nr, dir, name)
	if err != nil {
		return Node{}, err
	}
	if !exists {
		return Node{}, fmt.Errorf("the cluster has no node %s", name)
	}
	n, err := readNodeInRoot(nr, dir, name, rel)
	if errors.Is(err, fs.ErrNotExist) {
		return Node{}, fmt.Errorf("the cluster has no node %s", name)
	}
	return n, err
}

func readNodeInRoot(nr *os.Root, dir, name, rel string) (Node, error) {
	path := filepath.Join(dir, rel)
	data, err := readFileNoSymlink(nr, dir, rel)
	if err != nil {
		return Node{}, err
	}
	var f nodeFile
	if err := strictyaml.Unmarshal(data, &f); err != nil {
		return Node{}, fmt.Errorf("%s: %w", path, err)
	}
	key, _, _, _, err := ssh.ParseAuthorizedKey([]byte(f.HostKey))
	if err != nil {
		return Node{}, fmt.Errorf("%s: host_key: %w", path, err)
	}
	n := f.Node
	n.Name, n.HostKey = name, key
	return n, nil
}

func (d *Dir) WriteNode(n Node) error {
	if err := CheckName(n.Name); err != nil {
		return err
	}
	root, err := os.OpenRoot(d.Path)
	if err != nil {
		return err
	}
	defer root.Close()
	nr, dir, err := openNodesRoot(root, d.Path, true)
	if err != nil {
		return err
	}
	defer nr.Close()
	rel, _, err := resolveNoSymlinkRoot(nr, dir, n.Name)
	if err != nil {
		return err
	}
	f := nodeFile{Node: n, HostKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(n.HostKey)))}
	return writeYAMLInRoot(nr, rel, f)
}

func (d *Dir) RemoveNode(name string) error {
	if err := CheckName(name); err != nil {
		return err
	}
	root, err := os.OpenRoot(d.Path)
	if err != nil {
		return err
	}
	defer root.Close()
	nr, dir, err := openNodesRoot(root, d.Path, false)
	if errors.Is(err, fs.ErrNotExist) {
		return &fs.PathError{Op: "remove", Path: filepath.Join(dir, name+".yaml"), Err: fs.ErrNotExist}
	}
	if err != nil {
		return err
	}
	defer nr.Close()
	rel, _, err := resolveNoSymlinkRoot(nr, dir, name)
	if err != nil {
		return err
	}
	return nr.Remove(rel)
}

func (d *Dir) write(name string, v any) error {
	root, err := os.OpenRoot(d.Path)
	if err != nil {
		return err
	}
	defer root.Close()
	return writeYAMLInRoot(root, name, v)
}

func writeYAMLInRoot(root *os.Root, name string, v any) error {
	data, err := yaml.Marshal(v)
	if err != nil {
		return err
	}
	return writeFileInRoot(root, name, data)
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
