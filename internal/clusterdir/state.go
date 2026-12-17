package clusterdir

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/strictyaml"
)

// Node is a provisioned node recorded in the cluster state file.
type Node struct {
	Name           string
	Target         string
	ControlPlane   bool
	HostKey        ssh.PublicKey
	PrivateAddress netip.Addr
	Interface      string
	PublicAddress  netip.Addr
	Architecture   string
	MemoryMiB      int
}

// State is what the cluster state file holds.
type State struct {
	Engine     Engine
	Components Components
	Storage    map[string]string `yaml:"storage,omitempty"`
	Nodes      []Node
}

type stateStorageMap map[string]strictString

func (m *stateStorageMap) UnmarshalYAML(value *yaml.Node) error {
	v := aliased(value)
	if v == nil || (v.Kind == yaml.ScalarNode && v.Tag == "!!null") {
		*m = nil
		return nil
	}
	if v.Kind != yaml.MappingNode {
		return yamlLineError(value.Line, "expected a YAML mapping")
	}
	if err := checkStringMapKeys(value, map[*yaml.Node]struct{}{}); err != nil {
		return err
	}
	var raw map[string]strictString
	if err := value.Decode(&raw); err != nil {
		return err
	}
	*m = raw
	return nil
}

type stateNodeFile struct {
	Target         strictString `yaml:"target"`
	ControlPlane   strictBool   `yaml:"control_plane"`
	HostKey        strictString `yaml:"host_key"`
	PrivateAddress strictString `yaml:"private_address"`
	Interface      strictString `yaml:"interface"`
	PublicAddress  strictString `yaml:"public_address"`
	Architecture   strictString `yaml:"architecture"`
	MemoryMiB      strictInt    `yaml:"memory_mib"`
}

type stateFile struct {
	Version    yaml.Node                 `yaml:"version"`
	Engine     *engineFile               `yaml:"engine"`
	Components *componentsFile           `yaml:"components"`
	Storage    stateStorageMap           `yaml:"storage"`
	Nodes      map[string]*stateNodeFile `yaml:"nodes"`
}

func sortStateNodes(nodes []Node) {
	slices.SortFunc(nodes, func(a, b Node) int {
		if a.ControlPlane != b.ControlPlane {
			if a.ControlPlane {
				return -1
			}
			return 1
		}
		return CompareNames(a.Name, b.Name)
	})
}

func checkStateNode(n Node) error {
	if err := CheckName(n.Name); err != nil {
		return err
	}
	if strings.TrimSpace(n.Target) == "" {
		return fmt.Errorf("nodes: %s: target: required", n.Name)
	}
	if !utf8.ValidString(n.Target) {
		return fmt.Errorf("nodes: %s: target: must be valid UTF-8", n.Name)
	}
	if !utf8.ValidString(n.Interface) {
		return fmt.Errorf("nodes: %s: interface: must be valid UTF-8", n.Name)
	}
	if !utf8.ValidString(n.Architecture) {
		return fmt.Errorf("nodes: %s: architecture: must be valid UTF-8", n.Name)
	}
	if n.HostKey == nil {
		return fmt.Errorf("nodes: %s: host_key: required", n.Name)
	}
	if !n.PrivateAddress.IsValid() {
		return fmt.Errorf("nodes: %s: private_address: required", n.Name)
	}
	if n.MemoryMiB < 0 {
		return fmt.Errorf("nodes: %s: memory_mib: cannot be negative", n.Name)
	}
	return nil
}

func checkStateStorage(storage map[string]string) (map[string]string, error) {
	if len(storage) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(storage))
	for _, prov := range slices.Sorted(maps.Keys(storage)) {
		if prov == builtinLocalStorage {
			return nil, fmt.Errorf("storage: %q is reserved for built-in local storage", builtinLocalStorage)
		}
		if err := CheckName(prov); err != nil {
			return nil, fmt.Errorf("storage: %w", err)
		}
		ver := storage[prov]
		if !defaults.IsValidVersion(ver) {
			return nil, fmt.Errorf("storage: %s: %q is not a valid version", prov, clipVersionForError(ver))
		}
		out[prov] = ver
	}
	return out, nil
}

func checkState(s State) (State, error) {
	if err := checkEngine(s.Engine); err != nil {
		return State{}, err
	}
	comps, err := checkStateComponents(s.Components)
	if err != nil {
		return State{}, err
	}
	storage, err := checkStateStorage(s.Storage)
	if err != nil {
		return State{}, err
	}
	seenNames := make(map[string]struct{}, len(s.Nodes))
	seenTargets := make(map[string]string, len(s.Nodes))
	controlPlanes := 0
	out := make([]Node, 0, len(s.Nodes))
	for _, n := range s.Nodes {
		if err := checkStateNode(n); err != nil {
			return State{}, err
		}
		if _, dup := seenNames[n.Name]; dup {
			return State{}, fmt.Errorf("nodes: duplicate node %s", n.Name)
		}
		seenNames[n.Name] = struct{}{}
		if prev, dup := seenTargets[n.Target]; dup {
			return State{}, fmt.Errorf("nodes: %s: target %q is already used by %s", n.Name, n.Target, prev)
		}
		seenTargets[n.Target] = n.Name
		if n.ControlPlane {
			controlPlanes++
		}
		out = append(out, n)
	}
	if controlPlanes > 1 {
		return State{}, errors.New("nodes: only one node may set control_plane: true")
	}
	sortStateNodes(out)
	return State{Engine: s.Engine, Components: comps, Storage: storage, Nodes: out}, nil
}

func parseState(data []byte) (State, error) {
	if err := checkFileVersion(data); err != nil {
		return State{}, err
	}
	var f stateFile
	if err := strictyaml.Unmarshal(data, &f); err != nil {
		return State{}, err
	}
	var s State
	if f.Engine != nil {
		s.Engine = Engine{
			Type:    f.Engine.Type.value,
			Version: f.Engine.Version.value,
		}
	}
	if f.Components != nil {
		comps, err := parseComponents(f.Components)
		if err != nil {
			return State{}, err
		}
		s.Components = comps
	}
	if len(f.Storage) > 0 {
		s.Storage = make(map[string]string, len(f.Storage))
		for _, prov := range slices.Sorted(maps.Keys(f.Storage)) {
			sv := f.Storage[prov]
			if !sv.set || sv.value == "" {
				return State{}, fmt.Errorf("storage: %s: must not be empty", prov)
			}
			s.Storage[prov] = sv.value
		}
	}
	if len(f.Nodes) == 0 {
		return State{}, errors.New("nodes: at least one node is required")
	}
	s.Nodes = make([]Node, 0, len(f.Nodes))
		for _, name := range slices.Sorted(maps.Keys(f.Nodes)) {
			if err := CheckName(name); err != nil {
				return State{}, fmt.Errorf("nodes: %w", err)
			}
			nf := f.Nodes[name]
			if nf == nil {
				return State{}, fmt.Errorf("nodes: %s: give a mapping", name)
			}
			if !nf.HostKey.set || nf.HostKey.value == "" {
				return State{}, fmt.Errorf("nodes: %s: host_key: required", name)
			}
			key, _, _, _, err := ssh.ParseAuthorizedKey([]byte(nf.HostKey.value))
			if err != nil {
				return State{}, fmt.Errorf("nodes: %s: host_key: %w", name, err)
			}
			if !nf.PrivateAddress.set || nf.PrivateAddress.value == "" {
				return State{}, fmt.Errorf("nodes: %s: private_address: required", name)
			}
			priv, err := netip.ParseAddr(nf.PrivateAddress.value)
			if err != nil {
				return State{}, fmt.Errorf("nodes: %s: private_address: %w", name, err)
			}
			var pub netip.Addr
			if nf.PublicAddress.set {
				if nf.PublicAddress.value == "" {
					return State{}, fmt.Errorf("nodes: %s: public_address: invalid IP address %q", name, "")
				}
				pub, err = netip.ParseAddr(nf.PublicAddress.value)
				if err != nil {
					return State{}, fmt.Errorf("nodes: %s: public_address: %w", name, err)
				}
			}
			s.Nodes = append(s.Nodes, Node{
				Name:           name,
				Target:         nf.Target.value,
				ControlPlane:   nf.ControlPlane.value,
				HostKey:        key,
				PrivateAddress: priv,
				Interface:      nf.Interface.value,
				PublicAddress:  pub,
				Architecture:   nf.Architecture.value,
				MemoryMiB:      nf.MemoryMiB.value,
			})
		}
	return checkState(s)
}

func marshalState(s State) ([]byte, error) {
	root := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	mapAppend(root, "version", quotedStringNode(Version))
	mapAppend(root, "engine", engineNode(s.Engine))
	if !s.Components.IsZero() {
		mapAppend(root, "components", componentsNode(s.Components))
	}
	if len(s.Storage) > 0 {
		sm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		for _, prov := range slices.Sorted(maps.Keys(s.Storage)) {
			mapAppend(sm, prov, stringNode(s.Storage[prov]))
		}
		mapAppend(root, "storage", sm)
	}
	nm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	for _, n := range s.Nodes {
		m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		mapAppend(m, "target", stringNode(n.Target))
		if n.ControlPlane {
			mapAppend(m, "control_plane", boolNode(true))
		}
		mapAppend(m, "host_key", stringNode(strings.TrimSpace(string(ssh.MarshalAuthorizedKey(n.HostKey)))))
		mapAppend(m, "private_address", stringNode(n.PrivateAddress.String()))
		if n.Interface != "" {
			mapAppend(m, "interface", stringNode(n.Interface))
		}
		if n.PublicAddress.IsValid() {
			mapAppend(m, "public_address", stringNode(n.PublicAddress.String()))
		}
		if n.Architecture != "" {
			mapAppend(m, "architecture", stringNode(n.Architecture))
		}
		if n.MemoryMiB != 0 {
			mapAppend(m, "memory_mib", intNode(n.MemoryMiB))
		}
		mapAppend(nm, n.Name, m)
	}
	mapAppend(root, "nodes", nm)
	doc := &yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{root}}
	body, err := encodeYAMLNode(doc)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(StateHeader)+len(body))
	out = append(out, StateHeader...)
	out = append(out, body...)
	return out, nil
}

// State reads the cluster state file if present. When absent, it returns a
// zero State, false, and a nil error.
func (d *Dir) State() (State, bool, error) {
	root, err := os.OpenRoot(d.Path)
	if err != nil {
		return State{}, false, err
	}
	defer root.Close()
	return readStateInRoot(root, d.Path)
}

func readStateInRoot(root *os.Root, displayDir string) (State, bool, error) {
	rel, exists, err := resolveNoSymlinkRoot(root, displayDir, "cluster.state")
	if err != nil {
		return State{}, false, err
	}
	if !exists {
		return State{}, false, nil
	}
	statePath := filepath.Join(displayDir, rel)
	data, err := readFileNoSymlink(root, displayDir, rel)
	if err != nil {
		return State{}, false, err
	}
	s, err := parseState(data)
	if err != nil {
		return State{}, false, fmt.Errorf("%s: %w", statePath, err)
	}
	return s, true, nil
}

// WriteState writes s atomically to the cluster state file, updating an
// existing .yml file in place or creating cluster.state.yaml otherwise. When
// s has no nodes, WriteState deletes the state file if present.
func (d *Dir) WriteState(s State) error {
	root, err := os.OpenRoot(d.Path)
	if err != nil {
		return err
	}
	defer root.Close()
	rel, exists, err := resolveNoSymlinkRoot(root, d.Path, "cluster.state")
	if err != nil {
		return err
	}
	if len(s.Nodes) == 0 {
		if !exists {
			return nil
		}
		return root.Remove(rel)
	}
	checked, err := checkState(s)
	if err != nil {
		return err
	}
	data, err := marshalState(checked)
	if err != nil {
		return err
	}
	return writeFileInRoot(root, rel, data)
}

// DeleteState removes the cluster state file if present, failing closed on
// symlinks or .yaml/.yml conflicts.
func (d *Dir) DeleteState() error {
	root, err := os.OpenRoot(d.Path)
	if err != nil {
		return err
	}
	defer root.Close()
	rel, exists, err := resolveNoSymlinkRoot(root, d.Path, "cluster.state")
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	return root.Remove(rel)
}

// Nodes returns the provisioned nodes recorded in the cluster state file,
// control plane first, then by name.
func (d *Dir) Nodes() ([]Node, error) {
	s, ok, err := d.State()
	if err != nil || !ok {
		return nil, err
	}
	return s.Nodes, nil
}

// ControlPlane returns the cluster's provisioned control plane node, and false
// if it has none.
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

// Node returns the provisioned node with the given name from the cluster state
// file.
func (d *Dir) Node(name string) (Node, error) {
	if err := CheckName(name); err != nil {
		return Node{}, err
	}
	nodes, err := d.Nodes()
	if err != nil {
		return Node{}, err
	}
	for _, n := range nodes {
		if n.Name == name {
			return n, nil
		}
	}
	return Node{}, fmt.Errorf("the cluster has no node %s", name)
}

func (d *Dir) updateState(mutate func(statePath string, exists bool, s *State) error) error {
	root, err := os.OpenRoot(d.Path)
	if err != nil {
		return err
	}
	defer root.Close()
	rel, exists, err := resolveNoSymlinkRoot(root, d.Path, "cluster.state")
	if err != nil {
		return err
	}
	statePath := filepath.Join(d.Path, rel)
	s := State{Engine: d.Cluster.Engine}
	if exists {
		data, err := readFileNoSymlink(root, d.Path, rel)
		if err != nil {
			return err
		}
		if s, err = parseState(data); err != nil {
			return fmt.Errorf("%s: %w", statePath, err)
		}
	}
	if err := mutate(statePath, exists, &s); err != nil {
		return err
	}
	if len(s.Nodes) == 0 {
		if !exists {
			return nil
		}
		return root.Remove(rel)
	}
	checked, err := checkState(s)
	if err != nil {
		return err
	}
	out, err := marshalState(checked)
	if err != nil {
		return err
	}
	return writeFileInRoot(root, rel, out)
}

// UpdateState reads the current cluster state file (initializing Engine from
// d.Cluster.Engine when absent), invokes mutate, and atomically writes the
// updated state file (or deletes it when no nodes remain).
func (d *Dir) UpdateState(mutate func(s *State) error) error {
	return d.updateState(func(_ string, _ bool, s *State) error {
		return mutate(s)
	})
}

// WriteNode records or updates n in the cluster state file, creating the file
// with d.Cluster.Engine when it does not exist yet.
func (d *Dir) WriteNode(n Node) error {
	if err := checkStateNode(n); err != nil {
		return err
	}
	return d.updateState(func(_ string, _ bool, s *State) error {
		for i := range s.Nodes {
			if s.Nodes[i].Name == n.Name {
				s.Nodes[i] = n
				return nil
			}
		}
		s.Nodes = append(s.Nodes, n)
		return nil
	})
}

// RemoveNode removes name from the cluster state file, deleting the state file
// when the last provisioned node is removed.
func (d *Dir) RemoveNode(name string) error {
	if err := CheckName(name); err != nil {
		return err
	}
	return d.updateState(func(statePath string, exists bool, s *State) error {
		if !exists {
			return &fs.PathError{Op: "remove", Path: statePath, Err: fs.ErrNotExist}
		}
		idx := slices.IndexFunc(s.Nodes, func(n Node) bool { return n.Name == name })
		if idx < 0 {
			return &fs.PathError{Op: "remove", Path: statePath, Err: fs.ErrNotExist}
		}
		s.Nodes = slices.Delete(s.Nodes, idx, idx+1)
		return nil
	})
}
