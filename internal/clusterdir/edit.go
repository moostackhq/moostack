package clusterdir

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/moostackhq/moostack/internal/defaults"
	"github.com/moostackhq/moostack/internal/model"
)

var topLevelOrder = []string{
	"version",
	"ref",
	"engine",
	"domain",
	"acme",
	"nodes",
	"features",
	"storage",
	"components",
}

func topLevelRank(key string) int {
	if i := slices.Index(topLevelOrder, key); i >= 0 {
		return i
	}
	return len(topLevelOrder)
}

func findMapKey(m *yaml.Node, key string) int {
	if m == nil || m.Kind != yaml.MappingNode {
		return -1
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		k := aliased(m.Content[i])
		if k != nil && k.Kind == yaml.ScalarNode && k.Value == key {
			return i
		}
	}
	return -1
}

func cloneYAMLNode(n *yaml.Node) *yaml.Node {
	if n == nil {
		return nil
	}
	cp := *n
	if len(n.Content) > 0 {
		cp.Content = make([]*yaml.Node, len(n.Content))
		for i, ch := range n.Content {
			cp.Content[i] = cloneYAMLNode(ch)
		}
	}
	return &cp
}

func preserveMapLineComment(key, val *yaml.Node) {
	if val == nil {
		return
	}
	if key != nil && val.Kind == yaml.MappingNode && val.Anchor != "" && key.LineComment != "" {
		key.HeadComment = joinComments(key.HeadComment, key.LineComment)
		key.LineComment = ""
	}
	if val.LineComment == "" {
		return
	}
	if key != nil {
		if key.LineComment == "" && val.Anchor == "" {
			key.LineComment = val.LineComment
		} else {
			key.HeadComment = joinComments(key.HeadComment, val.LineComment)
		}
	}
	val.LineComment = ""
}

func resolveEditableMap(key, val *yaml.Node) *yaml.Node {
	if val == nil {
		return &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	}
	if val.Kind == yaml.AliasNode {
		target := aliased(val)
		if target != nil && target.Kind == yaml.MappingNode {
			cp := cloneYAMLNode(target)
			cp.Anchor = ""
			cp.HeadComment = val.HeadComment
			cp.LineComment = ""
			cp.FootComment = val.FootComment
			preserveMapLineComment(key, val)
			cp.Style = 0
			return cp
		}
	}
	if val.Kind == yaml.MappingNode {
		preserveMapLineComment(key, val)
		val.Style = 0
		return val
	}
	preserveMapLineComment(key, val)
	return &yaml.Node{
		Kind:        yaml.MappingNode,
		Tag:         "!!map",
		HeadComment: val.HeadComment,
		FootComment: val.FootComment,
	}
}

func hasMergeKey(m *yaml.Node) bool {
	if m == nil || m.Kind != yaml.MappingNode {
		return false
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		k := aliased(m.Content[i])
		if k != nil && k.Kind == yaml.ScalarNode && (k.Tag == "!!merge" || k.Value == "<<") {
			return true
		}
	}
	return false
}

func joinComments(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "":
		return a
	default:
		return a + "\n" + b
	}
}

func collectFootComment(n *yaml.Node) string {
	if n == nil {
		return ""
	}
	foot := n.FootComment
	if n.Kind == yaml.MappingNode && len(n.Content) >= 2 {
		lastK := n.Content[len(n.Content)-2]
		lastV := n.Content[len(n.Content)-1]
		foot = joinComments(foot, joinComments(lastK.FootComment, collectFootComment(lastV)))
	}
	return foot
}

func deleteMapKey(doc, m *yaml.Node, key string) (bool, string) {
	idx := findMapKey(m, key)
	if idx < 0 {
		return false, ""
	}
	k := m.Content[idx]
	val := m.Content[idx+1]
	head := ""
	if idx == 0 {
		head = k.HeadComment
	}
	foot := joinComments(k.FootComment, collectFootComment(val))
	var orphan string
	switch {
	case idx+2 < len(m.Content):
		carry := joinComments(head, foot)
		if carry != "" {
			m.Content[idx+2].HeadComment = joinComments(carry, m.Content[idx+2].HeadComment)
		}
	case idx == 0:
		orphan = joinComments(head, foot)
	default:
		if foot != "" {
			prevVal := m.Content[idx-1]
			if doc != nil && len(doc.Content) == 1 && m == doc.Content[0] {
				if prevVal.Kind == yaml.ScalarNode {
					prevVal.FootComment = joinComments(prevVal.FootComment, foot)
				} else {
					doc.FootComment = joinComments(doc.FootComment, foot)
				}
			} else if prevVal.Kind == yaml.ScalarNode {
				prevVal.FootComment = joinComments(prevVal.FootComment, foot)
			} else {
				orphan = foot
			}
		}
	}
	m.Content = slices.Delete(m.Content, idx, idx+2)
	return true, orphan
}

func insertTopLevelKey(root *yaml.Node, key string, val *yaml.Node) {
	if root.Style == yaml.FlowStyle {
		root.Style = 0
	}
	rank := topLevelRank(key)
	insertAt := len(root.Content)
	for i := 0; i+1 < len(root.Content); i += 2 {
		k := aliased(root.Content[i])
		if k != nil && k.Kind == yaml.ScalarNode && topLevelRank(k.Value) > rank {
			insertAt = i
			break
		}
	}
	root.Content = slices.Insert(root.Content, insertAt, scalarNode("!!str", key, 0), val)
}

func setScalarInMap(m *yaml.Node, key string, newVal *yaml.Node, topLevel bool) {
	if idx := findMapKey(m, key); idx >= 0 {
		old := m.Content[idx+1]
		newVal.Anchor = old.Anchor
		newVal.HeadComment = old.HeadComment
		newVal.LineComment = old.LineComment
		newVal.FootComment = old.FootComment
		m.Content[idx+1] = newVal
		return
	}
	if topLevel {
		insertTopLevelKey(m, key, newVal)
		return
	}
	if m.Style == yaml.FlowStyle {
		m.Style = 0
	}
	mapAppend(m, key, newVal)
}

func leadingIndent(s string) int {
	n := 0
	for n < len(s) && s[n] == ' ' {
		n++
	}
	return n
}

func keyPreamble(lines []string, k *yaml.Node) (blockStart, blanksBeforeBlock, blanksBeforeKey int) {
	line := k.Line - 1
	if line < 0 || line >= len(lines) {
		return -1, 0, 0
	}
	keyIndent := max(k.Column-1, 0)
	j := line - 1
	for j >= 0 && strings.TrimSpace(lines[j]) == "" {
		blanksBeforeKey++
		j--
	}
	for j >= 0 {
		trimmed := strings.TrimSpace(lines[j])
		if trimmed == "" || (strings.HasPrefix(trimmed, "#") && leadingIndent(lines[j]) <= keyIndent) {
			j--
			continue
		}
		break
	}
	prevContent := j
	blockStart = prevContent + 1
	for blockStart < line && strings.TrimSpace(lines[blockStart]) == "" {
		blockStart++
	}
	blanksBeforeBlock = blockStart - prevContent - 1
	return blockStart, blanksBeforeBlock, blanksBeforeKey
}

type blankCounts struct {
	beforeBlock int
	beforeKey   int
}

func walkBlockMapping(lines []string, m *yaml.Node, prefix string, visit func(path string, blockStart, keyLine int, counts blankCounts)) {
	if m == nil || m.Kind != yaml.MappingNode || m.Style == yaml.FlowStyle {
		return
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		k, v := m.Content[i], m.Content[i+1]
		ak := aliased(k)
		if ak == nil || ak.Kind != yaml.ScalarNode {
			continue
		}
		path := ak.Value
		if prefix != "" {
			path = prefix + "\x00" + ak.Value
		}
		if i > 0 {
			blockStart, beforeBlock, beforeKey := keyPreamble(lines, k)
			visit(path, blockStart, k.Line-1, blankCounts{beforeBlock: beforeBlock, beforeKey: beforeKey})
		}
		if v.Kind == yaml.MappingNode && v.Style != yaml.FlowStyle {
			walkBlockMapping(lines, v, path, visit)
		}
	}
}

func collectBlankLines(lines []string, m *yaml.Node, out map[string]blankCounts) {
	walkBlockMapping(lines, m, "", func(path string, _, _ int, counts blankCounts) {
		if counts.beforeBlock > 0 || counts.beforeKey > 0 {
			out[path] = counts
		}
	})
}

func restoreBlankLines(out []byte, blanks map[string]blankCounts) []byte {
	if len(blanks) == 0 {
		return out
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(out, &doc); err != nil || doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 {
		return out
	}
	lines := strings.Split(string(out), "\n")
	insertAt := map[int]int{}
	walkBlockMapping(lines, doc.Content[0], "", func(path string, blockStart, keyLine int, existing blankCounts) {
		want, ok := blanks[path]
		if !ok {
			return
		}
		if want.beforeBlock > existing.beforeBlock && blockStart > 0 {
			insertAt[blockStart] = max(insertAt[blockStart], want.beforeBlock-existing.beforeBlock)
		}
		if keyLine != blockStart && want.beforeKey > existing.beforeKey && keyLine > 0 {
			insertAt[keyLine] = max(insertAt[keyLine], want.beforeKey-existing.beforeKey)
		}
	})
	if len(insertAt) == 0 {
		return out
	}
	var b strings.Builder
	for i, line := range lines {
		for range insertAt[i] {
			b.WriteByte('\n')
		}
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(line)
	}
	return []byte(b.String())
}

func (d *Dir) patchCluster(mutate func(cur Cluster, doc, root *yaml.Node) error) error {
	root, err := os.OpenRoot(d.Path)
	if err != nil {
		return err
	}
	defer root.Close()
	rel, exists, err := resolveNoSymlinkRoot(root, d.Path, "cluster")
	if err != nil {
		return err
	}
	clusterPath := filepath.Join(d.Path, rel)
	if !exists {
		return &fs.PathError{Op: "open", Path: clusterPath, Err: fs.ErrNotExist}
	}
	data, err := readFileNoSymlink(root, d.Path, rel)
	if err != nil {
		return err
	}
	cur, err := parseCluster(data)
	if err != nil {
		return fmt.Errorf("%s: %w", clusterPath, err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("%s: %w", clusterPath, err)
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return fmt.Errorf("%s: expected a YAML mapping", clusterPath)
	}
	blanks := map[string]blankCounts{}
	collectBlankLines(strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n"), doc.Content[0], blanks)
	if err := mutate(cur, &doc, doc.Content[0]); err != nil {
		return err
	}
	out, err := encodeYAMLNode(&doc)
	if err != nil {
		return err
	}
	updated, err := parseCluster(out)
	if err != nil {
		return err
	}
	if restored := restoreBlankLines(out, blanks); len(restored) != len(out) {
		if restoredCluster, rerr := parseCluster(restored); rerr == nil && restoredCluster.Equal(updated) {
			out = restored
			updated = restoredCluster
		}
	}
	if err := writeFileInRoot(root, rel, out); err != nil {
		return err
	}
	d.Cluster = updated
	return nil
}

// SetDomain makes domain the cluster domain, or removes it if domain is empty,
// patching the cluster file in place while preserving comments and formatting.
func (d *Dir) SetDomain(domain string) error {
	if domain != "" {
		if err := CheckDomain(domain); err != nil {
			return err
		}
	}
	return d.patchCluster(func(_ Cluster, doc, root *yaml.Node) error {
		if domain == "" {
			if _, orphan := deleteMapKey(doc, root, "domain"); orphan != "" {
				doc.FootComment = joinComments(doc.FootComment, orphan)
			}
			return nil
		}
		setScalarInMap(root, "domain", stringNode(domain), true)
		return nil
	})
}

// ValidateDeclaredNode checks whether adding or updating name with n keeps
// the cluster file's nodes section valid.
func (d *Dir) ValidateDeclaredNode(name string, n DeclaredNode) error {
	if err := CheckName(name); err != nil {
		return fmt.Errorf("nodes: %w", err)
	}
	nodes := maps.Clone(d.Cluster.Nodes)
	if nodes == nil {
		nodes = make(map[string]DeclaredNode, 1)
	}
	nodes[name] = n
	return checkDeclaredNodes(nodes)
}

// ValidateRemoveDeclaredNode checks whether removing name from the cluster
// file's nodes section keeps it valid.
func (d *Dir) ValidateRemoveDeclaredNode(name string) error {
	if err := CheckName(name); err != nil {
		return fmt.Errorf("nodes: %w", err)
	}
	if _, ok := d.Cluster.Nodes[name]; !ok {
		return nil
	}
	nodes := maps.Clone(d.Cluster.Nodes)
	delete(nodes, name)
	return checkDeclaredNodes(nodes)
}

// SetDeclaredNode adds or updates name in the cluster file's nodes section
// while preserving comments and formatting on untouched sections.
func (d *Dir) SetDeclaredNode(name string, n DeclaredNode) error {
	if err := CheckName(name); err != nil {
		return err
	}
	return d.patchCluster(func(_ Cluster, doc, root *yaml.Node) error {
		var nodesMap *yaml.Node
		if idx := findMapKey(root, "nodes"); idx >= 0 {
			nodesMap = resolveEditableMap(root.Content[idx], root.Content[idx+1])
			root.Content[idx+1] = nodesMap
		} else {
			nodesMap = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			insertTopLevelKey(root, "nodes", nodesMap)
		}
		if idx := findMapKey(nodesMap, name); idx >= 0 {
			entry := resolveEditableMap(nodesMap.Content[idx], nodesMap.Content[idx+1])
			nodesMap.Content[idx+1] = entry
			merged := hasMergeKey(entry)
			if n.Target != "" {
				setScalarInMap(entry, "target", stringNode(n.Target), false)
			} else if merged {
				setScalarInMap(entry, "target", scalarNode("!!null", "null", 0), false)
			} else {
				deleteMapKey(doc, entry, "target")
			}
			if n.ControlPlane {
				setScalarInMap(entry, "control_plane", boolNode(true), false)
			} else if merged {
				setScalarInMap(entry, "control_plane", boolNode(false), false)
			} else {
				deleteMapKey(doc, entry, "control_plane")
			}
			if n.PrivateAddress.IsValid() {
				setScalarInMap(entry, "private_address", stringNode(n.PrivateAddress.String()), false)
			} else if merged {
				setScalarInMap(entry, "private_address", scalarNode("!!null", "null", 0), false)
			} else {
				deleteMapKey(doc, entry, "private_address")
			}
			return nil
		}
		mapAppend(nodesMap, name, declaredNodeYAML(n))
		return nil
	})
}

// RemoveDeclaredNode removes name from the cluster file's nodes section while
// preserving comments and formatting on untouched sections. If no nodes remain,
// the nodes key is removed.
func (d *Dir) RemoveDeclaredNode(name string) error {
	if err := CheckName(name); err != nil {
		return err
	}
	return d.patchCluster(func(_ Cluster, doc, root *yaml.Node) error {
		idx := findMapKey(root, "nodes")
		if idx < 0 {
			return fmt.Errorf("the cluster file has no node %s", name)
		}
		nodesMap := resolveEditableMap(root.Content[idx], root.Content[idx+1])
		root.Content[idx+1] = nodesMap
		deleted, orphan := deleteMapKey(doc, nodesMap, name)
		if !deleted {
			return fmt.Errorf("the cluster file has no node %s", name)
		}
		if len(nodesMap.Content) == 0 {
			if orphan != "" {
				nodesMap.FootComment = joinComments(nodesMap.FootComment, orphan)
			}
			if _, rootOrphan := deleteMapKey(doc, root, "nodes"); rootOrphan != "" {
				doc.FootComment = joinComments(doc.FootComment, rootOrphan)
			}
		} else if orphan != "" {
			if idx+2 < len(root.Content) {
				root.Content[idx+2].HeadComment = joinComments(orphan, root.Content[idx+2].HeadComment)
			} else {
				doc.FootComment = joinComments(doc.FootComment, orphan)
			}
		}
		return nil
	})
}

func storageMapInRoot(root *yaml.Node) (*yaml.Node, int) {
	if idx := findMapKey(root, "storage"); idx >= 0 {
		sm := resolveEditableMap(root.Content[idx], root.Content[idx+1])
		root.Content[idx+1] = sm
		return sm, idx
	}
	sm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	insertTopLevelKey(root, "storage", sm)
	return sm, findMapKey(root, "storage")
}

func cleanupEmptyStorage(doc, root, sm *yaml.Node, idx int, orphan string) {
	if len(sm.Content) == 0 {
		if orphan != "" {
			sm.FootComment = joinComments(sm.FootComment, orphan)
		}
		if _, rootOrphan := deleteMapKey(doc, root, "storage"); rootOrphan != "" {
			doc.FootComment = joinComments(doc.FootComment, rootOrphan)
		}
		return
	}
	if orphan != "" {
		if idx+2 < len(root.Content) {
			root.Content[idx+2].HeadComment = joinComments(orphan, root.Content[idx+2].HeadComment)
		} else {
			doc.FootComment = joinComments(doc.FootComment, orphan)
		}
	}
}

// StorageProviderEdit describes the desired fields for one storage provider
// written by SetStorageProvider.
type StorageProviderEdit struct {
	// Version, when non-nil, sets storage.providers.<provider>.version
	// (or removes it when pointing to an empty string). When nil, any
	// existing version pin in cluster.yaml is preserved.
	Version *string
	// Credentials maps credential names to ${secrets.<NAME>} references.
	Credentials map[string]string
	// ProviderOptions maps provider-level option names to desired values.
	// Empty values and values equal to the option's spec default are omitted.
	ProviderOptions map[string]string
	// BackendOptions maps backend-level option names to desired values when
	// the provider uses single-backend shorthand. Empty values and values
	// equal to the option's spec default are omitted.
	BackendOptions map[string]string
	// Backends, when non-nil, sets explicit named backends under
	// storage.providers.<provider>.backends. When nil, any existing explicit
	// backends block is preserved untouched.
	Backends map[string]map[string]string
}

func expandMergeKeyInMap(m *yaml.Node) {
	if m == nil || m.Kind != yaml.MappingNode || !hasMergeKey(m) {
		return
	}
	explicit := map[string]struct{}{}
	for i := 0; i+1 < len(m.Content); i += 2 {
		k := aliased(m.Content[i])
		if k != nil && k.Kind == yaml.ScalarNode && k.Tag != "!!merge" && k.Value != "<<" {
			explicit[k.Value] = struct{}{}
		}
	}
	var merged []*yaml.Node
	seen := map[*yaml.Node]struct{}{m: {}}
	var addFrom func(src *yaml.Node)
	addFrom = func(src *yaml.Node) {
		s := aliased(src)
		if s == nil || s.Kind != yaml.MappingNode {
			return
		}
		if _, ok := seen[s]; ok {
			return
		}
		seen[s] = struct{}{}
		for i := 0; i+1 < len(s.Content); i += 2 {
			k := aliased(s.Content[i])
			if k == nil || k.Kind != yaml.ScalarNode || k.Tag == "!!merge" || k.Value == "<<" {
				continue
			}
			if _, ok := explicit[k.Value]; ok {
				continue
			}
			explicit[k.Value] = struct{}{}
			merged = append(merged, cloneYAMLNode(s.Content[i]), cloneYAMLNode(s.Content[i+1]))
		}
		for i := 0; i+1 < len(s.Content); i += 2 {
			k := aliased(s.Content[i])
			if k != nil && k.Kind == yaml.ScalarNode && (k.Tag == "!!merge" || k.Value == "<<") {
				mv := aliased(s.Content[i+1])
				if mv != nil {
					switch mv.Kind {
					case yaml.MappingNode:
						addFrom(mv)
					case yaml.SequenceNode:
						for _, item := range mv.Content {
							addFrom(item)
						}
					}
				}
			}
		}
	}
	var kept []*yaml.Node
	for i := 0; i+1 < len(m.Content); i += 2 {
		k := aliased(m.Content[i])
		if k != nil && k.Kind == yaml.ScalarNode && (k.Tag == "!!merge" || k.Value == "<<") {
			mv := aliased(m.Content[i+1])
			if mv != nil {
				switch mv.Kind {
				case yaml.MappingNode:
					addFrom(mv)
				case yaml.SequenceNode:
					for _, item := range mv.Content {
						addFrom(item)
					}
				}
			}
			continue
		}
		kept = append(kept, m.Content[i], m.Content[i+1])
	}
	m.Style = 0
	m.Content = append(merged, kept...)
}

func propagateOrphanInParent(doc, parent *yaml.Node, keyIdx int, orphan string) {
	if orphan == "" {
		return
	}
	if keyIdx+2 < len(parent.Content) {
		parent.Content[keyIdx+2].HeadComment = joinComments(orphan, parent.Content[keyIdx+2].HeadComment)
		return
	}
	if doc != nil && len(doc.Content) == 1 && parent == doc.Content[0] {
		doc.FootComment = joinComments(doc.FootComment, orphan)
		return
	}
	parent.FootComment = joinComments(parent.FootComment, orphan)
}

func setStorageDefaultInMap(doc, root, sm *yaml.Node, storageIdx int, backend string) {
	if backend == "" {
		return
	}
	if backend == builtinLocalStorage {
		if hasMergeKey(sm) {
			setScalarInMap(sm, "default", stringNode(builtinLocalStorage), false)
			return
		}
		if deleted, orphan := deleteMapKey(doc, sm, "default"); deleted {
			cleanupEmptyStorage(doc, root, sm, storageIdx, orphan)
		}
		return
	}
	if idx := findMapKey(sm, "default"); idx >= 0 {
		setScalarInMap(sm, "default", stringNode(backend), false)
		return
	}
	if sm.Style == yaml.FlowStyle {
		sm.Style = 0
	}
	sm.Content = slices.Insert(sm.Content, 0, scalarNode("!!str", "default", 0), stringNode(backend))
}

func cleanupEmptyProviders(doc, root, sm *yaml.Node, storageIdx int, pm *yaml.Node, provIdx int, orphan string) {
	if len(pm.Content) > 0 {
		propagateOrphanInParent(doc, sm, provIdx, orphan)
		return
	}
	if orphan != "" {
		pm.FootComment = joinComments(pm.FootComment, orphan)
	}
	_, smOrphan := deleteMapKey(doc, sm, "providers")
	if !hasMergeKey(sm) && len(sm.Content) == 2 {
		k := aliased(sm.Content[0])
		v := aliased(sm.Content[1])
		if k != nil && k.Kind == yaml.ScalarNode && k.Value == "default" &&
			v != nil && v.Kind == yaml.ScalarNode && v.Value == builtinLocalStorage {
			_, defOrphan := deleteMapKey(doc, sm, "default")
			smOrphan = joinComments(smOrphan, defOrphan)
		}
	}
	cleanupEmptyStorage(doc, root, sm, storageIdx, smOrphan)
}

func normalizeEditOptions(scope string, raw map[string]string, specs []model.StorageOptionSpec) (map[string]string, error) {
	byName := make(map[string]model.StorageOptionSpec, len(specs))
	for _, opt := range specs {
		byName[opt.Name] = opt
	}
	out := map[string]string{}
	for _, k := range slices.Sorted(maps.Keys(raw)) {
		opt, ok := byName[k]
		if !ok {
			return nil, fmt.Errorf("%s: unknown option %q", scope, k)
		}
		v := raw[k]
		if v == "" {
			continue
		}
		if err := validateOptionValue(scope, opt, v); err != nil {
			return nil, err
		}
		if opt.Kind == model.StorageOptionPEM {
			ca, err := ParseACMECA(v)
			if err != nil {
				return nil, fmt.Errorf("%s: %s: %w", scope, k, err)
			}
			v = ca
		}
		out[k] = v
	}
	return out, nil
}

func setOrDeleteOption(doc, m *yaml.Node, opt model.StorageOptionSpec, val string, merged bool) {
	if val != "" && val != opt.Default {
		setScalarInMap(m, opt.Name, stringNode(val), false)
		return
	}
	if merged {
		if opt.Default != "" {
			setScalarInMap(m, opt.Name, stringNode(opt.Default), false)
		} else {
			setScalarInMap(m, opt.Name, scalarNode("!!null", "null", 0), false)
		}
		return
	}
	if _, orphan := deleteMapKey(doc, m, opt.Name); orphan != "" {
		m.FootComment = joinComments(m.FootComment, orphan)
	}
}

func buildBackendOptionsNode(opts map[string]string, specs []model.StorageOptionSpec) *yaml.Node {
	m := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	for _, opt := range specs {
		if v := opts[opt.Name]; v != "" && v != opt.Default {
			mapAppend(m, opt.Name, stringNode(v))
		}
	}
	return m
}

// SetStorageProvider configures or updates storage.providers.<provider> in
// cluster.yaml while preserving comments, blank lines, and sibling sections.
// Option values equal to their spec default are omitted. When defaultBackend is
// non-empty, storage.default is updated to defaultBackend.
func (d *Dir) SetStorageProvider(provider string, edit StorageProviderEdit, spec model.StorageProviderSpec, defaultBackend string) error {
	if provider == builtinLocalStorage {
		return fmt.Errorf("storage: providers: %q is reserved for built-in local storage", builtinLocalStorage)
	}
	if err := CheckName(provider); err != nil {
		return fmt.Errorf("storage: providers: %w", err)
	}
	if spec.BuiltIn || spec.Name != provider {
		return fmt.Errorf("storage: providers: spec %q does not match provider %q", spec.Name, provider)
	}
	scope := fmt.Sprintf("storage: providers: %s", provider)

	credSpecs := make(map[string]model.StorageCredentialSpec, len(spec.Credentials))
	for _, c := range spec.Credentials {
		credSpecs[c.Name] = c
	}
	normCreds := map[string]string{}
	for _, k := range slices.Sorted(maps.Keys(edit.Credentials)) {
		if _, ok := credSpecs[k]; !ok {
			return fmt.Errorf("%s: unknown credential %q", scope, k)
		}
		v := edit.Credentials[k]
		if v == "" {
			continue
		}
		tpl, err := ParseTemplate(v)
		if err != nil {
			return fmt.Errorf("%s: %s: must be a single ${secrets.<NAME>} reference; raw credentials are not allowed in cluster.yaml", scope, k)
		}
		if _, ok := tpl.IsSingleSecretRef(); !ok {
			return fmt.Errorf("%s: %s: must be a single ${secrets.<NAME>} reference; raw credentials are not allowed in cluster.yaml", scope, k)
		}
		normCreds[k] = v
	}

	normProvOpts, err := normalizeEditOptions(scope, edit.ProviderOptions, spec.ProviderOptions)
	if err != nil {
		return err
	}
	normBackOpts, err := normalizeEditOptions(scope, edit.BackendOptions, spec.BackendOptions)
	if err != nil {
		return err
	}

	var normBackends map[string]map[string]string
	if edit.Backends != nil {
		if len(edit.Backends) == 0 {
			return fmt.Errorf("%s: backends: must not be empty", scope)
		}
		if len(normBackOpts) > 0 {
			return fmt.Errorf("%s: backend options cannot be set at provider root when backends is present", scope)
		}
		normBackends = make(map[string]map[string]string, len(edit.Backends))
		for _, bn := range slices.Sorted(maps.Keys(edit.Backends)) {
			if bn == builtinLocalStorage {
				return fmt.Errorf("%s: backends: %q is reserved for built-in local storage", scope, builtinLocalStorage)
			}
			if err := CheckName(bn); err != nil {
				return fmt.Errorf("%s: backends: %w", scope, err)
			}
			bScope := fmt.Sprintf("%s: backends: %s", scope, bn)
			bOpts, err := normalizeEditOptions(bScope, edit.Backends[bn], spec.BackendOptions)
			if err != nil {
				return err
			}
			trimmed := make(map[string]string, len(bOpts))
			for _, opt := range spec.BackendOptions {
				if v := bOpts[opt.Name]; v != "" && v != opt.Default {
					trimmed[opt.Name] = v
				}
			}
			normBackends[bn] = trimmed
		}
	}

	if edit.Version != nil && *edit.Version != "" {
		if !spec.Versioned {
			return fmt.Errorf("%s: version is not supported by provider %s", scope, provider)
		}
		if !defaults.IsValidVersion(*edit.Version) {
			return fmt.Errorf("%s: version: %q is not a valid version", scope, clipVersionForError(*edit.Version))
		}
	}

	return d.patchCluster(func(cur Cluster, doc, root *yaml.Node) error {
		curProv := cur.Storage.Providers[provider]
		if edit.Backends == nil && len(curProv.Backends) > 0 && len(normBackOpts) > 0 {
			return fmt.Errorf("%s: backend options cannot be set at provider root when backends is present", scope)
		}

		version := curProv.Version
		if edit.Version != nil {
			version = *edit.Version
		}
		values := map[string]string{}
		for k, v := range normCreds {
			values[k] = v
		}
		for _, opt := range spec.ProviderOptions {
			if v := normProvOpts[opt.Name]; v != "" && v != opt.Default {
				values[opt.Name] = v
			}
		}
		var backends map[string]map[string]string
		switch {
		case normBackends != nil:
			backends = normBackends
		case len(curProv.Backends) > 0:
			backends = curProv.Backends
		default:
			for _, opt := range spec.BackendOptions {
				if v := normBackOpts[opt.Name]; v != "" && v != opt.Default {
					values[opt.Name] = v
				}
			}
		}

		nextProv := StorageProviderConfig{
			Version:  version,
			Values:   values,
			Backends: backends,
		}
		if err := validateProviderWithSpec(provider, nextProv, spec); err != nil {
			return err
		}
		projected := cur.Storage.Clone()
		if projected.Providers == nil {
			projected.Providers = map[string]StorageProviderConfig{}
		}
		projected.Providers[provider] = nextProv
		if defaultBackend != "" {
			projected.Default = defaultBackend
		}
		if _, err := checkStorage(projected); err != nil {
			return err
		}

		sm, storageIdx := storageMapInRoot(root)
		if hasMergeKey(sm) && findMapKey(sm, "providers") < 0 {
			expandMergeKeyInMap(sm)
		}
		var pm *yaml.Node
		if idx := findMapKey(sm, "providers"); idx >= 0 {
			pm = resolveEditableMap(sm.Content[idx], sm.Content[idx+1])
			sm.Content[idx+1] = pm
		} else {
			pm = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			mapAppend(sm, "providers", pm)
		}
		if hasMergeKey(pm) && findMapKey(pm, provider) < 0 {
			expandMergeKeyInMap(pm)
		}
		var provMap *yaml.Node
		if idx := findMapKey(pm, provider); idx >= 0 {
			provMap = resolveEditableMap(pm.Content[idx], pm.Content[idx+1])
			pm.Content[idx+1] = provMap
		} else {
			provMap = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			mapAppend(pm, provider, provMap)
		}

		merged := hasMergeKey(provMap)
		if edit.Version != nil {
			if *edit.Version != "" {
				if findMapKey(provMap, "version") >= 0 {
					setScalarInMap(provMap, "version", stringNode(*edit.Version), false)
				} else {
					if provMap.Style == yaml.FlowStyle {
						provMap.Style = 0
					}
					provMap.Content = slices.Insert(provMap.Content, 0, scalarNode("!!str", "version", 0), stringNode(*edit.Version))
				}
			} else if merged {
				setScalarInMap(provMap, "version", scalarNode("!!null", "null", 0), false)
			} else if _, orphan := deleteMapKey(doc, provMap, "version"); orphan != "" {
				provMap.FootComment = joinComments(provMap.FootComment, orphan)
			}
		}

		for _, c := range spec.Credentials {
			if v := normCreds[c.Name]; v != "" {
				setScalarInMap(provMap, c.Name, stringNode(v), false)
			} else if merged {
				setScalarInMap(provMap, c.Name, scalarNode("!!null", "null", 0), false)
			} else if _, orphan := deleteMapKey(doc, provMap, c.Name); orphan != "" {
				provMap.FootComment = joinComments(provMap.FootComment, orphan)
			}
		}
		for _, opt := range spec.ProviderOptions {
			setOrDeleteOption(doc, provMap, opt, normProvOpts[opt.Name], merged)
		}

		switch {
		case normBackends != nil:
			if merged {
				expandMergeKeyInMap(provMap)
			}
			for _, opt := range spec.BackendOptions {
				if _, orphan := deleteMapKey(doc, provMap, opt.Name); orphan != "" {
					provMap.FootComment = joinComments(provMap.FootComment, orphan)
				}
			}
			bm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			for _, bn := range slices.Sorted(maps.Keys(normBackends)) {
				mapAppend(bm, bn, buildBackendOptionsNode(normBackends[bn], spec.BackendOptions))
			}
			if idx := findMapKey(provMap, "backends"); idx >= 0 {
				old := provMap.Content[idx+1]
				bm.HeadComment = old.HeadComment
				bm.FootComment = old.FootComment
				provMap.Content[idx+1] = bm
			} else {
				mapAppend(provMap, "backends", bm)
			}
		case len(curProv.Backends) == 0:
			for _, opt := range spec.BackendOptions {
				setOrDeleteOption(doc, provMap, opt, normBackOpts[opt.Name], merged)
			}
		}

		if defaultBackend != "" {
			setStorageDefaultInMap(doc, root, sm, storageIdx, defaultBackend)
		}
		return nil
	})
}

// SetStorageBackend adds or updates a storage backend under an already
// configured provider in cluster.yaml. Adding a second backend to a provider
// using single-backend shorthand expands that provider cleanly into explicit
// backends:, preserving the existing backend under the provider's name.
func (d *Dir) SetStorageBackend(provider, backend string, opts map[string]string, spec model.StorageProviderSpec, makeDefault bool) error {
	if provider == builtinLocalStorage {
		return fmt.Errorf("storage: providers: %q is reserved for built-in local storage", builtinLocalStorage)
	}
	if err := CheckName(provider); err != nil {
		return fmt.Errorf("storage: providers: %w", err)
	}
	if backend == builtinLocalStorage {
		return fmt.Errorf("storage: backends: %q is reserved for built-in local storage", builtinLocalStorage)
	}
	if err := CheckName(backend); err != nil {
		return fmt.Errorf("storage: backends: %w", err)
	}
	if spec.BuiltIn || spec.Name != provider {
		return fmt.Errorf("storage: providers: spec %q does not match provider %q", spec.Name, provider)
	}
	bScope := fmt.Sprintf("storage: providers: %s: backends: %s", provider, backend)
	normOpts, err := normalizeEditOptions(bScope, opts, spec.BackendOptions)
	if err != nil {
		return err
	}
	trimmedOpts := make(map[string]string, len(normOpts))
	for _, opt := range spec.BackendOptions {
		if v := normOpts[opt.Name]; v != "" && v != opt.Default {
			trimmedOpts[opt.Name] = v
		}
	}

	return d.patchCluster(func(cur Cluster, doc, root *yaml.Node) error {
		curProv, exists := cur.Storage.Providers[provider]
		if !exists {
			return fmt.Errorf("the cluster file has no %s storage provider", provider)
		}
		if owner, ok := cur.Storage.BackendProvider(backend); ok && owner != provider {
			return fmt.Errorf("storage: backend %q is already declared by %s", backend, owner)
		}

		backOptNames := make(map[string]model.StorageOptionSpec, len(spec.BackendOptions))
		for _, opt := range spec.BackendOptions {
			backOptNames[opt.Name] = opt
		}

		nextProv := curProv.Clone()
		expanding := false
		switch {
		case len(curProv.Backends) == 0 && backend == provider:
			if nextProv.Values == nil {
				nextProv.Values = map[string]string{}
			}
			for _, opt := range spec.BackendOptions {
				if v := trimmedOpts[opt.Name]; v != "" {
					nextProv.Values[opt.Name] = v
				} else {
					delete(nextProv.Values, opt.Name)
				}
			}
		case len(curProv.Backends) == 0 && backend != provider:
			expanding = true
			origOpts := map[string]string{}
			for _, opt := range spec.BackendOptions {
				if v := nextProv.Values[opt.Name]; v != "" && v != opt.Default {
					origOpts[opt.Name] = v
				}
				delete(nextProv.Values, opt.Name)
			}
			nextProv.Backends = map[string]map[string]string{
				provider: origOpts,
				backend:  trimmedOpts,
			}
		default:
			nextProv.Backends[backend] = trimmedOpts
		}

		if err := validateProviderWithSpec(provider, nextProv, spec); err != nil {
			return err
		}
		projected := cur.Storage.Clone()
		projected.Providers[provider] = nextProv
		if makeDefault {
			projected.Default = backend
		}
		if _, err := checkStorage(projected); err != nil {
			return err
		}

		sm, storageIdx := storageMapInRoot(root)
		if hasMergeKey(sm) && findMapKey(sm, "providers") < 0 {
			expandMergeKeyInMap(sm)
		}
		provIdx := findMapKey(sm, "providers")
		if provIdx < 0 {
			return fmt.Errorf("the cluster file has no %s storage provider", provider)
		}
		pm := resolveEditableMap(sm.Content[provIdx], sm.Content[provIdx+1])
		sm.Content[provIdx+1] = pm
		if hasMergeKey(pm) && findMapKey(pm, provider) < 0 {
			expandMergeKeyInMap(pm)
		}
		pIdx := findMapKey(pm, provider)
		if pIdx < 0 {
			return fmt.Errorf("the cluster file has no %s storage provider", provider)
		}
		provMap := resolveEditableMap(pm.Content[pIdx], pm.Content[pIdx+1])
		pm.Content[pIdx+1] = provMap

		switch {
		case len(curProv.Backends) == 0 && !expanding:
			merged := hasMergeKey(provMap)
			for _, opt := range spec.BackendOptions {
				setOrDeleteOption(doc, provMap, opt, normOpts[opt.Name], merged)
			}
		case expanding:
			if hasMergeKey(provMap) {
				expandMergeKeyInMap(provMap)
			}
			origNode := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			for _, opt := range spec.BackendOptions {
				if idx := findMapKey(provMap, opt.Name); idx >= 0 {
					kNode := provMap.Content[idx]
					vNode := provMap.Content[idx+1]
					av := aliased(vNode)
					keep := av != nil && av.Kind == yaml.ScalarNode && av.Value != "" && av.Value != opt.Default
					if keep {
						origNode.Content = append(origNode.Content, cloneYAMLNode(kNode), cloneYAMLNode(vNode))
					}
					if _, orphan := deleteMapKey(doc, provMap, opt.Name); orphan != "" {
						provMap.FootComment = joinComments(provMap.FootComment, orphan)
					}
				}
			}
			bm := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			mapAppend(bm, provider, origNode)
			mapAppend(bm, backend, buildBackendOptionsNode(trimmedOpts, spec.BackendOptions))
			mapAppend(provMap, "backends", bm)
		default:
			if hasMergeKey(provMap) && findMapKey(provMap, "backends") < 0 {
				expandMergeKeyInMap(provMap)
			}
			bIdx := findMapKey(provMap, "backends")
			if bIdx < 0 {
				return fmt.Errorf("storage provider %s has no backends mapping", provider)
			}
			bm := resolveEditableMap(provMap.Content[bIdx], provMap.Content[bIdx+1])
			provMap.Content[bIdx+1] = bm
			if hasMergeKey(bm) && findMapKey(bm, backend) < 0 {
				expandMergeKeyInMap(bm)
			}
			if idx := findMapKey(bm, backend); idx >= 0 {
				entry := resolveEditableMap(bm.Content[idx], bm.Content[idx+1])
				bm.Content[idx+1] = entry
				merged := hasMergeKey(entry)
				for _, opt := range spec.BackendOptions {
					setOrDeleteOption(doc, entry, opt, normOpts[opt.Name], merged)
				}
			} else {
				mapAppend(bm, backend, buildBackendOptionsNode(trimmedOpts, spec.BackendOptions))
			}
		}

		if makeDefault {
			setStorageDefaultInMap(doc, root, sm, storageIdx, backend)
		}
		return nil
	})
}

// RemoveStorageBackend removes backend from storage.providers.<provider>.backends
// while preserving sibling backends and comments. It refuses to remove "local",
// the default backend, or the last remaining backend of a provider.
func (d *Dir) RemoveStorageBackend(provider, backend string) error {
	if provider == builtinLocalStorage {
		return errors.New("storage: cannot remove built-in local storage")
	}
	if err := CheckName(provider); err != nil {
		return fmt.Errorf("storage: providers: %w", err)
	}
	if backend == builtinLocalStorage {
		return errors.New("storage: cannot remove built-in local storage")
	}
	if err := CheckName(backend); err != nil {
		return fmt.Errorf("storage: backends: %w", err)
	}
	return d.patchCluster(func(cur Cluster, doc, root *yaml.Node) error {
		curProv, exists := cur.Storage.Providers[provider]
		if !exists {
			return fmt.Errorf("the cluster file has no %s storage provider", provider)
		}
		if cur.Storage.EffectiveDefault() == backend {
			return fmt.Errorf("storage: cannot remove backend %s while it is the default backend; set default to another backend first", backend)
		}
		if len(curProv.Backends) == 0 {
			if backend != provider {
				return fmt.Errorf("storage provider %s has no backend %s", provider, backend)
			}
			return fmt.Errorf("storage: cannot remove the last backend %s of provider %s; remove the provider instead", backend, provider)
		}
		if _, ok := curProv.Backends[backend]; !ok {
			return fmt.Errorf("storage provider %s has no backend %s", provider, backend)
		}
		if len(curProv.Backends) == 1 {
			return fmt.Errorf("storage: cannot remove the last backend %s of provider %s; remove the provider instead", backend, provider)
		}

		storageIdx := findMapKey(root, "storage")
		if storageIdx < 0 {
			return fmt.Errorf("the cluster file has no %s storage provider", provider)
		}
		sm := resolveEditableMap(root.Content[storageIdx], root.Content[storageIdx+1])
		root.Content[storageIdx+1] = sm
		if hasMergeKey(sm) && findMapKey(sm, "providers") < 0 {
			expandMergeKeyInMap(sm)
		}
		provIdx := findMapKey(sm, "providers")
		if provIdx < 0 {
			return fmt.Errorf("the cluster file has no %s storage provider", provider)
		}
		pm := resolveEditableMap(sm.Content[provIdx], sm.Content[provIdx+1])
		sm.Content[provIdx+1] = pm
		if hasMergeKey(pm) && findMapKey(pm, provider) < 0 {
			expandMergeKeyInMap(pm)
		}
		pIdx := findMapKey(pm, provider)
		if pIdx < 0 {
			return fmt.Errorf("the cluster file has no %s storage provider", provider)
		}
		provMap := resolveEditableMap(pm.Content[pIdx], pm.Content[pIdx+1])
		pm.Content[pIdx+1] = provMap
		if hasMergeKey(provMap) && findMapKey(provMap, "backends") < 0 {
			expandMergeKeyInMap(provMap)
		}
		bIdx := findMapKey(provMap, "backends")
		if bIdx < 0 {
			return fmt.Errorf("storage provider %s has no backend %s", provider, backend)
		}
		bm := resolveEditableMap(provMap.Content[bIdx], provMap.Content[bIdx+1])
		provMap.Content[bIdx+1] = bm
		if hasMergeKey(bm) {
			expandMergeKeyInMap(bm)
		}
		deleted, orphan := deleteMapKey(doc, bm, backend)
		if !deleted {
			return fmt.Errorf("storage provider %s has no backend %s", provider, backend)
		}
		propagateOrphanInParent(doc, provMap, bIdx, orphan)
		return nil
	})
}

// RemoveStorageProvider removes provider from storage.providers in cluster.yaml
// while preserving comments, blank lines, and sibling providers. Empty
// providers: and storage: blocks are removed when only default local remains.
func (d *Dir) RemoveStorageProvider(provider string) error {
	if provider == builtinLocalStorage {
		return errors.New("storage: cannot remove built-in local storage")
	}
	if err := CheckName(provider); err != nil {
		return fmt.Errorf("storage: providers: %w", err)
	}
	return d.patchCluster(func(cur Cluster, doc, root *yaml.Node) error {
		if _, exists := cur.Storage.Providers[provider]; !exists {
			return fmt.Errorf("the cluster file has no %s storage provider", provider)
		}
		def := cur.Storage.EffectiveDefault()
		if owner, ok := cur.Storage.BackendProvider(def); ok && owner == provider {
			return fmt.Errorf("storage: cannot remove %s while its backend %s is the default backend; set default to another backend first", provider, def)
		}
		storageIdx := findMapKey(root, "storage")
		if storageIdx < 0 {
			return fmt.Errorf("the cluster file has no %s storage provider", provider)
		}
		sm := resolveEditableMap(root.Content[storageIdx], root.Content[storageIdx+1])
		root.Content[storageIdx+1] = sm
		if hasMergeKey(sm) {
			expandMergeKeyInMap(sm)
		}
		provIdx := findMapKey(sm, "providers")
		if provIdx < 0 {
			return fmt.Errorf("the cluster file has no %s storage provider", provider)
		}
		pm := resolveEditableMap(sm.Content[provIdx], sm.Content[provIdx+1])
		sm.Content[provIdx+1] = pm
		if hasMergeKey(pm) {
			expandMergeKeyInMap(pm)
		}
		deleted, orphan := deleteMapKey(doc, pm, provider)
		if !deleted {
			return fmt.Errorf("the cluster file has no %s storage provider", provider)
		}
		cleanupEmptyProviders(doc, root, sm, storageIdx, pm, provIdx, orphan)
		return nil
	})
}

// SetStorageDefault changes storage.default in cluster.yaml while preserving
// comments and formatting on untouched sections.
func (d *Dir) SetStorageDefault(backend string) error {
	if backend == "" {
		return fmt.Errorf("storage: default: must not be empty")
	}
	return d.patchCluster(func(cur Cluster, doc, root *yaml.Node) error {
		next := cur.Storage
		next.Default = backend
		if _, err := checkStorage(next); err != nil {
			return err
		}
		if backend == builtinLocalStorage {
			idx := findMapKey(root, "storage")
			if idx < 0 {
				return nil
			}
			raw := aliased(root.Content[idx+1])
			if raw == nil || raw.Kind != yaml.MappingNode || (!hasMergeKey(raw) && findMapKey(raw, "default") < 0) {
				return nil
			}
			sm := resolveEditableMap(root.Content[idx], root.Content[idx+1])
			root.Content[idx+1] = sm
			setStorageDefaultInMap(doc, root, sm, idx, builtinLocalStorage)
			return nil
		}
		sm, idx := storageMapInRoot(root)
		setStorageDefaultInMap(doc, root, sm, idx, backend)
		return nil
	})
}
