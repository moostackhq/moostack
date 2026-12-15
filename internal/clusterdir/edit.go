package clusterdir

import (
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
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

func (d *Dir) patchCluster(mutate func(doc, root *yaml.Node) error) error {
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
	if _, err := parseCluster(data); err != nil {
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
	if err := mutate(&doc, doc.Content[0]); err != nil {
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
	return d.patchCluster(func(doc, root *yaml.Node) error {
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
	return d.patchCluster(func(doc, root *yaml.Node) error {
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
			setScalarInMap(entry, "target", stringNode(n.Target), false)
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
	return d.patchCluster(func(doc, root *yaml.Node) error {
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
