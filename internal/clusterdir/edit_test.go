package clusterdir_test

import (
	"errors"
	"io/fs"
	mathrand "math/rand/v2"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
)

func TestCommentPreservingYAMLNodeEdits(t *testing.T) {
	initial := `# Top-level cluster comment
version: "1.0"
ref: acme/prod

# Engine pinned for production
engine:
  type: k3s # engine comment
  version: v1.37.2+k3s1

# ACME settings comment
acme:
  email: ops@example.com # email comment

# Optional features
features:
  metrics_server: true # keep enabled
`
	dir := t.TempDir()
	clusterPath := filepath.Join(dir, "cluster.yaml")
	if err := os.WriteFile(clusterPath, []byte(initial), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := d.SetDomain("prod.example.com"); err != nil {
		t.Fatalf("SetDomain: %v", err)
	}
	if err := d.SetDeclaredNode("node1", clusterdir.DeclaredNode{
		Target:       "root@203.0.113.10",
		ControlPlane: true,
	}); err != nil {
		t.Fatalf("SetDeclaredNode(node1): %v", err)
	}
	if err := d.SetDeclaredNode("node2", clusterdir.DeclaredNode{
		Target:         "root@203.0.113.11",
		PrivateAddress: netip.MustParseAddr("10.0.0.11"),
	}); err != nil {
		t.Fatalf("SetDeclaredNode(node2): %v", err)
	}

	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, want := range []string{
		"# Top-level cluster comment",
		`version: "1.0"`,
		"# Engine pinned for production",
		"# engine comment",
		"domain: prod.example.com",
		"# ACME settings comment",
		"# email comment",
		"nodes:",
		"node1:",
		"target: root@203.0.113.10",
		"control_plane: true",
		"node2:",
		"target: root@203.0.113.11",
		"private_address: 10.0.0.11",
		"# Optional features",
		"# keep enabled",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("after edits, cluster.yaml lost %q:\n%s", want, text)
		}
	}

	idxEngine := strings.Index(text, "engine:")
	idxDomain := strings.Index(text, "domain:")
	idxACME := strings.Index(text, "acme:")
	idxNodes := strings.Index(text, "nodes:")
	idxFeatures := strings.Index(text, "features:")
	if !(idxEngine < idxDomain && idxDomain < idxACME && idxACME < idxNodes && idxNodes < idxFeatures) {
		t.Errorf("section order broken:\n%s", text)
	}
	if !strings.Contains(text, "ref: acme/prod\n\n# Engine pinned for production\n") {
		t.Errorf("blank line before engine comment was lost:\n%s", text)
	}
	if !strings.Contains(text, "domain: prod.example.com\n\n# ACME settings comment\n") {
		t.Errorf("blank line before acme comment was lost:\n%s", text)
	}
	if !strings.Contains(text, "private_address: 10.0.0.11\n\n# Optional features\n") {
		t.Errorf("blank line before features comment was lost:\n%s", text)
	}

	if err := d.RemoveDeclaredNode("node2"); err != nil {
		t.Fatalf("RemoveDeclaredNode(node2): %v", err)
	}
	if err := d.SetDomain("next.example.com"); err != nil {
		t.Fatalf("SetDomain(next): %v", err)
	}
	if err := d.SetDomain(""); err != nil {
		t.Fatalf("SetDomain(clear): %v", err)
	}
	if err := d.RemoveDeclaredNode("node1"); err != nil {
		t.Fatalf("RemoveDeclaredNode(node1): %v", err)
	}

	afterRaw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	afterText := string(afterRaw)
	for _, keep := range []string{
		"# Top-level cluster comment",
		`version: "1.0"`,
		"# Engine pinned for production",
		"# engine comment",
		"# ACME settings comment",
		"# email comment",
		"# Optional features",
		"# keep enabled",
	} {
		if !strings.Contains(afterText, keep) {
			t.Errorf("after removals, cluster.yaml lost comment %q:\n%s", keep, afterText)
		}
	}
	for _, gone := range []string{"domain:", "nodes:", "node1:", "node2:"} {
		if strings.Contains(afterText, gone) {
			t.Errorf("after removals, cluster.yaml still has %q:\n%s", gone, afterText)
		}
	}
	if afterText != initial {
		t.Errorf("after adding and removing domain/nodes, cluster.yaml drifted from initial:\ngot:\n%s\nwant:\n%s", afterText, initial)
	}

	reopened, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatalf("reopen after edits: %v", err)
	}
	if !reopened.Cluster.Equal(d.Cluster) {
		t.Errorf("reopened Cluster = %+v, want %+v", reopened.Cluster, d.Cluster)
	}
}

func TestCommentPreservingEditsPreserveCustomKeyOrderAndNodeComments(t *testing.T) {
	initial := `features:
  metrics_server: true # keep order
version: "1.0"
ref: prod
engine:
  type: k3s
  version: v1.37.2+k3s1
nodes:
  # Primary control plane
  node1:
    target: root@10.0.0.1 # keep target comment
    control_plane: true
`
	dir := t.TempDir()
	clusterPath := filepath.Join(dir, "cluster.yaml")
	if err := os.WriteFile(clusterPath, []byte(initial), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := clusterdir.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.SetDeclaredNode("node2", clusterdir.DeclaredNode{Target: "root@10.0.0.2"}); err != nil {
		t.Fatalf("SetDeclaredNode(node2): %v", err)
	}
	if err := d.SetDeclaredNode("node1", clusterdir.DeclaredNode{Target: "root@10.0.0.10", ControlPlane: true}); err != nil {
		t.Fatalf("SetDeclaredNode(node1 update): %v", err)
	}
	raw, err := os.ReadFile(clusterPath)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if strings.Index(text, "features:") != 0 {
		t.Errorf("custom top-level key order was not preserved:\n%s", text)
	}
	for _, want := range []string{
		"# keep order",
		"# Primary control plane",
		"# keep target comment",
		"target: root@10.0.0.10",
		"node2:",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q after in-place edits:\n%s", want, text)
		}
	}

	beforeFail := text
	if err := d.RemoveDeclaredNode("node1"); err == nil || !strings.Contains(err.Error(), "control_plane: true") {
		t.Fatalf("RemoveDeclaredNode(CP with worker remaining) = %v", err)
	}
	afterFail, _ := os.ReadFile(clusterPath)
	if string(afterFail) != beforeFail {
		t.Errorf("refused RemoveDeclaredNode modified cluster.yaml")
	}

	blankInitial := "version: \"1.0\"\nref: prod\n\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n\nfeatures:\n  metrics_server: true\n"
	blankDir := t.TempDir()
	blankPath := filepath.Join(blankDir, "cluster.yaml")
	if err := os.WriteFile(blankPath, []byte(blankInitial), 0o644); err != nil {
		t.Fatal(err)
	}
	bd, err := clusterdir.Open(blankDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := bd.SetDomain("c1.example.com"); err != nil {
		t.Fatal(err)
	}
	if err := bd.SetDomain(""); err != nil {
		t.Fatal(err)
	}
	blankAfter, err := os.ReadFile(blankPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(blankAfter) != blankInitial {
		t.Errorf("comment-free blank lines lost:\ngot:\n%s\nwant:\n%s", blankAfter, blankInitial)
	}
}

func TestCommentPreservingEditEdgeCasesAnchorsMergeKeysAndStateMachine(t *testing.T) {
	t.Run("preserves top-of-file comment on key 0 deletion and EOF comment after mapping", func(t *testing.T) {
		initial := "# File header\ndomain: old.example.com\nversion: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"
		dir := t.TempDir()
		p := filepath.Join(dir, "cluster.yaml")
		if err := os.WriteFile(p, []byte(initial), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.SetDomain(""); err != nil {
			t.Fatal(err)
		}
		got, _ := os.ReadFile(p)
		if !strings.Contains(string(got), "# File header") {
			t.Errorf("top-of-file comment lost:\n%s", got)
		}

		eofInitial := "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ndomain: old.example.com\n# EOF keep\n"
		dir2 := t.TempDir()
		p2 := filepath.Join(dir2, "cluster.yaml")
		if err := os.WriteFile(p2, []byte(eofInitial), 0o644); err != nil {
			t.Fatal(err)
		}
		d2, err := clusterdir.Open(dir2)
		if err != nil {
			t.Fatal(err)
		}
		if err := d2.SetDomain(""); err != nil {
			t.Fatal(err)
		}
		got2, _ := os.ReadFile(p2)
		if !strings.Contains(string(got2), "# EOF keep") {
			t.Errorf("EOF comment lost after deleting trailing domain:\n%s", got2)
		}
	})

	t.Run("preserves comment after sole node removal and inline comment on nodes null", func(t *testing.T) {
		soleInitial := "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nnodes:\n  node1:\n    target: root@h1\n    control_plane: true\n  # Trailing node comment\nfeatures:\n  metrics_server: true\n"
		dir := t.TempDir()
		p := filepath.Join(dir, "cluster.yaml")
		if err := os.WriteFile(p, []byte(soleInitial), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.RemoveDeclaredNode("node1"); err != nil {
			t.Fatal(err)
		}
		got, _ := os.ReadFile(p)
		if !strings.Contains(string(got), "# Trailing node comment") {
			t.Errorf("comment after sole node lost:\n%s", got)
		}

		nullInitial := "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nnodes: null # keep me\n"
		dir2 := t.TempDir()
		p2 := filepath.Join(dir2, "cluster.yaml")
		if err := os.WriteFile(p2, []byte(nullInitial), 0o644); err != nil {
			t.Fatal(err)
		}
		d2, err := clusterdir.Open(dir2)
		if err != nil {
			t.Fatal(err)
		}
		if err := d2.SetDeclaredNode("node1", clusterdir.DeclaredNode{Target: "root@h1", ControlPlane: true}); err != nil {
			t.Fatal(err)
		}
		got2, _ := os.ReadFile(p2)
		if !strings.Contains(string(got2), "# keep me") {
			t.Errorf("inline comment on nodes: null lost:\n%s", got2)
		}
	})

	t.Run("preserves blank line before multiple comment blocks", func(t *testing.T) {
		initial := "version: \"1.0\"\nref: prod\n\n# Block 1\n\n# Block 2\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"
		dir := t.TempDir()
		p := filepath.Join(dir, "cluster.yaml")
		if err := os.WriteFile(p, []byte(initial), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.SetDomain("c1.example.com"); err != nil {
			t.Fatal(err)
		}
		if err := d.SetDomain(""); err != nil {
			t.Fatal(err)
		}
		got, _ := os.ReadFile(p)
		if string(got) != initial {
			t.Errorf("multiple comment blocks blank lines drifted:\ngot:\n%s\nwant:\n%s", got, initial)
		}
	})

	t.Run("does not corrupt literal block scalars with hash lines or keep-chomping and preserves flow mapping inline comments", func(t *testing.T) {
		hashScalar := "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nacme:\n  email: |-\n    line1\n    # line2\ndomain: old.example.com\n\nfeatures:\n  metrics_server: true\n"
		dir := t.TempDir()
		p := filepath.Join(dir, "cluster.yaml")
		if err := os.WriteFile(p, []byte(hashScalar), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		wantEmail := d.Cluster.ACME.Email
		if err := d.SetDomain(""); err != nil {
			t.Fatal(err)
		}
		reopened, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if reopened.Cluster.ACME.Email != wantEmail {
			t.Errorf("hash-prefixed literal scalar corrupted: got %q, want %q", reopened.Cluster.ACME.Email, wantEmail)
		}
		gotHash, _ := os.ReadFile(p)
		if !strings.Contains(string(gotHash), "    # line2\n\nfeatures:\n") {
			t.Errorf("blank line after hash-prefixed literal scalar lost:\n%s", gotHash)
		}

		keepScalar := "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nacme:\n  email: |+\n    line1\n\ndomain: old.example.com\n\n\nfeatures:\n  metrics_server: true\n"
		dir2 := t.TempDir()
		p2 := filepath.Join(dir2, "cluster.yaml")
		if err := os.WriteFile(p2, []byte(keepScalar), 0o644); err != nil {
			t.Fatal(err)
		}
		d2, err := clusterdir.Open(dir2)
		if err != nil {
			t.Fatal(err)
		}
		wantEmail2 := d2.Cluster.ACME.Email
		if err := d2.SetDomain(""); err != nil {
			t.Fatal(err)
		}
		reopened2, err := clusterdir.Open(dir2)
		if err != nil {
			t.Fatal(err)
		}
		if reopened2.Cluster.ACME.Email != wantEmail2 {
			t.Errorf("keep-chomping literal scalar corrupted: got %q, want %q", reopened2.Cluster.ACME.Email, wantEmail2)
		}

		for name, tc := range map[string]struct {
			yaml string
			want []string
		}{
			"plain flow": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nnodes: {} # flow comment\n",
				want: []string{"# flow comment"},
			},
			"anchored flow": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nnodes: &n {} # flow comment\n",
				want: []string{"&n", "# flow comment"},
			},
			"key and val comment": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nnodes: # key comment\n  {} # flow comment\n",
				want: []string{"# key comment", "# flow comment"},
			},
			"key comment with anchored flow": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n# nodes head\nnodes: # key comment\n  &n {} # flow comment\n",
				want: []string{"# nodes head", "# key comment", "&n", "# flow comment"},
			},
			"key comment with anchored empty flow without val comment": {
				yaml: "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nnodes: # key comment\n  &n {}\n",
				want: []string{"# key comment", "&n"},
			},
		} {
			dir3 := t.TempDir()
			p3 := filepath.Join(dir3, "cluster.yaml")
			if err := os.WriteFile(p3, []byte(tc.yaml), 0o644); err != nil {
				t.Fatal(err)
			}
			d3, err := clusterdir.Open(dir3)
			if err != nil {
				t.Fatal(err)
			}
			if err := d3.SetDeclaredNode("node1", clusterdir.DeclaredNode{Target: "root@h1", ControlPlane: true}); err != nil {
				t.Fatalf("%s SetDeclaredNode: %v", name, err)
			}
			got3, _ := os.ReadFile(p3)
			for _, w := range tc.want {
				if !strings.Contains(string(got3), w) {
					t.Errorf("%s lost %q:\n%s", name, w, got3)
				}
			}
		}

		aliasInitial := "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nfeatures: &empty {} # features comment\nnodes: *empty # alias comment\nacme:\n  email: ops@example.com\n"
		aliasDir := t.TempDir()
		aliasPath := filepath.Join(aliasDir, "cluster.yaml")
		if err := os.WriteFile(aliasPath, []byte(aliasInitial), 0o644); err != nil {
			t.Fatal(err)
		}
		ad, err := clusterdir.Open(aliasDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := ad.SetDeclaredNode("node1", clusterdir.DeclaredNode{Target: "root@h1", ControlPlane: true}); err != nil {
			t.Fatalf("alias SetDeclaredNode: %v", err)
		}
		aliasGot, _ := os.ReadFile(aliasPath)
		if strings.Count(string(aliasGot), "# features comment") != 1 || !strings.Contains(string(aliasGot), "# alias comment") {
			t.Errorf("alias mapping edit leaked or lost comment:\n%s", aliasGot)
		}
		if _, err := clusterdir.Open(aliasDir); err != nil {
			t.Fatalf("reopen after alias edit: %v", err)
		}
	})

	t.Run("preserves anchors on scalar updates and handles merge keys safely", func(t *testing.T) {
		initial := "version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\ndomain: &dom c1.example.com\nnodes:\n  node1: &n1\n    target: root@h1\n    control_plane: true\n    private_address: 10.0.0.1\n  node2:\n    <<: *n1\n    target: root@h2\n    control_plane: false\n    private_address: 10.0.0.2\n"
		dir := t.TempDir()
		p := filepath.Join(dir, "cluster.yaml")
		if err := os.WriteFile(p, []byte(initial), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.SetDomain("c2.example.com"); err != nil {
			t.Fatalf("SetDomain on anchored scalar: %v", err)
		}
		raw, _ := os.ReadFile(p)
		if !strings.Contains(string(raw), "&dom") {
			t.Errorf("scalar anchor lost:\n%s", raw)
		}
		if err := d.SetDeclaredNode("node2", clusterdir.DeclaredNode{Target: "root@h2-new", ControlPlane: false}); err != nil {
			t.Fatalf("SetDeclaredNode on merge-key node: %v", err)
		}
		reopened, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("Open after merge-key edit: %v", err)
		}
		if reopened.Cluster.Nodes["node2"].ControlPlane || reopened.Cluster.Nodes["node2"].PrivateAddress.IsValid() {
			t.Errorf("merge-key node inherited cleared fields: %+v", reopened.Cluster.Nodes["node2"])
		}
	})

	t.Run("clearing private_address, invalid inputs, ValidateDeclaredNode, and read-only crash safety", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "cluster.yml")
		if err := os.WriteFile(p, []byte("version: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.RemoveDeclaredNode("node1"); err == nil {
			t.Error("RemoveDeclaredNode with no nodes section succeeded")
		}
		if err := d.SetDeclaredNode("Bad_Name", clusterdir.DeclaredNode{Target: "root@h1", ControlPlane: true}); err == nil {
			t.Error("SetDeclaredNode invalid name succeeded")
		}
		if err := d.SetDeclaredNode("node1", clusterdir.DeclaredNode{
			Target:         "root@h1",
			ControlPlane:   true,
			PrivateAddress: netip.MustParseAddr("10.0.0.1"),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Lstat(filepath.Join(dir, "cluster.yaml")); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("SetDeclaredNode created cluster.yaml beside cluster.yml: %v", err)
		}
		if err := d.SetDeclaredNode("node1", clusterdir.DeclaredNode{Target: "root@h1", ControlPlane: true}); err != nil {
			t.Fatal(err)
		}
		if d.Cluster.Nodes["node1"].PrivateAddress.IsValid() {
			t.Errorf("PrivateAddress was not cleared on update: %+v", d.Cluster.Nodes["node1"])
		}
		if err := d.ValidateDeclaredNode("node2", clusterdir.DeclaredNode{Target: "root@h1"}); err == nil || !strings.Contains(err.Error(), "already used") {
			t.Errorf("ValidateDeclaredNode duplicate target = %v", err)
		}
		if err := d.ValidateDeclaredNode("node2", clusterdir.DeclaredNode{Target: "root@h2", ControlPlane: true}); err == nil || !strings.Contains(err.Error(), "only one node") {
			t.Errorf("ValidateDeclaredNode second CP = %v", err)
		}
		if err := d.SetDeclaredNode("node2", clusterdir.DeclaredNode{Target: "root@h2"}); err != nil {
			t.Fatal(err)
		}
		if err := d.ValidateRemoveDeclaredNode("node1"); err == nil || !strings.Contains(err.Error(), "control_plane: true") {
			t.Errorf("ValidateRemoveDeclaredNode CP with worker = %v", err)
		}
		if err := d.RemoveDeclaredNode("node2"); err != nil {
			t.Fatal(err)
		}
		if err := d.ValidateRemoveDeclaredNode("node1"); err != nil {
			t.Errorf("ValidateRemoveDeclaredNode sole CP = %v", err)
		}
		if os.Getuid() != 0 {
			before, _ := os.ReadFile(p)
			if err := os.Chmod(dir, 0o555); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.Chmod(dir, 0o755) })
			if err := d.SetDeclaredNode("node2", clusterdir.DeclaredNode{Target: "root@h2"}); err == nil {
				t.Error("SetDeclaredNode on read-only dir succeeded")
			}
			if err := d.RemoveDeclaredNode("node1"); err == nil {
				t.Error("RemoveDeclaredNode on read-only dir succeeded")
			}
			os.Chmod(dir, 0o755)
			after, _ := os.ReadFile(p)
			if string(after) != string(before) {
				t.Errorf("failed edits modified cluster.yml")
			}
		}
	})

	t.Run("state-machine interleaving SetDomain, SetDeclaredNode, and RemoveDeclaredNode preserves comments", func(t *testing.T) {
		initial := "# Header\nversion: \"1.0\"\nref: prod\n\n# Engine comment\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\n\n# Features comment\nfeatures:\n  metrics_server: true\n"
		for seed := range uint64(8) {
			rng := mathrand.New(mathrand.NewPCG(seed, 99))
			dir := t.TempDir()
			p := filepath.Join(dir, "cluster.yaml")
			if err := os.WriteFile(p, []byte(initial), 0o644); err != nil {
				t.Fatal(err)
			}
			d, err := clusterdir.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			wantDomain := ""
			wantNodes := map[string]clusterdir.DeclaredNode{}
			for step := range 20 {
				switch rng.IntN(4) {
				case 0:
					dom := ""
					if rng.IntN(2) == 0 {
						dom = "c" + string(rune('1'+rng.IntN(5))) + ".example.com"
					}
					if err := d.SetDomain(dom); err != nil {
						t.Fatalf("seed %d step %d SetDomain(%q): %v", seed, step, dom, err)
					}
					wantDomain = dom
				case 1:
					n := clusterdir.DeclaredNode{Target: "root@cp", ControlPlane: true}
					if err := d.SetDeclaredNode("node1", n); err != nil {
						t.Fatalf("seed %d step %d SetDeclaredNode(node1): %v", seed, step, err)
					}
					wantNodes["node1"] = n
				case 2:
					name := "node" + string(rune('2'+rng.IntN(3)))
					n := clusterdir.DeclaredNode{Target: "root@" + name}
					err := d.SetDeclaredNode(name, n)
					_, hasCP := wantNodes["node1"]
					if hasCP {
						if err != nil {
							t.Fatalf("seed %d step %d SetDeclaredNode(%s): %v", seed, step, name, err)
						}
						wantNodes[name] = n
					} else if err == nil {
						t.Fatalf("seed %d step %d SetDeclaredNode(%s) without CP succeeded", seed, step, name)
					}
				case 3:
					name := "node" + string(rune('1'+rng.IntN(4)))
					err := d.RemoveDeclaredNode(name)
					_, exists := wantNodes[name]
					canRemove := exists && (name != "node1" || len(wantNodes) == 1)
					if canRemove {
						if err != nil {
							t.Fatalf("seed %d step %d RemoveDeclaredNode(%s): %v", seed, step, name, err)
						}
						delete(wantNodes, name)
					} else if err == nil {
						t.Fatalf("seed %d step %d RemoveDeclaredNode(%s) invalid transition succeeded", seed, step, name)
					}
				}
				raw, err := os.ReadFile(p)
				if err != nil {
					t.Fatal(err)
				}
				for _, comment := range []string{"# Header", "# Engine comment", "# Features comment"} {
					if !strings.Contains(string(raw), comment) {
						t.Fatalf("seed %d step %d lost comment %q:\n%s", seed, step, comment, raw)
					}
				}
				reopened, err := clusterdir.Open(dir)
				if err != nil {
					t.Fatalf("seed %d step %d reopen: %v", seed, step, err)
				}
				if reopened.Cluster.Domain != wantDomain || len(reopened.Cluster.Nodes) != len(wantNodes) {
					t.Fatalf("seed %d step %d state mismatch: got (%q, %+v) want (%q, %+v)", seed, step, reopened.Cluster.Domain, reopened.Cluster.Nodes, wantDomain, wantNodes)
				}
			}
		}
	})
}

func FuzzCommentPreservingEditsRoundTrip(f *testing.F) {
	f.Add("c1.example.com", "node2", "root@203.0.113.11", "10.0.0.11", "my comment")
	f.Add("a.b", "web-1", "op@host", "192.168.1.5", "keep me")
	f.Add("", "node2", "root@h2", "", "header")
	f.Fuzz(func(t *testing.T, domain, nodeName, target, privStr, comment string) {
		if !utf8.ValidString(comment) {
			return
		}
		comment = strings.ReplaceAll(comment, "\n", " ")
		comment = strings.ReplaceAll(comment, "\r", " ")
		for _, r := range comment {
			if r < 0x20 || r == 0x7f {
				return
			}
		}
		initial := "# " + comment + "\nversion: \"1.0\"\nref: prod\nengine:\n  type: k3s\n  version: v1.37.2+k3s1\nnodes:\n  node1:\n    target: root@10.0.0.1\n    control_plane: true\n"
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "cluster.yaml"), []byte(initial), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("Open initial: %v", err)
		}
		if domain != "" && clusterdir.CheckDomain(domain) == nil {
			if err := d.SetDomain(domain); err != nil {
				t.Fatalf("SetDomain(%q): %v", domain, err)
			}
		}
		if nodeName != "node1" && clusterdir.CheckName(nodeName) == nil && strings.TrimSpace(target) != "" && target != "root@10.0.0.1" {
			var priv netip.Addr
			if a, err := netip.ParseAddr(privStr); err == nil && a.Is4() && a.IsPrivate() {
				priv = a
			}
			err := d.SetDeclaredNode(nodeName, clusterdir.DeclaredNode{Target: target, PrivateAddress: priv})
			if !utf8.ValidString(target) {
				if err == nil {
					t.Fatalf("SetDeclaredNode accepted invalid UTF-8 target %q", target)
				}
			} else if err != nil {
				t.Fatalf("SetDeclaredNode(%q, %q): %v", nodeName, target, err)
			} else {
				if err := d.RemoveDeclaredNode(nodeName); err != nil {
					t.Fatalf("RemoveDeclaredNode(%q): %v", nodeName, err)
				}
			}
		}
		spec := model.StorageProviderSpec{
			Name:      "block",
			Versioned: true,
			BackendOptions: []model.StorageOptionSpec{
				{Name: "fs", Kind: model.StorageOptionEnum, Default: "ext4", Allowed: []string{"ext4", "xfs"}},
			},
			Credentials: []model.StorageCredentialSpec{
				{Name: "token", DefaultSecretKey: "BLOCK_TOKEN", Required: true},
			},
		}
		fsType := "ext4"
		if len(comment)%2 == 1 {
			fsType = "xfs"
		}
		if err := d.SetStorageProvider("block", clusterdir.StorageProviderEdit{
			Credentials:    map[string]string{"token": "${secrets.BLOCK_TOKEN}"},
			BackendOptions: map[string]string{"fs": fsType},
		}, spec, "block"); err != nil {
			t.Fatalf("SetStorageProvider: %v", err)
		}
		if nodeName != "" && nodeName != "local" && nodeName != "block" && clusterdir.CheckName(nodeName) == nil {
			if err := d.SetStorageBackend("block", nodeName, map[string]string{"fs": fsType}, spec, true); err != nil {
				t.Fatalf("SetStorageBackend(%q): %v", nodeName, err)
			}
			if err := d.SetStorageDefault("local"); err != nil {
				t.Fatalf("SetStorageDefault(local): %v", err)
			}
			if err := d.RemoveStorageBackend("block", nodeName); err != nil {
				t.Fatalf("RemoveStorageBackend(%q): %v", nodeName, err)
			}
		} else {
			if err := d.SetStorageDefault("local"); err != nil {
				t.Fatalf("SetStorageDefault(local): %v", err)
			}
		}
		if err := d.RemoveStorageProvider("block"); err != nil {
			t.Fatalf("RemoveStorageProvider: %v", err)
		}
		raw, err := os.ReadFile(filepath.Join(dir, "cluster.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		if comment != "" && !strings.Contains(string(raw), "# "+comment) {
			t.Fatalf("comment lost:\n%s", raw)
		}
		reopened, err := clusterdir.Open(dir)
		if err != nil {
			t.Fatalf("reopen failed: %v\n%s", err, raw)
		}
		if !reopened.Cluster.Equal(d.Cluster) {
			t.Fatalf("reopened mismatch: %+v vs %+v", reopened.Cluster, d.Cluster)
		}
	})
}
