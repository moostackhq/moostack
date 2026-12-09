package strictyaml_test

import (
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/strictyaml"
)

type file struct {
	Name  string `yaml:"name"`
	Child *file  `yaml:"child"`
}

func TestUnmarshalReadsOneDocument(t *testing.T) {
	var f file
	if err := strictyaml.Unmarshal([]byte("name: a\n"), &f); err != nil || f.Name != "a" {
		t.Errorf("Unmarshal: %+v, %v", f, err)
	}
}

func TestUnmarshalRefusesUnknownFields(t *testing.T) {
	var f file
	if err := strictyaml.Unmarshal([]byte("name: a\nextra: b\n"), &f); err == nil || !strings.Contains(err.Error(), "extra") {
		t.Errorf("Unmarshal of an unknown field: %v", err)
	}
}

func TestUnmarshalRefusesASecondDocument(t *testing.T) {
	for _, data := range []string{"name: a\n---\nname: b\n", "name: a\n---\n---\nname: b\n"} {
		var f file
		if err := strictyaml.Unmarshal([]byte(data), &f); err == nil {
			t.Errorf("Unmarshal accepted\n%s", data)
		}
	}
}

func TestUnmarshalRefusesAKeyThatIsAListBesideAMergeKey(t *testing.T) {
	for name, data := range map[string]string{
		"top-level list key":         "? [a]\n: x\n<<: {}\nname: a\n",
		"top-level inline list key":  "? [a]: x\n<<: {}\n",
		"top-level map key":          "? {a: b}: x\n<<: {}\n",
		"nested list key":            "child:\n  ? [a]: x\n  <<: {}\n",
		"nested map key":             "child:\n  ? {a: b}: x\n  <<: {}\n",
		"nested inside merged map":   "<<: { ? [a]: x }\n",
	} {
		t.Run(name, func(t *testing.T) {
			var f file
			if err := strictyaml.Unmarshal([]byte(data), &f); err == nil {
				t.Errorf("Unmarshal took %q", data)
			}
		})
	}
}

func TestFieldsTakesUnknownFieldsAndEmptyDataAndRefusesASecondDocument(t *testing.T) {
	var f file
	if err := strictyaml.Fields([]byte("extra: b\nname: a\n"), &f); err != nil || f.Name != "a" {
		t.Errorf("Fields with an unknown field: %+v, %v", f, err)
	}
	for _, data := range []string{"", "# only a comment\n"} {
		if err := strictyaml.Fields([]byte(data), &f); err != nil {
			t.Errorf("Fields of %q: %v", data, err)
		}
	}
	for _, data := range []string{"name: a\n---\nname: b\n", "{}\n---\nname: b\n", "name: a\n---\n"} {
		if err := strictyaml.Fields([]byte(data), &f); err == nil || err.Error() != "more than one YAML document" {
			t.Errorf("Fields of %q: %v, want a second document refused", data, err)
		}
	}
	for _, data := range []string{
		"? [a]\n: x\n<<: {}\nname: a\n",
		"? [a]: x\n<<: {}\n",
		"child:\n  ? [a]: x\n  <<: {}\n",
	} {
		var got file
		if err := strictyaml.Fields([]byte(data), &got); err == nil {
			t.Errorf("Fields took %q", data)
		}
	}
}

func TestUnmarshalRefusesEmptyData(t *testing.T) {
	for _, data := range []string{"", "\n", "# only a comment\n"} {
		var f file
		if err := strictyaml.Unmarshal([]byte(data), &f); err == nil || err.Error() != "the file is empty" {
			t.Errorf("Unmarshal of %q: %v, want the file is empty", data, err)
		}
	}
}

func TestUnmarshalDocumentBoundaries(t *testing.T) {
	for _, data := range []string{"---\nname: a\n", "name: a\n...\n"} {
		var f file
		if err := strictyaml.Unmarshal([]byte(data), &f); err != nil || f.Name != "a" {
			t.Errorf("Unmarshal of %q: %+v, %v", data, f, err)
		}
	}
	for _, data := range []string{"name: a\n---\n# comment\n", "name: a\n---\n: [[[\n", "---\n---\n"} {
		var f file
		if err := strictyaml.Unmarshal([]byte(data), &f); err == nil || err.Error() != "more than one YAML document" {
			t.Errorf("Unmarshal of %q: %v, want more than one YAML document", data, err)
		}
	}
	var f file
	if err := strictyaml.Unmarshal([]byte("...\n"), &f); err == nil {
		t.Error("Unmarshal took lone document-end marker")
	}
}

func FuzzUnmarshalAndFields(f *testing.F) {
	for _, seed := range []string{
		"", "\n", "# comment\n", "name: a\n", "name: a\nextra: b\n",
		"name: a\n---\nname: b\n", "name: a\n---\n", "name: a\n...\n", "---\n", "...\n", "null\n", "~\n",
		"? [a]: x\n<<: {}\n", "? {a: b}: x\n<<: {}\n", "child:\n  ? [a]: x\n  <<: {}\n", "<<: { ? [a]: x }\n",
		"a: &a\n  <<: *a\n",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var strict, loose file
		errStrict := strictyaml.Unmarshal(data, &strict)
		errLoose := strictyaml.Fields(data, &loose)
		if errStrict == nil {
			if errLoose != nil {
				t.Fatalf("Unmarshal succeeded but Fields failed on %q: %v", data, errLoose)
			}
			if strict.Name != loose.Name {
				t.Fatalf("Unmarshal name %q != Fields name %q on %q", strict.Name, loose.Name, data)
			}
		}
	})
}
