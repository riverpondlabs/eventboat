package overlay

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func decode(t *testing.T, doc *Document) map[string]any {
	t.Helper()
	var out map[string]any
	if err := doc.Root.Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestMergeMapsScalarsAndLists(t *testing.T) {
	doc, err := MergeBytes([]byte(`
a: {x: 1, y: 2}
b: 3
list: [1, 2]
`), []byte(`
a: {y: 20, z: 3}
b: 4
list: [9]
c: 5
`), "base.yaml", "prod.yaml")
	if err != nil {
		t.Fatal(err)
	}
	got := decode(t, doc)
	a := got["a"].(map[string]any)
	if a["x"] != 1 || a["y"] != 20 || a["z"] != 3 {
		t.Fatalf("a = %#v", a)
	}
	if got["b"] != 4 || got["c"] != 5 {
		t.Fatalf("scalars = %#v", got)
	}
	if list := got["list"].([]any); len(list) != 1 || list[0] != 9 {
		t.Fatalf("list = %#v, want wholesale replacement", list)
	}
}

func TestMergeRemoveAndNull(t *testing.T) {
	doc, err := MergeBytes([]byte(`
spec: {a: 1, b: 2}
keep: 1
gone: 1
empty: value
`), []byte(`
spec: {a: <<remove>>}
gone: <<remove>>
empty: null
`), "base.yaml", "prod.yaml")
	if err != nil {
		t.Fatal(err)
	}
	got := decode(t, doc)
	spec := got["spec"].(map[string]any)
	if _, ok := spec["a"]; ok || spec["b"] != 2 {
		t.Fatalf("spec = %#v", spec)
	}
	if _, ok := got["gone"]; ok {
		t.Fatalf("gone = %#v, want deleted", got)
	}
	if v, ok := got["empty"]; !ok || v != nil {
		t.Fatalf("empty = %#v, want null (present)", got["empty"])
	}
}

func TestMergeDoesNotMutateInputs(t *testing.T) {
	base := []byte("a: {x: 1}\n")
	over := []byte("a: {y: 2}\n")
	first, err := MergeBytes(base, over, "base.yaml", "prod.yaml")
	if err != nil {
		t.Fatal(err)
	}
	second, err := MergeBytes(base, over, "base.yaml", "prod.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if first.String() != second.String() {
		t.Fatalf("merge is not deterministic:\n%s\n---\n%s", first.String(), second.String())
	}
	var original map[string]any
	var n yaml.Node
	if err := yaml.Unmarshal(base, &n); err != nil {
		t.Fatal(err)
	}
	if err := n.Decode(&original); err != nil {
		t.Fatal(err)
	}
	if _, ok := original["a"].(map[string]any)["y"]; ok {
		t.Fatal("base input was mutated")
	}
}

func TestOriginsFollowTheWinningFile(t *testing.T) {
	doc, err := MergeBytes([]byte("a: {x: 1}\nb: 1\n"), []byte("a: {y: 2}\nb: 2\n"), "base.yaml", "prod.yaml")
	if err != nil {
		t.Fatal(err)
	}
	find := func(key string) *yaml.Node {
		for i := 0; i+1 < len(doc.Root.Content); i += 2 {
			if doc.Root.Content[i].Value == key {
				return doc.Root.Content[i]
			}
		}
		return nil
	}
	if got := doc.Origins[find("a")]; got.File != "base.yaml" {
		t.Fatalf("a origin = %+v, want base", got)
	}
	if got := doc.Origins[find("b")]; got.File != "prod.yaml" {
		t.Fatalf("b origin = %+v, want overlay", got)
	}
	var a *yaml.Node
	for i := 0; i+1 < len(doc.Root.Content); i += 2 {
		if doc.Root.Content[i].Value == "a" {
			a = doc.Root.Content[i+1]
		}
	}
	for i := 0; i+1 < len(a.Content); i += 2 {
		if a.Content[i].Value == "y" && doc.Origins[a.Content[i]].File != "prod.yaml" {
			t.Fatalf("a.y origin = %+v, want overlay", doc.Origins[a.Content[i]])
		}
	}
}

func TestMetadataNameWarning(t *testing.T) {
	doc, err := MergeBytes([]byte("metadata: {name: base}\n"), []byte("metadata: {name: prod}\n"), "base.yaml", "prod.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(doc.Warnings) != 1 || doc.Warnings[0].Code != "cfg_overlay_name" {
		t.Fatalf("warnings = %+v", doc.Warnings)
	}
	if !strings.Contains(doc.Warnings[0].Message, `"base"`) {
		t.Fatalf("warning = %+v", doc.Warnings[0])
	}
}

func TestMergeErrors(t *testing.T) {
	cases := []struct {
		name string
		base string
		over string
		code string
	}{
		{"root scalar", "a: 1\n", "just-a-string\n", "overlay_root"},
		{"root list", "a: 1\n", "- a\n- b\n", "overlay_root"},
		{"remove in list", "a: [1]\n", "a: [<<remove>>]\n", "overlay_remove_position"},
		{"base is a list", "- a\n", "a: 1\n", "overlay_root"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := MergeBytes([]byte(tc.base), []byte(tc.over), "base.yaml", "prod.yaml")
			if err == nil {
				t.Fatal("expected merge error")
			}
			if e, ok := err.(*Error); !ok || e.Code != tc.code {
				t.Fatalf("error = %#v, want code %s", err, tc.code)
			}
		})
	}
}

// A chain keeps the origin of the file that introduced a value, not the last
// file that happened to be merged.
func TestMergeOverlayPreservesEarlierOrigins(t *testing.T) {
	first, err := MergeBytes([]byte("a: 1\nb: 1\n"), []byte("b: 2\nc: 3\n"), "base.yaml", "one.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var over yaml.Node
	if err := yaml.Unmarshal([]byte("c: 30\nd: 4\n"), &over); err != nil {
		t.Fatal(err)
	}
	doc, err := MergeOverlay(first, &over, "two.yaml")
	if err != nil {
		t.Fatal(err)
	}
	got := decode(t, doc)
	if got["b"] != 2 || got["c"] != 30 || got["d"] != 4 || got["a"] != 1 {
		t.Fatalf("merged = %#v", got)
	}
	originOf := func(key string) string {
		for i := 0; i+1 < len(doc.Root.Content); i += 2 {
			if doc.Root.Content[i].Value == key {
				return doc.Origins[doc.Root.Content[i]].File
			}
		}
		return ""
	}
	if originOf("a") != "base.yaml" || originOf("b") != "one.yaml" || originOf("c") != "two.yaml" || originOf("d") != "two.yaml" {
		t.Fatalf("origins = a:%s b:%s c:%s d:%s", originOf("a"), originOf("b"), originOf("c"), originOf("d"))
	}
}
