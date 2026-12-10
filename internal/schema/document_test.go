package schema_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"sigs.k8s.io/yaml"

	"github.com/riverpondlabs/eventboat/internal/registry"
	"github.com/riverpondlabs/eventboat/internal/registry/builtin"
	"github.com/riverpondlabs/eventboat/internal/schema"
)

func builtinPlugins(t *testing.T) schema.PluginSet {
	t.Helper()
	reg := registry.New()
	if err := builtin.RegisterAll(reg); err != nil {
		t.Fatal(err)
	}
	c := reg.Catalog()
	set := schema.PluginSet{}
	for _, p := range c.Sources {
		set["sources"] = append(set["sources"], schema.PluginSchema{Name: p.Name, Version: p.Version, Schema: p.Schema, Capabilities: p.Capabilities})
	}
	for _, p := range c.Transforms {
		set["transforms"] = append(set["transforms"], schema.PluginSchema{Name: p.Name, Version: p.Version, Schema: p.Schema, Capabilities: p.Capabilities})
	}
	for _, p := range c.Sinks {
		set["sinks"] = append(set["sinks"], schema.PluginSchema{Name: p.Name, Version: p.Version, Schema: p.Schema})
	}
	for _, p := range c.Codecs {
		set["codecs"] = append(set["codecs"], schema.PluginSchema{Name: p.Name, Version: p.Version, Schema: p.Schema})
	}
	return set
}

func generated(t *testing.T, plugins schema.PluginSet, opts schema.Options) map[string]any {
	t.Helper()
	b, err := schema.Document(plugins, opts)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func asMap(t *testing.T, v any, where string) map[string]any {
	t.Helper()
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%s is %T, want object", where, v)
	}
	return m
}

func keys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func equalSet(t *testing.T, got []string, want []string, where string) {
	t.Helper()
	g := append([]string(nil), got...)
	w := append([]string(nil), want...)
	sort.Strings(g)
	sort.Strings(w)
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("%s = %v, want %v", where, g, w)
	}
}

// The generator must not maintain a second vocabulary: every list in
// schema.go appears once, and no framework field appears that is not in a
// list.
func TestDocumentPinsFrameworkVocabulary(t *testing.T) {
	doc := generated(t, schema.PluginSet{}, schema.Options{})

	top := asMap(t, doc["properties"], "properties")
	equalSet(t, keys(top), schema.TopLevelKeys, "top-level properties")

	metadata := asMap(t, asMap(t, top["metadata"], "metadata")["properties"], "metadata.properties")
	equalSet(t, keys(metadata), schema.MetadataFields, "metadata properties")

	edgeDefaults := asMap(t, asMap(t, top["edge_defaults"], "edge_defaults")["properties"], "edge_defaults.properties")
	equalSet(t, keys(edgeDefaults), schema.EdgeDefaultsAttrs, "edge_defaults properties")

	defs := asMap(t, doc["$defs"], "$defs")
	edgeAttrs := asMap(t, asMap(t, defs["edge_attrs"], "edge_attrs")["properties"], "edge_attrs.properties")
	equalSet(t, keys(edgeAttrs), schema.EdgeDependsOnAttrs, "edge attribute properties")

	run := asMap(t, asMap(t, defs["run"], "run")["properties"], "run.properties")
	equalSet(t, keys(run), schema.RunFields, "run properties")

	for _, section := range schema.Sections {
		sec := asMap(t, top[section], section)
		node := asMap(t, sec["additionalProperties"], section+".additionalProperties")
		nodeProps := asMap(t, node["properties"], section+".node.properties")
		equalSet(t, keys(nodeProps), schema.SectionFields(section), section+" node properties")
	}
}

func TestDocumentWithPluginsUsesDefs(t *testing.T) {
	plugins := schema.PluginSet{
		"sinks": {{
			Name: "file", Version: 1,
			Schema: `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"path":{"type":"string"}}}`,
		}},
	}
	doc := generated(t, plugins, schema.Options{WithPlugins: true})
	defs := asMap(t, doc["$defs"], "$defs")
	file := asMap(t, defs["plugin_sinks_file"], "plugin_sinks_file")
	if _, ok := file["$schema"]; ok {
		t.Fatal("nested $schema was not stripped")
	}
	node := asMap(t, asMap(t, asMap(t, doc["properties"], "properties")["sinks"], "sinks")["additionalProperties"], "sinks node")
	prop := asMap(t, asMap(t, node["properties"], "node.properties")["file"], "file property")
	if prop["$ref"] != "#/$defs/plugin_sinks_file" {
		t.Fatalf("file property = %v, want $ref", prop)
	}

	skeleton := generated(t, plugins, schema.Options{})
	if _, ok := asMap(t, skeleton["$defs"], "$defs")["plugin_sinks_file"]; ok {
		t.Fatal("skeleton embedded a plugin definition")
	}
	skeletonNode := asMap(t, asMap(t, asMap(t, skeleton["properties"], "properties")["sinks"], "sinks")["additionalProperties"], "sinks node")
	if got := asMap(t, skeletonNode["properties"], "node.properties")["file"]; got != true {
		t.Fatalf("skeleton file property = %v, want true", got)
	}
}

func TestDocumentSkeletonCompiles(t *testing.T) {
	data, err := schema.Document(schema.PluginSet{}, schema.Options{})
	if err != nil {
		t.Fatal(err)
	}
	_ = compile(t, data)
}

// The committed schema is generated, never hand-edited. Regenerate with:
//
//	go run ./cmd/eventboat schema --with-plugins --out schemas/pipeline.schema.json
func TestCommittedSchemaIsGenerated(t *testing.T) {
	want, err := os.ReadFile("../../schemas/pipeline.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	got, err := schema.Document(builtinPlugins(t), schema.Options{WithPlugins: true})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("schemas/pipeline.schema.json is stale; regenerate with: go run ./cmd/eventboat schema --with-plugins --out schemas/pipeline.schema.json")
	}
}

func compile(t *testing.T, data []byte) *jsonschema.Schema {
	t.Helper()
	var doc any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	comp := jsonschema.NewCompiler()
	if err := comp.AddResource(schema.DefaultSchemaID, doc); err != nil {
		t.Fatal(err)
	}
	sch, err := comp.Compile(schema.DefaultSchemaID)
	if err != nil {
		t.Fatal(err)
	}
	return sch
}

// Every shipped example must validate against the generated whole-document
// schema with plugin schemas embedded.
func TestDocumentValidatesExamples(t *testing.T) {
	data, err := schema.Document(builtinPlugins(t), schema.Options{WithPlugins: true})
	if err != nil {
		t.Fatal(err)
	}
	sch := compile(t, data)
	paths, err := filepath.Glob("../../examples/*/pipeline.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatal("no examples found")
	}
	for _, path := range paths {
		t.Run(filepath.Base(filepath.Dir(path)), func(t *testing.T) {
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			j, err := yaml.YAMLToJSON(src)
			if err != nil {
				t.Fatal(err)
			}
			var v any
			if err := json.Unmarshal(j, &v); err != nil {
				t.Fatal(err)
			}
			if err := sch.Validate(v); err != nil {
				t.Fatalf("%s: %v", path, err)
			}
		})
	}
}

func TestDocumentRejectsNodeShapeErrors(t *testing.T) {
	data, err := schema.Document(builtinPlugins(t), schema.Options{WithPlugins: true})
	if err != nil {
		t.Fatal(err)
	}
	sch := compile(t, data)
	cases := map[string]string{
		"unknown top-level key": `apiVersion: eventboat/v1
kind: Pipeline
metadata: {name: x}
bogus: {}
sources: {in: {file: {path: a}}}
sinks: {out: {depends_on: [in], debug: {}}}
`,
		"two plugin keys": `apiVersion: eventboat/v1
kind: Pipeline
metadata: {name: x}
sources: {in: {file: {path: a}}}
sinks: {out: {depends_on: [in], debug: {}, drop: {}}}
`,
		"unknown plugin key": `apiVersion: eventboat/v1
kind: Pipeline
metadata: {name: x}
sources: {in: {file: {path: a}}}
sinks: {out: {depends_on: [in], invented: {}}}
`,
		"empty depends_on map": `apiVersion: eventboat/v1
kind: Pipeline
metadata: {name: x}
sources: {in: {file: {path: a}}}
sinks: {out: {depends_on: {}, debug: {}}}
`,
		"source depends_on": `apiVersion: eventboat/v1
kind: Pipeline
metadata: {name: x}
sources: {in: {depends_on: [x], file: {path: a}}}
sinks: {out: {depends_on: [in], debug: {}}}
`,
		"sink workers": `apiVersion: eventboat/v1
kind: Pipeline
metadata: {name: x}
sources: {in: {file: {path: a}}}
sinks: {out: {depends_on: [in], workers: 2, debug: {}}}
`,
	}
	for name, src := range cases {
		t.Run(name, func(t *testing.T) {
			j, err := yaml.YAMLToJSON([]byte(src))
			if err != nil {
				t.Fatal(err)
			}
			var v any
			if err := json.Unmarshal(j, &v); err != nil {
				t.Fatal(err)
			}
			if err := sch.Validate(v); err == nil {
				t.Fatalf("%s: schema accepted the document", name)
			}
		})
	}
}

// A grpc node's plugin key is statically unknown; the schema must not reject
// it, while verify still enforces that exactly one plugin key exists.
func TestDocumentAllowsGrpcPluginKey(t *testing.T) {
	data, err := schema.Document(builtinPlugins(t), schema.Options{WithPlugins: true})
	if err != nil {
		t.Fatal(err)
	}
	sch := compile(t, data)
	v := map[string]any{
		"apiVersion": "eventboat/v1",
		"kind":       "Pipeline",
		"metadata":   map[string]any{"name": "external"},
		"sources": map[string]any{
			"in": map[string]any{
				"my-source": map[string]any{"url": "x"},
				"grpc":      map[string]any{"command": []any{"./plugin"}, "schema": "manifest.json"},
			},
		},
		"sinks": map[string]any{"out": map[string]any{"depends_on": []any{"in"}, "debug": map[string]any{}}},
	}
	if err := sch.Validate(v); err != nil {
		t.Fatalf("grpc node rejected: %v", err)
	}
}
