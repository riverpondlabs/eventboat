package config

import (
	"os"
	"strings"
	"testing"
)

func mustLoad(t *testing.T, src string) *Result {
	t.Helper()
	res := LoadBytes("p.yaml", []byte(src))
	if res.Diagnostics.HasErrors() {
		t.Fatalf("unexpected errors: %+v", res.Diagnostics)
	}
	return res
}

func hasCode(res *Result, code string) bool {
	for _, d := range res.Diagnostics {
		if d.Code == code {
			return true
		}
	}
	return false
}

// A scalar that is exactly one ${constants.x} reference keeps the constant's
// YAML type; text interpolation still stringifies scalars.
func TestConstantsPreserveTypes(t *testing.T) {
	res := mustLoad(t, `
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: typed }
constants:
  workers: 4
  required: true
  tags: [a, b]
  opts: { mode: fast }
edge_defaults:
  required: "${constants.required}"
sources:
  in: { file: { path: a.jsonl } }
transforms:
  t:
    depends_on: [in]
    workers: "${constants.workers}"
    script: "payload.n = 1"
sinks:
  out:
    depends_on: [t]
    file:
      path: "out-${constants.workers}.txt"
      tags: "${constants.tags}"
      opts: "${constants.opts}"
`)
	if got := res.Pipeline.Transforms["t"].Workers; got != 4 {
		t.Errorf("workers = %d, want 4", got)
	}
	if res.Pipeline.EdgeDefaults.Required == nil || !*res.Pipeline.EdgeDefaults.Required {
		t.Errorf("edge_defaults.required did not keep bool true: %+v", res.Pipeline.EdgeDefaults.Required)
	}
	cfg := res.Pipeline.Sinks["out"].PluginConfig.(map[string]any)
	if got, ok := cfg["path"].(string); !ok || got != "out-4.txt" {
		t.Errorf("embedded constant = %#v, want string out-4.txt", cfg["path"])
	}
	tags, ok := cfg["tags"].([]any)
	if !ok || len(tags) != 2 || tags[0] != "a" || tags[1] != "b" {
		t.Errorf("tags = %#v, want []any[a b]", cfg["tags"])
	}
	opts, ok := cfg["opts"].(map[string]any)
	if !ok || opts["mode"] != "fast" {
		t.Errorf("opts = %#v, want map[mode:fast]", cfg["opts"])
	}
}

// Each whole-scalar reference gets its own copy: mutating one node's list
// must not leak into another node that referenced the same constant.
func TestConstantsWholeRefsAreCopied(t *testing.T) {
	res := mustLoad(t, `
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: copies }
constants:
  tags: [a, b]
sources:
  in: { file: { path: a.jsonl } }
sinks:
  one: { depends_on: [in], file: { path: a, tags: "${constants.tags}" } }
  two: { depends_on: [in], file: { path: b, tags: "${constants.tags}" } }
`)
	one := res.Pipeline.Sinks["one"].PluginConfig.(map[string]any)["tags"].([]any)
	two := res.Pipeline.Sinks["two"].PluginConfig.(map[string]any)["tags"].([]any)
	one[0] = "mutated"
	if two[0] != "a" {
		t.Fatalf("constant containers are aliased: two[0] = %v", two[0])
	}
}

func TestConstantCompositeEmbedIsAnError(t *testing.T) {
	cases := []string{
		`path: "x-${constants.tags}"`,
		`path: "x-${constants.opts}"`,
	}
	for _, field := range cases {
		res := LoadBytes("p.yaml", []byte(`
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: embed }
constants:
  tags: [a]
  opts: { mode: fast }
sources:
  in: { file: { path: a.jsonl } }
sinks:
  out: { depends_on: [in], file: { `+field+` } }
`))
		if !hasCode(res, "cfg_constant_embed_type") {
			t.Errorf("%s: expected cfg_constant_embed_type, got %+v", field, res.Diagnostics)
		}
	}
}

// ${VAR:-default} works for strings, numbers and booleans; an environment
// value wins over the fallback.
func TestEnvDefaultValues(t *testing.T) {
	const (
		workers = "EB_W0_TEST_WORKERS_7C1"
		batch   = "EB_W0_TEST_BATCH_7C1"
		req     = "EB_W0_TEST_REQUIRED_7C1"
		empty   = "EB_W0_TEST_EMPTY_7C1"
	)
	for _, name := range []string{workers, batch, req, empty} {
		_ = os.Unsetenv(name)
		defer func(n string) { _ = os.Unsetenv(n) }(name)
	}

	src := `
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: defaults }
edge_defaults:
  required: "${EB_W0_TEST_REQUIRED_7C1:-true}"
sources:
  in: { file: { path: a.jsonl } }
transforms:
  t:
    depends_on: [in]
    workers: "${EB_W0_TEST_WORKERS_7C1:-4}"
    script: "payload.n = 1"
sinks:
  out:
    depends_on: [t]
    batch: { size: "${EB_W0_TEST_BATCH_7C1:-8}" }
    file: { path: "${EB_W0_TEST_EMPTY_7C1:-}" }
`
	res := mustLoad(t, src)
	if got := res.Pipeline.Transforms["t"].Workers; got != 4 {
		t.Errorf("workers fallback = %d, want 4", got)
	}
	if got := res.Pipeline.Sinks["out"].Batch.Size; got != 8 {
		t.Errorf("batch fallback = %d, want 8", got)
	}
	if res.Pipeline.EdgeDefaults.Required == nil || !*res.Pipeline.EdgeDefaults.Required {
		t.Errorf("required fallback did not become bool true")
	}
	if got := res.Pipeline.Sinks["out"].PluginConfig.(map[string]any)["path"]; got != "" {
		t.Errorf("empty fallback = %#v, want empty string", got)
	}

	_ = os.Setenv(workers, "7")
	res = mustLoad(t, src)
	if got := res.Pipeline.Transforms["t"].Workers; got != 7 {
		t.Errorf("set env should win: workers = %d, want 7", got)
	}
}

func TestEnvSyntaxErrors(t *testing.T) {
	cases := []string{
		`"${?EB_W0_UNSET_7C1:-x}"`,
		`"${EB_W0_UNSET_7C1:-${constants.tier}}"`,
	}
	for _, path := range cases {
		res := LoadBytes("p.yaml", []byte(`
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: syntax }
constants: { tier: gold }
sources:
  in: { file: { path: a.jsonl } }
sinks:
  out: { depends_on: [in], file: { path: `+path+` } }
`))
		if !hasCode(res, "cfg_env_syntax") {
			t.Errorf("%s: expected cfg_env_syntax, got %+v", path, res.Diagnostics)
		}
	}
}

// `$$` is a literal dollar: escaped references never reach the env or
// constants passes.
func TestDollarEscape(t *testing.T) {
	res := mustLoad(t, `
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: escape }
constants:
  tier: gold
sources:
  in: { file: { path: a.jsonl } }
transforms:
  t:
    depends_on: [in]
    script: |
      payload.a = "$${NOT_SET}"
      payload.b = "$${constants.tier}"
      payload.c = "$$"
sinks:
  out: { depends_on: [t], debug: {} }
`)
	src, ok := res.Pipeline.Transforms["t"].PluginConfig.(string)
	if !ok {
		t.Fatalf("script config is %T, want string", res.Pipeline.Transforms["t"].PluginConfig)
	}
	for _, want := range []string{`${NOT_SET}`, `${constants.tier}`, `$`} {
		if !strings.Contains(src, want) {
			t.Errorf("script missing %q: %q", want, src)
		}
	}
	if strings.Contains(src, "gold") {
		t.Errorf("escaped constant was substituted: %q", src)
	}
	if strings.Contains(src, escapedDollar) {
		t.Errorf("sentinel leaked into the script: %q", src)
	}
	if res.Pipeline.ConstantsUsed["tier"] {
		t.Error("escaped ${constants.tier} counted as a used constant")
	}
}

func TestDefaultOnScopedReferenceIsAnError(t *testing.T) {
	res := LoadBytes("p.yaml", []byte(`
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: scoped }
constants: { tier: gold }
sources:
  in: { file: { path: a.jsonl } }
sinks:
  out: { depends_on: [in], file: { path: "${constants.tier:-x}" } }
`))
	if !hasCode(res, "cfg_default_scope") {
		t.Fatalf("expected cfg_default_scope, got %+v", res.Diagnostics)
	}
}

// A top-level mapping may carry several upstreams; nil and {} mean "no
// attributes". Names are sorted so IR/explain output is deterministic.
func TestMultiKeyDependsOn(t *testing.T) {
	res := mustLoad(t, `
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: multi }
sources:
  in: { file: { path: a.jsonl } }
transforms:
  audit: { depends_on: [in], script: "payload.n = 1" }
  enrich: { depends_on: [in], script: "payload.n = 2" }
  raw: { depends_on: [in], script: "payload.n = 3" }
sinks:
  out:
    depends_on:
      raw: {}
      enrich: null
      audit: { when: 'meta.region == "eu"' }
    debug: {}
`)
	edges := res.Pipeline.Sinks["out"].DependsOn
	if len(edges) != 3 {
		t.Fatalf("edges = %+v, want 3", edges)
	}
	if edges[0].From != "audit" || edges[1].From != "enrich" || edges[2].From != "raw" {
		t.Fatalf("edges not sorted by upstream: %+v", edges)
	}
	if edges[0].When != `meta.region == "eu"` {
		t.Errorf("audit edge lost when: %+v", edges[0])
	}
	if edges[1].When != "" || edges[2].When != "" {
		t.Errorf("null/{} edges gained attributes: %+v", edges)
	}
}

// The list form stays single-key, and equivalent list/map forms produce the
// same edge fields (map order aside).
func TestMultiKeyDependsOnMatchesListForm(t *testing.T) {
	load := func(dep string) []Edge {
		return mustLoad(t, `
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: eq }
sources:
  in: { file: { path: a.jsonl } }
transforms:
  audit: { depends_on: [in], script: "payload.n = 1" }
  enrich: { depends_on: [in], script: "payload.n = 2" }
sinks:
  out:
`+dep+`
    debug: {}
`).Pipeline.Sinks["out"].DependsOn
	}
	mapEdges := load(`    depends_on:
      audit: { when: 'meta.region == "eu"' }
      enrich: null`)
	listEdges := load(`    depends_on:
      - audit: { when: 'meta.region == "eu"' }
      - enrich: null`)
	if len(mapEdges) != len(listEdges) {
		t.Fatalf("edge counts differ: map=%+v list=%+v", mapEdges, listEdges)
	}
	for i := range mapEdges {
		if mapEdges[i].From != listEdges[i].From || mapEdges[i].When != listEdges[i].When {
			t.Errorf("edge %d differs: map=%+v list=%+v", i, mapEdges[i], listEdges[i])
		}
	}
}

func TestMultiKeyDependsOnErrors(t *testing.T) {
	cases := []string{
		`depends_on: { audit: true }`,
		`depends_on: {}`,
		`depends_on: []`,
		`depends_on:
      - { audit: {}, enrich: {} }`,
	}
	for _, dep := range cases {
		res := LoadBytes("p.yaml", []byte(`
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: bad }
sources:
  in: { file: { path: a.jsonl } }
sinks:
  out:
    `+dep+`
    debug: {}
`))
		if !hasCode(res, "cfg_bad_depends_on") {
			t.Errorf("%s: expected cfg_bad_depends_on, got %+v", dep, res.Diagnostics)
		}
	}
}
