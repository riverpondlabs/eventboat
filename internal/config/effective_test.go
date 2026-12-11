package config

import "testing"

const effectivePipeline = `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: effective-test }
constants: { batch_size: 7 }
sources:
  in: { file: { path: in.jsonl } }
transforms:
  t: { depends_on: [in], split: {} }
sinks:
  out: { depends_on: [t], debug: {}, batch: { size: "${constants.batch_size}" } }
`

func TestEffectiveDocumentAddsFrameworkDefaultsWithoutMutating(t *testing.T) {
	res := LoadBytes("pipeline.yaml", []byte(effectivePipeline))
	if res.Diagnostics.HasErrors() {
		t.Fatalf("load: %+v", res.Diagnostics)
	}
	p := res.Pipeline
	authored := p.Document()
	if _, ok := authored["edge_defaults"]; ok {
		t.Fatal("authored document already had edge_defaults")
	}
	src := authored["sources"].(map[string]any)["in"].(map[string]any)
	if _, ok := src["decoder"]; ok {
		t.Fatal("authored source already had decoder")
	}

	eff := p.EffectiveDocument()
	if eff["edge_defaults"] == nil {
		t.Fatal("effective document missing edge_defaults")
	}
	esrc := eff["sources"].(map[string]any)["in"].(map[string]any)
	if esrc["decoder"] != "json" {
		t.Fatalf("source decoder = %v", esrc["decoder"])
	}
	if _, ok := esrc["workers"]; ok {
		t.Fatal("sources must not gain workers (not in the source whitelist)")
	}
	etr := eff["transforms"].(map[string]any)["t"].(map[string]any)
	if etr["workers"] != 1 {
		t.Fatalf("transform workers = %v", etr["workers"])
	}
	esink := eff["sinks"].(map[string]any)["out"].(map[string]any)
	if esink["encoder"] != "json" {
		t.Fatalf("sink encoder = %v", esink["encoder"])
	}
	if _, ok := esink["workers"]; ok {
		t.Fatal("sinks must not gain workers (verify rejects it)")
	}
	batch := esink["batch"].(map[string]any)
	if batch["size"] != 7 {
		t.Fatalf("batch.size = %v, want the int constant 7", batch["size"])
	}
	deps := esink["depends_on"].(map[string]any)
	attrs := deps["t"].(map[string]any)
	for _, key := range []string{"delivery", "required", "buffer"} {
		if _, ok := attrs[key]; !ok {
			t.Fatalf("effective edge missing %q: %#v", key, attrs)
		}
	}

	// Editing a returned document must not leak into the pipeline or the next
	// view.
	eff["metadata"].(map[string]any)["name"] = "mutated"
	if got := p.Document()["metadata"].(map[string]any)["name"]; got != "effective-test" {
		t.Fatalf("pipeline raw was mutated: %v", got)
	}
	again := p.EffectiveDocument()
	if got := again["metadata"].(map[string]any)["name"]; got != "effective-test" {
		t.Fatalf("effective view is not a fresh clone: %v", got)
	}
}

func TestRedactClonesAndMatchesCredentialKeys(t *testing.T) {
	doc := map[string]any{
		"auth_token": "abc",
		"nested": map[string]any{
			"password": "p",
			"safe":     "visible",
			"secret":   "s",
		},
	}
	red := Redact(doc)
	if red["auth_token"] != "***" {
		t.Fatalf("auth_token = %v", red["auth_token"])
	}
	nested := red["nested"].(map[string]any)
	if nested["password"] != "***" || nested["secret"] != "***" || nested["safe"] != "visible" {
		t.Fatalf("nested = %#v", nested)
	}
	if doc["auth_token"] != "abc" {
		t.Fatal("Redact mutated its input")
	}
}
