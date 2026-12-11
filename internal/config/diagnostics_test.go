package config

import "testing"

func TestDiagnosticsGetJSONPointerPaths(t *testing.T) {
	src := `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: path-test }
bogus: {}
sources:
  in: { file: { path: in.jsonl } }
sinks:
  out: { depends_on: [in], debug: {} }
`
	res := LoadBytes("pipeline.yaml", []byte(src))
	var found bool
	for _, d := range res.Diagnostics {
		if d.Code == "cfg_unknown_top_section" {
			found = true
			if d.Path != "/bogus" {
				t.Fatalf("path = %q, want /bogus", d.Path)
			}
		}
	}
	if !found {
		t.Fatalf("want cfg_unknown_top_section, got %+v", res.Diagnostics)
	}
}

func TestDiagnosticPathsEscapeJSONPointer(t *testing.T) {
	if got := jsonPointer([]string{"sinks", "a/b", "c~d"}); got != "/sinks/a~1b/c~0d" {
		t.Fatalf("jsonPointer = %q", got)
	}
}
