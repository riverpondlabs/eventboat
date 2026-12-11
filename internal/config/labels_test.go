package config

import (
	"strings"
	"testing"
)

func labelsPipeline(metadata string) string {
	return `apiVersion: eventboat/v1
kind: Pipeline
metadata: ` + metadata + `
sources:
  in: { decoder: json, file: { path: in.jsonl } }
sinks:
  out: { depends_on: [in], debug: {} }
`
}

func TestMetadataLabelsLoadAndStayInTheDocument(t *testing.T) {
	res := LoadBytes("pipeline.yaml", []byte(labelsPipeline(`{ name: labeled, labels: { env: prod, "app.kubernetes.io/name": orders, empty: "" } }`)))
	if res.Diagnostics.HasErrors() {
		t.Fatalf("load: %+v", res.Diagnostics)
	}
	want := map[string]string{"env": "prod", "app.kubernetes.io/name": "orders", "empty": ""}
	for k, v := range want {
		if res.Pipeline.Labels[k] != v {
			t.Fatalf("labels[%q] = %q, want %q", k, res.Pipeline.Labels[k], v)
		}
	}
	meta, _ := res.Pipeline.Document()["metadata"].(map[string]any)
	labels, _ := meta["labels"].(map[string]any)
	if labels["env"] != "prod" {
		t.Fatalf("metadata.labels lost from the authored document: %+v", meta)
	}
}

func TestMetadataLabelsRejectBadShapes(t *testing.T) {
	cases := map[string]string{
		"not a map":      `{ name: labeled, labels: prod }`,
		"non-string":     `{ name: labeled, labels: { env: 1 } }`,
		"space in key":   `{ name: labeled, labels: { "has space": prod } }`,
		"equals in key":  `{ name: labeled, labels: { "a=b": prod } }`,
		"slash in value": `{ name: labeled, labels: { path: a/b } }`,
		"long key":       `{ name: labeled, labels: { ` + strings.Repeat("k", 64) + `: prod } }`,
		"long value":     `{ name: labeled, labels: { env: "` + strings.Repeat("v", 64) + `" } }`,
	}
	for name, metadata := range cases {
		t.Run(name, func(t *testing.T) {
			res := LoadBytes("pipeline.yaml", []byte(labelsPipeline(metadata)))
			var found bool
			for _, d := range res.Diagnostics {
				if d.Code == "cfg_metadata_labels" || d.Code == "cfg_label_invalid" {
					found = true
				}
			}
			if !found {
				t.Fatalf("want labels diagnostic, got %+v", res.Diagnostics)
			}
		})
	}
}
