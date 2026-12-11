package config

import (
	"strings"
	"testing"
)

// Namespace is optional and qualifies the deployment key. Omitting it keeps
// the historical bare-name identity, so existing pipelines (and their stores)
// are untouched by adopting the field.
func TestMetadataNamespaceQualifiesTheKey(t *testing.T) {
	res := LoadBytes("pipeline.yaml", []byte(labelsPipeline(`{ name: orders, namespace: team-a }`)))
	if res.Diagnostics.HasErrors() {
		t.Fatalf("load: %+v", res.Diagnostics)
	}
	if res.Pipeline.Namespace != "team-a" {
		t.Fatalf("namespace = %q", res.Pipeline.Namespace)
	}
	if got := res.Pipeline.Key(); got != "team-a/orders" {
		t.Fatalf("Key = %q, want team-a/orders", got)
	}
	// The authored document keeps the field (config show echoes it).
	meta, _ := res.Pipeline.Document()["metadata"].(map[string]any)
	if meta["namespace"] != "team-a" {
		t.Fatalf("metadata.namespace lost from the authored document: %+v", meta)
	}

	bare := LoadBytes("pipeline.yaml", []byte(labelsPipeline(`{ name: orders }`)))
	if bare.Diagnostics.HasErrors() {
		t.Fatalf("load bare: %+v", bare.Diagnostics)
	}
	if bare.Pipeline.Namespace != "" || bare.Pipeline.Key() != "orders" {
		t.Fatalf("bare identity = %q/%q", bare.Pipeline.Namespace, bare.Pipeline.Key())
	}
}

func TestMetadataNamespaceRejectsBadValues(t *testing.T) {
	cases := map[string]string{
		"traversal":    `{ name: orders, namespace: "../evil" }`,
		"slash":        `{ name: orders, namespace: team/a }`,
		"space":        `{ name: orders, namespace: "team a" }`,
		"leading dot":  `{ name: orders, namespace: .hidden }`,
		"leading dash": `{ name: orders, namespace: -team }`,
		"non-string":   `{ name: orders, namespace: 7 }`,
		"reserved":     `{ name: orders, namespace: CON }`,
		"too long":     `{ name: orders, namespace: ` + strings.Repeat("n", 65) + ` }`,
	}
	for name, metadata := range cases {
		t.Run(name, func(t *testing.T) {
			res := LoadBytes("pipeline.yaml", []byte(labelsPipeline(metadata)))
			var found bool
			for _, d := range res.Diagnostics {
				if d.Code == "cfg_namespace_invalid" {
					found = true
				}
			}
			if !found {
				t.Fatalf("want cfg_namespace_invalid, got %+v", res.Diagnostics)
			}
			if res.Pipeline.Namespace != "" {
				t.Fatalf("invalid namespace %q was kept", res.Pipeline.Namespace)
			}
			if res.Pipeline.Key() != "orders" {
				t.Fatalf("invalid namespace changed the key to %q", res.Pipeline.Key())
			}
		})
	}
}
