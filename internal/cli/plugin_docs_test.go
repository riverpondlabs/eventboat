package cli

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var updatePluginDocs = flag.Bool("update-plugin-docs", false, "regenerate docs/plugin-reference.md")

// The reference page is generated, not authored: this pins the committed
// copy to the registry (same pattern as the descriptor fixture). Regenerate
// with:
//
//	go test ./internal/cli -update-plugin-docs
func TestPluginReferenceUpToDate(t *testing.T) {
	reg, err := commandRegistry()
	if err != nil {
		t.Fatal(err)
	}
	page, err := pluginDocsMarkdown(reg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("..", "..", "docs", "plugin-reference.md")
	if *updatePluginDocs {
		if err := os.WriteFile(path, []byte(page), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	committed, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("committed reference missing: %v (run go test ./internal/cli -update-plugin-docs)", err)
	}
	if string(committed) != page {
		t.Fatalf("docs/plugin-reference.md is stale — regenerate with: go test ./internal/cli -update-plugin-docs")
	}
}

func TestPluginDocsRendersEveryKindAndScalarConfig(t *testing.T) {
	reg, err := commandRegistry()
	if err != nil {
		t.Fatal(err)
	}
	page, err := pluginDocsMarkdown(reg)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"## Sources", "## Transforms", "## Sinks", "## Codecs",
		"### `file` (ABI v1)",
		"Capabilities: `pull`, `finite`",
		"### `script` (ABI v1)",
		"Config: `string`.",
		"| `multiline.pattern` | string | yes |",
	} {
		if !strings.Contains(page, want) {
			t.Errorf("reference page missing %q", want)
		}
	}
}

func TestSchemaTableEscapesPipesAndFlattensArrays(t *testing.T) {
	table, err := schemaTable(`{
		"type": "object",
		"properties": {
			"peers": {
				"type": "array",
				"items": {"type": "object", "properties": {"host": {"type": "string", "description": "a|b"}}}
			}
		}
	}`)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"| `peers` | array<object> |", "| `peers[].host` | string |", "a\\|b"} {
		if !strings.Contains(table, want) {
			t.Errorf("table missing %q:\n%s", want, table)
		}
	}
}
