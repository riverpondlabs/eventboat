package verify

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeOverlayFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

const overlayBase = `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: overlay-test }
sources:
  in: { file: { path: base.jsonl, on_eof: stop } }
sinks:
  out: { depends_on: [in], debug: {} }
`

func TestOverlayFileVerifiesAndMerges(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "pipeline.yaml")
	one := filepath.Join(dir, "one.yaml")
	two := filepath.Join(dir, "two.yaml")
	writeOverlayFile(t, base, overlayBase)
	writeOverlayFile(t, one, "sources:\n  in:\n    file: { path: one.jsonl }\n")
	writeOverlayFile(t, two, "sources:\n  in:\n    file: { path: two.jsonl }\n")

	res := OverlayFile(base, []string{one, two}, testRegistry(t), Options{})
	if !res.OK || res.Pipeline == nil {
		t.Fatalf("overlay verify failed: %+v", res.Diagnostics)
	}
	cfg := res.Config.Sources["in"].PluginConfig.(map[string]any)
	if cfg["path"] != "two.jsonl" {
		t.Fatalf("path = %v, want the last overlay to win", cfg["path"])
	}
}

func TestOverlayFileDiagnosticPointsAtOverlay(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "pipeline.yaml")
	over := filepath.Join(dir, "prod.yaml")
	writeOverlayFile(t, base, overlayBase)
	// The debug sink rejects unknown fields (additionalProperties: false).
	writeOverlayFile(t, over, `sinks:
  bad:
    depends_on: [in]
    debug: { nope: 1 }
`)

	res := OverlayFile(base, []string{over}, testRegistry(t), Options{})
	if res.Pipeline != nil {
		t.Fatal("invalid overlay sink was accepted")
	}
	var found bool
	for _, d := range res.Diagnostics {
		if d.Code != "plugin_schema" {
			continue
		}
		found = true
		if d.File != over {
			t.Fatalf("plugin_schema file = %q, want overlay %q", d.File, over)
		}
		if d.Line != 4 {
			t.Fatalf("plugin_schema line = %d, want the debug key on line 4", d.Line)
		}
		if d.Path != "/sinks/bad/debug/nope" {
			t.Fatalf("plugin_schema path = %q, want /sinks/bad/debug/nope", d.Path)
		}
	}
	if !found {
		t.Fatalf("want plugin_schema for the overlay sink, got %+v", res.Diagnostics)
	}
}

func TestOverlayFileBaseDiagnosticStaysInBase(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "pipeline.yaml")
	over := filepath.Join(dir, "prod.yaml")
	writeOverlayFile(t, base, `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: overlay-base }
sources:
  in: { file: { path: base.jsonl } }
sinks:
  out: { depends_on: [in] }
`)
	writeOverlayFile(t, over, "metadata: { name: overlay-base }\n")

	res := OverlayFile(base, []string{over}, testRegistry(t), Options{})
	var found bool
	for _, d := range res.Diagnostics {
		if d.Code == "cfg_missing_plugin" {
			found = true
			if d.File != base {
				t.Fatalf("base diagnostic file = %q, want %q", d.File, base)
			}
			if d.Line != 7 {
				t.Fatalf("base diagnostic line = %d, want 7", d.Line)
			}
		}
	}
	if !found {
		t.Fatalf("want cfg_missing_plugin, got %+v", res.Diagnostics)
	}
}

func TestOverlayFileMetadataWarning(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "pipeline.yaml")
	over := filepath.Join(dir, "prod.yaml")
	writeOverlayFile(t, base, overlayBase)
	writeOverlayFile(t, over, "metadata: { name: renamed }\n")

	res := OverlayFile(base, []string{over}, testRegistry(t), Options{})
	var found bool
	for _, d := range res.Diagnostics {
		if d.Code == "cfg_overlay_name" {
			found = true
			if d.Severity != "warning" || d.File != over {
				t.Fatalf("warning = %+v, want warning at the overlay", d)
			}
		}
	}
	if !found {
		t.Fatalf("want cfg_overlay_name, got %+v", res.Diagnostics)
	}
	if !res.OK {
		t.Fatal("a metadata-name warning must not fail non-strict verify")
	}
}

func TestOverlayFileRemoveAndErrors(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "pipeline.yaml")
	writeOverlayFile(t, base, overlayBase)

	bad := filepath.Join(dir, "bad.yaml")
	writeOverlayFile(t, bad, "sinks: [<<remove>>]\n")
	res := OverlayFile(base, []string{bad}, testRegistry(t), Options{})
	if res.Pipeline != nil || !strings.Contains(res.Diagnostics.FirstErrorText(), "overlay_remove_position") {
		t.Fatalf("want overlay_remove_position, got %+v", res.Diagnostics)
	}

	list := filepath.Join(dir, "list.yaml")
	writeOverlayFile(t, list, "- not a mapping\n")
	res = OverlayFile(base, []string{list}, testRegistry(t), Options{})
	if res.Pipeline != nil || !strings.Contains(res.Diagnostics.FirstErrorText(), "overlay_root") {
		t.Fatalf("want overlay_root, got %+v", res.Diagnostics)
	}

	res = OverlayFile(filepath.Join(dir, "missing.yaml"), []string{bad}, testRegistry(t), Options{})
	if res.Pipeline != nil || !strings.Contains(res.Diagnostics.FirstErrorText(), "overlay_read") {
		t.Fatalf("want overlay_read, got %+v", res.Diagnostics)
	}
}
