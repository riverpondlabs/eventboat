package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynx-go/commands"
)

func TestCmdSchemaStdout(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = w
	code := cmdSchema([]string{"--out", "-"}, false)
	_ = w.Close()
	os.Stdout = old
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Fatalf("cmdSchema exit = %d", code)
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("stdout is not JSON: %v", err)
	}
	if doc["title"] != "Eventboat pipeline" {
		t.Errorf("title = %v", doc["title"])
	}
}

func TestCmdSchemaWritesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "pipeline.schema.json")
	if code := cmdSchema([]string{"--out", path}, false); code != 0 {
		t.Fatalf("cmdSchema exit = %d", code)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("output is not JSON: %v", err)
	}
	if doc["$schema"] != "https://json-schema.org/draft/2020-12/schema" {
		t.Errorf("$schema = %v", doc["$schema"])
	}
	defs, _ := doc["$defs"].(map[string]any)
	if _, ok := defs["plugin_sinks_victorialogs"]; ok {
		t.Fatal("default skeleton embedded plugin definitions")
	}
}

func TestCmdSchemaWithPlugins(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pipeline.schema.json")
	if code := cmdSchema([]string{"--with-plugins", "--out", path}, false); code != 0 {
		t.Fatalf("cmdSchema exit = %d", code)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	defs, _ := doc["$defs"].(map[string]any)
	for _, want := range []string{"plugin_sources_file", "plugin_transforms_script", "plugin_sinks_victorialogs", "plugin_codecs_avro"} {
		if _, ok := defs[want]; !ok {
			t.Errorf("$defs missing %q", want)
		}
	}
}

func TestCmdSchemaRejectsBadFlag(t *testing.T) {
	if code := cmdSchema([]string{"--bogus"}, false); code != 2 {
		t.Fatalf("cmdSchema exit = %d, want 2", code)
	}
}

func TestSchemaVerbDispatchWritesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pipeline.schema.json")
	var stdout, stderr bytes.Buffer
	env := &commands.Environment{Stdout: &stdout, Stderr: &stderr}
	code := NewApp().Run(context.Background(), env, []string{"schema", "--out", path})
	if code != 0 {
		t.Fatalf("eventboat schema exit = %d, stderr: %s", code, stderr.String())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"apiVersion"`) {
		t.Fatal("written schema does not describe apiVersion")
	}
}
