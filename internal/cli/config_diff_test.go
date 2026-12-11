package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeDiffFiles(t *testing.T) (dir, before, after string) {
	t.Helper()
	dir = t.TempDir()
	before = filepath.Join(dir, "pipeline.yaml")
	after = filepath.Join(dir, "pipeline-v2.yaml")
	if err := os.WriteFile(before, []byte(mergeBaseYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	changed := strings.Replace(mergeBaseYAML,
		"metadata: { name: merge-test }",
		"metadata: { name: merge-test, labels: { env: prod } }", 1)
	changed = strings.Replace(changed, "sinks:\n  out: { depends_on: [t], debug: {} }",
		"sinks:\n  out:\n    depends_on: [t]\n    file: { path: out.jsonl }", 1)
	if err := os.WriteFile(after, []byte(changed), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir, before, after
}

func TestConfigDiffJSON(t *testing.T) {
	_, before, after := writeDiffFiles(t)

	// Identical files: no semantic change, identical bytes.
	out, code := captureStdout(t, func() int { return cmdConfigDiff([]string{before, before}, true) })
	if code != 0 {
		t.Fatalf("exit = %d\n%s", code, out)
	}
	var same map[string]any
	if err := json.Unmarshal([]byte(out), &same); err != nil {
		t.Fatal(err)
	}
	if same["changed"] != false || same["identical"] != true {
		t.Fatalf("identical diff = %+v", same)
	}

	// A label and a sink plugin change.
	out, code = captureStdout(t, func() int { return cmdConfigDiff([]string{before, after}, true) })
	if code != 0 {
		t.Fatalf("exit = %d\n%s", code, out)
	}
	var diff map[string]any
	if err := json.Unmarshal([]byte(out), &diff); err != nil {
		t.Fatal(err)
	}
	if diff["changed"] != true || diff["identical"] != false || diff["pipeline"] != "merge-test" {
		t.Fatalf("diff = %+v", diff)
	}
	labels, _ := diff["labels"].(map[string]any)
	if added, _ := labels["added"].([]any); len(added) != 1 || added[0] != "env" {
		t.Fatalf("labels = %+v", labels)
	}
	nodes, _ := diff["changed_nodes"].([]any)
	if len(nodes) != 1 {
		t.Fatalf("changed nodes = %+v", nodes)
	}
	if node, _ := nodes[0].(map[string]any); node["node"] != "out" {
		t.Fatalf("changed node = %+v", nodes[0])
	}
}

func TestConfigDiffDeployedAndInvalid(t *testing.T) {
	dir, _, after := writeDiffFiles(t)
	deployDir := filepath.Join(dir, "pipelines")
	if err := os.MkdirAll(deployDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(deployDir, "merge-test.yaml"), []byte(mergeBaseYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	out, code := captureStdout(t, func() int {
		return cmdConfigDiff([]string{"--deployed", "merge-test", "--data-dir", dir, after}, true)
	})
	if code != 0 {
		t.Fatalf("exit = %d\n%s", code, out)
	}
	if !strings.Contains(out, `"deployed": true`) || !strings.Contains(out, `"env"`) {
		t.Fatalf("deployed diff = %s", out)
	}

	bad := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(bad, []byte("kind: Pipeline\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if code := cmdConfigDiff([]string{bad, after}, false); code == 0 {
		t.Fatal("invalid config diffed as valid")
	}
}

func TestConfigDiffText(t *testing.T) {
	_, before, after := writeDiffFiles(t)
	out, code := captureStdout(t, func() int { return cmdConfigDiff([]string{before, after}, false) })
	if code != 0 {
		t.Fatalf("exit = %d\n%s", code, out)
	}
	for _, want := range []string{
		"pipeline: merge-test", "changed: yes", "identical bytes: no",
		"node changed: out (plugin, config)", "labels added: env",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("text diff missing %q:\n%s", want, out)
		}
	}
}
