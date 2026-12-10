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

const mergeBaseYAML = `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: merge-test }
sources:
  in: { file: { path: base.jsonl, on_eof: stop } }
sinks:
  out: { depends_on: [in], debug: {} }
`

func writeMergeFiles(t *testing.T) (dir, base, over string) {
	t.Helper()
	dir = t.TempDir()
	base = filepath.Join(dir, "pipeline.yaml")
	over = filepath.Join(dir, "prod.yaml")
	if err := os.WriteFile(base, []byte(mergeBaseYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(over, []byte("sources:\n  in:\n    file: { path: prod.jsonl }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir, base, over
}

func captureStdout(t *testing.T, fn func() int) (string, int) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = w
	code := fn()
	_ = w.Close()
	os.Stdout = old
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(data), code
}

func TestConfigMergeStdout(t *testing.T) {
	_, base, over := writeMergeFiles(t)
	out, code := captureStdout(t, func() int { return cmdConfigMerge([]string{base, over}) })
	if code != 0 {
		t.Fatalf("config merge exit = %d", code)
	}
	if !strings.Contains(out, "prod.jsonl") || !strings.Contains(out, "merge-test") {
		t.Fatalf("merged document is missing the overlay or base values:\n%s", out)
	}
	if strings.Contains(out, "base.jsonl") {
		t.Fatalf("merged document still contains the replaced base value:\n%s", out)
	}
}

func TestConfigMergeWritesFileAndRemoves(t *testing.T) {
	dir, base, _ := writeMergeFiles(t)
	over := filepath.Join(dir, "remove.yaml")
	if err := os.WriteFile(over, []byte("sinks:\n  out:\n    debug: <<remove>>\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "nested", "effective.yaml")
	if code := cmdConfigMerge([]string{base, over, "--out", out}); code != 0 {
		t.Fatalf("config merge exit = %d", code)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "debug") {
		t.Fatalf("<<remove>> did not remove the sink plugin:\n%s", data)
	}
}

func TestConfigMergeOutputRoundTripsThroughVerify(t *testing.T) {
	dir, base, over := writeMergeFiles(t)
	merged := filepath.Join(dir, "merged.yaml")
	if code := cmdConfigMerge([]string{base, over, "--out", merged}); code != 0 {
		t.Fatalf("config merge exit = %d", code)
	}
	out, code := captureStdout(t, func() int {
		return cmdVerify([]string{"--config", merged}, true)
	})
	if code != 0 {
		t.Fatalf("merged output failed verify: %d\n%s", code, out)
	}
	var parsed verifyOutput
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatal(err)
	}
	if !parsed.OK {
		t.Fatalf("verify output = %+v", parsed)
	}
}

func TestConfigMergeUsage(t *testing.T) {
	if code := cmdConfig([]string{}, false); code != 2 {
		t.Fatalf("config with no subcommand = %d, want 2", code)
	}
	if code := cmdConfig([]string{"bogus"}, false); code != 2 {
		t.Fatalf("config bogus = %d, want 2", code)
	}
	if code := cmdConfigMerge([]string{"only-base.yaml"}); code != 2 {
		t.Fatalf("config merge with one file = %d, want 2", code)
	}
}

func TestVerifyOverlayFlag(t *testing.T) {
	_, base, over := writeMergeFiles(t)
	out, code := captureStdout(t, func() int {
		return cmdVerify([]string{"--config", base, "--overlay", over}, true)
	})
	if code != 0 {
		t.Fatalf("verify --overlay exit = %d\n%s", code, out)
	}
	var parsed verifyOutput
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatal(err)
	}
	if !parsed.OK || len(parsed.Overlays) != 1 {
		t.Fatalf("verify output = %+v", parsed)
	}
}

func TestRunRejectsOverlayWithConfigDir(t *testing.T) {
	var stdout, stderr bytes.Buffer
	env := &commands.Environment{Stdout: &stdout, Stderr: &stderr}
	code := NewApp().Run(context.Background(), env,
		[]string{"run", "--config-dir", t.TempDir(), "--overlay", "prod.yaml"})
	if code != 2 {
		t.Fatalf("run --config-dir --overlay exit = %d, want 2; stderr: %s", code, stderr.String())
	}
}
