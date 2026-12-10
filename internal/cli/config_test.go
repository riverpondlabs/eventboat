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
transforms:
  t: { depends_on: [in], split: {} }
sinks:
  out: { depends_on: [t], debug: {} }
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

func TestConfigShowEffectiveDefaults(t *testing.T) {
	_, base, _ := writeMergeFiles(t)
	out, code := captureStdout(t, func() int {
		return cmdConfigShow([]string{"--config", base, "--effective"})
	})
	if code != 0 {
		t.Fatalf("config show exit = %d", code)
	}
	for _, want := range []string{
		"decoder: json", "encoder: json", "workers: 1",
		"edge_defaults:", "delivery:", "retries: 3", "backoff: exponential",
		"required: true", "max_events: 128",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("effective output missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "workers: 1\n    encoder") {
		t.Fatal("unexpected shape")
	}
}

func TestConfigShowEffectiveRoundTripsThroughVerify(t *testing.T) {
	dir, base, over := writeMergeFiles(t)
	out, code := captureStdout(t, func() int {
		return cmdConfigShow([]string{"--config", base, "--overlay", over, "--effective"})
	})
	if code != 0 {
		t.Fatalf("config show exit = %d", code)
	}
	effective := filepath.Join(dir, "effective.yaml")
	if err := os.WriteFile(effective, []byte(out), 0o644); err != nil {
		t.Fatal(err)
	}
	verifyOut, verifyCode := captureStdout(t, func() int {
		return cmdVerify([]string{"--config", effective}, true)
	})
	if verifyCode != 0 {
		t.Fatalf("effective output failed verify: %d\n%s\n--- document ---\n%s", verifyCode, verifyOut, out)
	}
	var parsed verifyOutput
	if err := json.Unmarshal([]byte(verifyOut), &parsed); err != nil {
		t.Fatal(err)
	}
	if !parsed.OK {
		t.Fatalf("verify output = %+v", parsed)
	}
	if !strings.Contains(out, "prod.jsonl") {
		t.Fatalf("effective output did not apply the overlay:\n%s", out)
	}
}

func TestConfigShowRedactsByDefault(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "pipeline.yaml")
	content := `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: show-test }
constants: { api_token: super-secret }
sources:
  in: { file: { path: in.jsonl } }
sinks:
  out: { depends_on: [in], debug: {} }
`
	if err := os.WriteFile(base, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	out, code := captureStdout(t, func() int {
		return cmdConfigShow([]string{"--config", base, "--format", "json"})
	})
	if code != 0 {
		t.Fatalf("config show exit = %d", code)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(out), &doc); err != nil {
		t.Fatal(err)
	}
	constants := doc["constants"].(map[string]any)
	if constants["api_token"] != "***" {
		t.Fatalf("api_token = %v, want redacted", constants["api_token"])
	}
	if strings.Contains(out, "super-secret") {
		t.Fatal("secret leaked through redaction")
	}

	raw, code := captureStdout(t, func() int {
		return cmdConfigShow([]string{"--config", base, "--no-redact"})
	})
	if code != 0 {
		t.Fatalf("config show --no-redact exit = %d", code)
	}
	if !strings.Contains(raw, "super-secret") {
		t.Fatalf("--no-redact did not show the value:\n%s", raw)
	}
}

func TestConfigShowUsage(t *testing.T) {
	if code := cmdConfigShow(nil); code != 2 {
		t.Fatalf("config show without --config = %d, want 2", code)
	}
	_, base, _ := writeMergeFiles(t)
	if code := cmdConfigShow([]string{"--config", base, "--format", "toml"}); code != 2 {
		t.Fatalf("config show bad format = %d, want 2", code)
	}
}

func TestConfigShowEffectiveCombinesOverlayConstantsAndEnvDefault(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "pipeline.yaml")
	over := filepath.Join(dir, "prod.yaml")
	content := `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: combo-test }
constants: { batch_size: 7 }
sources:
  in: { file: { path: "${EVENTBOAT_TEST_SHOW_INPUT_UNSET:-in.jsonl}" } }
sinks:
  out:
    depends_on: [in]
    debug: {}
    batch: { size: "${constants.batch_size}" }
`
	if err := os.WriteFile(base, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(over, []byte("sinks:\n  out:\n    debug: { prefix: prod }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, code := captureStdout(t, func() int {
		return cmdConfigShow([]string{"--config", base, "--overlay", over, "--effective"})
	})
	if code != 0 {
		t.Fatalf("config show exit = %d\n%s", code, out)
	}
	for _, want := range []string{"path: in.jsonl", "size: 7", "prefix: prod", "retries: 3"} {
		if !strings.Contains(out, want) {
			t.Errorf("effective combo output missing %q:\n%s", want, out)
		}
	}
}

func TestConfigShowRedactsSecretValues(t *testing.T) {
	t.Setenv("EVENTBOAT_SHOW_SECRET", "s3cr3t")
	dir := t.TempDir()
	base := filepath.Join(dir, "pipeline.yaml")
	content := `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: secret-show }
constants:
  endpoint: "https://user:${secret:env:EVENTBOAT_SHOW_SECRET}@example.test"
sources:
  in: { file: { path: in.jsonl } }
sinks:
  out: { depends_on: [in], debug: {} }
`
	if err := os.WriteFile(base, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	out, code := captureStdout(t, func() int {
		return cmdConfigShow([]string{"--config", base})
	})
	if code != 0 {
		t.Fatalf("config show exit = %d", code)
	}
	if strings.Contains(out, "s3cr3t") || !strings.Contains(out, "***") {
		t.Fatalf("secret not redacted:\n%s", out)
	}
	raw, code := captureStdout(t, func() int {
		return cmdConfigShow([]string{"--config", base, "--no-redact"})
	})
	if code != 0 {
		t.Fatalf("config show --no-redact exit = %d", code)
	}
	if !strings.Contains(raw, "s3cr3t") {
		t.Fatalf("--no-redact did not show the secret:\n%s", raw)
	}
}
