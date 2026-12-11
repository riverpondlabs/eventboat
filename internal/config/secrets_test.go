package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func secretPipeline(value string) string {
	return `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: secret-test }
constants:
  token: "` + value + `"
sources:
  in: { file: { path: in.jsonl } }
sinks:
  out: { depends_on: [in], debug: {} }
`
}

func TestSecretEnvIsStringAndRecorded(t *testing.T) {
	t.Setenv("EVENTBOAT_TEST_SECRET", "12345")
	res := LoadBytes("pipeline.yaml", []byte(secretPipeline("${secret:env:EVENTBOAT_TEST_SECRET}")))
	if res.Diagnostics.HasErrors() {
		t.Fatalf("load: %+v", res.Diagnostics)
	}
	if got := res.Pipeline.Constants["token"]; got != "12345" {
		t.Fatalf("token = %#v (%T), want the string", got, got)
	}
	doc := res.Pipeline.Document()
	red := res.Pipeline.RedactDocument(doc)
	if got := red["constants"].(map[string]any)["token"]; got != "***" {
		t.Fatalf("redacted token = %v", got)
	}
}

func TestSecretFileRelativeToBaseDirAndTrimsNewline(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "token.txt"), []byte("file-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	res := LoadBytesIn("pipeline.yaml", dir, []byte(secretPipeline("${secret:file:token.txt}")))
	if res.Diagnostics.HasErrors() {
		t.Fatalf("load: %+v", res.Diagnostics)
	}
	if got := res.Pipeline.Constants["token"]; got != "file-secret" {
		t.Fatalf("token = %#v", got)
	}
}

func TestSecretEmbeddedInTextIsRedactedEverywhere(t *testing.T) {
	t.Setenv("EVENTBOAT_TEST_PASSWORD", "hunter2")
	src := secretPipeline("https://user:${secret:env:EVENTBOAT_TEST_PASSWORD}@example.test")
	res := LoadBytes("pipeline.yaml", []byte(src))
	if res.Diagnostics.HasErrors() {
		t.Fatalf("load: %+v", res.Diagnostics)
	}
	red := res.Pipeline.RedactDocument(res.Pipeline.Document())
	got := red["constants"].(map[string]any)["token"].(string)
	if strings.Contains(got, "hunter2") || !strings.Contains(got, "***") {
		t.Fatalf("embedded secret not redacted: %q", got)
	}
}

func TestSecretEscapedStaysLiteral(t *testing.T) {
	res := LoadBytes("pipeline.yaml", []byte(secretPipeline("$${secret:env:EVENTBOAT_TEST_UNSET}")))
	if res.Diagnostics.HasErrors() {
		t.Fatalf("load: %+v", res.Diagnostics)
	}
	if got := res.Pipeline.Constants["token"]; got != "${secret:env:EVENTBOAT_TEST_UNSET}" {
		t.Fatalf("token = %#v", got)
	}
}

func TestSecretErrors(t *testing.T) {
	dir := t.TempDir()
	cases := map[string]string{
		"unset env":    "${secret:env:EVENTBOAT_TEST_MISSING}",
		"missing file": "${secret:file:" + filepath.Join(dir, "absent") + "}",
		"bad source":   "${secret:vault:token}",
		"malformed":    "${secret:env}",
		"bad env name": "${secret:env:BAD-NAME}",
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			res := LoadBytes("pipeline.yaml", []byte(secretPipeline(value)))
			var found bool
			for _, d := range res.Diagnostics {
				if strings.HasPrefix(d.Code, "cfg_secret_") {
					found = true
					if strings.Contains(d.Message, "hunter2") {
						t.Fatal("diagnostic leaked a secret value")
					}
				}
			}
			if !found {
				t.Fatalf("want cfg_secret_* for %q, got %+v", value, res.Diagnostics)
			}
		})
	}
}
