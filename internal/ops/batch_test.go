package ops

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func batchPipeline(name, pollEvery string) string {
	return `
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: ` + name + ` }
sources:
  in:
    decoder: json
    file: { path: ` + name + `.jsonl` + pollEvery + ` }
sinks:
  out:
    depends_on: [in]
    debug: {}
`
}

func names(svc *Service) map[string]bool {
	out := map[string]bool{}
	for _, n := range svc.Names() {
		out[n] = true
	}
	return out
}

func TestDeployAllAppliesVerifiedSet(t *testing.T) {
	svc := newIdentityService(t)
	ctx := context.Background()
	summaries, err := svc.DeployAll(ctx, []string{batchPipeline("batch-a", ""), batchPipeline("batch-b", "")})
	if err != nil {
		t.Fatal(err)
	}
	if len(summaries) != 2 || summaries[0]["pipeline"] != "batch-a" || summaries[1]["pipeline"] != "batch-b" {
		t.Fatalf("summaries = %+v", summaries)
	}
	if got := names(svc); !got["batch-a"] || !got["batch-b"] {
		t.Fatalf("deployed = %v", got)
	}

	// The read-only batch validates the same all-or-nothing gate and writes
	// nothing.
	dry, err := svc.DryRunDeployAll([]string{batchPipeline("batch-c", "")})
	if err != nil {
		t.Fatal(err)
	}
	if len(dry) != 1 || dry[0]["deployed"] != false || dry[0]["pipeline"] != "batch-c" {
		t.Fatalf("dry summaries = %+v", dry)
	}
	if names(svc)["batch-c"] {
		t.Fatal("dry-run batch deployed batch-c")
	}
}

func TestDeployAllRejectsTheWholeSetBeforeWriting(t *testing.T) {
	svc := newIdentityService(t)
	ctx := context.Background()
	broken := "apiVersion: eventboat/v1\nkind: Pipeline\nmetadata: { name: batch-bad }\nsources: {}\nsinks:\n  out: { depends_on: [in], debug: {} }\n"
	_, err := svc.DeployAll(ctx, []string{batchPipeline("batch-ok", ""), broken})
	if err == nil || !strings.Contains(err.Error(), "nothing was applied") {
		t.Fatalf("err = %v", err)
	}
	if got := names(svc); len(got) != 0 {
		t.Fatalf("a rejected batch deployed %v", got)
	}
	if _, err := os.Stat(filepath.Join(svc.opts.DataDir, "pipelines", "batch-ok.yaml")); !os.IsNotExist(err) {
		t.Fatalf("a rejected batch wrote batch-ok.yaml: %v", err)
	}

	// Duplicate names are a property of the set, not of one document.
	_, err = svc.DeployAll(ctx, []string{batchPipeline("dup", ""), batchPipeline("dup", ", poll_every_ms: 300")})
	if err == nil || !strings.Contains(err.Error(), "declared more than once") {
		t.Fatalf("duplicate err = %v", err)
	}
}

// A failure after the pre-check must not leave a half-applied release: the
// pipelines already replaced are restored to their previous bytes.
func TestDeployAllRestoresAppliedPrefixOnFailure(t *testing.T) {
	svc := newIdentityService(t)
	ctx := context.Background()
	original := batchPipeline("batch-a", "")
	if _, err := svc.Deploy(ctx, original); err != nil {
		t.Fatal(err)
	}
	// B verifies but cannot be written: a directory occupies its deployed path.
	blocked := filepath.Join(svc.opts.DataDir, "pipelines", "batch-b.yaml")
	if err := os.MkdirAll(blocked, 0o755); err != nil {
		t.Fatal(err)
	}

	changed := batchPipeline("batch-a", ", poll_every_ms: 250")
	_, err := svc.DeployAll(ctx, []string{changed, batchPipeline("batch-b", "")})
	if err == nil || !strings.Contains(err.Error(), "batch-b") || !strings.Contains(err.Error(), "restored 1") {
		t.Fatalf("err = %v", err)
	}
	if got := names(svc); got["batch-b"] {
		t.Fatalf("failed batch left batch-b deployed: %v", got)
	}
	deployed, readErr := os.ReadFile(filepath.Join(svc.opts.DataDir, "pipelines", "batch-a.yaml"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if string(deployed) != original {
		t.Fatalf("batch-a was not restored:\n%s", deployed)
	}
	if st := pipelineStatus(t, svc, "batch-a"); st.ConfigHash != configHash(original) {
		t.Fatalf("batch-a hash = %s, want the pre-batch hash", st.ConfigHash)
	}
}
