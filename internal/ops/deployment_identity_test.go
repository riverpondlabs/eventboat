package ops

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/riverpondlabs/eventboat/internal/registry"
	"github.com/riverpondlabs/eventboat/internal/registry/builtin"
	"github.com/riverpondlabs/eventboat/internal/store"
	"github.com/riverpondlabs/eventboat/internal/testkit"
)

const identityYAML = `
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: identity-job }
run: { mode: job }
sources:
  in:
    decoder: json
    fakepull: { id: identity-feed }
sinks:
  out:
    depends_on: [in]
    file: { path: out.jsonl }
`

func newIdentityService(t *testing.T) *Service {
	t.Helper()
	testkit.ResetFakePull()
	reg := registry.New()
	if err := builtin.RegisterAll(reg); err != nil {
		t.Fatal(err)
	}
	if err := testkit.RegisterFakePull(reg); err != nil {
		t.Fatal(err)
	}
	owner := store.NewMemoryOwner()
	t.Cleanup(func() { _ = owner.Close() })
	svc := New(Options{DataDir: t.TempDir(), Reg: reg, Stores: owner})
	t.Cleanup(svc.Stop)
	return svc
}

func summaryInt64(t *testing.T, summary map[string]any, key string) int64 {
	t.Helper()
	v, ok := summary[key].(int64)
	if !ok {
		t.Fatalf("summary %s = %#v (%T), want int64", key, summary[key], summary[key])
	}
	return v
}

// Deployment identity is the operator's handle for "what is running":
// identical bytes keep the hash and bump the generation, Resume keeps the
// instance's identity, and Change/Pause/Resume/Remove never leave the status
// snapshot or the deployed file disagreeing with the service.
func TestDeploymentIdentityAndRemove(t *testing.T) {
	svc := newIdentityService(t)
	ctx := context.Background()

	first, err := svc.Deploy(ctx, identityYAML)
	if err != nil {
		t.Fatal(err)
	}
	hash := first["config_hash"].(string)
	if !strings.HasPrefix(hash, "sha256:") || len(hash) != len("sha256:")+64 {
		t.Fatalf("config_hash = %q, want sha256:<64 hex>", hash)
	}
	if got := summaryInt64(t, first, "generation"); got != 1 {
		t.Fatalf("first generation = %d, want 1", got)
	}
	st := pipelineStatus(t, svc, "identity-job")
	if st.ConfigHash != hash || st.Generation != 1 || st.DeployedAt.IsZero() {
		t.Fatalf("status identity = %+v, want hash %q generation 1", st, hash)
	}

	second, err := svc.Deploy(ctx, identityYAML)
	if err != nil {
		t.Fatal(err)
	}
	if got := second["config_hash"].(string); got != hash {
		t.Fatalf("same bytes changed hash: %q -> %q", hash, got)
	}
	if got := summaryInt64(t, second, "generation"); got != 2 {
		t.Fatalf("replacement generation = %d, want 2", got)
	}

	if err := svc.Pause("identity-job"); err != nil {
		t.Fatal(err)
	}
	if err := svc.Resume(ctx, "identity-job"); err != nil {
		t.Fatal(err)
	}
	afterResume := pipelineStatus(t, svc, "identity-job")
	if afterResume.ConfigHash != hash || afterResume.Generation != 2 {
		t.Fatalf("Resume changed identity: %+v", afterResume)
	}

	file := filepath.Join(svc.opts.DataDir, "pipelines", "identity-job.yaml")
	if _, err := os.Stat(file); err != nil {
		t.Fatalf("deployed file missing after deploy: %v", err)
	}
	if err := svc.Remove("identity-job"); err != nil {
		t.Fatal(err)
	}
	for _, st := range svc.Status() {
		if st.Pipeline == "identity-job" {
			t.Fatalf("removed pipeline still in status: %+v", st)
		}
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatalf("deployed file still exists after Remove: %v", err)
	}
	if err := svc.Remove("identity-job"); err == nil || !strings.Contains(err.Error(), "not deployed") {
		t.Fatalf("second Remove = %v, want not-deployed error", err)
	}

	// Removing the file leaves the store intact; a redeploy starts a new
	// process-local generation rather than pretending the old instance.
	third, err := svc.Deploy(ctx, identityYAML)
	if err != nil {
		t.Fatal(err)
	}
	if got := summaryInt64(t, third, "generation"); got != 1 {
		t.Fatalf("redeploy after Remove generation = %d, want 1", got)
	}
}
