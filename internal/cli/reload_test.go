package cli

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/riverpondlabs/eventboat/internal/ops"
	"github.com/riverpondlabs/eventboat/internal/store"
)

func reloadPipeline(name string) string {
	return `
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: ` + name + ` }
sources:
  in:
    decoder: json
    file: { path: ` + name + `.jsonl }
sinks:
  out:
    depends_on: [in]
    debug: {}
`
}

// Prune is opt-in and conservative: a missing file removes the pipeline, but
// one unreadable or unnamed document suppresses all pruning for that reload —
// a transiently incomplete mount must not undeploy the directory.
func TestReloadDirPrune(t *testing.T) {
	reg, err := commandRegistry()
	if err != nil {
		t.Fatal(err)
	}
	dir, dataDir := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.yaml"), []byte(reloadPipeline("prune-a")), 0o644); err != nil {
		t.Fatal(err)
	}
	bPath := filepath.Join(dir, "b.yaml")
	if err := os.WriteFile(bPath, []byte(reloadPipeline("prune-b")), 0o644); err != nil {
		t.Fatal(err)
	}
	owner := store.NewMemoryOwner()
	t.Cleanup(func() { _ = owner.Close() })
	svc := ops.New(ops.Options{DataDir: dataDir, Reg: reg, Stores: owner})
	t.Cleanup(svc.Stop)
	ctx := context.Background()

	if n, removed, err := reloadDir(ctx, svc, dir, dataDir, false, false); err != nil || n != 2 || removed != 0 {
		t.Fatalf("initial reload = %d deployed, %d removed, %v; want 2, 0, nil", n, removed, err)
	}
	if err := os.Remove(bPath); err != nil {
		t.Fatal(err)
	}
	brokenPath := filepath.Join(dir, "broken.yaml")
	if err := os.WriteFile(brokenPath, []byte("apiVersion: [\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, removed, err := reloadDir(ctx, svc, dir, dataDir, true, false); err == nil || removed != 0 {
		t.Fatalf("prune with a broken file = %d removed, %v; want 0 and the parse error", removed, err)
	}
	if len(svc.Names()) != 2 {
		t.Fatalf("broken file pruned a pipeline: %v", svc.Names())
	}
	if err := os.Remove(brokenPath); err != nil {
		t.Fatal(err)
	}
	if _, removed, err := reloadDir(ctx, svc, dir, dataDir, true, false); err != nil || removed != 1 {
		t.Fatalf("prune = %d removed, %v; want 1, nil", removed, err)
	}
	names := svc.Names()
	if len(names) != 1 || names[0] != "prune-a" {
		t.Fatalf("names after prune = %v, want [prune-a]", names)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "pipelines", "prune-b.yaml")); !os.IsNotExist(err) {
		t.Fatalf("pruned deployed file still exists: %v", err)
	}
}

// Rethink follow-up 2026-09-24 (supplement D): the SIGHUP reload deploys the
// new or changed files only — an unchanged file is skipped, so a reload is
// not a drain-and-swap of everything.
func TestReloadDirDeploysChangedOnly(t *testing.T) {
	reg, err := commandRegistry()
	if err != nil {
		t.Fatal(err)
	}
	dir, dataDir := t.TempDir(), t.TempDir()
	path := filepath.Join(dir, "p.yaml")
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(`
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: reload }
sources:
  in:
    decoder: json
    file: { path: in.jsonl }
sinks:
  out:
    depends_on: [in]
    debug: {}
`)

	owner := store.NewMemoryOwner()
	t.Cleanup(func() { _ = owner.Close() })
	svc := ops.New(ops.Options{DataDir: dataDir, Reg: reg, Stores: owner})
	t.Cleanup(svc.Stop)
	ctx := context.Background()

	if n, _, err := reloadDir(ctx, svc, dir, dataDir, false, false); err != nil || n != 1 {
		t.Fatalf("first reload = %d, %v; want 1, nil", n, err)
	}
	if n, _, err := reloadDir(ctx, svc, dir, dataDir, false, false); err != nil || n != 0 {
		t.Fatalf("unchanged reload = %d, %v; want 0, nil", n, err)
	}

	// A byte-level change redeploys (the comparison is the deployed copy).
	write(`
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: reload }
sources:
  in:
    decoder: json
    file: { path: in.jsonl, poll_every_ms: 500 }
sinks:
  out:
    depends_on: [in]
    debug: {}
`)
	if n, _, err := reloadDir(ctx, svc, dir, dataDir, false, false); err != nil || n != 1 {
		t.Fatalf("changed reload = %d, %v; want 1, nil", n, err)
	}

	// A broken file is reported but does not stop the healthy ones.
	write(`apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: reload }
sources: {}
sinks:
  out: { depends_on: [in], debug: {} }
`)
	if n, _, err := reloadDir(ctx, svc, dir, dataDir, false, false); err == nil {
		t.Fatalf("broken reload = %d, nil; want the verify error", n)
	}

	// The rejection is attributed to the pipeline it was meant to replace,
	// while the previously deployed version keeps running; the next good
	// reload clears the record.
	st := reloadStatus(t, svc, "reload")
	if st.Status != "running" || !strings.Contains(st.LastReloadError, "deploy rejected") {
		t.Fatalf("after broken reload: status %q, reload error %q", st.Status, st.LastReloadError)
	}
	write(`
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: reload }
sources:
  in:
    decoder: json
    file: { path: in.jsonl, poll_every_ms: 250 }
sinks:
  out:
    depends_on: [in]
    debug: {}
`)
	if n, _, err := reloadDir(ctx, svc, dir, dataDir, false, false); err != nil || n != 1 {
		t.Fatalf("fixed reload = %d, %v; want 1, nil", n, err)
	}
	if st := reloadStatus(t, svc, "reload"); st.LastReloadError != "" || !st.LastReloadAt.IsZero() {
		t.Fatalf("fixed reload kept record %q at %v", st.LastReloadError, st.LastReloadAt)
	}
}

func reloadStatus(t *testing.T, svc *ops.Service, name string) ops.PipelineStatus {
	t.Helper()
	for _, st := range svc.Status() {
		if st.Pipeline == name {
			return st
		}
	}
	t.Fatalf("pipeline %q not in status", name)
	return ops.PipelineStatus{}
}

// Namespace-qualified pipelines are separate deployments even when they share
// metadata.name: the reload compares and prunes by key, and their deployed
// copies live in distinct files in the flat pipelines directory.
func TestReloadDirNamespacedPipelines(t *testing.T) {
	reg, err := commandRegistry()
	if err != nil {
		t.Fatal(err)
	}
	dir, dataDir := t.TempDir(), t.TempDir()
	write := func(rel, ns, name string) {
		t.Helper()
		path := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		body := strings.Replace(reloadPipeline(name), "metadata: { name: "+name+" }", "metadata: { name: "+name+", namespace: "+ns+" }", 1)
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("a/shared.yaml", "team-a", "shared")
	write("b/shared.yaml", "team-b", "shared")
	owner := store.NewMemoryOwner()
	t.Cleanup(func() { _ = owner.Close() })
	svc := ops.New(ops.Options{DataDir: dataDir, Reg: reg, Stores: owner})
	t.Cleanup(svc.Stop)
	ctx := context.Background()

	if n, _, err := reloadDir(ctx, svc, dir, dataDir, false, true); err != nil || n != 2 {
		t.Fatalf("initial reload = %d, %v; want 2", n, err)
	}
	if got := svc.Names(); len(got) != 2 || got[0] != "team-a/shared" || got[1] != "team-b/shared" {
		t.Fatalf("names = %v", got)
	}
	for _, base := range []string{"team-a@shared.yaml", "team-b@shared.yaml"} {
		if _, err := os.Stat(filepath.Join(dataDir, "pipelines", base)); err != nil {
			t.Fatalf("%s: %v", base, err)
		}
	}
	// An unchanged reload re-reads both files and deploys neither (the
	// comparison uses the qualified deployed path).
	if n, _, err := reloadDir(ctx, svc, dir, dataDir, false, true); err != nil || n != 0 {
		t.Fatalf("unchanged reload = %d, %v; want 0", n, err)
	}
	// Prune removes only the pipeline whose file disappeared.
	if err := os.Remove(filepath.Join(dir, "a", "shared.yaml")); err != nil {
		t.Fatal(err)
	}
	if _, removed, err := reloadDir(ctx, svc, dir, dataDir, true, true); err != nil || removed != 1 {
		t.Fatalf("prune = %d removed, %v; want 1", removed, err)
	}
	if got := namesOf(svc); !got["team-b/shared"] || got["team-a/shared"] {
		t.Fatalf("names after prune = %v", got)
	}
}

func namesOf(svc *ops.Service) map[string]bool {
	out := map[string]bool{}
	for _, n := range svc.Names() {
		out[n] = true
	}
	return out
}

// Recursive mode walks subdirectories (tenant/team layouts) but ignores
// hidden directories; the default stays top-level-only.
func TestReloadDirRecursive(t *testing.T) {
	reg, err := commandRegistry()
	if err != nil {
		t.Fatal(err)
	}
	dir, dataDir := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "top.yaml"), []byte(reloadPipeline("rec-top")), 0o644); err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(dir, "team-a")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "nested.yaml"), []byte(reloadPipeline("rec-nested")), 0o644); err != nil {
		t.Fatal(err)
	}
	hidden := filepath.Join(dir, ".git")
	if err := os.MkdirAll(hidden, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hidden, "skip.yaml"), []byte(reloadPipeline("rec-hidden")), 0o644); err != nil {
		t.Fatal(err)
	}
	owner := store.NewMemoryOwner()
	t.Cleanup(func() { _ = owner.Close() })
	svc := ops.New(ops.Options{DataDir: dataDir, Reg: reg, Stores: owner})
	t.Cleanup(svc.Stop)
	ctx := context.Background()

	if n, _, err := reloadDir(ctx, svc, dir, dataDir, false, false); err != nil || n != 1 {
		t.Fatalf("top-level reload = %d, %v; want 1", n, err)
	}
	if n, _, err := reloadDir(ctx, svc, dir, dataDir, false, true); err != nil || n != 1 {
		t.Fatalf("recursive reload = %d, %v; want the nested file only", n, err)
	}
	if len(svc.Names()) != 2 {
		t.Fatalf("deployed = %v, want top + nested", svc.Names())
	}
}
