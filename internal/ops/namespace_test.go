package ops

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/riverpondlabs/eventboat/internal/store"
	"github.com/riverpondlabs/eventboat/internal/testkit"
)

func namespacedPipeline(ns, name string) string {
	return strings.Replace(batchPipeline(name, ""), "metadata: { name: "+name+" }", "metadata: { name: "+name+", namespace: "+ns+" }", 1)
}

// The same metadata.name may exist in two namespaces: each is its own
// deployment (file, lifecycle, status entry and API handle), and removing one
// leaves the other running.
func TestNamespaceQualifiesDeploymentIdentity(t *testing.T) {
	svc := newIdentityService(t)
	ctx := context.Background()
	if _, err := svc.Deploy(ctx, namespacedPipeline("team-a", "shared")); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Deploy(ctx, namespacedPipeline("team-b", "shared")); err != nil {
		t.Fatal(err)
	}
	if got := svc.Names(); len(got) != 2 || got[0] != "team-a/shared" || got[1] != "team-b/shared" {
		t.Fatalf("names = %v", got)
	}
	for _, key := range []string{"team-a/shared", "team-b/shared"} {
		ns, name, _ := strings.Cut(key, "/")
		st := pipelineStatus(t, svc, key)
		if st.Namespace != ns || st.Pipeline != key {
			t.Fatalf("status for %s = pipeline %q namespace %q", key, st.Pipeline, st.Namespace)
		}
		if _, err := os.Stat(filepath.Join(svc.opts.DataDir, "pipelines", ns+"@"+name+".yaml")); err != nil {
			t.Fatalf("%s deployed file: %v", key, err)
		}
	}

	// A bare pipeline with the same name is a third identity, not a redeploy.
	if _, err := svc.Deploy(ctx, batchPipeline("shared", "")); err != nil {
		t.Fatal(err)
	}
	if len(svc.Names()) != 3 {
		t.Fatalf("names after bare deploy = %v", svc.Names())
	}

	if err := svc.Remove("team-a/shared"); err != nil {
		t.Fatal(err)
	}
	if got := names(svc); !got["team-b/shared"] || !got["shared"] || got["team-a/shared"] {
		t.Fatalf("names after remove = %v", got)
	}
}

// Job run history is written by the manager under the unqualified name inside
// the pipeline's own (qualified) store: triggering and reading by key must
// find the same rows, or a namespaced job's history would read as empty.
func TestNamespacedJobHistoryIsReachableByKey(t *testing.T) {
	svc := newIdentityService(t)
	dir := t.TempDir()
	job := ownerTestYAML("ns-job", "ns-feed", filepath.Join(dir, "out.jsonl"))
	job = strings.Replace(job, "metadata: { name: ns-job }", "metadata: { name: ns-job, namespace: team }", 1)
	if _, err := svc.Deploy(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	testkit.FakePull("ns-feed").StageJSON(`{"i":1}`, "c1")
	jr, err := svc.Trigger(context.Background(), "team/ns-job", nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if jr.Status != store.JobSuccess {
		t.Fatalf("run status = %s", jr.Status)
	}
	runs, err := svc.Jobs("team/ns-job", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].RunID != jr.RunID {
		t.Fatalf("jobs by key = %+v, want the triggered run", runs)
	}
}

// Batch deploys and their compensation snapshots use the qualified file name:
// two namespaced pipelines writing to one flat directory must not overwrite
// each other.
func TestDeployAllKeepsNamespaceFilesDistinct(t *testing.T) {
	svc := newIdentityService(t)
	ctx := context.Background()
	if _, err := svc.DeployAll(ctx, []string{namespacedPipeline("team-a", "svc"), namespacedPipeline("team-b", "svc")}); err != nil {
		t.Fatal(err)
	}
	for _, base := range []string{"team-a@svc.yaml", "team-b@svc.yaml"} {
		if _, err := os.Stat(filepath.Join(svc.opts.DataDir, "pipelines", base)); err != nil {
			t.Fatalf("%s: %v", base, err)
		}
	}
}
