package ops

import (
	"context"
	"strings"
	"testing"
)

func diffOf(t *testing.T, summary map[string]any) DeploymentDiff {
	t.Helper()
	d, ok := summary["diff"].(DeploymentDiff)
	if !ok {
		t.Fatalf("summary diff = %#v (%T)", summary["diff"], summary["diff"])
	}
	return d
}

func TestDryRunDeployReportsSemanticDiff(t *testing.T) {
	svc := newIdentityService(t)
	if _, err := svc.Deploy(context.Background(), identityYAML); err != nil {
		t.Fatal(err)
	}

	// Identical bytes: nothing to do.
	summary, err := svc.DryRunDeploy(identityYAML)
	if err != nil {
		t.Fatal(err)
	}
	d := diffOf(t, summary)
	if !d.Deployed || d.Changed || !d.Identical {
		t.Fatalf("identical dry run = %+v", d)
	}
	if summary["mode"] != "job" || summary["pipeline"] != "identity-job" {
		t.Fatalf("summary = %+v", summary)
	}

	// Labels and a sink config change: both surface, without values.
	changed := strings.Replace(identityYAML, "metadata: { name: identity-job }", "metadata: { name: identity-job, labels: { env: prod } }", 1)
	changed = strings.Replace(changed, "file: { path: out.jsonl }", "file: { path: out2.jsonl }", 1)
	summary, err = svc.DryRunDeploy(changed)
	if err != nil {
		t.Fatal(err)
	}
	d = diffOf(t, summary)
	if !d.Changed || d.Identical {
		t.Fatalf("changed dry run = %+v", d)
	}
	if len(d.Labels.Added) != 1 || d.Labels.Added[0] != "env" {
		t.Fatalf("labels diff = %+v", d.Labels)
	}
	if len(d.ChangedNodes) != 1 || d.ChangedNodes[0].Node != "out" ||
		len(d.ChangedNodes[0].Fields) != 1 || d.ChangedNodes[0].Fields[0] != "config" {
		t.Fatalf("node diff = %+v", d.ChangedNodes)
	}
	if len(d.AddedNodes)+len(d.RemovedNodes)+len(d.AddedEdges)+len(d.RemovedEdges) != 0 {
		t.Fatalf("unexpected topology diff: %+v", d)
	}

	// The dry run never touched the deployed file or the instance.
	st := pipelineStatus(t, svc, "identity-job")
	if st.Generation != 1 {
		t.Fatalf("dry run bumped generation to %d", st.Generation)
	}

	// A topology change reports added/removed nodes and edges.
	topology := strings.Replace(identityYAML, "sinks:\n  out:\n    depends_on: [in]",
		"transforms:\n  mid:\n    depends_on: [in]\n    script: |\n      payload.seen = True\nsinks:\n  out:\n    depends_on: [mid]", 1)
	summary, err = svc.DryRunDeploy(topology)
	if err != nil {
		t.Fatal(err)
	}
	d = diffOf(t, summary)
	if len(d.AddedNodes) != 1 || d.AddedNodes[0] != "mid" {
		t.Fatalf("added nodes = %+v", d.AddedNodes)
	}
	if len(d.AddedEdges) != 2 || d.AddedEdges[0] != "in->mid" || d.AddedEdges[1] != "mid->out" {
		t.Fatalf("added edges = %+v", d.AddedEdges)
	}
	if len(d.RemovedEdges) != 1 || d.RemovedEdges[0] != "in->out" {
		t.Fatalf("removed edges = %+v", d.RemovedEdges)
	}
	if len(d.ChangedNodes) != 0 {
		t.Fatalf("edge-only change reported node diffs = %+v", d.ChangedNodes)
	}
}

func TestDryRunDeployUndeployedAndRejectsBadConfig(t *testing.T) {
	svc := newIdentityService(t)
	summary, err := svc.DryRunDeploy(identityYAML)
	if err != nil {
		t.Fatal(err)
	}
	d := diffOf(t, summary)
	if d.Deployed || !d.Changed || d.Identical {
		t.Fatalf("fresh dry run = %+v", d)
	}
	if len(d.AddedNodes) != 2 {
		t.Fatalf("fresh added nodes = %+v", d.AddedNodes)
	}

	if _, err := svc.DryRunDeploy("kind: Pipeline\n"); err == nil || !strings.Contains(err.Error(), "dry run rejected") {
		t.Fatalf("invalid config error = %v", err)
	}
}
