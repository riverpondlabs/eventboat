package ops

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/riverpondlabs/eventboat/internal/config"
	"github.com/riverpondlabs/eventboat/internal/registry"
	"github.com/riverpondlabs/eventboat/internal/registry/builtin"
	"github.com/riverpondlabs/eventboat/internal/store"
)

func grpcPolicyPipeline(section config.Section, command string) *config.Pipeline {
	node := &config.Node{
		Name: "x", Section: section,
		Grpc: &config.GrpcConfig{Command: []string{command}},
	}
	p := &config.Pipeline{Order: []string{"x"}}
	switch section {
	case config.SectionSource:
		p.Sources = map[string]*config.Node{"x": node}
	case config.SectionTransform:
		p.Transforms = map[string]*config.Node{"x": node}
	default:
		p.Sinks = map[string]*config.Node{"x": node}
	}
	return p
}

func TestCheckExecPolicy(t *testing.T) {
	cases := []struct {
		name    string
		policy  *ExecPolicy
		section config.Section
		command string
		wantErr string
	}{
		{"nil policy is unrestricted", nil, config.SectionSource, "./ext", ""},
		{"allow with no list", &ExecPolicy{Allow: true}, config.SectionSink, "./ext", ""},
		{"deny names the node and command", &ExecPolicy{Allow: false}, config.SectionSource, "./ext", "sources/x (./ext)"},
		{"allowlist match", &ExecPolicy{Allow: true, Commands: []string{"./plugins/*"}}, config.SectionSource, "./plugins/ticker", ""},
		{"allowlist miss", &ExecPolicy{Allow: true, Commands: []string{"./plugins/*"}}, config.SectionTransform, "./other", "transforms/x (./other)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := &Service{opts: Options{ExecPolicy: tc.policy}}
			err := svc.checkExecPolicy(grpcPolicyPipeline(tc.section, tc.command))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("checkExecPolicy = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("checkExecPolicy = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

// The boundary is enforced after verify and before the deployed file is
// written: a denied grpc deploy leaves no artifact behind.
func TestDeployRejectsDeniedGrpcCommand(t *testing.T) {
	reg := registry.New()
	if err := builtin.RegisterAll(reg); err != nil {
		t.Fatal(err)
	}
	dataDir := t.TempDir()
	manifestDir := filepath.Join(dataDir, "pipelines", "plugin")
	if err := os.MkdirAll(manifestDir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest := `{"kind":"source","name":"ext","version":1,"config_schema":{"type":"object","additionalProperties":false}}`
	if err := os.WriteFile(filepath.Join(manifestDir, "manifest.json"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	owner := store.NewMemoryOwner()
	t.Cleanup(func() { _ = owner.Close() })
	svc := New(Options{
		DataDir: dataDir, Reg: reg, Stores: owner,
		ExecPolicy: &ExecPolicy{Allow: false},
	})
	t.Cleanup(svc.Stop)

	_, err := svc.Deploy(context.Background(), `
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: policy-grpc }
sources:
  in:
    ext: {}
    grpc: { command: ["./ext"], schema: "./plugin/manifest.json" }
sinks:
  out: { depends_on: [in], debug: {} }
`)
	if err == nil || !strings.Contains(err.Error(), "plugins.allow_exec") || !strings.Contains(err.Error(), "sources/in") {
		t.Fatalf("Deploy = %v, want an execution-policy rejection naming sources/in", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "pipelines", "policy-grpc.yaml")); !os.IsNotExist(err) {
		t.Fatalf("denied deploy wrote a deployed file: %v", err)
	}
}
