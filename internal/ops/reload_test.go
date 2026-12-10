package ops

import (
	"context"
	"strings"
	"testing"
)

// A rejected directory reload must not read as an instance failure: the
// deployed pipeline keeps running and status reports the rejection separately,
// until a write path succeeds.
func TestReloadFailureSurfacesUnlessCleared(t *testing.T) {
	svc := newIdentityService(t)
	if _, err := svc.Deploy(context.Background(), identityYAML); err != nil {
		t.Fatal(err)
	}
	svc.RecordReloadFailure("identity-job", "identity.yaml: deploy rejected: bad edge")
	svc.RecordReloadFailure("", "nameless docs are ignored") // no pipeline to attribute it to

	st := pipelineStatus(t, svc, "identity-job")
	if st.Status != stateRunning {
		t.Fatalf("status = %q, want running while the old version still serves", st.Status)
	}
	if !strings.Contains(st.LastReloadError, "bad edge") || st.LastReloadAt.IsZero() {
		t.Fatalf("reload record = %q at %v", st.LastReloadError, st.LastReloadAt)
	}

	// Any successful write proves the deployed bytes are current.
	if _, err := svc.Deploy(context.Background(), identityYAML); err != nil {
		t.Fatal(err)
	}
	st = pipelineStatus(t, svc, "identity-job")
	if st.LastReloadError != "" || !st.LastReloadAt.IsZero() {
		t.Fatalf("successful deploy kept reload record = %q at %v", st.LastReloadError, st.LastReloadAt)
	}
}
