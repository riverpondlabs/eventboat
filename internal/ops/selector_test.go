package ops

import (
	"context"
	"testing"
)

func selectorPipeline(name, labels string) string {
	return `
apiVersion: eventboat/v1
kind: Pipeline
metadata:
  name: ` + name + `
  labels: ` + labels + `
run: { mode: job }
sources:
  in:
    decoder: json
    fakepull: { id: ` + name + `-feed }
sinks:
  out:
    depends_on: [in]
    file: { path: ` + name + `.jsonl }
`
}

func TestLabelSelectorParseAndMatch(t *testing.T) {
	cases := []struct {
		selector string
		labels   map[string]string
		want     bool
	}{
		{"", map[string]string{"env": "prod"}, true},
		{"env=prod", map[string]string{"env": "prod"}, true},
		{"env=prod", map[string]string{"env": "dev"}, false},
		{"env!=prod", map[string]string{"env": "dev"}, true},
		{"env!=prod", map[string]string{}, true},
		{"env", map[string]string{"env": ""}, true},
		{"!env", map[string]string{}, true},
		{"!env", map[string]string{"env": "prod"}, false},
		{"env=prod,team", map[string]string{"env": "prod", "team": "platform"}, true},
		{"env=prod,team=platform", map[string]string{"env": "prod", "team": "data"}, false},
	}
	for _, tc := range cases {
		terms, err := parseLabelSelector(tc.selector)
		if err != nil {
			t.Fatalf("parse %q: %v", tc.selector, err)
		}
		if got := matchLabels(tc.labels, terms); got != tc.want {
			t.Fatalf("match %q on %v = %v, want %v", tc.selector, tc.labels, got, tc.want)
		}
	}
	for _, bad := range []string{"=prod", "has space=1", "env=a/b", "env=prod,", "!!"} {
		if _, err := parseLabelSelector(bad); err == nil {
			t.Fatalf("selector %q accepted", bad)
		}
	}
}

func TestStatusMatchingLabels(t *testing.T) {
	svc := newIdentityService(t)
	ctx := context.Background()
	if _, err := svc.Deploy(ctx, selectorPipeline("label-prod", `{ env: prod, team: platform }`)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Deploy(ctx, selectorPipeline("label-stage", `{ env: staging, debug: "" }`)); err != nil {
		t.Fatal(err)
	}

	out, err := svc.StatusMatching("env=prod")
	if err != nil || len(out) != 1 || out[0].Pipeline != "label-prod" {
		t.Fatalf("env=prod = %+v, %v", out, err)
	}
	if out[0].Labels["team"] != "platform" {
		t.Fatalf("status labels = %+v", out[0].Labels)
	}
	if out, err := svc.StatusMatching("team"); err != nil || len(out) != 1 {
		t.Fatalf("team exists = %+v, %v", out, err)
	}
	if out, err := svc.StatusMatching("!debug"); err != nil || len(out) != 1 || out[0].Pipeline != "label-prod" {
		t.Fatalf("!debug = %+v, %v", out, err)
	}
	if out, err := svc.StatusMatching(""); err != nil || len(out) != 2 {
		t.Fatalf("empty selector = %+v, %v", out, err)
	}
	if _, err := svc.StatusMatching("env==prod"); err == nil {
		t.Fatal("malformed selector accepted")
	}
}
