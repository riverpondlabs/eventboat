package config

import (
	"fmt"
	"strings"
	"testing"
)

const timezonePipeline = `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: tz-test }
run: { mode: job, schedule: "0 1 * * *", timezone: %q }
sources:
  in: { file: { path: in.jsonl, on_eof: stop } }
sinks:
  out: { depends_on: [in], debug: {} }
`

func TestRunTimezoneLoads(t *testing.T) {
	res := LoadBytes("pipeline.yaml", []byte(sprintf(timezonePipeline, "Europe/Berlin")))
	if res.Diagnostics.HasErrors() {
		t.Fatalf("load: %+v", res.Diagnostics)
	}
	if got := res.Pipeline.Run.Timezone; got != "Europe/Berlin" {
		t.Fatalf("timezone = %q", got)
	}
}

func TestRunTimezoneRejectsInvalid(t *testing.T) {
	res := LoadBytes("pipeline.yaml", []byte(sprintf(timezonePipeline, "Mars/Olympus")))
	var found bool
	for _, d := range res.Diagnostics {
		if d.Code == "cfg_run_timezone" {
			found = true
			if d.Path != "/run/timezone" {
				t.Fatalf("path = %q", d.Path)
			}
		}
	}
	if !found {
		t.Fatalf("want cfg_run_timezone, got %+v", res.Diagnostics)
	}
}

func TestCronPrefixIsDeprecated(t *testing.T) {
	src := `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: tz-test }
run: { mode: job, schedule: "TZ=Europe/Berlin 0 1 * * *" }
sources:
  in: { file: { path: in.jsonl, on_eof: stop } }
sinks:
  out: { depends_on: [in], debug: {} }
`
	res := LoadBytes("pipeline.yaml", []byte(src))
	if res.Diagnostics.HasErrors() {
		t.Fatalf("prefix-only schedule must stay supported: %+v", res.Diagnostics)
	}
	var found bool
	for _, d := range res.Diagnostics {
		if d.Code == "cfg_deprecated" {
			found = true
			if !strings.Contains(d.Message, "TZ=") || d.Line == 0 {
				t.Fatalf("deprecation diagnostic = %+v", d)
			}
		}
	}
	if !found {
		t.Fatalf("want cfg_deprecated for the TZ= prefix, got %+v", res.Diagnostics)
	}
	if res.Pipeline.Run.Timezone != "" {
		t.Fatalf("timezone = %q, want the prefix still handled by the cron parser", res.Pipeline.Run.Timezone)
	}
}

func TestRunTimezoneConflictsWithCronPrefix(t *testing.T) {
	src := `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: tz-test }
run: { mode: job, schedule: "CRON_TZ=UTC 0 1 * * *", timezone: Europe/Berlin }
sources:
  in: { file: { path: in.jsonl, on_eof: stop } }
sinks:
  out: { depends_on: [in], debug: {} }
`
	res := LoadBytes("pipeline.yaml", []byte(src))
	var found bool
	for _, d := range res.Diagnostics {
		if d.Code == "cfg_run_timezone" {
			found = true
		}
	}
	if !found {
		t.Fatalf("want cfg_run_timezone conflict, got %+v", res.Diagnostics)
	}
}

func sprintf(format string, args ...any) string {
	return fmt.Sprintf(format, args...)
}
