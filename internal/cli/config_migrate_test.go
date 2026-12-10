package cli

import (
	"strings"
	"testing"

	"github.com/riverpondlabs/eventboat/internal/config"
)

const migrateSource = `# keep this comment
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: migrate-job }
run: { mode: job, schedule: "CRON_TZ=Europe/Berlin 0 1 * * *" }
sources:
  in: { file: { path: in.jsonl, on_eof: stop } }
sinks:
  out: { depends_on: [in], debug: {} }
`

func TestMigrateCronPrefix(t *testing.T) {
	out, changed, err := migrateCronPrefix([]byte(migrateSource))
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("prefix not migrated")
	}
	text := string(out)
	if strings.Contains(text, "CRON_TZ=") {
		t.Fatalf("prefix survived:\n%s", text)
	}
	if !strings.Contains(text, "timezone: Europe/Berlin") || !strings.Contains(text, `schedule: "0 1 * * *"`) {
		t.Fatalf("migrated document missing the new fields:\n%s", text)
	}
	if !strings.Contains(text, "# keep this comment") {
		t.Fatalf("comment lost:\n%s", text)
	}

	res := config.LoadBytes("migrated.yaml", out)
	if res.Diagnostics.HasErrors() {
		t.Fatalf("migrated document does not load: %+v", res.Diagnostics)
	}
	if res.Pipeline.Run.Timezone != "Europe/Berlin" || res.Pipeline.Run.Schedule != "0 1 * * *" {
		t.Fatalf("run = %+v", res.Pipeline.Run)
	}
}

func TestMigrateCronPrefixTZAndConflict(t *testing.T) {
	src := strings.Replace(migrateSource, "CRON_TZ=Europe/Berlin", "TZ=UTC", 1)
	out, changed, err := migrateCronPrefix([]byte(src))
	if err != nil || !changed {
		t.Fatalf("TZ= migration = %v, %v", changed, err)
	}
	if !strings.Contains(string(out), "timezone: UTC") {
		t.Fatalf("TZ= migration output:\n%s", out)
	}

	conflict := strings.Replace(migrateSource, `schedule: "CRON_TZ=Europe/Berlin 0 1 * * *"`,
		`schedule: "CRON_TZ=Europe/Berlin 0 1 * * *", timezone: UTC`, 1)
	if _, _, err := migrateCronPrefix([]byte(conflict)); err == nil {
		t.Fatal("conflicting run.timezone accepted")
	}
}

func TestMigrateCronPrefixNoopAndInvalid(t *testing.T) {
	out, changed, err := migrateCronPrefix([]byte("apiVersion: eventboat/v1\nkind: Pipeline\n"))
	if err != nil || changed || string(out) != "apiVersion: eventboat/v1\nkind: Pipeline\n" {
		t.Fatalf("no-prefix migration = %q, %v, %v", out, changed, err)
	}

	invalid := strings.Replace(migrateSource, "Europe/Berlin", "Mars/Olympus", 1)
	if _, _, err := migrateCronPrefix([]byte(invalid)); err == nil {
		t.Fatal("unknown timezone accepted")
	}

	noExpression := strings.Replace(migrateSource, "CRON_TZ=Europe/Berlin 0 1 * * *", "CRON_TZ=Europe/Berlin", 1)
	if _, _, err := migrateCronPrefix([]byte(noExpression)); err == nil {
		t.Fatal("prefix without a cron expression accepted")
	}
}
