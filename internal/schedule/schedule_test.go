package schedule

import (
	"testing"
	"time"
)

func TestParseUsesTimezone(t *testing.T) {
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	utc, err := Parse("0 1 * * *", "UTC")
	if err != nil {
		t.Fatal(err)
	}
	ny, err := Parse("0 1 * * *", "America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	if got := utc.Next(from); got.UTC() != time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC) {
		t.Fatalf("UTC next = %s", got.UTC())
	}
	if got := ny.Next(from); got.UTC() != time.Date(2026, 1, 1, 6, 0, 0, 0, time.UTC) {
		t.Fatalf("New York next = %s, want 06:00 UTC", got.UTC())
	}
}

func TestParseEmptyTimezoneKeepsStandardParser(t *testing.T) {
	if _, err := Parse("0 1 * * *", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := Parse("CRON_TZ=Europe/Berlin 0 1 * * *", ""); err != nil {
		t.Fatalf("CRON_TZ prefix rejected: %v", err)
	}
}

func TestParseRejectsBadTimezone(t *testing.T) {
	if _, err := Parse("0 1 * * *", "Mars/Olympus"); err == nil {
		t.Fatal("bad timezone accepted")
	}
}
