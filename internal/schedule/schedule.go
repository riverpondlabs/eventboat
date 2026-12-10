// Package schedule parses run.schedule for job pipelines. It adds one thing
// to robfig/cron's standard parser: an explicit IANA timezone. Without
// run.timezone the parser keeps its historical behavior (time.Local, and the
// cron CRON_TZ=/TZ= prefix), so existing schedules do not move.
package schedule

import (
	"fmt"
	"time"

	"github.com/robfig/cron/v3"
)

// Schedule is the parsed schedule type, re-exported so callers need only this
// package.
type Schedule = cron.Schedule

// Parse parses a standard 5-field cron expression in timezone. An empty
// timezone delegates to cron.ParseStandard unchanged.
func Parse(spec, timezone string) (cron.Schedule, error) {
	if timezone == "" {
		return cron.ParseStandard(spec)
	}
	if _, err := time.LoadLocation(timezone); err != nil {
		return nil, fmt.Errorf("timezone %q: %w", timezone, err)
	}
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
	return parser.Parse("CRON_TZ=" + timezone + " " + spec)
}
