package engine

import (
	"testing"
	"time"
)

func TestBackoffDelay(t *testing.T) {
	base := 100 * time.Millisecond
	cases := []struct {
		name    string
		policy  deliveryPolicy
		attempt int
		want    time.Duration
	}{
		{"exponential", deliveryPolicy{backoff: "exponential"}, 1, 100 * time.Millisecond},
		{"exponential doubles", deliveryPolicy{backoff: "exponential"}, 3, 400 * time.Millisecond},
		{"constant", deliveryPolicy{backoff: "constant"}, 3, 100 * time.Millisecond},
		{"cap", deliveryPolicy{backoff: "exponential", maxInterval: 250 * time.Millisecond}, 4, 250 * time.Millisecond},
		{"cap below base", deliveryPolicy{backoff: "constant", maxInterval: 50 * time.Millisecond}, 1, 50 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := backoffDelay(tc.policy, tc.attempt, base); got != tc.want {
				t.Fatalf("delay = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestBackoffDelayFullJitterStaysInRange(t *testing.T) {
	base := 100 * time.Millisecond
	policy := deliveryPolicy{backoff: "exponential", jitter: "full"}
	for attempt := 1; attempt <= 6; attempt++ {
		limit := base << (attempt - 1)
		if limit > 30*time.Second {
			limit = 30 * time.Second
		}
		for i := 0; i < 50; i++ {
			got := backoffDelay(policy, attempt, base)
			if got < 0 || got > limit {
				t.Fatalf("attempt %d: jittered delay %v outside [0, %v]", attempt, got, limit)
			}
		}
	}
}
