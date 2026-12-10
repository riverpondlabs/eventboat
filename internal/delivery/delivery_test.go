package delivery

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
)

func TestClassifyAndKindOf(t *testing.T) {
	base := errors.New("boom")
	err := Classify(fmt.Errorf("wrap: %w", base), Unavailable)
	if got := KindOf(err); got != Unavailable {
		t.Fatalf("KindOf = %q", got)
	}
	if !errors.Is(err, base) {
		t.Fatal("Classify broke errors.Is through Unwrap")
	}
	if KindOf(base) != Other || KindOf(nil) != Other {
		t.Fatal("unclassified errors must be Other")
	}
	if Classify(nil, Timeout) != nil {
		t.Fatal("Classify(nil) must stay nil")
	}

	// A classified error wrapped again keeps its class.
	double := fmt.Errorf("outer: %w", err)
	if got := KindOf(double); got != Unavailable {
		t.Fatalf("doubly wrapped KindOf = %q", got)
	}
}

func TestParse(t *testing.T) {
	for _, k := range Kinds {
		if got, ok := Parse(string(k)); !ok || got != k {
			t.Fatalf("Parse(%q) = %q, %v", k, got, ok)
		}
	}
	if _, ok := Parse("transient"); ok {
		t.Fatal("unknown class accepted")
	}
}

func TestKindForStatus(t *testing.T) {
	cases := map[int]Kind{
		408: Timeout,
		429: RateLimited,
		400: Rejected,
		401: Rejected,
		404: Rejected,
		500: Unavailable,
		503: Unavailable,
		302: Other,
		200: Other,
	}
	for code, want := range cases {
		if got := KindForStatus(code); got != want {
			t.Fatalf("KindForStatus(%d) = %q, want %q", code, got, want)
		}
	}
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "timed out" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

type opErr struct{ timeout bool }

func (e opErr) Error() string   { return "dial failed" }
func (e opErr) Timeout() bool   { return e.timeout }
func (e opErr) Temporary() bool { return false }

func TestKindForTransport(t *testing.T) {
	if got := KindForTransport(context.DeadlineExceeded); got != Timeout {
		t.Fatalf("deadline = %q", got)
	}
	if got := KindForTransport(timeoutErr{}); got != Timeout {
		t.Fatalf("net timeout = %q", got)
	}
	if got := KindForTransport(opErr{}); got != Connection {
		t.Fatalf("net error = %q", got)
	}
	if got := KindForTransport(errors.New("weird")); got != Other {
		t.Fatalf("unclassified transport = %q", got)
	}
	// A real *net.OpError (the shape http.Client returns internally) is a
	// connection failure when it is not a timeout.
	if got := KindForTransport(&net.OpError{Op: "dial", Err: errors.New("refused")}); got != Connection {
		t.Fatalf("net.OpError = %q", got)
	}
}
