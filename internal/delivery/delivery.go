// Package delivery defines the failure taxonomy shared by sink plugins, the
// configuration/IR model and the engine's retry policy. A sink classifies
// what went wrong at the seam (registry.Sink.Write returns one of these
// wrapped errors); the engine reads the class back with KindOf and decides
// whether the inbound edge's `delivery.retry_on` allows another attempt.
//
// Classification is never derived by matching error text — plugins attach it
// explicitly. An error without a class is Other, which is what third-party
// gRPC plugins report (their ABI carries only the message today).
package delivery

import (
	"context"
	"errors"
	"net"
)

// Kind is one class of sink failure. The values are the config vocabulary
// (`delivery.retry_on: [timeout, connection, ...]`), so they are stable
// identifiers, not display strings.
type Kind string

const (
	// Timeout: the write exceeded the edge timeout or a transport deadline.
	Timeout Kind = "timeout"
	// Connection: the transport could not reach the peer (refused, reset,
	// DNS). Retrying can succeed once the peer returns.
	Connection Kind = "connection"
	// RateLimited: the peer asked for pushback (HTTP 429).
	RateLimited Kind = "rate_limited"
	// Unavailable: the peer is up but not serving (HTTP 5xx, service
	// unavailable). Retrying can succeed.
	Unavailable Kind = "unavailable"
	// Rejected: the peer refused the payload itself (non-retryable HTTP 4xx,
	// schema/validation failures, encoding errors). Retrying sends the same
	// bad bytes again.
	Rejected Kind = "rejected"
	// Other: the sink did not classify the failure (third-party plugins).
	Other Kind = "other"
)

// Kinds lists every class in a stable order for schemas, docs and validation.
var Kinds = []Kind{Timeout, Connection, RateLimited, Unavailable, Rejected, Other}

// Parse reports whether s names a class.
func Parse(s string) (Kind, bool) {
	for _, k := range Kinds {
		if string(k) == s {
			return k, true
		}
	}
	return "", false
}

// Error wraps a sink failure with its class. Sinks return it from Write;
// Unwrap keeps errors.Is/As working for callers that inspect the cause.
type Error struct {
	Err  error
	Kind Kind
}

func (e *Error) Error() string { return e.Err.Error() }
func (e *Error) Unwrap() error { return e.Err }

// Classify annotates err with kind. A nil error stays nil, so sinks can wrap
// their return value without branching.
func Classify(err error, kind Kind) error {
	if err == nil {
		return nil
	}
	return &Error{Err: err, Kind: kind}
}

// KindOf reads the class attached by a sink; unclassified errors are Other.
func KindOf(err error) Kind {
	var de *Error
	if errors.As(err, &de) && de.Kind != "" {
		return de.Kind
	}
	return Other
}

// KindForStatus maps an HTTP response status onto a class: 408 is a timeout,
// 429 is rate limiting, 5xx is unavailable, and every other non-2xx is a
// rejection (sending the same payload again will not help).
func KindForStatus(code int) Kind {
	switch {
	case code == 408:
		return Timeout
	case code == 429:
		return RateLimited
	case code >= 500:
		return Unavailable
	case code >= 400:
		return Rejected
	default:
		return Other
	}
}

// KindForTransport classifies a transport-level error (http.Client.Do, gRPC
// dial, raw net): deadlines are timeouts, other net errors are connection
// failures, and anything else is Other.
func KindForTransport(err error) Kind {
	if err == nil {
		return Other
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return Timeout
	}
	var ne net.Error
	if errors.As(err, &ne) {
		if ne.Timeout() {
			return Timeout
		}
		return Connection
	}
	return Other
}
