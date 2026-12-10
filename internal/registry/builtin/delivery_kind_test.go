package builtin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/riverpondlabs/eventboat/internal/delivery"
	"github.com/riverpondlabs/eventboat/internal/registry"
)

// The HTTP sinks attach the failure class the engine's retry_on policy reads:
// status codes map to the shared taxonomy, transport errors are timeouts or
// connection failures, and a rejected payload is permanent.
func TestHTTPSinkClassifiesDeliveryFailures(t *testing.T) {
	cases := []struct {
		code int
		want delivery.Kind
	}{
		{http.StatusRequestTimeout, delivery.Timeout},
		{http.StatusTooManyRequests, delivery.RateLimited},
		{http.StatusBadRequest, delivery.Rejected},
		{http.StatusUnauthorized, delivery.Rejected},
		{http.StatusInternalServerError, delivery.Unavailable},
		{http.StatusServiceUnavailable, delivery.Unavailable},
	}
	for _, tc := range cases {
		t.Run(http.StatusText(tc.code), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.code)
			}))
			defer srv.Close()
			sink, err := newReg(t).NewSink("http", map[string]any{"url": srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			err = sink.Write(context.Background(), []registry.Message{{Out: []byte(`{"m":1}`)}})
			if err == nil {
				t.Fatalf("status %d accepted as success", tc.code)
			}
			if got := delivery.KindOf(err); got != tc.want {
				t.Fatalf("status %d class = %s, want %s (%v)", tc.code, got, tc.want, err)
			}
			_ = sink.Close()
		})
	}

	t.Run("connection refused", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		url := srv.URL
		srv.Close()
		sink, err := newReg(t).NewSink("http", map[string]any{"url": url})
		if err != nil {
			t.Fatal(err)
		}
		err = sink.Write(context.Background(), []registry.Message{{Out: []byte(`{"m":1}`)}})
		if got := delivery.KindOf(err); got != delivery.Connection {
			t.Fatalf("connection class = %s (%v)", got, err)
		}
	})

	t.Run("client timeout", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(200 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()
		sink, err := newReg(t).NewSink("http", map[string]any{"url": srv.URL, "timeout_ms": 20})
		if err != nil {
			t.Fatal(err)
		}
		err = sink.Write(context.Background(), []registry.Message{{Out: []byte(`{"m":1}`)}})
		if got := delivery.KindOf(err); got != delivery.Timeout {
			t.Fatalf("timeout class = %s (%v)", got, err)
		}
	})
}

func TestVictoriaLogsSinkClassifiesDeliveryFailures(t *testing.T) {
	// An invalid line is rejected before the request: permanent.
	sink, err := newReg(t).NewSink("victorialogs", map[string]any{"url": "http://127.0.0.1:1/"})
	if err != nil {
		t.Fatal(err)
	}
	err = sink.Write(context.Background(), []registry.Message{{ID: "m1", Out: []byte(`not-an-object`)}})
	if got := delivery.KindOf(err); got != delivery.Rejected {
		t.Fatalf("validation class = %s (%v)", got, err)
	}

	// VL's status mapping: 429 is pushback (retryable), 400 is permanent,
	// 5xx is unavailable.
	for _, tc := range []struct {
		code int
		want delivery.Kind
	}{
		{http.StatusTooManyRequests, delivery.RateLimited},
		{http.StatusBadRequest, delivery.Rejected},
		{http.StatusBadGateway, delivery.Unavailable},
	} {
		t.Run(http.StatusText(tc.code), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.code)
			}))
			defer srv.Close()
			sink, err := newReg(t).NewSink("victorialogs", map[string]any{"url": srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			err = sink.Write(context.Background(), []registry.Message{{ID: "m1", Out: []byte(`{"_msg":"hi"}`)}})
			if got := delivery.KindOf(err); got != tc.want {
				t.Fatalf("status %d class = %s, want %s (%v)", tc.code, got, tc.want, err)
			}
			_ = sink.Close()
		})
	}
}
