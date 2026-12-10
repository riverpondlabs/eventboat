package config

import "testing"

func deliveryPipeline(delivery string) string {
	return `apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: delivery-policy }
sources:
  in: { file: { path: in.jsonl } }
sinks:
  out:
    depends_on:
      in:
        delivery: ` + delivery + `
    debug: {}
`
}

func TestDeliveryBackoffFields(t *testing.T) {
	res := LoadBytes("pipeline.yaml", []byte(deliveryPipeline(`{ retries: 2, backoff: constant, timeout_ms: 250, max_interval_ms: 5000, jitter: full }`)))
	if res.Diagnostics.HasErrors() {
		t.Fatalf("load: %+v", res.Diagnostics)
	}
	d := res.Pipeline.Sinks["out"].DependsOn[0].Delivery
	if d == nil {
		t.Fatal("edge delivery not loaded")
	}
	if d.Retries != 2 || d.Backoff != "constant" || d.TimeoutMs != 250 || d.MaxIntervalMs != 5000 || d.Jitter != "full" {
		t.Fatalf("delivery = %+v", d)
	}
}

func TestDeliveryBackoffValidation(t *testing.T) {
	cases := map[string]string{
		"negative cap": `{ max_interval_ms: -1 }`,
		"bad jitter":   `{ jitter: sometimes }`,
	}
	for name, delivery := range cases {
		t.Run(name, func(t *testing.T) {
			res := LoadBytes("pipeline.yaml", []byte(deliveryPipeline(delivery)))
			if !res.Diagnostics.HasErrors() {
				t.Fatalf("invalid delivery accepted: %+v", res.Diagnostics)
			}
		})
	}
}

func TestDeliveryBackoffDefaults(t *testing.T) {
	res := LoadBytes("pipeline.yaml", []byte(deliveryPipeline(`{ retries: 1 }`)))
	if res.Diagnostics.HasErrors() {
		t.Fatalf("load: %+v", res.Diagnostics)
	}
	d := res.Pipeline.Sinks["out"].DependsOn[0].Delivery
	if d.MaxIntervalMs != 0 || d.Jitter != "" {
		t.Fatalf("unset backoff knobs materialized: %+v", d)
	}
}
