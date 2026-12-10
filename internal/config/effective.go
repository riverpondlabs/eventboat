package config

import (
	"regexp"
	"sort"
	"strings"
)

// raw keeps the post-substitution document the loader decoded. It is the
// source for Document and EffectiveDocument, so both views show what the
// user wrote (plus overlays) rather than re-serializing the typed config.
// Structural parsing only reads it, and every accessor clones before
// returning, so callers cannot mutate the pipeline.
func (p *Pipeline) rawDocument() map[string]any {
	if p == nil || p.raw == nil {
		return nil
	}
	out, _ := cloneValue(p.raw).(map[string]any)
	return out
}

// Document returns a deep copy of the merged, substituted document exactly as
// authored (no framework defaults). It returns nil for a hand-built Pipeline
// that never went through the loader.
func (p *Pipeline) Document() map[string]any {
	return p.rawDocument()
}

// EffectiveDocument returns a deep copy of the authored document with the
// framework defaults the loader materialized: source decoder, sink encoder,
// workers on sources/transforms, an existing sink batch's size, the
// pipeline-level edge defaults, and each edge's resolved delivery, required
// and buffer values. constants and environment references are already
// expanded, and overlays are already merged. Plugin-level defaults are NOT
// materialized: the registry applies those during IR build.
//
// The result is deliberately shaped to pass verify again: sinks never gain a
// workers key (verify rejects it), and depends_on is normalized to the
// multi-key mapping form so per-edge defaults can be shown.
func (p *Pipeline) EffectiveDocument() map[string]any {
	out := p.rawDocument()
	if out == nil {
		return nil
	}

	for _, sec := range []struct {
		key     string
		section Section
		nodes   map[string]*Node
	}{
		{"sources", SectionSource, p.Sources},
		{"transforms", SectionTransform, p.Transforms},
		{"sinks", SectionSink, p.Sinks},
	} {
		rawNodes, _ := out[sec.key].(map[string]any)
		if rawNodes == nil {
			continue
		}
		for name, n := range sec.nodes {
			if n == nil {
				continue
			}
			m, _ := rawNodes[name].(map[string]any)
			if m == nil {
				continue
			}
			switch sec.section {
			case SectionSource:
				m["decoder"] = n.Decoder
			case SectionTransform:
				m["workers"] = n.Workers
			case SectionSink:
				m["encoder"] = n.Encoder
			}
			if n.Batch != nil {
				batch, _ := m["batch"].(map[string]any)
				if batch == nil {
					batch = map[string]any{}
				}
				batch["size"] = n.Batch.Size
				if n.Batch.TimeoutMs > 0 {
					batch["timeout_ms"] = n.Batch.TimeoutMs
				}
				m["batch"] = batch
			}
			if sec.section != SectionSource && len(n.DependsOn) > 0 {
				m["depends_on"] = effectiveDependsOn(m["depends_on"], n.DependsOn, p.EdgeDefaults)
			}
		}
	}

	out["edge_defaults"] = effectiveEdgeDefaults(p.EdgeDefaults)
	return out
}

func effectiveEdgeDefaults(d EdgeAttrs) map[string]any {
	out := map[string]any{}
	if d.Delivery != nil {
		out["delivery"] = deliveryMap(*d.Delivery)
	}
	if d.Required != nil {
		out["required"] = *d.Required
	}
	if d.Buffer != nil {
		out["buffer"] = bufferMap(*d.Buffer)
	}
	return out
}

func deliveryMap(d Delivery) map[string]any {
	m := map[string]any{"retries": d.Retries, "backoff": d.Backoff}
	if d.TimeoutMs > 0 {
		m["timeout_ms"] = d.TimeoutMs
	}
	return m
}

func bufferMap(b BufferConfig) map[string]any {
	return map[string]any{"type": b.Type, "max_events": b.MaxEvents}
}

// effectiveDependsOn normalizes every accepted depends_on spelling (string,
// list, or multi-key mapping) to a mapping and fills each edge's unset
// delivery/required/buffer from the typed edge, which already inherited the
// pipeline defaults. Existing when/route attributes are preserved verbatim.
func effectiveDependsOn(raw any, edges []Edge, defaults EdgeAttrs) map[string]any {
	out := map[string]any{}
	add := func(name string, attrs map[string]any) {
		if name == "" {
			return
		}
		if attrs == nil {
			attrs = map[string]any{}
		}
		out[name] = attrs
	}
	switch t := raw.(type) {
	case string:
		add(t, nil)
	case []any:
		for _, el := range t {
			switch e := el.(type) {
			case string:
				add(e, nil)
			case map[string]any:
				for name, attrs := range e {
					m, _ := attrs.(map[string]any)
					add(name, cloneMap(m))
				}
			}
		}
	case map[string]any:
		for name, attrs := range t {
			m, _ := attrs.(map[string]any)
			add(name, cloneMap(m))
		}
	}

	byName := map[string]Edge{}
	for _, e := range edges {
		if _, exists := byName[e.From]; !exists {
			byName[e.From] = e
		}
	}
	for name := range out {
		attrs, _ := out[name].(map[string]any)
		if attrs == nil {
			attrs = map[string]any{}
			out[name] = attrs
		}
		e, ok := byName[name]
		if !ok {
			continue
		}
		if _, exists := attrs["delivery"]; !exists {
			d := defaults.Delivery
			if e.Delivery != nil {
				d = e.Delivery
			}
			if d != nil {
				attrs["delivery"] = deliveryMap(*d)
			}
		}
		if _, exists := attrs["required"]; !exists {
			r := defaults.Required
			if e.Required != nil {
				r = e.Required
			}
			if r != nil {
				attrs["required"] = *r
			}
		}
		if _, exists := attrs["buffer"]; !exists {
			b := defaults.Buffer
			if e.Buffer != nil {
				b = e.Buffer
			}
			if b != nil {
				attrs["buffer"] = bufferMap(*b)
			}
		}
	}
	return out
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneValue(v)
	}
	return out
}

var secretKey = regexp.MustCompile(`(?i)token|password|secret`)

// Redact replaces values whose key names look like credentials. It clones the
// input, so the pipeline's stored raw document is never modified. It is the
// default for `config show`; --no-redact opts out explicitly.
func Redact(doc map[string]any) map[string]any {
	return redactValue(doc).(map[string]any)
}

// RedactDocument applies Redact and also masks every value produced by a
// secret reference, even when the surrounding key is not named like a
// credential. It is the config show default; --no-redact bypasses it.
func (p *Pipeline) RedactDocument(doc map[string]any) map[string]any {
	out := Redact(doc)
	if p == nil || len(p.secrets) == 0 {
		return out
	}
	secrets := append([]string(nil), p.secrets...)
	sort.Slice(secrets, func(i, j int) bool { return len(secrets[i]) > len(secrets[j]) })
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		out = redactSecret(out, secret).(map[string]any)
	}
	return out
}

func redactSecret(v any, secret string) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			out[k] = redactSecret(val, secret)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = redactSecret(val, secret)
		}
		return out
	case string:
		if strings.Contains(t, secret) {
			return strings.ReplaceAll(t, secret, "***")
		}
		return t
	default:
		return v
	}
}

func redactValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			if secretKey.MatchString(k) {
				out[k] = "***"
				continue
			}
			out[k] = redactValue(val)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = redactValue(val)
		}
		return out
	default:
		return v
	}
}
