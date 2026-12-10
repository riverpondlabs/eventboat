package ops

import (
	"fmt"
	"strings"

	"github.com/riverpondlabs/eventboat/internal/config"
)

// Label selectors are the lightweight fleet filter over metadata.labels:
// comma-separated terms `key=value`, `key!=value`, `key` (exists) and `!key`
// (does not exist). The grammar deliberately stops there — no set-based
// expressions, no precedence — so an agent or an admin URL can use the same
// stable syntax the config validates.
type labelOp uint8

const (
	labelExists labelOp = iota
	labelNotExists
	labelEquals
	labelNotEquals
)

type labelTerm struct {
	key   string
	value string
	op    labelOp
}

func parseLabelSelector(selector string) ([]labelTerm, error) {
	selector = strings.TrimSpace(selector)
	if selector == "" {
		return nil, nil
	}
	var terms []labelTerm
	for _, raw := range strings.Split(selector, ",") {
		term := strings.TrimSpace(raw)
		if term == "" {
			return nil, fmt.Errorf("label selector has an empty term")
		}
		var t labelTerm
		switch {
		case strings.Contains(term, "!="):
			key, value, _ := strings.Cut(term, "!=")
			t = labelTerm{key: strings.TrimSpace(key), value: strings.TrimSpace(value), op: labelNotEquals}
		case strings.Contains(term, "="):
			key, value, _ := strings.Cut(term, "=")
			t = labelTerm{key: strings.TrimSpace(key), value: strings.TrimSpace(value), op: labelEquals}
		case strings.HasPrefix(term, "!"):
			t = labelTerm{key: strings.TrimSpace(term[1:]), op: labelNotExists}
		default:
			t = labelTerm{key: term, op: labelExists}
		}
		if !config.ValidLabelKey(t.key) {
			return nil, fmt.Errorf("label selector term %q has an invalid key %q", term, t.key)
		}
		if (t.op == labelEquals || t.op == labelNotEquals) && !config.ValidLabelValue(t.value) {
			return nil, fmt.Errorf("label selector term %q has an invalid value %q", term, t.value)
		}
		terms = append(terms, t)
	}
	return terms, nil
}

func matchLabels(labels map[string]string, terms []labelTerm) bool {
	for _, t := range terms {
		value, present := labels[t.key]
		switch t.op {
		case labelExists:
			if !present {
				return false
			}
		case labelNotExists:
			if present {
				return false
			}
		case labelEquals:
			if !present || value != t.value {
				return false
			}
		case labelNotEquals:
			if present && value == t.value {
				return false
			}
		}
	}
	return true
}

// StatusMatching filters the status snapshot by a label selector. An empty
// selector returns every pipeline; a malformed one is an error rather than a
// silently empty result.
func (s *Service) StatusMatching(selector string) ([]PipelineStatus, error) {
	terms, err := parseLabelSelector(selector)
	if err != nil {
		return nil, err
	}
	out := s.Status()
	if len(terms) == 0 {
		return out, nil
	}
	filtered := make([]PipelineStatus, 0, len(out))
	for _, st := range out {
		if matchLabels(st.Labels, terms) {
			filtered = append(filtered, st)
		}
	}
	return filtered, nil
}

func cloneLabels(labels map[string]string) map[string]string {
	if len(labels) == 0 {
		return nil
	}
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		out[k] = v
	}
	return out
}
