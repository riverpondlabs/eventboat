package config

import (
	"fmt"
	"os"
	"strings"
)

// escapedDollar carries a literal "$" through both substitution passes. It is
// a private-use rune: YAML source may contain it in principle, but nobody
// writes it by accident and the env pass is the only writer.
const escapedDollar = "\uE000"

// envRef is one ${...} reference: ${VAR}, ${?VAR}, ${VAR:-default} or a
// scoped ${constants.x} / ${parameters.x}. The scoped forms are parsed here
// too so the constants pass can reject `:-`/`?` uniformly.
type envRef struct {
	raw      string // full reference text, including ${...}
	name     string // NAME or scope.NAME
	optional bool   // leading `?`
	def      string // fallback text after `:-`
	hasDef   bool
}

// parseEnvRef parses one reference at the start of s (which must begin with
// "${"). It returns the reference, the number of bytes consumed, and whether
// the text is a syntactically valid reference. Invalid text is left untouched
// by the caller, matching the old regex behavior.
func parseEnvRef(s string) (envRef, int, bool) {
	if !strings.HasPrefix(s, "${") {
		return envRef{}, 0, false
	}
	end := strings.IndexByte(s[2:], '}')
	if end < 0 {
		return envRef{}, 0, false
	}
	raw := s[:2+end+1]
	body := s[2 : 2+end]
	optional := strings.HasPrefix(body, "?")
	if optional {
		body = body[1:]
	}
	name, def, hasDef := body, "", false
	if i := strings.Index(body, ":-"); i >= 0 {
		name, def, hasDef = body[:i], body[i+2:], true
	}
	if !validEnvName(name) {
		return envRef{}, 0, false
	}
	return envRef{raw: raw, name: name, optional: optional, def: def, hasDef: hasDef}, len(raw), true
}

// validEnvName keeps the reference-name class used by parameterPattern: a
// letter or underscore followed by letters, digits, underscores or dots
// (dots are scoping references, resolved later).
func validEnvName(name string) bool {
	if name == "" {
		return false
	}
	c := name[0]
	if !(c == '_' || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')) {
		return false
	}
	for i := 1; i < len(name); i++ {
		c := name[i]
		if c == '_' || c == '.' ||
			(c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') {
			continue
		}
		return false
	}
	return true
}

// scanRefs lists every reference in s. It is used by the constants pass,
// where the env pass has already converted `$$` to escapedDollar, so a `$$`
// here is defensive rather than expected.
func scanRefs(s string) []envRef {
	var out []envRef
	for i := 0; i < len(s); {
		if s[i] != '$' {
			i++
			continue
		}
		if i+1 < len(s) && s[i+1] == '$' {
			i += 2
			continue
		}
		ref, n, ok := parseEnvRef(s[i:])
		if !ok {
			i++
			continue
		}
		out = append(out, ref)
		i += n
	}
	return out
}

// expandEnvString expands plain environment references and turns `$$` into
// the escaped-dollar sentinel. Dotted references are left for the constants
// pass. Substituted values are never re-scanned (single-pass, ruling D1).
//
// It reports drop=true only when the whole scalar is an unset ${?VAR}, the
// existing "omit the key" semantics.
func expandEnvString(val string, line int, file string, diags *Diagnostics) (drop bool, replaced string) {
	if !strings.Contains(val, "$") {
		return false, val
	}
	var b strings.Builder
	b.Grow(len(val))
	for i := 0; i < len(val); {
		if val[i] != '$' {
			b.WriteByte(val[i])
			i++
			continue
		}
		if i+1 < len(val) && val[i+1] == '$' {
			b.WriteString(escapedDollar)
			i += 2
			continue
		}
		ref, n, ok := parseEnvRef(val[i:])
		if !ok {
			b.WriteByte('$')
			i++
			continue
		}
		if strings.Contains(ref.name, ".") {
			// ${constants.x} / ${parameters.x}: the constants pass owns it.
			b.WriteString(ref.raw)
			i += n
			continue
		}
		if ref.optional && ref.hasDef {
			*diags = append(*diags, Diagnostic{
				Severity: "error", Code: "cfg_env_syntax", File: file, Line: line,
				Message: fmt.Sprintf("%s combines the optional marker '?' with a default", ref.raw),
				Hint:    "use ${VAR:-default} for a fallback, or ${?VAR} to omit the key when unset",
			})
			b.WriteString(ref.raw)
			i += n
			continue
		}
		if ref.hasDef && strings.Contains(ref.def, "${") {
			*diags = append(*diags, Diagnostic{
				Severity: "error", Code: "cfg_env_syntax", File: file, Line: line,
				Message: fmt.Sprintf("%s: nested references in a :- default are not supported", ref.raw),
				Hint:    "use a literal fallback; resolve the nested value in a separate field or constant",
			})
			b.WriteString(ref.raw)
			i += n
			continue
		}
		envVal, set := os.LookupEnv(ref.name)
		switch {
		case set:
			b.WriteString(envVal)
		case ref.hasDef:
			b.WriteString(ref.def)
		case ref.optional:
			if strings.TrimSpace(val) == ref.raw {
				return true, ""
			}
			// Embedded optional reference: remove it.
		default:
			*diags = append(*diags, Diagnostic{
				Severity: "error", Code: "cfg_env_unset", File: file, Line: line,
				Message: fmt.Sprintf("environment variable %s is not set", ref.name),
				Hint:    "set the variable, use ${?VAR} to omit the key, or use ${VAR:-default} to fall back",
			})
			b.WriteString(ref.raw)
		}
		i += n
	}
	return false, b.String()
}

// restoreEscapedDollar resolves the `$$` sentinel after the constants pass,
// so an escaped `${constants.x}` is never substituted.
func restoreEscapedDollar(v any) any {
	switch t := v.(type) {
	case string:
		if strings.Contains(t, escapedDollar) {
			return strings.ReplaceAll(t, escapedDollar, "$")
		}
		return t
	case map[string]any:
		for k, val := range t {
			t[k] = restoreEscapedDollar(val)
		}
		return t
	case []any:
		for i, val := range t {
			t[i] = restoreEscapedDollar(val)
		}
		return t
	default:
		return v
	}
}

// cloneValue deep-copies the YAML-decoded containers a constant can hold, so
// two nodes referencing the same list/map cannot mutate each other.
func cloneValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		m := make(map[string]any, len(t))
		for k, val := range t {
			m[k] = cloneValue(val)
		}
		return m
	case map[any]any:
		m := make(map[any]any, len(t))
		for k, val := range t {
			m[k] = cloneValue(val)
		}
		return m
	case []any:
		s := make([]any, len(t))
		for i, val := range t {
			s[i] = cloneValue(val)
		}
		return s
	default:
		return v
	}
}

// isComposite reports whether v is a list/map, which cannot be interpolated
// into text without producing Go syntax.
func isComposite(v any) bool {
	switch v.(type) {
	case map[string]any, map[any]any, []any:
		return true
	}
	return false
}
