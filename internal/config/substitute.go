package config

import (
	"fmt"
	"os"
	"path/filepath"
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

	// Secret references: ${secret:env:NAME} or ${secret:file:/path}.
	isSecret   bool
	secretKind string // env | file
	secretArg  string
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
	if strings.HasPrefix(body, "secret:") {
		kind, arg, ok := strings.Cut(body[len("secret:"):], ":")
		if !ok || kind == "" || arg == "" {
			return envRef{}, 0, false
		}
		return envRef{raw: raw, name: body, isSecret: true, secretKind: kind, secretArg: arg}, len(raw), true
	}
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

// expandEnvString expands plain environment references and read-only secret
// references, and turns `$$` into the escaped-dollar sentinel. Dotted
// references are left for the constants pass. Substituted values are never
// re-scanned (single-pass, ruling D1).
//
// It reports drop=true only when the whole scalar is an unset ${?VAR}, the
// existing "omit the key" semantics. wholeSecret is true when the entire
// scalar is one secret reference, so the caller can keep it a string even if
// the secret looks numeric.
func expandEnvString(val string, line int, file, baseDir string, secrets *[]string, diags *Diagnostics) (drop bool, replaced string, wholeSecret bool) {
	if !strings.Contains(val, "$") {
		return false, val, false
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
			if strings.HasPrefix(val[i:], "${secret:") {
				*diags = append(*diags, Diagnostic{
					Severity: "error", Code: "cfg_secret_syntax", File: file, Line: line,
					Message: "malformed secret reference: use ${secret:env:NAME} or ${secret:file:/path}",
					Hint:    "secret references are read-only: env and file, no defaults or optional markers",
				})
				end := strings.IndexByte(val[i:], '}')
				if end < 0 {
					b.WriteString(val[i:])
					i = len(val)
				} else {
					b.WriteString(val[i : i+end+1])
					i += end + 1
				}
				continue
			}
			b.WriteByte('$')
			i++
			continue
		}
		if ref.isSecret {
			secret, ok := resolveSecret(ref, baseDir, file, line, secrets, diags)
			if !ok {
				b.WriteString(ref.raw)
				i += n
				continue
			}
			b.WriteString(secret)
			if strings.TrimSpace(val) == ref.raw {
				wholeSecret = true
			}
			i += n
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
				return true, "", false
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
	return false, b.String(), wholeSecret
}

// resolveSecret reads one ${secret:...} value. Secrets are read-only: there
// is no command form. File paths resolve against the config's base directory
// (absolute paths stay absolute), and one trailing newline is stripped
// because secret files are written by tools that end lines. The value is
// recorded so config show can mask it even under a non-obvious key; errors
// never include it.
func resolveSecret(ref envRef, baseDir, file string, line int, secrets *[]string, diags *Diagnostics) (string, bool) {
	switch ref.secretKind {
	case "env":
		if !validEnvName(ref.secretArg) {
			*diags = append(*diags, Diagnostic{
				Severity: "error", Code: "cfg_secret_syntax", File: file, Line: line,
				Message: fmt.Sprintf("%s: %q is not a valid environment variable name", ref.raw, ref.secretArg),
				Hint:    "use ${secret:env:NAME} with letters, digits, underscore and dot",
			})
			return "", false
		}
		val, ok := os.LookupEnv(ref.secretArg)
		if !ok {
			*diags = append(*diags, Diagnostic{
				Severity: "error", Code: "cfg_secret_unset", File: file, Line: line,
				Message: fmt.Sprintf("secret environment variable %s is not set", ref.secretArg),
				Hint:    "set the variable in the process environment",
			})
			return "", false
		}
		*secrets = append(*secrets, val)
		return val, true
	case "file":
		path := ref.secretArg
		if !filepath.IsAbs(path) {
			path = filepath.Join(baseDir, path)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			*diags = append(*diags, Diagnostic{
				Severity: "error", Code: "cfg_secret_read", File: file, Line: line,
				Message: fmt.Sprintf("secret file %q cannot be read: %v", path, err),
				Hint:    "check the path and permissions",
			})
			return "", false
		}
		val := strings.TrimSuffix(string(data), "\n")
		val = strings.TrimSuffix(val, "\r")
		*secrets = append(*secrets, val)
		return val, true
	default:
		*diags = append(*diags, Diagnostic{
			Severity: "error", Code: "cfg_secret_syntax", File: file, Line: line,
			Message: fmt.Sprintf("%s: unknown secret source %q", ref.raw, ref.secretKind),
			Hint:    "supported: ${secret:env:NAME} and ${secret:file:/path}",
		})
		return "", false
	}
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
