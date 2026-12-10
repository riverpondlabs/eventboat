package lsp

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/riverpondlabs/eventboat/internal/registry"
	pipelineschema "github.com/riverpondlabs/eventboat/internal/schema"
)

// buildDocumentSchema generates the whole-document schema once per server.
// Completion and hover navigate this tree; the flat plugin projection below
// remains as the fallback for schemas the document tree cannot resolve.
func buildDocumentSchema(reg *registry.Registry) (map[string]any, error) {
	c := reg.Catalog()
	set := pipelineschema.PluginSet{}
	for _, p := range c.Sources {
		set["sources"] = append(set["sources"], pipelineschema.PluginSchema{Name: p.Name, Version: p.Version, Schema: p.Schema, Capabilities: p.Capabilities})
	}
	for _, p := range c.Transforms {
		set["transforms"] = append(set["transforms"], pipelineschema.PluginSchema{Name: p.Name, Version: p.Version, Schema: p.Schema, Capabilities: p.Capabilities})
	}
	for _, p := range c.Sinks {
		set["sinks"] = append(set["sinks"], pipelineschema.PluginSchema{Name: p.Name, Version: p.Version, Schema: p.Schema})
	}
	for _, p := range c.Codecs {
		set["codecs"] = append(set["codecs"], pipelineschema.PluginSchema{Name: p.Name, Version: p.Version, Schema: p.Schema})
	}
	data, err := pipelineschema.Document(set, pipelineschema.Options{WithPlugins: true})
	if err != nil {
		return nil, err
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	return doc, nil
}

// schemaProp is the completion/hover projection of one JSON Schema property.
type schemaProp struct {
	Type        string
	Description string
	Default     string
	Required    bool
}

// parseSchemaProperties extracts the flat property set from a plugin's JSON
// Schema (all builtin plugin schemas are flat objects — nested plugin
// configuration is not offered structurally). The schema is decoded loosely
// because `type` may be a string or a union array.
func parseSchemaProperties(schemaJSON string) (map[string]schemaProp, error) {
	var loose map[string]json.RawMessage
	if err := json.Unmarshal([]byte(schemaJSON), &loose); err != nil {
		return nil, err
	}
	propsRaw, ok := loose["properties"]
	if !ok {
		return map[string]schemaProp{}, nil
	}
	var props map[string]struct {
		Type        json.RawMessage `json:"type"`
		Description string          `json:"description"`
		Default     json.RawMessage `json:"default"`
	}
	if err := json.Unmarshal(propsRaw, &props); err != nil {
		return nil, err
	}
	var required []string
	if reqRaw, ok := loose["required"]; ok {
		if err := json.Unmarshal(reqRaw, &required); err != nil {
			return nil, err
		}
	}
	reqSet := map[string]bool{}
	for _, r := range required {
		reqSet[r] = true
	}
	out := make(map[string]schemaProp, len(props))
	for name, p := range props {
		typeStr := strings.Trim(strings.TrimSpace(string(p.Type)), `"`)
		if strings.HasPrefix(typeStr, "[") { // union e.g. ["string","null"]
			var list []string
			if err := json.Unmarshal(p.Type, &list); err == nil {
				typeStr = strings.Join(list, " | ")
			}
		}
		def := strings.TrimSpace(string(p.Default))
		if def == "null" {
			def = ""
		}
		out[name] = schemaProp{
			Type:        typeStr,
			Description: p.Description,
			Default:     def,
			Required:    reqSet[name],
		}
	}
	return out, nil
}

// pluginSummary renders the hover markdown for a plugin block.
func pluginSummary(kind, name string, version int, capabilities []string, schemaJSON string) string {
	props, err := parseSchemaProperties(schemaJSON)
	if err != nil {
		return fmt.Sprintf("**%s** (%s plugin, v%d)", name, kind, version)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "**%s** — %s plugin (ABI v%d)", name, kind, version)
	if len(capabilities) > 0 {
		fmt.Fprintf(&b, " · capabilities: %s", strings.Join(capabilities, ", "))
	}
	b.WriteString("\n\n")
	names := make([]string, 0, len(props))
	for n := range props {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		p := props[n]
		flags := ""
		if p.Required {
			flags = " (required)"
		} else if p.Default != "" && p.Default != `""` {
			flags = " (default `" + strings.Trim(p.Default, `"`) + "`)"
		}
		fmt.Fprintf(&b, "- `%s`%s: %s", n, flags, p.Type)
		if p.Description != "" {
			fmt.Fprintf(&b, " — %s", p.Description)
		}
		b.WriteString("\n")
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// --- whole-document navigation -------------------------------------------

// schemaPath turns the analyze stack (the ancestor keys above the cursor) into
// a document path. Section/node/plugin names are ordinary segments: the schema
// tree uses additionalProperties at exactly those levels.
func schemaPath(stack []stackEntry) []string {
	if len(stack) == 0 {
		return nil
	}
	// analyze keeps every column-0 key it has seen (siblings included);
	// the actual ancestor chain starts at the last top-level entry.
	start := 0
	for i, e := range stack {
		if e.indent == 0 {
			start = i
		}
	}
	path := make([]string, 0, len(stack)-start)
	for _, e := range stack[start:] {
		path = append(path, e.key)
	}
	return path
}

// documentNodeAt returns the schema node for the block enclosing the cursor.
func (s *Server) documentNodeAt(stack []stackEntry) map[string]any {
	node := s.docSchema
	for _, seg := range schemaPath(stack) {
		node = s.schemaStep(node, seg)
		if node == nil {
			return nil
		}
	}
	return s.resolveSchema(node)
}

func (s *Server) resolveSchema(node map[string]any) map[string]any {
	for depth := 0; depth < 12; depth++ {
		ref, ok := node["$ref"].(string)
		if !ok {
			return node
		}
		const prefix = "#/$defs/"
		if !strings.HasPrefix(ref, prefix) {
			return nil
		}
		defs, _ := s.docSchema["$defs"].(map[string]any)
		next, ok := defs[strings.TrimPrefix(ref, prefix)].(map[string]any)
		if !ok {
			return nil
		}
		node = next
	}
	return nil
}

// schemaProperties merges direct and allOf properties. oneOf branches are
// deliberately excluded here: schemaStep explores them only when a segment
// actually needs one, which keeps an ambiguous union from leaking fields.
func (s *Server) schemaProperties(node map[string]any) map[string]map[string]any {
	node = s.resolveSchema(node)
	if node == nil {
		return nil
	}
	out := map[string]map[string]any{}
	if props, ok := node["properties"].(map[string]any); ok {
		for k, v := range props {
			if m, ok := v.(map[string]any); ok {
				out[k] = m
			}
		}
	}
	if all, ok := node["allOf"].([]any); ok {
		for _, b := range all {
			if bm, ok := b.(map[string]any); ok {
				for k, v := range s.schemaProperties(bm) {
					out[k] = v
				}
			}
		}
	}
	return out
}

// completionProperties also merges oneOf/anyOf branches, so completing inside
// `when:` or a codec declaration offers the union of the object branches.
func (s *Server) completionProperties(node map[string]any) map[string]map[string]any {
	out := s.schemaProperties(node)
	node = s.resolveSchema(node)
	if node == nil {
		return out
	}
	for _, key := range []string{"oneOf", "anyOf"} {
		branches, _ := node[key].([]any)
		for _, b := range branches {
			if bm, ok := b.(map[string]any); ok {
				for k, v := range s.completionProperties(bm) {
					out[k] = v
				}
			}
		}
	}
	return out
}

// schemaStep descends one path segment. Properties win; an arbitrary map key
// then uses additionalProperties; otherwise oneOf/anyOf branches are searched
// (the depends_on union is the important case: its object branch owns the
// edge attributes, the string/list branches do not).
func (s *Server) schemaStep(node map[string]any, seg string) map[string]any {
	node = s.resolveSchema(node)
	if node == nil {
		return nil
	}
	if p, ok := s.schemaProperties(node)[seg]; ok {
		return p
	}
	if add, ok := node["additionalProperties"].(map[string]any); ok {
		return add
	}
	for _, key := range []string{"oneOf", "anyOf"} {
		branches, _ := node[key].([]any)
		for _, b := range branches {
			if bm, ok := b.(map[string]any); ok {
				if child := s.schemaStep(bm, seg); child != nil {
					return child
				}
			}
		}
	}
	return nil
}

func (s *Server) schemaItemsAt(stack []stackEntry) []completionItem {
	node := s.documentNodeAt(stack)
	if node == nil {
		return nil
	}
	props := s.completionProperties(node)
	if len(props) == 0 {
		return nil
	}
	names := make([]string, 0, len(props))
	for name := range props {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]completionItem, 0, len(names))
	for _, name := range names {
		out = append(out, completionItem{
			Label:         name,
			Kind:          kindProperty,
			Detail:        schemaSummary(props[name]),
			Documentation: schemaSummary(props[name]),
			InsertText:    name + ":",
		})
	}
	return out
}

func (s *Server) schemaEnumItems(stack []stackEntry, key string) []completionItem {
	node := s.documentNodeAt(stack)
	if node == nil {
		return nil
	}
	prop, ok := s.completionProperties(node)[key]
	if !ok {
		return nil
	}
	values := s.schemaEnumValues(prop)
	out := make([]completionItem, 0, len(values))
	for _, v := range values {
		out = append(out, completionItem{Label: v, Kind: kindEnum, InsertText: v})
	}
	return out
}

func (s *Server) schemaEnumValues(prop map[string]any) []string {
	prop = s.resolveSchema(prop)
	if prop == nil {
		return nil
	}
	var out []string
	seen := map[string]bool{}
	add := func(v string) {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	if list, ok := prop["enum"].([]any); ok {
		for _, v := range list {
			if s, ok := v.(string); ok {
				add(s)
			}
		}
	}
	for _, key := range []string{"oneOf", "anyOf"} {
		branches, _ := prop[key].([]any)
		for _, b := range branches {
			if bm, ok := b.(map[string]any); ok {
				for _, v := range s.schemaEnumValues(bm) {
					add(v)
				}
			}
		}
	}
	return out
}

func (s *Server) schemaHoverValue(stack []stackEntry, word string) string {
	node := s.documentNodeAt(stack)
	if node == nil {
		return ""
	}
	prop, ok := s.completionProperties(node)[word]
	if !ok {
		return ""
	}
	prop = s.resolveSchema(prop)
	if prop == nil {
		return ""
	}
	out := "`" + word + "`"
	if t := schemaType(prop); t != "" {
		out += ": " + t
	}
	if d, ok := prop["default"]; ok {
		out += " (default `" + fmt.Sprint(d) + "`)"
	}
	if desc, ok := prop["description"].(string); ok && desc != "" {
		out += " — " + desc
	}
	return out
}

func schemaSummary(prop map[string]any) string {
	if desc, ok := prop["description"].(string); ok && desc != "" {
		return desc
	}
	return schemaType(prop)
}

func schemaType(prop map[string]any) string {
	if t, ok := prop["type"].(string); ok {
		return t
	}
	if t, ok := prop["type"].([]any); ok {
		parts := make([]string, 0, len(t))
		for _, v := range t {
			if s, ok := v.(string); ok {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, " | ")
	}
	for _, key := range []string{"oneOf", "anyOf"} {
		branches, _ := prop[key].([]any)
		for _, b := range branches {
			if bm, ok := b.(map[string]any); ok {
				if t := schemaType(bm); t != "" {
					return t
				}
			}
		}
	}
	return ""
}
