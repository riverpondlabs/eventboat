package config

import (
	"fmt"
	"sort"
	"strings"

	"github.com/riverpondlabs/eventboat/internal/delivery"
	"github.com/riverpondlabs/eventboat/internal/schema"
)

func parseSection(file string, raw map[string]any, sectionKey string, section Section, p *Pipeline, lines *lineIndex, res *Result, order []string) {
	sectionRaw, present := raw[sectionKey]
	if !present {
		// sources and sinks are required; a pipeline without transforms
		// (source -> sink directly) is legitimate (§5.10: at least one
		// source and one sink).
		if section == SectionSource || section == SectionSink {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_missing_section", File: file, Line: 0,
				Message: fmt.Sprintf("section %q is required", sectionKey),
				Hint:    "a pipeline needs at least one source and one sink",
			})
		}
		return
	}
	nodesRaw, ok := sectionRaw.(map[string]any)
	if !ok {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_section_type", File: lines.file(sectionKey), Line: lines.line(sectionKey),
			Message: fmt.Sprintf("section %q must be a mapping of node name to node config", sectionKey), Hint: "",
		})
		return
	}
	if len(nodesRaw) == 0 {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_empty_section", File: lines.file(sectionKey), Line: lines.line(sectionKey),
			Message: fmt.Sprintf("section %q must not be empty", sectionKey), Hint: "",
		})
		return
	}

	target := p.Sources
	switch section {
	case SectionTransform:
		target = p.Transforms
	case SectionSink:
		target = p.Sinks
	}

	// Document order is the declaration order (candidate 06): Pipeline.Order
	// is what jobs binds the cursor to, explain picks its entry node from, and
	// diagnostics iterate. Iterating the decoded map here would make all
	// three random.
	for _, name := range orderedNames(order, nodesRaw) {
		nodeRaw, present := nodesRaw[name]
		if !present {
			continue
		}
		node := parseNode(name, section, nodeRaw, lines, sectionKey, res)
		if node == nil {
			continue
		}
		if _, dup := target[name]; dup {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "topo_dup_name", File: lines.file(sectionKey, name), Line: lines.line(sectionKey, name),
				Message: fmt.Sprintf("duplicate node name %q in section %q", name, sectionKey), Hint: "",
			})
			continue
		}
		target[name] = node
		p.Order = append(p.Order, name)
	}
}

func parseNode(name string, section Section, nodeRaw any, lines *lineIndex, sectionKey string, res *Result) *Node {
	file := lines.file(sectionKey, name)
	line := lines.line(sectionKey, name)
	n := &Node{Name: name, Section: section, File: file, Line: line, PluginFile: file, PluginLine: line, Workers: 0}
	m, ok := nodeRaw.(map[string]any)
	if !ok {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_node_type", File: file, Line: line,
			Message: fmt.Sprintf("node %q must be a mapping", name), Hint: "",
		})
		return nil
	}
	whitelist := schema.SectionFields(string(section))

	var pluginKeys []string
	for key := range m {
		if schema.Has(whitelist, key) {
			continue
		}
		if key == "depends_on" && section == SectionSource {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_source_with_depends_on", File: file, Line: line,
				Message: fmt.Sprintf("source %q must not declare depends_on (sources have no in-edges)", name), Hint: "",
			})
			continue
		}
		if key == "workers" && section == SectionSink {
			// Dead knob (candidate 06): accepted and ignored before, because
			// sink concurrency would redefine batching and order_key
			// semantics. Rejected instead of silently dropped.
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_sink_workers", File: file, Line: line,
				Message: fmt.Sprintf("sink %q declares workers; sink concurrency is engine-owned (batching + order_key) and sinks.workers is not implemented", name),
				Hint:    "remove workers from the sink; scale transforms or split the pipeline instead",
			})
			continue
		}
		if key == schema.FromKey {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_from_renamed", File: file, Line: line,
				Message: fmt.Sprintf("node %q declares \"from\"; it was renamed to \"depends_on\"", name),
				Hint:    `declare upstream nodes with depends_on: [upstream] or depends_on: { upstream: { when: '...' } }`,
			})
			continue
		}
		pluginKeys = append(pluginKeys, key)
	}
	// Deterministic diagnostics order.
	for i := 1; i < len(pluginKeys); i++ {
		for j := i; j > 0 && pluginKeys[j] < pluginKeys[j-1]; j-- {
			pluginKeys[j], pluginKeys[j-1] = pluginKeys[j-1], pluginKeys[j]
		}
	}

	switch section {
	case SectionSource, SectionSink, SectionTransform:
		if len(pluginKeys) == 0 {
			hint := "add exactly one plugin key, e.g. kafka: { ... } (the plugin name is the key)"
			if section == SectionTransform {
				hint = "add exactly one transform plugin key: script: | (Starlark), split: {}, wasm: { module: ... }, or a registered plugin's name"
			}
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_missing_plugin", File: file, Line: line,
				Message: fmt.Sprintf("%s node %q has no plugin block", section, name),
				Hint:    hint,
			})
			return nil
		}
		if len(pluginKeys) > 1 {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_multiple_plugins", File: file, Line: line,
				Message: fmt.Sprintf("%s node %q has multiple plugin blocks (%s); exactly one is allowed",
					section, name, strings.Join(pluginKeys, ", ")),
				Hint: "one node = one plugin; split the node or move plugin options inside the plugin block",
			})
			return nil
		}
		n.Plugin = pluginKeys[0]
		n.PluginFile = lines.file(sectionKey, name, pluginKeys[0])
		n.PluginLine = lines.line(sectionKey, name, pluginKeys[0])
		if section == SectionTransform {
			// Transform plugin blocks are not forced to mappings: the script
			// plugin's block is the Starlark source text itself. The plugin's
			// JSON Schema decides the shape at verify time.
			n.PluginConfig = m[pluginKeys[0]]
		} else if cfg, ok := m[pluginKeys[0]].(map[string]any); ok {
			n.PluginConfig = cfg
		} else {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_plugin_block_type", File: file, Line: line,
				Message: fmt.Sprintf("plugin block %q of node %q must be a mapping", pluginKeys[0], name),
				Hint:    fmt.Sprintf("write %s: { ... } with the plugin's own fields", pluginKeys[0]),
			})
			return nil
		}
	}

	// Framework fields.
	if v, ok := m["grpc"]; ok && (section == SectionSource || section == SectionSink) {
		gm, ok := v.(map[string]any)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_grpc_type", File: file, Line: line,
				Message: fmt.Sprintf("grpc of node %q must be a mapping", name),
				Hint:    `grpc: { command: ["./my-plugin"], schema: "my-plugin/manifest.json" }`,
			})
		} else {
			for k := range gm {
				if k != "command" && k != "env" && k != "schema" && k != "restart" {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_unknown_field", File: file, Line: line,
						Message: fmt.Sprintf("unknown grpc field %q", k), Hint: "allowed: command, env, schema, restart",
					})
				}
			}
			g := &GrpcConfig{}
			cmd, ok := gm["command"].([]any)
			if !ok || len(cmd) == 0 {
				res.Diagnostics = append(res.Diagnostics, Diagnostic{
					Severity: "error", Code: "cfg_grpc_command", File: file, Line: line,
					Message: fmt.Sprintf("grpc.command of node %q must be a non-empty argv array", name),
					Hint:    `command: ["go", "run", "./plugin"] or ["./bin/plugin"]`,
				})
			} else {
				for i, c := range cmd {
					s, ok := c.(string)
					if !ok || strings.TrimSpace(s) == "" {
						res.Diagnostics = append(res.Diagnostics, Diagnostic{
							Severity: "error", Code: "cfg_grpc_command", File: file, Line: line,
							Message: fmt.Sprintf("grpc.command of node %q contains a non-string entry at index %d", name, i), Hint: "",
						})
						break
					}
					g.Command = append(g.Command, s)
				}
			}
			if em, ok := gm["env"].(map[string]any); ok {
				g.Env = map[string]string{}
				for k, ev := range em {
					if s, ok := ev.(string); ok {
						g.Env[k] = s
					} else {
						res.Diagnostics = append(res.Diagnostics, Diagnostic{
							Severity: "error", Code: "cfg_grpc_env", File: file, Line: line,
							Message: fmt.Sprintf("grpc.env of node %q: value for %q must be a string", name, k), Hint: "",
						})
					}
				}
			}
			s, ok := gm["schema"].(string)
			if !ok || strings.TrimSpace(s) == "" {
				res.Diagnostics = append(res.Diagnostics, Diagnostic{
					Severity: "error", Code: "cfg_grpc_schema", File: file, Line: line,
					Message: fmt.Sprintf("grpc.schema of node %q must be the plugin manifest path", name),
					Hint:    "verify validates the plugin block against this manifest without spawning the process",
				})
			} else {
				g.Schema = s
			}
			if rv, ok := gm["restart"]; ok {
				r, ok := rv.(string)
				if !ok || (r != "fast-fail" && r != "restart") {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_grpc_restart", File: file, Line: line,
						Message: fmt.Sprintf("grpc.restart of node %q must be \"fast-fail\" or \"restart\", got %v", name, rv),
						Hint:    "fast-fail (default) preserves M3 semantics; restart respawns with exponential backoff",
					})
				} else {
					g.Restart = r
				}
			}
			n.Grpc = g
		}
	}
	if v, ok := m["version"]; ok && (section == SectionSource || section == SectionSink || section == SectionTransform) {
		ver := asInt(v, 0)
		if ver < 1 {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_version_range", File: file, Line: line,
				Message: fmt.Sprintf("version of node %q must be >= 1", name), Hint: "",
			})
		} else {
			n.Version = ver
		}
	}
	if v, ok := m["decoder"]; ok && section == SectionSource {
		s, ok := v.(string)
		if !ok || strings.TrimSpace(s) == "" {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_decoder_type", File: file, Line: line,
				Message: fmt.Sprintf("decoder of source %q must be a codec name", name), Hint: "",
			})
		} else {
			n.Decoder = s
		}
	}
	if n.Decoder == "" && section == SectionSource {
		// Materialized at load (candidate 06): downstream layers read the
		// typed field instead of re-applying the json default.
		n.Decoder = schema.DecoderDefault
	}
	if v, ok := m["encoder"]; ok && section == SectionSink {
		s, ok := v.(string)
		if !ok || strings.TrimSpace(s) == "" {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_encoder_type", File: file, Line: line,
				Message: fmt.Sprintf("encoder of sink %q must be a codec name", name), Hint: "",
			})
		} else {
			n.Encoder = s
		}
	}
	if n.Encoder == "" && section == SectionSink {
		n.Encoder = schema.EncoderDefault
	}
	if v, ok := m["workers"]; ok {
		n.Workers = asInt(v, 0)
		if n.Workers < 1 {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_workers_range", File: file, Line: line,
				Message: fmt.Sprintf("workers of node %q must be >= 1", name), Hint: "",
			})
			n.Workers = schema.WorkersDefault
		}
	}
	if n.Workers == 0 {
		n.Workers = schema.WorkersDefault
	}
	if v, ok := m["order_key"]; ok && section == SectionSink {
		s, ok := v.(string)
		if !ok || strings.TrimSpace(s) == "" {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_order_key_type", File: file, Line: line,
				Message: fmt.Sprintf("order_key of sink %q must be a CEL expression", name), Hint: "",
			})
		} else {
			n.OrderKey = s
		}
	}
	if v, ok := m["batch"]; ok && section == SectionSink {
		bm, ok := v.(map[string]any)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_batch_type", File: file, Line: line,
				Message: fmt.Sprintf("batch of sink %q must be a mapping", name), Hint: "batch: { size: 100, timeout_ms: 1000 }",
			})
		} else {
			for k := range bm {
				if k != "size" && k != "timeout_ms" {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_unknown_field", File: file, Line: line,
						Message: fmt.Sprintf("unknown batch field %q", k), Hint: "allowed: size, timeout_ms",
					})
				}
			}
			b := &Batch{Size: schema.BatchSizeDefault}
			if v, ok := bm["size"]; ok {
				b.Size = asInt(v, 0)
				if b.Size < 1 {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_batch_range", File: file, Line: line,
						Message: "batch.size must be >= 1", Hint: "",
					})
					b.Size = 1
				}
			}
			if v, ok := bm["timeout_ms"]; ok {
				b.TimeoutMs = asInt(v, 0)
				if b.TimeoutMs < 1 {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_batch_range", File: file, Line: line,
						Message: "batch.timeout_ms must be >= 1", Hint: "",
					})
				}
			}
			n.Batch = b
		}
	}

	// depends_on (not allowed on sources — already diagnosed above; required
	// on transforms and sinks).
	if rawDeps, present := m["depends_on"]; present && section != SectionSource {
		n.DependsOn = parseDependsOn(file, name, rawDeps, line, res)
	} else if !present && section != SectionSource {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_missing_depends_on", File: file, Line: line,
			Message: fmt.Sprintf("%s node %q must declare depends_on", section, name),
			Hint:    `depends_on: [upstream] or depends_on: { upstream: { when: '...' } }`,
		})
	}
	return n
}

// parseDependsOn accepts a string, a list, or a mapping of upstream name to
// attributes. A top-level mapping may declare several upstreams; list
// elements remain single-key for backward compatibility (redesign-v3.md §5.3).
func parseDependsOn(file, node string, raw any, line int, res *Result) []Edge {
	switch t := raw.(type) {
	case string:
		return parseDependsOnName(file, node, t, line, res)
	case []any:
		if len(t) == 0 {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_bad_depends_on", File: file, Line: line,
				Message: fmt.Sprintf("depends_on of node %q must not be empty", node), Hint: "",
			})
			return nil
		}
		var edges []Edge
		for _, el := range t {
			switch e := el.(type) {
			case string:
				edges = append(edges, parseDependsOnName(file, node, e, line, res)...)
			case map[string]any:
				if len(e) != 1 {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_bad_depends_on", File: file, Line: line,
						Message: fmt.Sprintf("depends_on list elements of node %q must have exactly one key (the upstream name)", node),
						Hint:    `list elements stay single-key; declare several upstreams in one mapping: depends_on: { enrich: {...}, audit: {...} }`,
					})
					continue
				}
				for upstream, attrsRaw := range e {
					if edge, ok := parseDependsOnEdge(file, node, upstream, attrsRaw, line, res); ok {
						edges = append(edges, edge)
					}
				}
			default:
				res.Diagnostics = append(res.Diagnostics, Diagnostic{
					Severity: "error", Code: "cfg_bad_depends_on", File: file, Line: line,
					Message: fmt.Sprintf("depends_on element of node %q must be a string or a single-key mapping", node), Hint: "",
				})
			}
		}
		return edges
	case map[string]any:
		if len(t) == 0 {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_bad_depends_on", File: file, Line: line,
				Message: fmt.Sprintf("depends_on of node %q must not be empty", node), Hint: "",
			})
			return nil
		}
		// The YAML decoder has already lost the mapping's source order. Sort
		// the names so IR/explain output is deterministic; list form keeps
		// document order.
		names := make([]string, 0, len(t))
		for name := range t {
			names = append(names, name)
		}
		sort.Strings(names)
		var edges []Edge
		for _, upstream := range names {
			if edge, ok := parseDependsOnEdge(file, node, upstream, t[upstream], line, res); ok {
				edges = append(edges, edge)
			}
		}
		return edges
	default:
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_bad_depends_on", File: file, Line: line,
			Message: fmt.Sprintf("depends_on of node %q must be a name, a list, or a mapping of upstream name to attributes", node),
			Hint:    `depends_on: [ingest] or depends_on: { enrich: { when: '...' }, audit: null }`,
		})
		return nil
	}
}

func parseDependsOnName(file, node, name string, line int, res *Result) []Edge {
	if strings.TrimSpace(name) == "" {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_bad_depends_on", File: file, Line: line,
			Message: fmt.Sprintf("depends_on of node %q contains an empty name", node), Hint: "",
		})
		return nil
	}
	return []Edge{{From: name, Line: line}}
}

// parseDependsOnEdge turns one upstream entry into an edge. nil and {} both
// mean "no attributes"; anything else must be an attribute mapping.
func parseDependsOnEdge(file, node, upstream string, attrsRaw any, line int, res *Result) (Edge, bool) {
	if strings.TrimSpace(upstream) == "" {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_bad_depends_on", File: file, Line: line,
			Message: fmt.Sprintf("depends_on of node %q contains an empty upstream name", node), Hint: "",
		})
		return Edge{}, false
	}
	switch attrs := attrsRaw.(type) {
	case nil:
		return parseEdgeAttrs(file, "depends_on", &upstream, nil, line, res), true
	case map[string]any:
		return parseEdgeAttrs(file, "depends_on", &upstream, attrs, line, res), true
	default:
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_bad_depends_on", File: file, Line: line,
			Message: fmt.Sprintf("edge attributes for %q -> %q must be a mapping or null", upstream, node),
			Hint:    `depends_on: { enrich: { when: '...' }, audit: null } — attrs are optional`,
		})
		return Edge{}, false
	}
}

// parseEdgeAttrs validates one edge attribute block. container is
// "depends_on" (one edge element; from non-nil) or "edge_defaults" (the
// pipeline-level defaults; from nil): the allowed sets come from
// internal/schema, and edge_defaults rejects when/route — a global default
// predicate is a footgun and a default route is meaningless (candidate 06).
func parseEdgeAttrs(file, container string, from *string, attrs map[string]any, line int, res *Result) Edge {
	e := Edge{Line: line}
	if from != nil {
		e.From = *from
	}
	allowed := schema.EdgeDependsOnAttrs
	if container == "edge_defaults" {
		allowed = schema.EdgeDefaultsAttrs
	}
	for k := range attrs {
		if schema.Has(allowed, k) {
			continue
		}
		if container == "edge_defaults" && (k == "when" || k == "route") {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_edge_defaults_field", File: file, Line: line,
				Message: fmt.Sprintf("edge_defaults must not declare %q: a global default predicate is a footgun and a default route is meaningless", k),
				Hint:    "allowed edge_defaults attributes: delivery, required, buffer; set when/route on the depends_on element",
			})
			continue
		}
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_unknown_field", File: file, Line: line,
			Message: fmt.Sprintf("unknown edge attribute %q in %s", k, container),
			Hint:    "allowed edge attributes: when, route, buffer, delivery, required",
		})
	}
	if v, ok := attrs["when"]; ok && container != "edge_defaults" {
		switch t := v.(type) {
		case string:
			if strings.TrimSpace(t) == "" {
				res.Diagnostics = append(res.Diagnostics, Diagnostic{
					Severity: "error", Code: "cfg_when_type", File: file, Line: line,
					Message: "when must be a non-empty expression", Hint: "",
				})
			} else {
				e.When = t
			}
		case map[string]any:
			// Object form (§4.7): { lang: cel|cesql, expr: "..." }.
			for k := range t {
				if k != "lang" && k != "expr" {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_unknown_field", File: file, Line: line,
						Message: fmt.Sprintf("unknown when field %q", k), Hint: "allowed: lang, expr",
					})
				}
			}
			lang, _ := t["lang"].(string)
			if lang == "" {
				lang = "cel"
			}
			expr, _ := t["expr"].(string)
			switch {
			case lang != "cel" && lang != "cesql":
				res.Diagnostics = append(res.Diagnostics, Diagnostic{
					Severity: "error", Code: "cfg_when_lang", File: file, Line: line,
					Message: fmt.Sprintf("when.lang must be \"cel\" or \"cesql\", got %q", lang), Hint: "",
				})
			case strings.TrimSpace(expr) == "":
				res.Diagnostics = append(res.Diagnostics, Diagnostic{
					Severity: "error", Code: "cfg_when_type", File: file, Line: line,
					Message: "when.expr must be a non-empty expression", Hint: "",
				})
			default:
				e.When, e.WhenLang = expr, lang
			}
		default:
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_when_type", File: file, Line: line,
				Message: "when must be an expression string or { lang: cel|cesql, expr: ... }", Hint: "",
			})
		}
	}
	if v, ok := attrs["route"]; ok && container != "edge_defaults" {
		s, ok := v.(string)
		if !ok || strings.TrimSpace(s) == "" {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_route_type", File: file, Line: line,
				Message: "route must be a non-empty name", Hint: "",
			})
		} else {
			e.Route = s
		}
	}
	if e.When != "" && e.Route != "" {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_when_route_exclusive", File: file, Line: line,
			Message: "when and route are mutually exclusive on one edge", Hint: "route compiles to when: meta.route == <name>",
		})
	}
	if v, ok := attrs["required"]; ok {
		b, ok := v.(bool)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_required_type", File: file, Line: line,
				Message: "required must be a boolean", Hint: "",
			})
		} else {
			e.Required = &b
		}
	}
	if v, ok := attrs["buffer"]; ok {
		bm, ok := v.(map[string]any)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_buffer_type", File: file, Line: line,
				Message: "buffer must be a mapping", Hint: "buffer: { type: memory, max_events: 128 }",
			})
		} else {
			for k := range bm {
				if k != "type" && k != "max_events" {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_unknown_field", File: file, Line: line,
						Message: fmt.Sprintf("unknown buffer field %q", k), Hint: "allowed: type (memory), max_events",
					})
				}
			}
			buf := &BufferConfig{Type: "memory", MaxEvents: schema.BufferMaxDefault}
			if v, ok := bm["type"].(string); ok && v != "" {
				if v != "memory" {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_buffer_type", File: file, Line: line,
						Message: "buffer.type must be \"memory\" in the POC", Hint: "",
					})
				}
				buf.Type = v
			}
			if v, ok := bm["max_events"]; ok {
				buf.MaxEvents = asInt(v, 0)
				if buf.MaxEvents < 1 {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_buffer_range", File: file, Line: line,
						Message: "buffer.max_events must be >= 1", Hint: "",
					})
					buf.MaxEvents = schema.BufferMaxDefault
				}
			}
			e.Buffer = buf
		}
	}
	if v, ok := attrs["delivery"]; ok {
		dm, ok := v.(map[string]any)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_delivery_type", File: file, Line: line,
				Message: "delivery must be a mapping", Hint: "delivery: { retries: 3, backoff: exponential }",
			})
		} else {
			for k := range dm {
				if k != "retries" && k != "backoff" && k != "timeout_ms" && k != "max_interval_ms" && k != "jitter" && k != "retry_on" {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_unknown_field", File: file, Line: line,
						Message: fmt.Sprintf("unknown delivery field %q", k), Hint: "allowed: retries, backoff, timeout_ms, max_interval_ms, jitter, retry_on",
					})
				}
			}
			d := &Delivery{Retries: schema.DeliveryRetriesDefault, Backoff: schema.DeliveryBackoffDefault}
			if v, ok := dm["retries"]; ok {
				d.Retries = asInt(v, -1)
				if d.Retries < 0 {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_delivery_range", File: file, Line: line,
						Message: "delivery.retries must be >= 0", Hint: "",
					})
					d.Retries = 3
				}
			}
			if v, ok := dm["backoff"].(string); ok && v != "" {
				if v != "exponential" && v != "constant" {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_delivery_backoff", File: file, Line: line,
						Message: "delivery.backoff must be \"exponential\" or \"constant\"", Hint: "",
					})
				} else {
					d.Backoff = v
				}
			}
			if v, ok := dm["timeout_ms"]; ok {
				d.TimeoutMs = asInt(v, 0)
				if d.TimeoutMs < 1 {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_delivery_range", File: file, Line: line,
						Message: "delivery.timeout_ms must be >= 1", Hint: "",
					})
				}
			}
			if v, ok := dm["max_interval_ms"]; ok {
				d.MaxIntervalMs = asInt(v, -1)
				if d.MaxIntervalMs < 0 {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_delivery_range", File: file, Line: line,
						Message: "delivery.max_interval_ms must be >= 0 (0 = the engine's 30s cap)", Hint: "",
					})
				}
			}
			if v, ok := dm["jitter"].(string); ok && v != "" {
				if v != "none" && v != "full" {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_delivery_jitter", File: file, Line: line,
						Message: "delivery.jitter must be \"none\" or \"full\"", Hint: "full spreads retries over [0, computed delay]",
					})
				} else {
					d.Jitter = v
				}
			}
			if v, ok := dm["retry_on"]; ok {
				d.RetryOn = parseRetryOn(v, file, line, res)
			}
			e.Delivery = d
		}
	}
	return e
}

// parseRetryOn validates a delivery.retry_on list: a non-empty list of
// delivery.Kind names, deduplicated in declaration order. Omitting the field
// means "retry every class" (the historical rule); an explicit empty list is
// rejected because it would silently disable retries entirely.
func parseRetryOn(v any, file string, line int, res *Result) []string {
	items, ok := v.([]any)
	if !ok {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_delivery_retry_on", File: file, Line: line,
			Message: "delivery.retry_on must be a list of failure classes",
			Hint:    "e.g. retry_on: [timeout, connection, rate_limited, unavailable]",
		})
		return nil
	}
	if len(items) == 0 {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_delivery_retry_on", File: file, Line: line,
			Message: "delivery.retry_on must list at least one class",
			Hint:    "omit retry_on to retry every class; an empty list would disable retries",
		})
		return nil
	}
	allowed := make([]string, len(delivery.Kinds))
	for i, k := range delivery.Kinds {
		allowed[i] = string(k)
	}
	var out []string
	seen := map[string]bool{}
	for _, item := range items {
		text, ok := item.(string)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_delivery_retry_on", File: file, Line: line,
				Message: fmt.Sprintf("delivery.retry_on entries must be strings, got %T", item),
				Hint:    "allowed: " + strings.Join(allowed, ", "),
			})
			continue
		}
		kind, ok := delivery.Parse(text)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_delivery_retry_on", File: file, Line: line,
				Message: fmt.Sprintf("unknown delivery.retry_on class %q", text),
				Hint:    "allowed: " + strings.Join(allowed, ", "),
			})
			continue
		}
		if seen[string(kind)] {
			continue
		}
		seen[string(kind)] = true
		out = append(out, string(kind))
	}
	return out
}

func asInt(v any, def int) int {
	switch t := v.(type) {
	case int:
		return t
	case int64:
		return int(t)
	case uint64:
		return int(t)
	case float64:
		if t == float64(int(t)) {
			return int(t)
		}
	}
	return def
}
