package schema

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/riverpondlabs/eventboat/internal/delivery"
)

// This file builds the whole-document JSON Schema for a pipeline file. It is
// deliberately registry-free: registry imports schema, so a generator that
// imported registry would close the cycle. Callers hand in the plugin schemas
// they already have (from registry.Catalog) and this package combines them
// with the framework vocabulary above.
//
// Two shapes are produced:
//
//   - the default skeleton (Options.WithPlugins false) knows the plugin names
//     but not their fields, so each plugin block is `true`;
//   - --with-plugins copies each plugin's own JSON Schema into $defs and
//     points the node property at it with $ref.
//
// Framework vocabulary stays in schema.go: the generator only decides where
// each existing list is placed in the document tree.

// PluginSchema is one plugin's exported JSON Schema, keyed by section in a
// PluginSet. The schema text is exactly what registry.Catalog reports.
type PluginSchema struct {
	Name         string
	Version      int
	Schema       string
	Capabilities []string
}

// PluginSet groups plugin schemas by section: "sources", "transforms",
// "sinks" and "codecs". Unknown keys are ignored.
type PluginSet map[string][]PluginSchema

// Options controls the generated document.
type Options struct {
	// WithPlugins embeds plugin schemas in $defs and validates plugin blocks.
	// Without it each plugin block is `true` (name known, fields unvalidated)
	// and the schema has no dangling $refs.
	WithPlugins bool
	// ID is the schema's $id. Empty uses DefaultSchemaID.
	ID string
}

// DefaultSchemaID is the canonical location of the committed schema.
const DefaultSchemaID = "https://raw.githubusercontent.com/riverpondlabs/eventboat/main/schemas/pipeline.schema.json"

// Document generates the pipeline document schema as indented JSON with a
// trailing newline. Plugin schemas must be valid JSON Schema objects or
// booleans; the returned error names the plugin that failed.
func Document(plugins PluginSet, opts Options) ([]byte, error) {
	doc, err := document(plugins, opts)
	if err != nil {
		return nil, err
	}
	b, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

func document(plugins PluginSet, opts Options) (map[string]any, error) {
	defs := map[string]any{}
	names := map[string][]string{}

	for _, section := range append(append([]string{}, Sections...), "codecs") {
		list := plugins[section]
		sorted := append([]PluginSchema(nil), list...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
		for _, p := range sorted {
			if strings.TrimSpace(p.Name) == "" {
				return nil, fmt.Errorf("schema: plugin in %s has an empty name", section)
			}
			parsed, err := parsePluginSchema(section, p)
			if err != nil {
				return nil, err
			}
			if opts.WithPlugins {
				defs[pluginDefName(section, p.Name)] = parsed
			}
			names[section] = append(names[section], p.Name)
		}
	}

	// Shared framework blocks live in $defs so nodes and edge_defaults point
	// at one definition.
	defs["delivery"] = deliverySchema()
	defs["buffer"] = bufferSchema()
	defs["batch"] = batchSchema()
	defs["grpc"] = grpcSchema()
	defs["when"] = whenSchema()
	defs["edge_attrs"] = edgeAttrsSchema()
	defs["depends_on"] = dependsOnSchema()
	defs["run"] = runSchema()
	defs["retention"] = retentionSchema()
	defs["parameter"] = parameterSchema()
	defs["hook"] = hookSchema(opts, names["sinks"])
	defs["codec_decl"] = codecDeclSchema(opts, names["codecs"], defs)

	props := map[string]any{
		"apiVersion": map[string]any{
			"type": "string", "const": "eventboat/v1",
			"description": "Pipeline API version.",
		},
		"kind": map[string]any{
			"type": "string", "const": "Pipeline",
			"description": "Document kind.",
		},
		"metadata":      metadataSchema(),
		"edge_defaults": edgeDefaultsSchema(),
		"constants":     map[string]any{"type": "object", "additionalProperties": true, "description": "Reusable values substituted into the document as ${constants.name}."},
		"limits":        limitsSchema(),
		"telemetry":     telemetrySchema(),
		"run":           ref("run"),
		"parameters":    parametersSchema(),
		"hooks":         hooksSchema(),
		"codecs":        codecsSchema(),
		"dlq":           dlqSchema(),
		"sources":       sectionSchema("sources", names["sources"], opts),
		"transforms":    sectionSchema("transforms", names["transforms"], opts),
		"sinks":         sectionSchema("sinks", names["sinks"], opts),
	}
	root := map[string]any{
		"$schema":              "https://json-schema.org/draft/2020-12/schema",
		"$id":                  defaultString(opts.ID, DefaultSchemaID),
		"title":                "Eventboat pipeline",
		"description":          "An Eventboat pipeline document (apiVersion: eventboat/v1, kind: Pipeline). Use --with-plugins for plugin-field validation.",
		"type":                 "object",
		"additionalProperties": false,
		"required":             []any{"apiVersion", "kind", "metadata", "sources", "sinks"},
		"properties":           props,
		"$defs":                defs,
	}
	return root, nil
}

func parsePluginSchema(section string, p PluginSchema) (any, error) {
	var doc any
	if err := json.Unmarshal([]byte(p.Schema), &doc); err != nil {
		return nil, fmt.Errorf("schema: %s plugin %q: schema is not valid JSON: %w", section, p.Name, err)
	}
	switch d := doc.(type) {
	case bool:
		return d, nil
	case map[string]any:
		delete(d, "$schema")
		// A nested $id would reset the base URI for $refs inside the plugin
		// schema; builtin schemas do not use one, so drop it defensively.
		delete(d, "$id")
		if _, ok := d["description"]; !ok {
			d["description"] = pluginDescription(p)
		}
		return d, nil
	default:
		return nil, fmt.Errorf("schema: %s plugin %q: schema must be an object or boolean", section, p.Name)
	}
}

func pluginDescription(p PluginSchema) string {
	s := fmt.Sprintf("%s plugin (ABI v%d)", p.Name, p.Version)
	if len(p.Capabilities) > 0 {
		s += "; capabilities: " + strings.Join(p.Capabilities, ", ")
	}
	return s
}

func pluginDefName(section, name string) string {
	return "plugin_" + section + "_" + name
}

func ref(name string) map[string]any { return map[string]any{"$ref": "#/$defs/" + name} }

func defaultString(v, fallback string) string {
	if v != "" {
		return v
	}
	return fallback
}

func metadataSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "Pipeline identity: metadata.name becomes the deployed file name and store key; metadata.namespace qualifies both (namespace/name).",
		"required":             []any{"name"},
		"additionalProperties": false,
		"properties": map[string]any{
			"name": map[string]any{
				"type":        "string",
				"minLength":   1,
				"maxLength":   64,
				"pattern":     "^[A-Za-z0-9][A-Za-z0-9._-]*$",
				"description": "1-64 characters of [a-zA-Z0-9._-], starting with a letter or digit.",
			},
			"namespace": map[string]any{
				"type":        "string",
				"minLength":   1,
				"maxLength":   64,
				"pattern":     "^[A-Za-z0-9][A-Za-z0-9._-]*$",
				"description": "Optional deployment scope with the same character rules as name. Two documents may share a name in different namespaces; the qualified identity (namespace/name) keys the deployed file, store and admin/MCP handle.",
			},
			"labels": map[string]any{
				"type":                 "object",
				"description":          "Operational identity for status selectors (e.g. labels: { env: prod, team: platform }). Labels never affect the store key.",
				"additionalProperties": map[string]any{"type": "string", "maxLength": 63, "pattern": "^[A-Za-z0-9._-]*$"},
				"propertyNames":        map[string]any{"minLength": 1, "maxLength": 63, "pattern": "^[A-Za-z0-9._/-]+$"},
			},
		},
	}
}

func edgeDefaultsSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "Pipeline-level defaults for depends_on edges. when/route are rejected here.",
		"additionalProperties": false,
		"properties": map[string]any{
			"delivery": ref("delivery"),
			"required": boolOrRef("Required edge by default (true)."),
			"buffer":   ref("buffer"),
		},
	}
}

func limitsSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "Per-pipeline resource limits.",
		"additionalProperties": false,
		"properties": map[string]any{
			"max_in_flight": intOrRef(1, "Engine spool admission high watermark."),
			"drain_timeout": duration("Graceful drain bound on shutdown (e.g. 10s)."),
		},
	}
}

func telemetrySchema() map[string]any {
	rate := map[string]any{
		"oneOf": []any{
			map[string]any{"type": "number", "minimum": 0, "maximum": 1},
			map[string]any{"type": "string", "minLength": 1},
		},
		"description": "Per-message span sampling rate in [0, 1]; 0 disables spans.",
	}
	return map[string]any{
		"type":                 "object",
		"description":          "Per-pipeline telemetry customization (redaction and span sampling).",
		"additionalProperties": false,
		"properties": map[string]any{
			"redact": map[string]any{
				"type":        "array",
				"description": "Dot-separated glob field paths masked in tail entries.",
				"items":       map[string]any{"type": "string", "minLength": 1},
			},
			"span_sample_rate": rate,
		},
	}
}

func dlqSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "Dead-letter retention policy; unset keeps dead letters forever.",
		"additionalProperties": false,
		"properties": map[string]any{
			"retention": duration("Prune dead letters older than this (e.g. 30d)."),
		},
	}
}

func runSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "Job/batch run policy; continuous is the default.",
		"additionalProperties": false,
		"properties": map[string]any{
			"mode":               enumOrRef("run mode", "continuous", "job", "batch"),
			"schedule":           map[string]any{"type": "string", "minLength": 1, "description": "5-field cron expression; requires run.mode: job."},
			"timezone":           map[string]any{"type": "string", "minLength": 1, "description": "IANA timezone for schedule (e.g. Europe/Berlin); unset keeps local/CRON_TZ behavior."},
			"overlap":            enumOrRef("job overlap policy; `all` is rejected by validation until concurrent runs share one commit tracker (use skip or latest)", "skip", "latest"),
			"catchup_window":     duration("Missed-tick compensation window (e.g. 2h)."),
			"skip_if_successful": boolOrRef("Skip a scheduled run when the previous run succeeded."),
			"retention":          ref("retention"),
		},
	}
}

func parametersSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "Typed job parameters, resolved at trigger time.",
		"additionalProperties": ref("parameter"),
	}
}

func parameterSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties": map[string]any{
			"type":     enumOrRef("parameter type", "string", "integer", "number", "boolean"),
			"default":  map[string]any{},
			"required": boolOrRef("Parameter must be supplied at trigger time."),
			"enum":     map[string]any{"type": "array"},
			"pattern":  map[string]any{"type": "string"},
			"min":      map[string]any{"type": "number"},
			"max":      map[string]any{"type": "number"},
		},
	}
}

func hooksSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "Lifecycle hooks, each an inline sink (one sink plugin key).",
		"additionalProperties": false,
		"properties": map[string]any{
			"failure": ref("hook"),
			"success": ref("hook"),
		},
	}
}

func hookSchema(opts Options, sinks []string) map[string]any {
	props := map[string]any{}
	for _, name := range sinks {
		props[name] = pluginProperty("sinks", name, opts)
	}
	h := map[string]any{
		"type":          "object",
		"minProperties": 1,
		"maxProperties": 1,
		"description":   "Exactly one inline sink: the plugin name is the key.",
		"properties":    props,
	}
	if opts.WithPlugins {
		h["additionalProperties"] = false
	} else {
		h["additionalProperties"] = true
	}
	return h
}

func codecsSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "Named codec declarations; decoder/encoder reference the name.",
		"additionalProperties": ref("codec_decl"),
	}
}

func codecDeclSchema(opts Options, codecs []string, defs map[string]any) map[string]any {
	if !opts.WithPlugins || len(codecs) == 0 {
		return map[string]any{
			"type":                 "object",
			"required":             []any{"type"},
			"additionalProperties": true,
			"properties": map[string]any{
				"type": map[string]any{"type": "string", "minLength": 1, "description": "Registered codec name (e.g. avro, csv, json, protobuf, raw)."},
			},
		}
	}
	var branches []any
	for _, name := range codecs {
		raw, _ := defs[pluginDefName("codecs", name)]
		base, ok := cloneJSON(raw).(map[string]any)
		if !ok {
			continue
		}
		props, _ := base["properties"].(map[string]any)
		if props == nil {
			props = map[string]any{}
		}
		props["type"] = map[string]any{"const": name, "description": "Codec type."}
		base["properties"] = props
		base["required"] = appendUniqueStrings(base["required"], "type")
		branches = append(branches, base)
	}
	if len(branches) == 0 {
		return codecDeclSchema(Options{}, nil, nil)
	}
	return map[string]any{
		"oneOf":       branches,
		"description": "A named codec declaration: type selects the codec, the remaining fields are its configuration.",
	}
}

func sectionSchema(section string, plugins []string, opts Options) map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "Nodes keyed by name, in declaration order.",
		"minProperties":        1,
		"additionalProperties": nodeSchema(section, plugins, opts),
	}
}

func nodeSchema(section string, plugins []string, opts Options) map[string]any {
	props := nodeFrameworkProps(section)
	for _, name := range plugins {
		props[name] = pluginProperty(section, name, opts)
	}
	node := map[string]any{
		"type":        "object",
		"description": nodeDescription(section),
		"properties":  props,
	}
	if section != "sources" {
		node["required"] = []any{"depends_on"}
	}
	if len(plugins) == 0 {
		return node
	}
	var branches []any
	for _, name := range plugins {
		branches = append(branches, map[string]any{"required": []any{name}})
	}
	// Unknown external plugin names are only legal with grpc, where the
	// plugin key is statically unknowable. The strict half of the condition
	// therefore lives in the else branch: it re-declares the node properties
	// (additionalProperties in a subschema cannot see the parent's property
	// annotations) and rejects unknown keys. The grpc branch lets verify
	// enforce "exactly one plugin key".
	strict := map[string]any{
		"properties":           props,
		"oneOf":                branches,
		"additionalProperties": false,
	}
	node["allOf"] = []any{
		map[string]any{
			"if":   map[string]any{"required": []any{"grpc"}},
			"then": map[string]any{},
			"else": strict,
		},
	}
	return node
}

func nodeDescription(section string) string {
	switch section {
	case "sources":
		return "One source node: framework fields plus exactly one source plugin key."
	case "transforms":
		return "One transform node: framework fields plus exactly one transform plugin key."
	default:
		return "One sink node: framework fields plus exactly one sink plugin key."
	}
}

func nodeFrameworkProps(section string) map[string]any {
	props := map[string]any{
		"version": intOrRef(1, "Plugin ABI version to pin; a mismatch is a verify error."),
	}
	switch section {
	case "sources":
		props["decoder"] = map[string]any{"type": "string", "minLength": 1, "default": DecoderDefault, "description": "Codec applied to inbound bytes (default json)."}
		props["grpc"] = ref("grpc")
	case "transforms":
		props["depends_on"] = ref("depends_on")
		props["workers"] = intOrRef(1, "Per-node transform concurrency (default 1).")
	case "sinks":
		props["depends_on"] = ref("depends_on")
		props["encoder"] = map[string]any{"type": "string", "minLength": 1, "default": EncoderDefault, "description": "Codec applied to the payload (default json)."}
		props["order_key"] = map[string]any{"type": "string", "description": "CEL expression evaluated into the message key (e.g. Kafka partition key)."}
		props["batch"] = ref("batch")
		props["grpc"] = ref("grpc")
	}
	return props
}

func pluginProperty(section, name string, opts Options) any {
	if opts.WithPlugins {
		return ref(pluginDefName(section, name))
	}
	return true
}

func dependsOnSchema() map[string]any {
	edge := map[string]any{
		"oneOf": []any{
			ref("edge_attrs"),
			map[string]any{"type": "null"},
		},
	}
	single := map[string]any{
		"type":                 "object",
		"minProperties":        1,
		"maxProperties":        1,
		"additionalProperties": edge,
		"description":          "One upstream with optional attributes (null or {} means no attributes).",
	}
	object := map[string]any{
		"type":                 "object",
		"minProperties":        1,
		"additionalProperties": edge,
		"description":          "Upstream name to attributes; several upstreams may share one mapping.",
	}
	list := map[string]any{
		"type":     "array",
		"minItems": 1,
		"items": map[string]any{
			"oneOf": []any{
				map[string]any{"type": "string", "minLength": 1},
				single,
			},
		},
	}
	return map[string]any{
		"oneOf": []any{
			map[string]any{"type": "string", "minLength": 1},
			list,
			object,
		},
		"description": "Upstreams: a name, a list, or a mapping of upstream name to edge attributes.",
	}
}

func edgeAttrsSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties": map[string]any{
			"when":     ref("when"),
			"route":    map[string]any{"type": "string", "minLength": 1, "description": "Named route sugar: compiles to meta.route == \"<name>\"."},
			"delivery": ref("delivery"),
			"required": boolOrRef("Required edge (default true); false drops failures instead of dead-lettering."),
			"buffer":   ref("buffer"),
		},
	}
}

func whenSchema() map[string]any {
	return map[string]any{
		"oneOf": []any{
			map[string]any{"type": "string", "minLength": 1},
			map[string]any{
				"type":                 "object",
				"required":             []any{"expr"},
				"additionalProperties": false,
				"properties": map[string]any{
					"lang": enumOrRef("predicate language", "cel", "cesql"),
					"expr": map[string]any{"type": "string", "minLength": 1, "description": "Predicate expression."},
				},
			},
		},
		"description": "Edge predicate: a CEL string, or {lang, expr} for an explicit dialect.",
	}
}

func deliverySchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "Per-edge retry policy.",
		"additionalProperties": false,
		"properties": map[string]any{
			"retries":         intOrRef(0, "Retry attempts beyond the first try."),
			"backoff":         enumOrRef("retry backoff", "exponential", "constant"),
			"timeout_ms":      intOrRef(1, "Per-attempt timeout in milliseconds."),
			"max_interval_ms": intOrRef(0, "Cap on the computed backoff delay in milliseconds; 0 = the engine's 30s cap."),
			"jitter":          enumOrRef("retry jitter", "none", "full"),
			"retry_on":        retryOnSchema(),
		},
	}
}

// retryOnSchema lists the sink failure classes an edge may retry. The enum is
// generated from delivery.Kinds so the schema, the loader and the engine
// cannot drift; unclassified (third-party) failures are "other".
func retryOnSchema() map[string]any {
	kinds := make([]any, len(delivery.Kinds))
	for i, k := range delivery.Kinds {
		kinds[i] = string(k)
	}
	return map[string]any{
		"type":        "array",
		"description": "Sink failure classes allowed to retry. Omit to retry every class (the historical rule); unclassified plugin failures are \"other\".",
		"items":       map[string]any{"type": "string", "enum": kinds},
		"minItems":    1,
		"uniqueItems": true,
	}
}

func bufferSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "In-memory per-edge surge buffer.",
		"additionalProperties": false,
		"properties": map[string]any{
			"type":       enumOrRef("buffer type", "memory"),
			"max_events": intOrRef(1, "Maximum buffered events."),
		},
	}
}

func batchSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "Engine-owned sink batching.",
		"additionalProperties": false,
		"properties": map[string]any{
			"size":       intOrRef(1, "Maximum messages per write."),
			"timeout_ms": intOrRef(1, "Flush interval in milliseconds when the batch is not full."),
		},
	}
}

func grpcSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"description":          "External gRPC plugin launcher; the plugin name is still the node's plugin key.",
		"required":             []any{"command", "schema"},
		"additionalProperties": false,
		"properties": map[string]any{
			"command": map[string]any{
				"type":        "array",
				"minItems":    1,
				"description": "Plugin argv; command[0] is the binary.",
				"items":       map[string]any{"type": "string", "minLength": 1},
			},
			"env":     map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}, "description": "Extra process environment."},
			"schema":  map[string]any{"type": "string", "minLength": 1, "description": "Plugin manifest path, relative to the pipeline file."},
			"restart": enumOrRef("crash policy", "fast-fail", "restart"),
		},
	}
}

// retentionSchema is referenced as $ref retention by run. It lives outside
// the map literal above so the field stays easy to find next to run.
func retentionSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties": map[string]any{
			"history": duration("Run-history retention (e.g. 90d)."),
		},
	}
}

func duration(desc string) map[string]any {
	return map[string]any{
		"type":        "string",
		"minLength":   1,
		"description": desc + " Go duration with an optional d (day) unit.",
	}
}

// intOrRef accepts an integer or a substitution string: constants and env
// references are resolved before the loader sees the value, so an editor
// validating the raw YAML must not reject "${constants.workers}".
func intOrRef(min int, desc string) map[string]any {
	return map[string]any{
		"oneOf": []any{
			map[string]any{"type": "integer", "minimum": min},
			map[string]any{"type": "string", "minLength": 1},
		},
		"description": desc,
	}
}

func boolOrRef(desc string) map[string]any {
	return map[string]any{
		"oneOf": []any{
			map[string]any{"type": "boolean"},
			map[string]any{"type": "string", "minLength": 1},
		},
		"description": desc + " A ${...} reference is resolved before parsing.",
	}
}

// enumOrRef accepts one of the enum values or a ${...} reference. The
// reference branch is narrower than "any string" so a typo still fails.
func enumOrRef(desc string, values ...string) map[string]any {
	enum := make([]any, len(values))
	for i, v := range values {
		enum[i] = v
	}
	return map[string]any{
		"oneOf": []any{
			map[string]any{"type": "string", "enum": enum},
			map[string]any{"type": "string", "pattern": `^\$\{[^}]+\}$`},
		},
		"description": desc + " One of: " + strings.Join(values, ", ") + ".",
	}
}

func cloneJSON(v any) any {
	switch t := v.(type) {
	case map[string]any:
		m := make(map[string]any, len(t))
		for k, val := range t {
			m[k] = cloneJSON(val)
		}
		return m
	case []any:
		s := make([]any, len(t))
		for i, val := range t {
			s[i] = cloneJSON(val)
		}
		return s
	default:
		return v
	}
}

func appendUniqueStrings(list any, value string) []any {
	var out []any
	switch t := list.(type) {
	case []any:
		out = append(out, t...)
	case []string:
		for _, s := range t {
			out = append(out, s)
		}
	}
	for _, v := range out {
		if v == value {
			return out
		}
	}
	return append(out, value)
}
