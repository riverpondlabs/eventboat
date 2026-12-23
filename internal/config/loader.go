package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/riverpondlabs/eventboat/internal/fsname"
	"github.com/riverpondlabs/eventboat/internal/overlay"
	"github.com/riverpondlabs/eventboat/internal/schema"
)

// Result carries the outcome of loading one configuration file.
type Result struct {
	Pipeline    *Pipeline
	Diagnostics Diagnostics
}

// parameterPattern finds ${parameters.x} tokens at runtime. Load-time
// substitution uses the scanner in substitute.go (it also handles `:-`
// defaults and `$$` escapes).
var parameterPattern = regexp.MustCompile(`\$\{(\??)([A-Za-z_][A-Za-z0-9_.]*)\}`)

// namePattern is the metadata.name contract. The name flows into file paths
// (<data-dir>/pipelines/<name>.yaml) and the store owner's per-pipeline
// database (<data-dir>/stores/<name>.db), so it is a conservative
// identifier: alphanumerics plus . _ -, starting with a letter or digit, no
// ".." substring (path traversal defense), no Windows reserved device name
// (fsname.WindowsReservedName — CON.yaml would target the console, not a
// file) and capped at 64 characters. The loader is the single gate — every
// consumer (CLI, LSP, MCP tools, Admin REST) loads through it before a name
// reaches the filesystem.
var namePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*$`)

const maxNameLen = 64

// ValidName exposes the metadata.name contract to callers that render a
// pipeline before the loader sees it (init recipes): the same rules apply, so
// a generated document can never smuggle a path separator or reserved name
// past the CLI.
func ValidName(name string) bool { return validName(name) }

// validName reports whether a pipeline name satisfies namePattern. The
// reserved-device-name rule is shared with the store owner through the leaf
// package internal/fsname: one list, two callers.
func validName(name string) bool {
	return len(name) <= maxNameLen && !strings.Contains(name, "..") &&
		namePattern.MatchString(name) && !fsname.WindowsReservedName(name)
}

const maxLabelLen = 63

// validLabelKey keeps labels usable in the status selector without an escape
// syntax: alphanumerics plus . _ - /, at most 63 bytes, non-empty. Values may
// be empty (a common "key present, no payload" convention) and use the same
// character class without "/".
func validLabelKey(key string) bool {
	if key == "" || len(key) > maxLabelLen {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '-' || c == '/' {
			continue
		}
		return false
	}
	return true
}

func validLabelValue(value string) bool {
	if len(value) > maxLabelLen {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '-' {
			continue
		}
		return false
	}
	return true
}

// ValidLabelKey/ValidLabelValue expose the metadata.labels contract to the
// status selector: one character class, no second parser with different
// rules.
func ValidLabelKey(key string) bool     { return validLabelKey(key) }
func ValidLabelValue(value string) bool { return validLabelValue(value) }

// LoadFile reads and parses a pipeline configuration file. Relative paths in
// the config resolve against the file's directory.
func LoadFile(path string) *Result {
	data, err := os.ReadFile(path)
	if err != nil {
		return &Result{Diagnostics: Diagnostics{{
			Severity: "error", Code: "io_read", File: path, Line: 0,
			Message: err.Error(), Hint: "check the file path",
		}}}
	}
	return LoadBytesIn(path, filepath.Dir(path), data)
}

// LoadBytes parses pipeline configuration bytes with the given file name;
// relative paths resolve against the file name's directory.
func LoadBytes(file string, data []byte) *Result {
	return LoadBytesIn(file, filepath.Dir(file), data)
}

// LoadBytesIn parses configuration content with an explicit base directory
// for relative paths (candidate 05): the LSP passes the document's directory,
// Deploy the deploy directory, and a pure-text MCP/Admin submission "" so
// relative paths resolve against the process CWD. It is the only content
// entry; LoadFile and LoadBytes derive the base directory and delegate.
func LoadBytesIn(file, baseDir string, data []byte) *Result {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return &Result{Diagnostics: Diagnostics{{
			Severity: "error", Code: "yaml_parse", File: file, Line: 0,
			Message: err.Error(), Hint: "fix the YAML syntax",
		}}}
	}
	res := loadRoot(file, baseDir, unwrapDocument(&doc), nil)
	if res.Pipeline != nil {
		res.Pipeline.FillDiagnosticPaths(res.Diagnostics)
	}
	return res
}

// LoadMerged loads an already-merged overlay document. file is the base
// file's name (relative plugin paths resolve against baseDir); origins and
// warnings come from overlay.Merge so diagnostics can point at the file that
// introduced a node.
func LoadMerged(doc *overlay.Document, file, baseDir string) *Result {
	if doc == nil {
		return &Result{Diagnostics: Diagnostics{{
			Severity: "error", Code: "empty_config", File: file, Line: 1,
			Message: "configuration is empty", Hint: "a pipeline needs sources, transforms and sinks",
		}}}
	}
	res := loadRoot(file, baseDir, doc.Root, doc.Origins)
	// Merge warnings are loader diagnostics: same struct, same consumers.
	for _, w := range doc.Warnings {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "warning", Code: w.Code, File: w.File, Line: w.Line,
			Message: w.Message, Hint: "rename in the base if the overlay should not own the pipeline identity",
		})
	}
	if res.Pipeline != nil {
		res.Pipeline.FillDiagnosticPaths(res.Diagnostics)
	}
	return res
}

func loadRoot(file, baseDir string, root *yaml.Node, origins map[*yaml.Node]overlay.Origin) *Result {
	res := &Result{}
	if root == nil {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "empty_config", File: file, Line: 1,
			Message: "configuration is empty", Hint: "a pipeline needs sources, transforms and sinks",
		})
		return res
	}
	if root.Kind != yaml.MappingNode {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "yaml_parse", File: file, Line: root.Line,
			Message: "top level must be a mapping", Hint: "expected apiVersion/kind/metadata and the three sections",
		})
		return res
	}

	// Pass 1: ${VAR}/${?VAR} substitution over the whole tree (values only).
	subst := &envSubstituter{file: file, baseDir: baseDir, origins: origins, diags: &res.Diagnostics}
	subst.walk(root, nil)

	// Pass 2: decode into generic maps.
	var raw map[string]any
	if err := root.Decode(&raw); err != nil {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "yaml_parse", File: file, Line: root.Line,
			Message: err.Error(), Hint: "",
		})
		return res
	}

	// Pass 3: ${constants.x} substitution over decoded values. Successful
	// substitutions are recorded: the substituted tree no longer carries the
	// reference text, so lint_constant_unused must count usage on this record
	// plus the binding-form (constants.x) references that survive in
	// scripts and predicates (M1 debt fix).
	//
	// ${parameters.x} is NOT substituted here: parameters are set at trigger
	// time (§5.9). In a job pipeline the token passes through untouched (the
	// jobs runner resolves it per run); anywhere else it is an error.
	constants := map[string]any{}
	if c, ok := raw["constants"].(map[string]any); ok {
		constants = c
	}
	jobMode := false
	if rn, ok := raw["run"].(map[string]any); ok {
		jobMode = rn["mode"] == "job"
	}
	cs := &constantsSubstituter{file: file, constants: constants, diags: &res.Diagnostics, used: map[string]bool{}, jobParameters: jobMode}
	for key, val := range raw {
		if key == "constants" {
			continue
		}
		raw[key] = cs.substitute(val)
	}
	// Escaped `$$` survived both passes as a sentinel (so an escaped
	// ${constants.x} is never substituted); restore the literal dollar before
	// structural parsing.
	raw = restoreEscapedDollar(raw).(map[string]any)

	lines := collectLines(root, origins, file)

	// Pass 4: structural validation with whitelists.
	p := &Pipeline{
		raw:           cloneValue(raw).(map[string]any),
		secrets:       subst.secrets,
		pathAt:        lines.paths,
		File:          file,
		BaseDir:       baseDir,
		Constants:     constants,
		ConstantsUsed: cs.used,
		EdgeDefaults:  EdgeAttrs{},
		Sources:       map[string]*Node{},
		Transforms:    map[string]*Node{},
		Sinks:         map[string]*Node{},
	}
	res.Pipeline = p

	allowedTop := map[string]bool{}
	for _, k := range schema.TopLevelKeys {
		allowedTop[k] = true
	}
	for _, kv := range mappingPairs(root) {
		key := kv.key
		if !allowedTop[key] {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_unknown_top_section", File: lines.file(key), Line: lines.line(key),
				Message: fmt.Sprintf("unknown top-level key %q", key),
				Hint:    "supported top-level keys: " + strings.Join(schema.TopLevelKeys, ", "),
			})
		}
	}

	if v, ok := raw["apiVersion"].(string); !ok || v != "eventboat/v1" {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_api_version", File: lines.file("apiVersion"), Line: lines.line("apiVersion"),
			Message: fmt.Sprintf("apiVersion must be %q", "eventboat/v1"), Hint: "set apiVersion: eventboat/v1",
		})
	}
	if v, ok := raw["kind"].(string); !ok || v != "Pipeline" {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_kind", File: lines.file("kind"), Line: lines.line("kind"),
			Message: fmt.Sprintf("kind must be %q", "Pipeline"), Hint: "set kind: Pipeline",
		})
	}
	// metadata is strictly checked (candidate 06): unknown keys and a
	// non-mapping value are errors, not silent no-ops.
	nameReported := false
	if metaRaw, present := raw["metadata"]; present {
		meta, ok := metaRaw.(map[string]any)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_metadata_type", File: lines.file("metadata"), Line: lines.line("metadata"),
				Message: "metadata must be a mapping", Hint: "metadata: { name: <pipeline-name> }",
			})
			nameReported = true // the type error already names the field
		} else {
			for k := range meta {
				if !schema.Has(schema.MetadataFields, k) {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_unknown_field", File: lines.file("metadata", k), Line: lines.line("metadata", k),
						Message: fmt.Sprintf("unknown metadata field %q", k),
						Hint:    "allowed metadata fields: " + strings.Join(schema.MetadataFields, ", "),
					})
				}
			}
			if ns, ok := meta["namespace"].(string); ok {
				p.Namespace = strings.TrimSpace(ns)
				if p.Namespace != "" && !validName(p.Namespace) {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_namespace_invalid", File: lines.file("metadata", "namespace"), Line: lines.line("metadata", "namespace"),
						Message: fmt.Sprintf("metadata.namespace %q must be 1-64 characters of [a-zA-Z0-9._-], start with a letter or digit, and contain no \"..\" or Windows reserved device name", p.Namespace),
						Hint:    "e.g. metadata: { namespace: team-a, name: orders }; the namespace qualifies the deployed file, store and API handle (team-a/orders)",
					})
					p.Namespace = ""
				}
			} else if raw, present := meta["namespace"]; present && raw != nil {
				res.Diagnostics = append(res.Diagnostics, Diagnostic{
					Severity: "error", Code: "cfg_namespace_invalid", File: lines.file("metadata", "namespace"), Line: lines.line("metadata", "namespace"),
					Message: "metadata.namespace must be a string",
					Hint:    "omit it for a bare-name pipeline, or set e.g. namespace: team-a",
				})
				p.Namespace = ""
			}
			if name, ok := meta["name"].(string); ok && strings.TrimSpace(name) != "" {
				p.Name = name
			} else if _, present := meta["name"]; present {
				res.Diagnostics = append(res.Diagnostics, Diagnostic{
					Severity: "error", Code: "cfg_metadata_name", File: lines.file("metadata", "name"), Line: lines.line("metadata", "name"),
					Message: "metadata.name must be a non-empty string", Hint: "add metadata: { name: <pipeline-name> }",
				})
				nameReported = true
			}
			if labelsRaw, present := meta["labels"]; present {
				labelLine := lines.line("metadata", "labels")
				labels, ok := labelsRaw.(map[string]any)
				if !ok {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_metadata_labels", File: lines.file("metadata", "labels"), Line: labelLine,
						Message: "metadata.labels must be a mapping of string keys to string values",
						Hint:    "metadata: { name: orders, labels: { env: prod, team: platform } }",
					})
				} else {
					p.Labels = make(map[string]string, len(labels))
					keys := make([]string, 0, len(labels))
					for key := range labels {
						keys = append(keys, key)
					}
					sort.Strings(keys)
					for _, key := range keys {
						text, ok := labels[key].(string)
						switch {
						case !ok:
							res.Diagnostics = append(res.Diagnostics, Diagnostic{
								Severity: "error", Code: "cfg_metadata_labels", File: lines.file("metadata", "labels"), Line: labelLine,
								Message: fmt.Sprintf("metadata.labels[%q] must be a string, got %T", key, labels[key]),
								Hint:    "labels are flat string pairs, e.g. { env: prod }",
							})
						case !validLabelKey(key):
							res.Diagnostics = append(res.Diagnostics, Diagnostic{
								Severity: "error", Code: "cfg_label_invalid", File: lines.file("metadata", "labels"), Line: labelLine,
								Message: fmt.Sprintf("metadata.labels key %q must be 1-63 characters of [A-Za-z0-9._-/]", key),
								Hint:    "labels are selectable identifiers: lowercase keys such as env, team or app.kubernetes.io/name",
							})
						case !validLabelValue(text):
							res.Diagnostics = append(res.Diagnostics, Diagnostic{
								Severity: "error", Code: "cfg_label_invalid", File: lines.file("metadata", "labels"), Line: labelLine,
								Message: fmt.Sprintf("metadata.labels[%q] value must be at most 63 characters of [A-Za-z0-9._-]", key),
								Hint:    "use a short stable value (empty is allowed)",
							})
						default:
							p.Labels[key] = text
						}
					}
					if len(p.Labels) == 0 {
						p.Labels = nil
					}
				}
			}
		}
	}
	if p.Name == "" && !nameReported {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_metadata_name", File: lines.file("metadata", "name"), Line: lines.line("metadata", "name"),
			Message: "metadata.name is required", Hint: "add metadata: { name: <pipeline-name> }",
		})
	} else if p.Name != "" && !validName(p.Name) {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_name_invalid", File: lines.file("metadata", "name"), Line: lines.line("metadata", "name"),
			Message: fmt.Sprintf("metadata.name %q must be 1-64 characters of [a-zA-Z0-9._-], start with a letter or digit, and contain no \"..\" or Windows reserved device name (CON, PRN, AUX, NUL, COM1-9, LPT1-9)", p.Name),
			Hint:    "the name becomes the deployed file name (<data-dir>/pipelines/<name>.yaml); e.g. orders-eu",
		})
	}

	parseEdgeDefaults(file, raw, p, lines, res)

	parseCodecs(file, raw, p, lines, res, nodeKeys(root, "codecs"))

	if lim, ok := raw["limits"]; ok {
		lm, ok := lim.(map[string]any)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_limits_type", File: lines.file("limits"), Line: lines.line("limits"),
				Message: "limits must be a mapping", Hint: "limits: { max_in_flight: 10000, drain_timeout: 10s }",
			})
		} else {
			l := &Limits{}
			for k := range lm {
				if k != "max_in_flight" && k != "drain_timeout" {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_unknown_field", File: lines.file("limits"), Line: lines.line("limits"),
						Message: fmt.Sprintf("unknown limits field %q", k), Hint: "allowed: max_in_flight, drain_timeout",
					})
				}
			}
			if v, ok := lm["max_in_flight"]; ok {
				l.MaxInFlight = asInt(v, 0)
				if l.MaxInFlight < 1 {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_limits_range", File: lines.file("limits"), Line: lines.line("limits"),
						Message: "limits.max_in_flight must be >= 1", Hint: "",
					})
					l.MaxInFlight = 0
				}
			}
			if v, ok := lm["drain_timeout"]; ok {
				s, ok := v.(string)
				if !ok {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_limits_type", File: lines.file("limits"), Line: lines.line("limits"),
						Message: "limits.drain_timeout must be a duration string (e.g. 10s, 2m)", Hint: "",
					})
				} else {
					d, err := ParseDuration(s)
					if err != nil || d <= 0 {
						res.Diagnostics = append(res.Diagnostics, Diagnostic{
							Severity: "error", Code: "cfg_limits_range", File: lines.file("limits"), Line: lines.line("limits"),
							Message: fmt.Sprintf("limits.drain_timeout %q is not a positive duration", s), Hint: "",
						})
					} else {
						l.DrainTimeout = d
					}
				}
			}
			p.Limits = l
		}
	}

	parseRun(file, raw, p, lines, res)
	parseParameters(file, raw, p, lines, res, nodeKeys(root, "parameters"))
	parseHooks(file, raw, p, lines, res, nodeKeys(root, "hooks"))
	parseTelemetry(file, raw, p, lines, res)
	parseDLQ(file, raw, p, lines, res)

	// Node sections are parsed in DOCUMENT order (candidate 06): Pipeline.Order
	// is what jobs binds the cursor to, explain picks its entry node from and
	// diagnostics iterate, so a shuffled document must still produce the
	// order a human reads. Missing required sections are reported afterwards.
	seenSections := map[string]bool{}
	for _, kv := range mappingPairs(root) {
		var section Section
		switch kv.key {
		case "sources":
			section = SectionSource
		case "transforms":
			section = SectionTransform
		case "sinks":
			section = SectionSink
		default:
			continue
		}
		if seenSections[kv.key] {
			continue
		}
		seenSections[kv.key] = true
		parseSection(file, raw, kv.key, section, p, lines, res, nodeKeys(root, kv.key))
	}
	for _, req := range []struct {
		key     string
		section Section
	}{{"sources", SectionSource}, {"transforms", SectionTransform}, {"sinks", SectionSink}} {
		if !seenSections[req.key] {
			parseSection(file, raw, req.key, req.section, p, lines, res, nil)
		}
	}

	loadManifests(p, res)

	return res
}

// nodeKeys returns the mapping keys of one top-level container in YAML
// document order. The node stream after pass 1 is the effective document
// (dropped ${?VAR} keys are already gone), so the order here is exactly the
// declaration order a human sees — the source of Pipeline.Order (candidate
// 06). Unknown/absent containers yield nil and the caller falls back to
// nothing to iterate.
func nodeKeys(root *yaml.Node, container string) []string {
	for _, kv := range mappingPairs(root) {
		if kv.key != container {
			continue
		}
		out := make([]string, 0, len(kv.val.Content)/2)
		for _, pair := range mappingPairs(kv.val) {
			out = append(out, pair.key)
		}
		return out
	}
	return nil
}

// orderedNames returns a container's member names in declaration order. The
// fallback (no node stream — hand-built Result values in tests) sorts the map
// keys so iteration stays deterministic.
func orderedNames(order []string, m map[string]any) []string {
	if len(order) > 0 {
		return order
	}
	names := make([]string, 0, len(m))
	for k := range m {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

// parseEdgeDefaults parses `edge_defaults:` and materializes the
// pipeline-level edge defaults (candidate 06) through the shared
// MaterializeEdgeDefaults, so the IR applies typed values instead of
// re-expressing the same constants.
func parseEdgeDefaults(file string, raw map[string]any, p *Pipeline, lines *lineIndex, res *Result) {
	e := Edge{Line: lines.line("edge_defaults")}
	if ed, ok := raw["edge_defaults"].(map[string]any); ok {
		e = parseEdgeAttrs(file, "edge_defaults", nil, ed, lines.line("edge_defaults"), res)
	} else if v, present := raw["edge_defaults"]; present && v != nil {
		// An explicit `edge_defaults:` (YAML null) is an empty declaration,
		// not a type error; only a non-null non-mapping value is rejected
		// (adversarial review 2026-09-24).
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_edge_defaults_field", File: lines.file("edge_defaults"), Line: lines.line("edge_defaults"),
			Message: "edge_defaults must be a mapping of edge attributes",
			Hint:    "edge_defaults: { delivery: { retries: 3 }, required: true, buffer: { max_events: 128 } }",
		})
	}
	p.EdgeDefaults = EdgeAttrs{Delivery: e.Delivery, Required: e.Required, Buffer: e.Buffer}
	p.MaterializeEdgeDefaults()
}

// loadManifests reads the plugin manifest of every external (grpc) node.
// Manifests keep verify static: the schema check runs against the file, not a
// spawned process (redesign-v3-review-m3.md R5). Relative schema paths resolve
// against the pipeline's BaseDir ("" = process CWD).
func loadManifests(p *Pipeline, res *Result) {
	file := p.File
	for _, node := range p.Order {
		var n *Node
		if v, ok := p.Sources[node]; ok {
			n = v
		} else if v, ok := p.Transforms[node]; ok {
			n = v
		} else {
			n = p.Sinks[node]
		}
		if n == nil || n.Grpc == nil {
			continue
		}
		path := n.Grpc.Schema
		if strings.Contains(path, "${parameters.") {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "grpc_manifest_read", File: file, Line: n.Line,
				Message: fmt.Sprintf("grpc.schema of plugin %q must not reference job parameters: the manifest is read at load time, before parameters resolve", n.Plugin),
				Hint:    "use a static path; parameterize grpc.command instead",
			})
			continue
		}
		if !filepath.IsAbs(path) && p.BaseDir != "" {
			path = filepath.Join(p.BaseDir, path)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "grpc_manifest_read", File: file, Line: n.Line,
				Message: fmt.Sprintf("manifest for plugin %q: %v", n.Plugin, err),
				Hint:    "grpc.schema is resolved relative to the pipeline file",
			})
			continue
		}
		var m PluginManifest
		if err := json.Unmarshal(data, &m); err != nil {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "grpc_manifest_parse", File: file, Line: n.Line,
				Message: fmt.Sprintf("manifest for plugin %q is not valid JSON: %v", n.Plugin, err), Hint: "",
			})
			continue
		}
		kind := "source"
		if n.Section == SectionSink {
			kind = "sink"
		}
		// The name-vs-block-key and builtin-conflict checks live in ir (they
		// need the registry); here we only validate the manifest's shape.
		switch {
		case m.Kind != kind:
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "grpc_manifest_kind", File: file, Line: n.Line,
				Message: fmt.Sprintf("manifest of plugin %q declares kind %q; node %q is in %s", n.Plugin, m.Kind, n.Name, n.Section),
				Hint:    "source plugins serve in sources:, sink plugins in sinks:",
			})
		case m.Version < 1:
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "grpc_manifest_version", File: file, Line: n.Line,
				Message: fmt.Sprintf("manifest of plugin %q must declare version >= 1", n.Plugin), Hint: "",
			})
		case m.ConfigSchema == nil:
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "grpc_manifest_schema", File: file, Line: n.Line,
				Message: fmt.Sprintf("manifest of plugin %q has no config_schema", n.Plugin), Hint: "",
			})
		default:
			n.Manifest = &m
		}
	}
}

// parseRun validates the run block (redesign-v3.md §5.8). Cron syntax is
// validated later in ir.Build (the config layer stays parser-free).
func parseRun(file string, raw map[string]any, p *Pipeline, lines *lineIndex, res *Result) {
	rn, present := raw["run"]
	if !present {
		return
	}
	rm, ok := rn.(map[string]any)
	if !ok {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_run_type", File: lines.file("run"), Line: lines.line("run"),
			Message: "run must be a mapping", Hint: `run: { mode: job, schedule: "0 1 * * *" }`,
		})
		return
	}
	for k := range rm {
		if !schema.Has(schema.RunFields, k) {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_unknown_field", File: lines.file("run"), Line: lines.line("run"),
				Message: fmt.Sprintf("unknown run field %q", k),
				Hint:    "allowed: " + strings.Join(schema.RunFields, ", "),
			})
		}
	}
	r := &RunSpec{Mode: "continuous", Overlap: "skip"}
	if v, ok := rm["mode"]; ok {
		s, ok := v.(string)
		if !ok || (s != "continuous" && s != "job" && s != "batch") {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_run_mode", File: lines.file("run", "mode"), Line: lines.line("run", "mode"),
				Message: fmt.Sprintf("run.mode must be \"continuous\", \"job\" or \"batch\", got %v", v), Hint: "",
			})
		} else {
			r.Mode = s
		}
	}
	if v, ok := rm["schedule"]; ok {
		s, ok := v.(string)
		if !ok || strings.TrimSpace(s) == "" {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_run_schedule", File: lines.file("run", "schedule"), Line: lines.line("run", "schedule"),
				Message: "run.schedule must be a non-empty cron expression (5-field standard)", Hint: "",
			})
		} else {
			r.Schedule = s
		}
	}
	if r.Schedule != "" && r.Mode != "job" {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_run_schedule", File: lines.file("run", "schedule"), Line: lines.line("run", "schedule"),
			Message: "run.schedule is only meaningful with run.mode: job", Hint: "set run.mode: job or drop the schedule",
		})
	}
	if v, ok := rm["timezone"]; ok {
		tz, ok := v.(string)
		if !ok || strings.TrimSpace(tz) == "" {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_run_timezone", File: lines.file("run", "timezone"), Line: lines.line("run", "timezone"),
				Message: "run.timezone must be a non-empty IANA timezone name (e.g. Europe/Berlin)", Hint: "",
			})
		} else if _, err := time.LoadLocation(tz); err != nil {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_run_timezone", File: lines.file("run", "timezone"), Line: lines.line("run", "timezone"),
				Message: fmt.Sprintf("run.timezone %q is not a known IANA timezone: %v", tz, err), Hint: "use a name such as UTC, Europe/Berlin or America/New_York",
			})
		} else {
			r.Timezone = tz
		}
	}
	if r.Timezone != "" && (strings.HasPrefix(strings.TrimSpace(r.Schedule), "CRON_TZ=") || strings.HasPrefix(strings.TrimSpace(r.Schedule), "TZ=")) {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_run_timezone", File: lines.file("run", "timezone"), Line: lines.line("run", "timezone"),
			Message: "run.schedule already has a CRON_TZ=/TZ= prefix; do not also set run.timezone", Hint: "keep one: the prefix for a one-off migration, run.timezone for new pipelines",
		})
	} else if r.Timezone == "" {
		schedule := strings.TrimSpace(r.Schedule)
		for _, prefix := range []string{"CRON_TZ=", "TZ="} {
			if !strings.HasPrefix(schedule, prefix) {
				continue
			}
			rest := schedule[len(prefix):]
			zone := rest
			if i := strings.IndexByte(rest, ' '); i > 0 {
				zone = rest[:i]
			}
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "warning", Code: "cfg_deprecated", File: lines.file("run", "schedule"), Line: lines.line("run", "schedule"),
				Message: fmt.Sprintf("run.schedule uses the %s prefix (%s); prefer run.timezone", prefix, zone),
				Hint:    "set run.timezone: " + zone + " and remove the prefix; `eventboat config migrate --write` rewrites it",
			})
			break
		}
	}
	if v, ok := rm["overlap"]; ok {
		s, ok := v.(string)
		if !ok || (s != "skip" && s != "all" && s != "latest") {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_run_overlap", File: lines.file("run", "overlap"), Line: lines.line("run", "overlap"),
				Message: fmt.Sprintf("run.overlap must be one of skip|all|latest, got %v", v), Hint: "",
			})
		} else if s == "all" {
			// Phase-1 fix (follow-up-review §A.7): concurrent job runs share
			// one spool/checkpoint but hold independent commit trackers, so
			// overlap:all double-replays in-flight rows, wedges the pipeline
			// checkpoint and races the source state. Refused until concurrent
			// runs share a commit tracker.
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_run_overlap", File: lines.file("run", "overlap"), Line: lines.line("run", "overlap"),
				Message: "run.overlap \"all\" is incompatible with the durable spool/checkpoint model: concurrent runs would replay each other's in-flight rows, wedge the pipeline checkpoint and race the source state", Hint: "use overlap: skip (default) or overlap: latest; concurrent runs return once they share one commit tracker",
			})
			r.Overlap = s
		} else {
			r.Overlap = s
		}
	}
	if v, ok := rm["catchup_window"]; ok {
		s, ok := v.(string)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_run_catchup", File: lines.file("run", "catchup_window"), Line: lines.line("run", "catchup_window"),
				Message: "run.catchup_window must be a duration (e.g. 2h)", Hint: "",
			})
		} else {
			d, err := ParseDuration(s)
			if err != nil || d < 0 {
				res.Diagnostics = append(res.Diagnostics, Diagnostic{
					Severity: "error", Code: "cfg_run_catchup", File: lines.file("run", "catchup_window"), Line: lines.line("run", "catchup_window"),
					Message: fmt.Sprintf("run.catchup_window %q is not a valid duration", s), Hint: "",
				})
			} else {
				r.CatchupWindow = d
			}
		}
	}
	if v, ok := rm["skip_if_successful"]; ok {
		b, ok := v.(bool)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_run_skip", File: lines.file("run", "skip_if_successful"), Line: lines.line("run", "skip_if_successful"),
				Message: "run.skip_if_successful must be a boolean", Hint: "",
			})
		} else {
			r.SkipIfSuccessful = b
		}
	}
	if v, ok := rm["retention"]; ok {
		rt, ok := v.(map[string]any)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_run_retention", File: lines.file("run", "retention"), Line: lines.line("run", "retention"),
				Message: "run.retention must be a mapping", Hint: "retention: { history: 90d }",
			})
		} else {
			for k := range rt {
				if k != "history" {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_unknown_field", File: lines.file("run", "retention"), Line: lines.line("run", "retention"),
						Message: fmt.Sprintf("unknown retention field %q", k), Hint: "allowed: history",
					})
				}
			}
			if v, ok := rt["history"]; ok {
				s, ok := v.(string)
				if !ok {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_run_retention", File: lines.file("run", "retention", "history"), Line: lines.line("run", "retention", "history"),
						Message: "retention.history must be a duration (e.g. 90d)", Hint: "",
					})
				} else {
					d, err := ParseDuration(s)
					if err != nil || d <= 0 {
						res.Diagnostics = append(res.Diagnostics, Diagnostic{
							Severity: "error", Code: "cfg_run_retention", File: lines.file("run", "retention", "history"), Line: lines.line("run", "retention", "history"),
							Message: fmt.Sprintf("retention.history %q is not a positive duration", s), Hint: "",
						})
					} else {
						r.Retention = d
					}
				}
			}
		}
	}
	p.Run = r
}

// parseTelemetry parses the `telemetry:` section (§5.10): per-pipeline
// telemetry customization. Shape here; pattern syntax is verified at verify
// (ir.Build) alongside the other semantic checks.
func parseTelemetry(file string, raw map[string]any, p *Pipeline, lines *lineIndex, res *Result) {
	tn, present := raw["telemetry"]
	if !present {
		return
	}
	tm, ok := tn.(map[string]any)
	if !ok {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_telemetry_type", File: lines.file("telemetry"), Line: lines.line("telemetry"),
			Message: "telemetry must be a mapping", Hint: `telemetry: { redact: [payload.user.email], span_sample_rate: 0.0 }`,
		})
		return
	}
	for k := range tm {
		switch k {
		case "redact", "span_sample_rate":
		default:
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_unknown_field", File: lines.file("telemetry"), Line: lines.line("telemetry"),
				Message: fmt.Sprintf("unknown telemetry field %q", k),
				Hint:    "allowed: redact, span_sample_rate",
			})
		}
	}
	t := &Telemetry{}
	if v, ok := tm["redact"]; ok {
		list, ok := v.([]any)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_telemetry_redact", File: lines.file("telemetry", "redact"), Line: lines.line("telemetry", "redact"),
				Message: "telemetry.redact must be a list of field-path globs", Hint: `redact: [payload.user.email, meta.authorization]`,
			})
		} else {
			for _, item := range list {
				s, ok := item.(string)
				if !ok || strings.TrimSpace(s) == "" {
					res.Diagnostics = append(res.Diagnostics, Diagnostic{
						Severity: "error", Code: "cfg_telemetry_redact", File: lines.file("telemetry", "redact"), Line: lines.line("telemetry", "redact"),
						Message: fmt.Sprintf("telemetry.redact entries must be non-empty strings, got %v", item), Hint: "",
					})
					continue
				}
				t.Redact = append(t.Redact, s)
			}
		}
	}
	if v, ok := tm["span_sample_rate"]; ok {
		f, ok := v.(float64)
		if !ok || f < 0 || f > 1 {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_telemetry_span_rate", File: lines.file("telemetry", "span_sample_rate"), Line: lines.line("telemetry", "span_sample_rate"),
				Message: fmt.Sprintf("telemetry.span_sample_rate must be a number in [0, 1], got %v", v), Hint: "0 disables per-message spans (default)",
			})
		} else {
			t.SpanSampleRate = f
		}
	}
	p.Telemetry = t
}

// parseDLQ parses the `dlq:` section (§5.10): dead-letter policy. Retention
// is opt-in — the loader deliberately applies no non-zero default, because
// dead letters are operator data for `replay` and automatic deletion would
// silently destroy them; an unset retention keeps everything forever.
func parseDLQ(file string, raw map[string]any, p *Pipeline, lines *lineIndex, res *Result) {
	dn, present := raw["dlq"]
	if !present {
		return
	}
	dm, ok := dn.(map[string]any)
	if !ok {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_dlq_type", File: lines.file("dlq"), Line: lines.line("dlq"),
			Message: "dlq must be a mapping", Hint: `dlq: { retention: 30d }`,
		})
		return
	}
	for k := range dm {
		if k != "retention" {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_unknown_field", File: lines.file("dlq"), Line: lines.line("dlq"),
				Message: fmt.Sprintf("unknown dlq field %q", k),
				Hint:    "allowed: retention",
			})
		}
	}
	d := &DLQSpec{}
	if v, ok := dm["retention"]; ok {
		s, ok := v.(string)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_dlq_retention", File: lines.file("dlq", "retention"), Line: lines.line("dlq", "retention"),
				Message: "dlq.retention must be a duration (e.g. 30d)", Hint: "",
			})
		} else {
			dur, err := ParseDuration(s)
			if err != nil || dur <= 0 {
				res.Diagnostics = append(res.Diagnostics, Diagnostic{
					Severity: "error", Code: "cfg_dlq_retention", File: lines.file("dlq", "retention"), Line: lines.line("dlq", "retention"),
					Message: fmt.Sprintf("dlq.retention %q is not a positive duration", s), Hint: "",
				})
			} else {
				d.Retention = dur
			}
		}
	}
	p.DLQ = d
}

// parseParameters validates typed parameter declarations (§5.9).
// parseCodecs parses the `codecs:` section (§5.10): named codec
// declarations — `name: { type: <codec>, ...config }`. The type-check and
// schema validation happen at verify (ir.Build resolves against the
// registry); the loader owns shape and the declaration map.
func parseCodecs(file string, raw map[string]any, p *Pipeline, lines *lineIndex, res *Result, order []string) {
	cn, present := raw["codecs"]
	if !present {
		return
	}
	cm, ok := cn.(map[string]any)
	if !ok {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_codecs_type", File: lines.file("codecs"), Line: lines.line("codecs"),
			Message: "codecs must be a mapping of name to declaration", Hint: `codecs: { orders-avro: { type: avro, schema: ... } }`,
		})
		return
	}
	p.Codecs = map[string]*CodecDecl{}
	for _, name := range orderedNames(order, cm) {
		decl, present := cm[name]
		if !present {
			continue
		}
		line := lines.line("codecs", name)
		dm, ok := decl.(map[string]any)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_codecs_type", File: file, Line: line,
				Message: fmt.Sprintf("codec %q must be a mapping", name), Hint: `orders-avro: { type: avro, schema: ... }`,
			})
			continue
		}
		typ, _ := dm["type"].(string)
		if typ == "" {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_codec_type", File: file, Line: line,
				Message: fmt.Sprintf("codec %q is missing its type", name), Hint: "type is the registered codec name, e.g. avro, csv, protobuf, json, raw",
			})
			continue
		}
		cfg := make(map[string]any, len(dm)-1)
		for k, v := range dm {
			if k != "type" {
				cfg[k] = v
			}
		}
		p.Codecs[name] = &CodecDecl{Name: name, Type: typ, Config: cfg, Line: line}
	}
}

func parseParameters(file string, raw map[string]any, p *Pipeline, lines *lineIndex, res *Result, order []string) {
	pn, present := raw["parameters"]
	if !present {
		return
	}
	pm, ok := pn.(map[string]any)
	if !ok {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_parameters_type", File: lines.file("parameters"), Line: lines.line("parameters"),
			Message: "parameters must be a mapping of name to declaration", Hint: `from: { type: string, default: cursor }`,
		})
		return
	}
	if p.Run == nil || p.Run.Mode != "job" {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_parameters_not_job", File: lines.file("parameters"), Line: lines.line("parameters"),
			Message: "parameters are only valid in job pipelines (run.mode: job)", Hint: "add run: { mode: job } or remove the parameters section",
		})
		return
	}
	out := map[string]*ParameterSpec{}
	for _, name := range orderedNames(order, pm) {
		decl, present := pm[name]
		if !present {
			continue
		}
		line := lines.line("parameters", name)
		dm, ok := decl.(map[string]any)
		if !ok {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_parameters_type", File: file, Line: line,
				Message: fmt.Sprintf("parameter %q must be a mapping", name), Hint: `from: { type: string, default: cursor }`,
			})
			continue
		}
		spec := &ParameterSpec{Name: name, Type: "string", Line: line}
		for k := range dm {
			switch k {
			case "type", "default", "required", "enum", "pattern", "min", "max":
			default:
				res.Diagnostics = append(res.Diagnostics, Diagnostic{
					Severity: "error", Code: "cfg_unknown_field", File: file, Line: line,
					Message: fmt.Sprintf("unknown parameter field %q on %q", k, name),
					Hint:    "allowed: type, default, required, enum, pattern, min, max",
				})
			}
		}
		if v, ok := dm["type"]; ok {
			s, ok := v.(string)
			switch {
			case !ok:
				res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name, "type must be a string"))
			case s == "integer" || s == "number" || s == "string" || s == "boolean":
				spec.Type = s
			default:
				res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name,
					fmt.Sprintf("type must be one of string|integer|number|boolean, got %q", s)))
			}
		}
		if v, ok := dm["default"]; ok {
			if err := checkParamType(spec.Type, v); err != nil {
				res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name,
					fmt.Sprintf("default %v does not match type %s (%v)", v, spec.Type, err)))
			} else {
				spec.Default = v
			}
		}
		if v, ok := dm["required"]; ok {
			b, ok := v.(bool)
			if !ok {
				res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name, "required must be a boolean"))
			} else {
				spec.Required = b
			}
		}
		if v, ok := dm["enum"]; ok {
			list, ok := v.([]any)
			if !ok || len(list) == 0 {
				res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name, "enum must be a non-empty list"))
			} else {
				for _, el := range list {
					if err := checkParamType(spec.Type, el); err != nil {
						res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name,
							fmt.Sprintf("enum value %v does not match type %s", el, spec.Type)))
					}
				}
				spec.Enum = list
			}
		}
		if v, ok := dm["pattern"]; ok {
			s, ok := v.(string)
			if !ok {
				res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name, "pattern must be a string (regular expression)"))
			} else if _, err := regexp.Compile(s); err != nil {
				res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name,
					fmt.Sprintf("pattern %q does not compile: %v", s, err)))
			} else {
				spec.Pattern = s
			}
		}
		for key, dst := range map[string]**float64{"min": &spec.Min, "max": &spec.Max} {
			if v, ok := dm[key]; ok {
				f, ok := toFloat(v)
				if !ok {
					res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name, key+" must be a number"))
				} else {
					*dst = &f
				}
			}
		}
		if spec.Min != nil && spec.Max != nil && *spec.Min > *spec.Max {
			res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name, "min must be <= max"))
		}
		// Self-consistency: default inside enum/pattern/min/max.
		if spec.Default != nil {
			if len(spec.Enum) > 0 && !valueIn(spec.Default, spec.Enum) {
				res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name,
					fmt.Sprintf("default %v is not one of the enum values", spec.Default)))
			}
			if spec.Pattern != "" {
				if s, ok := spec.Default.(string); ok && !regexp.MustCompile(spec.Pattern).MatchString(s) {
					res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name,
						fmt.Sprintf("default %q does not match pattern %q", s, spec.Pattern)))
				}
			}
			if f, ok := toFloat(spec.Default); ok {
				if spec.Min != nil && f < *spec.Min {
					res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name,
						fmt.Sprintf("default %v is below min %v", f, *spec.Min)))
				}
				if spec.Max != nil && f > *spec.Max {
					res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name,
						fmt.Sprintf("default %v is above max %v", f, *spec.Max)))
				}
			}
		}
		if spec.Required && spec.Default != nil {
			res.Diagnostics = append(res.Diagnostics, diagParam(file, line, name,
				"required parameters cannot declare a default (nothing to fall back to)"))
		}
		out[name] = spec
	}
	p.Parameters = out
}

func diagParam(file string, line int, name, msg string) Diagnostic {
	return Diagnostic{
		Severity: "error", Code: "cfg_parameters_decl", File: file, Line: line,
		Message: fmt.Sprintf("parameter %q: %s", name, msg), Hint: "",
	}
}

func checkParamType(typ string, v any) error {
	switch typ {
	case "string":
		if _, ok := v.(string); !ok {
			return fmt.Errorf("want string, got %T", v)
		}
	case "integer":
		if _, ok := toInt64(v); !ok {
			return fmt.Errorf("want integer, got %T", v)
		}
	case "number":
		if _, ok := toFloat(v); !ok {
			return fmt.Errorf("want number, got %T", v)
		}
	case "boolean":
		if _, ok := v.(bool); !ok {
			return fmt.Errorf("want boolean, got %T", v)
		}
	}
	return nil
}

func toFloat(v any) (float64, bool) {
	switch t := v.(type) {
	case int:
		return float64(t), true
	case int64:
		return float64(t), true
	case uint64:
		return float64(t), true
	case float64:
		return t, true
	}
	return 0, false
}

func toInt64(v any) (int64, bool) {
	switch t := v.(type) {
	case int:
		return int64(t), true
	case int64:
		return t, true
	case uint64:
		return int64(t), true
	case float64:
		if t == float64(int64(t)) {
			return int64(t), true
		}
	}
	return 0, false
}

func valueIn(v any, list []any) bool {
	for _, el := range list {
		switch a := v.(type) {
		case string:
			if b, ok := el.(string); ok && a == b {
				return true
			}
		case bool:
			if b, ok := el.(bool); ok && a == b {
				return true
			}
		default:
			if fa, ok := toFloat(v); ok {
				if fb, ok2 := toFloat(el); ok2 && fa == fb {
					return true
				}
			}
		}
	}
	return false
}

// parseHooks validates lifecycle hooks: failure/success inline sinks
// (plugin name as key, R14).
func parseHooks(file string, raw map[string]any, p *Pipeline, lines *lineIndex, res *Result, order []string) {
	hn, present := raw["hooks"]
	if !present {
		return
	}
	hm, ok := hn.(map[string]any)
	if !ok {
		res.Diagnostics = append(res.Diagnostics, Diagnostic{
			Severity: "error", Code: "cfg_hooks_type", File: lines.file("hooks"), Line: lines.line("hooks"),
			Message: "hooks must be a mapping", Hint: `hooks: { failure: { http: { url: ... } } }`,
		})
		return
	}
	h := &HooksSpec{}
	for _, k := range orderedNames(order, hm) {
		v, present := hm[k]
		if !present {
			continue
		}
		line := lines.line("hooks", k)
		if k != "failure" && k != "success" {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_unknown_field", File: file, Line: line,
				Message: fmt.Sprintf("unknown hook %q", k), Hint: "allowed hooks: failure, success",
			})
			continue
		}
		vm, ok := v.(map[string]any)
		if !ok || len(vm) != 1 {
			res.Diagnostics = append(res.Diagnostics, Diagnostic{
				Severity: "error", Code: "cfg_hooks_sink", File: file, Line: line,
				Message: fmt.Sprintf("hook %q must be exactly one inline sink (plugin name as key)", k),
				Hint:    `failure: { http: { url: "https://..." } }`,
			})
			continue
		}
		var plugin string
		var cfg map[string]any
		for pk, pv := range vm {
			plugin = pk
			if cm, ok := pv.(map[string]any); ok {
				cfg = cm
			} else {
				res.Diagnostics = append(res.Diagnostics, Diagnostic{
					Severity: "error", Code: "cfg_hooks_sink", File: file, Line: line,
					Message: fmt.Sprintf("hook %q plugin block %q must be a mapping", k, pk), Hint: "",
				})
			}
		}
		hs := &HookSink{Plugin: plugin, PluginConfig: cfg, Line: line}
		if k == "failure" {
			h.Failure = hs
		} else {
			h.Success = hs
		}
	}
	p.Hooks = h
}

// SubstituteParameters replaces ${parameters.name} tokens across the typed
// pipeline (plugin configs, edge conditions, scripts, order keys, hooks and
// constants) with per-run values (redesign-v3.md §5.9: parameters are set at
// trigger time). valuesFor returns the value map to use inside one source
// node's plugin config (sources resolve `cursor` against their own
// watermark); pass nil for the global map elsewhere. Unknown names are
// reported as diagnostics (they were validated at verify; this is the
// runtime backstop).
func SubstituteParameters(p *Pipeline, global map[string]any, valuesFor func(sourceNode string) map[string]any) []Diagnostic {
	var diags []Diagnostic
	var sub func(v any, values map[string]any) any
	sub = func(v any, values map[string]any) any {
		switch t := v.(type) {
		case string:
			matches := parameterPattern.FindAllStringSubmatch(t, -1)
			if len(matches) == 0 {
				return t
			}
			out := t
			for _, m := range matches {
				if !strings.Contains(m[2], ".") || m[2][:strings.Index(m[2], ".")] != "parameters" {
					continue // plain env vars were handled at load; constants too
				}
				name := strings.TrimPrefix(m[2], "parameters.")
				val, ok := values[name]
				if !ok {
					diags = append(diags, Diagnostic{
						Severity: "error", Code: "job_parameter_unknown", File: p.File, Line: 0,
						Message: fmt.Sprintf("run references undeclared parameter %q", name),
						Hint:    "declare it under parameters:",
					})
					continue
				}
				out = strings.ReplaceAll(out, m[0], fmt.Sprintf("%v", val))
			}
			return out
		case map[string]any:
			for k, val := range t {
				t[k] = sub(val, values)
			}
			return t
		case []any:
			for i, val := range t {
				t[i] = sub(val, values)
			}
			return t
		default:
			return v
		}
	}
	if global == nil {
		global = map[string]any{}
	}
	// Constants (plain values).
	for k, v := range p.Constants {
		p.Constants[k] = sub(v, global)
	}
	for _, decl := range p.Codecs {
		decl.Config, _ = sub(decl.Config, global).(map[string]any)
	}
	for _, node := range append(append(mapValues(p.Sources), mapValues(p.Transforms)...), mapValues(p.Sinks)...) {
		values := global
		if node.Section == SectionSource && valuesFor != nil {
			if per := valuesFor(node.Name); per != nil {
				merged := make(map[string]any, len(global)+len(per))
				for k, v := range global {
					merged[k] = v
				}
				for k, v := range per {
					merged[k] = v
				}
				values = merged
			}
		}
		node.PluginConfig = sub(node.PluginConfig, values)
		node.OrderKey, _ = sub(node.OrderKey, values).(string)
		node.Decoder, _ = sub(node.Decoder, values).(string)
		node.Encoder, _ = sub(node.Encoder, values).(string)
		if node.Grpc != nil {
			for i := range node.Grpc.Command {
				node.Grpc.Command[i], _ = sub(node.Grpc.Command[i], values).(string)
			}
			for k, v := range node.Grpc.Env {
				node.Grpc.Env[k], _ = sub(v, values).(string)
			}
			node.Grpc.Schema, _ = sub(node.Grpc.Schema, values).(string)
		}
		for i := range node.DependsOn {
			node.DependsOn[i].When, _ = sub(node.DependsOn[i].When, values).(string)
			node.DependsOn[i].Route, _ = sub(node.DependsOn[i].Route, values).(string)
		}
	}
	if p.Hooks != nil {
		for _, hk := range []*HookSink{p.Hooks.Failure, p.Hooks.Success} {
			if hk == nil {
				continue
			}
			hk.PluginConfig, _ = sub(hk.PluginConfig, global).(map[string]any)
		}
	}
	return diags
}

func mapValues[T any](m map[string]*T) []*T {
	out := make([]*T, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	return out
}

// --- yaml helpers ---

type kvPair struct {
	key  string
	line int
	val  *yaml.Node
}

func unwrapDocument(n *yaml.Node) *yaml.Node {
	if n.Kind == yaml.DocumentNode && len(n.Content) > 0 {
		return n.Content[0]
	}
	if n.Kind == 0 {
		return nil
	}
	return n
}

func mappingPairs(n *yaml.Node) []kvPair {
	if n == nil || n.Kind != yaml.MappingNode {
		return nil
	}
	out := []kvPair{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		k, v := n.Content[i], n.Content[i+1]
		out = append(out, kvPair{key: k.Value, line: k.Line, val: v})
	}
	return out
}

// lineIndex maps dotted paths to the key node's source file and line. A
// merged document records an origin for every node; a plain load falls back
// to the file being loaded. paths is the reverse map used to annotate
// diagnostics with a JSON Pointer.
type lineIndex struct {
	m        map[string]overlay.Origin
	paths    map[string]string
	fallback string
}

func collectLines(root *yaml.Node, origins map[*yaml.Node]overlay.Origin, fallback string) *lineIndex {
	li := &lineIndex{m: map[string]overlay.Origin{}, paths: map[string]string{}, fallback: fallback}
	var walk func(prefix []string, n *yaml.Node)
	walk = func(prefix []string, n *yaml.Node) {
		switch n.Kind {
		case yaml.MappingNode:
			for i := 0; i+1 < len(n.Content); i += 2 {
				key, val := n.Content[i], n.Content[i+1]
				path := append(append([]string{}, prefix...), key.Value)
				origin, ok := origins[key]
				if !ok {
					origin = overlay.Origin{File: fallback, Line: key.Line}
				}
				li.m[strings.Join(path, ".")] = origin
				li.paths[sourceKey(origin.File, origin.Line)] = jsonPointer(path)
				walk(path, val)
			}
		case yaml.SequenceNode:
			for i, el := range n.Content {
				path := append(append([]string{}, prefix...), strconv.Itoa(i))
				if origin, ok := origins[el]; ok {
					li.paths[sourceKey(origin.File, origin.Line)] = jsonPointer(path)
				}
				walk(path, el)
			}
		}
	}
	walk(nil, root)
	return li
}

func sourceKey(file string, line int) string {
	return file + "\x00" + strconv.Itoa(line)
}

// jsonPointer renders path segments as RFC 6901 JSON Pointer, escaping the
// two reserved characters so a node name containing a dot or slash survives.
func jsonPointer(path []string) string {
	var b strings.Builder
	for _, seg := range path {
		b.WriteByte('/')
		seg = strings.ReplaceAll(seg, "~", "~0")
		seg = strings.ReplaceAll(seg, "/", "~1")
		b.WriteString(seg)
	}
	return b.String()
}

func (li *lineIndex) origin(path ...string) overlay.Origin {
	if o, ok := li.m[strings.Join(path, ".")]; ok {
		return o
	}
	return overlay.Origin{File: li.fallback}
}

func (li *lineIndex) line(path ...string) int {
	return li.origin(path...).Line
}

func (li *lineIndex) file(path ...string) string {
	return li.origin(path...).File
}

// --- env substitution ---

type envSubstituter struct {
	file    string
	baseDir string
	origins map[*yaml.Node]overlay.Origin
	secrets []string
	diags   *Diagnostics
}

// walk applies ${VAR}/${?VAR} to every string scalar exactly once. Keys
// whose whole value is an unset ${?VAR} are dropped from their parent
// mapping/sequence. Collection loops substitute their scalar members
// themselves (they own drop handling) and recurse only into non-scalars —
// the default branch covers the bare scalar root. Visiting a scalar from
// both a loop and the recursion used to substitute it twice, duplicating
// diagnostics (round-2 review #4).
func (s *envSubstituter) walk(n *yaml.Node, parent *yaml.Node) {
	switch n.Kind {
	case yaml.MappingNode:
		kept := n.Content[:0:0]
		for i := 0; i+1 < len(n.Content); i += 2 {
			k, v := n.Content[i], n.Content[i+1]
			if v.Kind == yaml.ScalarNode {
				if s.substituteScalar(v) {
					continue // omit key
				}
			} else {
				s.walk(v, n)
			}
			kept = append(kept, k, v)
		}
		n.Content = kept
	case yaml.SequenceNode:
		kept := n.Content[:0:0]
		for _, el := range n.Content {
			if el.Kind == yaml.ScalarNode {
				if s.substituteScalar(el) {
					continue // omit element
				}
			} else {
				s.walk(el, n)
			}
			kept = append(kept, el)
		}
		n.Content = kept
	default:
		s.substituteScalar(n)
	}
}

// substituteScalar rewrites one node in place; it reports whether the node
// should be dropped (unset ${?VAR}).
func (s *envSubstituter) substituteScalar(n *yaml.Node) bool {
	if n.Kind != yaml.ScalarNode || n.Tag != "!!str" {
		return false
	}
	sourceFile, sourceLine := s.file, n.Line
	if o, ok := s.origins[n]; ok && o.File != "" {
		sourceFile, sourceLine = o.File, o.Line
	}
	dropWhole, keep, wholeSecret := expandEnvString(n.Value, sourceLine, sourceFile, s.baseDir, &s.secrets, s.diags)
	if dropWhole {
		return true
	}
	if keep == n.Value {
		return false
	}
	n.Value = keep
	if wholeSecret {
		// A secret is a string even when it looks numeric; retagging would
		// silently change an opaque token into an int/bool.
		n.Tag = "!!str"
		n.Style = yaml.DoubleQuotedStyle
		return false
	}
	retagScalar(n)
	return false
}

func retagScalar(n *yaml.Node) {
	v := n.Value
	if _, err := strconv.ParseBool(v); err == nil {
		n.Tag = "!!bool"
		n.Style = 0
		return
	}
	if _, err := strconv.ParseInt(v, 10, 64); err == nil {
		n.Tag = "!!int"
		n.Style = 0
		return
	}
	if _, err := strconv.ParseFloat(v, 64); err == nil {
		n.Tag = "!!float"
		n.Style = 0
		return
	}
	n.Tag = "!!str"
	n.Style = yaml.DoubleQuotedStyle
}

// --- constants substitution ---

type constantsSubstituter struct {
	file          string
	constants     map[string]any
	diags         *Diagnostics
	used          map[string]bool // constants referenced via ${constants.x}
	jobParameters bool            // pipeline is a job: ${parameters.x} passes through unresolved
}

// substitute expands ${constants.x} references and rejects any other scoped
// reference ("unknown means error", redesign-v3.md §5.5). ${parameters.x} is
// legal only in a job pipeline, where it passes through unresolved for the
// jobs runner (values are set at trigger time, §5.9). The optional marker `?`
// is only meaningful for plain environment variables — any dotted reference
// combined with `?` is an error (round-2 review #1).
func (s *constantsSubstituter) substitute(v any) any {
	switch t := v.(type) {
	case string:
		refs := scanRefs(t)
		if len(refs) == 0 {
			return t
		}
		// A scalar that is exactly one scoped reference keeps the referenced
		// value's type (int/bool/list/map), which is what makes numeric
		// constants usable in schema-typed fields.
		if len(refs) == 1 && t == refs[0].raw {
			if cv, replaced := s.expandRef(refs[0], true); replaced {
				return cv
			}
			return t
		}
		out := t
		for _, ref := range refs {
			cv, replaced := s.expandRef(ref, false)
			if !replaced {
				continue
			}
			out = strings.ReplaceAll(out, ref.raw, fmt.Sprint(cv))
		}
		return out
	case map[string]any:
		for k, val := range t {
			t[k] = s.substitute(val)
		}
		return t
	case []any:
		for i, val := range t {
			t[i] = s.substitute(val)
		}
		return t
	default:
		return v
	}
}

// expandRef resolves one scoped reference. whole is true when the reference
// is the entire scalar, which is what lets constants keep their type.
func (s *constantsSubstituter) expandRef(ref envRef, whole bool) (any, bool) {
	if ref.isSecret || !strings.Contains(ref.name, ".") {
		return nil, false // plain ${VAR}/${?VAR} was handled by the env pass
	}
	scope := ref.name[:strings.Index(ref.name, ".")]
	if ref.hasDef {
		*s.diags = append(*s.diags, Diagnostic{
			Severity: "error", Code: "cfg_default_scope", File: s.file, Line: 0,
			Message: fmt.Sprintf("%s: the :- default is only valid for environment variables", ref.raw),
			Hint:    "use a plain environment variable ${VAR:-default}, or declare the value under constants:",
		})
		return nil, false
	}
	if scope == "constants" && !ref.optional {
		name := strings.TrimPrefix(ref.name, "constants.")
		cv, ok := s.constants[name]
		if !ok {
			*s.diags = append(*s.diags, Diagnostic{
				Severity: "error", Code: "cfg_constant_unknown", File: s.file, Line: 0,
				Message: fmt.Sprintf("unknown constant %q", name),
				Hint:    "declare it under constants:",
			})
			return nil, false
		}
		s.used[name] = true
		if whole {
			return cloneValue(cv), true
		}
		if isComposite(cv) || cv == nil {
			kind := fmt.Sprintf("%T", cv)
			if cv == nil {
				kind = "null"
			}
			*s.diags = append(*s.diags, Diagnostic{
				Severity: "error", Code: "cfg_constant_embed_type", File: s.file, Line: 0,
				Message: fmt.Sprintf("constant %q is a %s; only scalars can be embedded in text", name, kind),
				Hint:    `reference it as the whole scalar: field: "${constants.` + name + `}"`,
			})
			return nil, false
		}
		return cv, true
	}
	if scope == "parameters" && !ref.optional && s.jobParameters {
		return nil, false // resolved per run by the jobs runner
	}
	msg := fmt.Sprintf("unknown scoped reference %s: scope %q is not defined (allowed: constants)", ref.raw, scope)
	hint := "use ${constants.name} or a plain environment variable ${VAR}"
	switch {
	case scope == "parameters" && !s.jobParameters:
		msg = fmt.Sprintf("%s: parameters are only available in job pipelines (run.mode: job)", ref.raw)
		hint = "declare a run: { mode: job } block, or pass the value via constants or an environment variable"
	case scope == "parameters" && ref.optional:
		msg = fmt.Sprintf("%s: the optional marker '?' is only valid for environment variables; parameters are validated against their declaration", ref.raw)
		hint = "reference it as ${parameters.name}"
	case scope == "constants" && ref.optional:
		msg = fmt.Sprintf("%s: the optional marker '?' is only valid for environment variables; constants are always defined in configuration", ref.raw)
		hint = "reference it as ${constants.name} (it is always present)"
	}
	*s.diags = append(*s.diags, Diagnostic{
		Severity: "error", Code: "cfg_scope_unknown", File: s.file, Line: 0,
		Message: msg,
		Hint:    hint,
	})
	return nil, false
}
