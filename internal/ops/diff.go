package ops

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"

	"github.com/riverpondlabs/eventboat/internal/config"
	"github.com/riverpondlabs/eventboat/internal/fsname"
	"github.com/riverpondlabs/eventboat/internal/verify"
)

// DeploymentDiff is the semantic difference between the currently deployed
// pipeline and a submitted document: nodes, edges, labels and the
// pipeline-level areas. It deliberately reports names and field kinds, never
// values — a plugin config may carry an env/secret-substituted credential.
type DeploymentDiff struct {
	// Deployed is false when no instance of the pipeline is running, in
	// which case the diff describes a fresh deployment.
	Deployed bool `json:"deployed"`
	// Changed is true when any semantic difference exists (or nothing is
	// deployed yet).
	Changed bool `json:"changed"`
	// Identical is true when the submitted YAML is byte-identical to the
	// deployed file (comments and ordering included).
	Identical bool `json:"identical"`

	AddedNodes   []string   `json:"added_nodes,omitempty"`
	RemovedNodes []string   `json:"removed_nodes,omitempty"`
	ChangedNodes []NodeDiff `json:"changed_nodes,omitempty"`
	AddedEdges   []string   `json:"added_edges,omitempty"`
	RemovedEdges []string   `json:"removed_edges,omitempty"`
	ChangedEdges []EdgeDiff `json:"changed_edges,omitempty"`

	Labels    KeyDiff `json:"labels"`
	Constants KeyDiff `json:"constants"`
	// Fields lists pipeline-level areas that differ: run, edge_defaults,
	// limits, telemetry, dlq, parameters, hooks, codecs.
	Fields []string `json:"fields,omitempty"`
}

// NodeDiff names one node whose definition changed and which field groups
// differ (plugin, config, decoder, workers, ...).
type NodeDiff struct {
	Node    string   `json:"node"`
	Section string   `json:"section"`
	Plugin  string   `json:"plugin"`
	Fields  []string `json:"fields"`
}

// EdgeDiff names one incoming edge whose attributes changed.
type EdgeDiff struct {
	From   string   `json:"from"`
	To     string   `json:"to"`
	Fields []string `json:"fields"`
}

// KeyDiff reports set/map differences by key only.
type KeyDiff struct {
	Added   []string `json:"added,omitempty"`
	Removed []string `json:"removed,omitempty"`
	Changed []string `json:"changed,omitempty"`
}

// DryRunDeploy verifies a submission exactly like Deploy and returns what a
// deployment would change, without writing the deployed file, stopping the
// running instance or bumping the generation. The execution policy is
// checked too, so a dry run cannot promise a deploy the real path rejects.
func (s *Service) DryRunDeploy(configContent string) (map[string]any, error) {
	deployDir := filepath.Join(s.opts.DataDir, "pipelines")
	res := verify.Bytes("submitted.yaml", []byte(configContent), deployDir, s.reg, verify.Options{})
	if res.Pipeline == nil {
		return nil, fmt.Errorf("dry run rejected: verify failed:\n%s", res.Diagnostics.ErrorLines())
	}
	if err := s.checkExecPolicy(res.Config); err != nil {
		return nil, err
	}
	return s.dryRunVerified(res, configContent), nil
}

// dryRunVerified builds the summary for an already-verified document
// (DryRunDeployAll reuses its batch verification this way).
func (s *Service) dryRunVerified(res *verify.Result, configContent string) map[string]any {
	deployDir := filepath.Join(s.opts.DataDir, "pipelines")
	cfg := res.Config

	var diff DeploymentDiff
	key := cfg.Key()
	if old := s.named(key); old != nil {
		diff = diffPipelines(old.cfg, cfg)
		diff.Deployed = true
	} else {
		// A fresh deployment: compare against an empty pipeline so the
		// caller sees every node, edge, label and constant it will create.
		diff = diffPipelines(&config.Pipeline{}, cfg)
		diff.Deployed = false
	}
	if current, err := os.ReadFile(filepath.Join(deployDir, fsname.KeyBase(key)+".yaml")); err == nil {
		diff.Identical = string(current) == configContent
	}

	return map[string]any{
		"pipeline":    key,
		"mode":        pipelineMode(cfg),
		"nodes":       len(cfg.Order),
		"config_hash": configHash(configContent),
		"deployed":    diff.Deployed,
		"changed":     diff.Changed,
		"identical":   diff.Identical,
		"diff":        diff,
	}
}

func pipelineMode(cfg *config.Pipeline) string {
	if cfg.IsJob() {
		return "job"
	}
	if cfg.IsBatch() {
		return "batch"
	}
	return "continuous"
}

// DiffPipelines compares two loaded configurations — the same comparison
// DryRunDeploy performs against the running pipeline. It is exported for the
// CLI's `config diff`, which compares authored files without a daemon.
func DiffPipelines(before, after *config.Pipeline) DeploymentDiff {
	return diffPipelines(before, after)
}

// diffPipelines compares the running config (before) with the submission
// (after). Both sides went through the same loader, so DeepEqual is a sound
// semantic comparison for structured fields.
func diffPipelines(before, after *config.Pipeline) DeploymentDiff {
	d := DeploymentDiff{Changed: false}

	beforeNodes := nodeMap(before)
	afterNodes := nodeMap(after)
	for name, b := range beforeNodes {
		a, ok := afterNodes[name]
		if !ok {
			d.RemovedNodes = append(d.RemovedNodes, name)
			continue
		}
		if fields := changedNodeFields(b, a); len(fields) > 0 {
			d.ChangedNodes = append(d.ChangedNodes, NodeDiff{Node: name, Section: string(a.Section), Plugin: a.Plugin, Fields: fields})
		}
	}
	for name := range afterNodes {
		if _, ok := beforeNodes[name]; !ok {
			d.AddedNodes = append(d.AddedNodes, name)
		}
	}
	sort.Strings(d.AddedNodes)
	sort.Strings(d.RemovedNodes)
	sort.Slice(d.ChangedNodes, func(i, j int) bool { return d.ChangedNodes[i].Node < d.ChangedNodes[j].Node })

	beforeEdges := edgeMap(before)
	afterEdges := edgeMap(after)
	for key, b := range beforeEdges {
		a, ok := afterEdges[key]
		if !ok {
			d.RemovedEdges = append(d.RemovedEdges, key)
			continue
		}
		if fields := changedEdgeFields(b, a); len(fields) > 0 {
			d.ChangedEdges = append(d.ChangedEdges, EdgeDiff{From: b.from, To: b.to, Fields: fields})
		}
	}
	for key := range afterEdges {
		if _, ok := beforeEdges[key]; !ok {
			d.AddedEdges = append(d.AddedEdges, key)
		}
	}
	sort.Strings(d.AddedEdges)
	sort.Strings(d.RemovedEdges)
	sort.Slice(d.ChangedEdges, func(i, j int) bool {
		if d.ChangedEdges[i].From == d.ChangedEdges[j].From {
			return d.ChangedEdges[i].To < d.ChangedEdges[j].To
		}
		return d.ChangedEdges[i].From < d.ChangedEdges[j].From
	})

	d.Labels = diffStringKeys(before.Labels, after.Labels)
	d.Constants = diffKeys(before.Constants, after.Constants)

	if !reflect.DeepEqual(before.Run, after.Run) {
		d.Fields = append(d.Fields, "run")
	}
	if !reflect.DeepEqual(before.EdgeDefaults, after.EdgeDefaults) {
		d.Fields = append(d.Fields, "edge_defaults")
	}
	if !reflect.DeepEqual(before.Limits, after.Limits) {
		d.Fields = append(d.Fields, "limits")
	}
	if !reflect.DeepEqual(before.Telemetry, after.Telemetry) {
		d.Fields = append(d.Fields, "telemetry")
	}
	if !reflect.DeepEqual(before.DLQ, after.DLQ) {
		d.Fields = append(d.Fields, "dlq")
	}
	if !reflect.DeepEqual(before.Parameters, after.Parameters) {
		d.Fields = append(d.Fields, "parameters")
	}
	if !reflect.DeepEqual(before.Hooks, after.Hooks) {
		d.Fields = append(d.Fields, "hooks")
	}
	if !reflect.DeepEqual(before.Codecs, after.Codecs) {
		d.Fields = append(d.Fields, "codecs")
	}

	d.Changed = len(d.AddedNodes) > 0 || len(d.RemovedNodes) > 0 || len(d.ChangedNodes) > 0 ||
		len(d.AddedEdges) > 0 || len(d.RemovedEdges) > 0 || len(d.ChangedEdges) > 0 ||
		!d.Labels.empty() || !d.Constants.empty() || len(d.Fields) > 0
	return d
}

func nodeMap(p *config.Pipeline) map[string]*config.Node {
	out := make(map[string]*config.Node, len(p.Sources)+len(p.Transforms)+len(p.Sinks))
	for _, section := range []map[string]*config.Node{p.Sources, p.Transforms, p.Sinks} {
		for name, node := range section {
			out[name] = node
		}
	}
	return out
}

func changedNodeFields(before, after *config.Node) []string {
	var fields []string
	if before.Section != after.Section {
		fields = append(fields, "section")
	}
	if before.Plugin != after.Plugin {
		fields = append(fields, "plugin")
	}
	if before.Version != after.Version {
		fields = append(fields, "version")
	}
	if !reflect.DeepEqual(before.PluginConfig, after.PluginConfig) {
		fields = append(fields, "config")
	}
	if !reflect.DeepEqual(before.Grpc, after.Grpc) {
		fields = append(fields, "grpc")
	}
	if before.Decoder != after.Decoder {
		fields = append(fields, "decoder")
	}
	if before.Encoder != after.Encoder {
		fields = append(fields, "encoder")
	}
	if before.Workers != after.Workers {
		fields = append(fields, "workers")
	}
	if before.OrderKey != after.OrderKey {
		fields = append(fields, "order_key")
	}
	if !reflect.DeepEqual(before.Batch, after.Batch) {
		fields = append(fields, "batch")
	}
	return fields
}

type edgeRef struct {
	from string
	to   string
	edge config.Edge
}

func edgeMap(p *config.Pipeline) map[string]edgeRef {
	out := map[string]edgeRef{}
	for name, node := range nodeMap(p) {
		for _, edge := range node.DependsOn {
			key := edge.From + "->" + name
			out[key] = edgeRef{from: edge.From, to: name, edge: edge}
		}
	}
	return out
}

func changedEdgeFields(before, after edgeRef) []string {
	var fields []string
	if before.edge.When != after.edge.When {
		fields = append(fields, "when")
	}
	if before.edge.WhenLang != after.edge.WhenLang {
		fields = append(fields, "when_lang")
	}
	if before.edge.Route != after.edge.Route {
		fields = append(fields, "route")
	}
	if !reflect.DeepEqual(before.edge.Delivery, after.edge.Delivery) {
		fields = append(fields, "delivery")
	}
	if !reflect.DeepEqual(before.edge.Required, after.edge.Required) {
		fields = append(fields, "required")
	}
	if !reflect.DeepEqual(before.edge.Buffer, after.edge.Buffer) {
		fields = append(fields, "buffer")
	}
	return fields
}

// diffKeys reports key-level differences without exposing values.
func diffKeys(before, after map[string]any) KeyDiff {
	return diffKeysStrings(stringMap(before), stringMap(after))
}

func diffStringKeys(before, after map[string]string) KeyDiff {
	return diffKeysStrings(before, after)
}

func stringMap(in map[string]any) map[string]string {
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = fingerprint(value)
	}
	return out
}

func diffKeysStrings(before, after map[string]string) KeyDiff {
	var d KeyDiff
	for key, b := range before {
		a, ok := after[key]
		if !ok {
			d.Removed = append(d.Removed, key)
			continue
		}
		if a != b {
			d.Changed = append(d.Changed, key)
		}
	}
	for key := range after {
		if _, ok := before[key]; !ok {
			d.Added = append(d.Added, key)
		}
	}
	sort.Strings(d.Added)
	sort.Strings(d.Removed)
	sort.Strings(d.Changed)
	return d
}

func (d KeyDiff) empty() bool {
	return len(d.Added) == 0 && len(d.Removed) == 0 && len(d.Changed) == 0
}

// fingerprint canonicalizes a config value for comparison; JSON marshaling
// sorts map keys, so equal structures compare equal regardless of YAML order.
func fingerprint(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(data)
}
