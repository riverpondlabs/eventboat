package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lynx-go/commands"
	"gopkg.in/yaml.v3"

	"github.com/riverpondlabs/eventboat/internal/overlay"
	"github.com/riverpondlabs/eventboat/internal/verify"
)

// cmdConfig dispatches the `config` group. Merge is deliberately a pure
// document operation: it does not substitute environment variables, resolve
// constants or validate plugins, so `eventboat config merge` can produce the
// input for a later `verify` without requiring the deployment's environment.
func cmdConfig(args []string, jsonOut bool) int {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "config: missing subcommand (merge, show, migrate, diff)")
		return 2
	}
	switch args[0] {
	case "merge":
		return cmdConfigMerge(args[1:])
	case "show":
		return cmdConfigShow(args[1:])
	case "migrate":
		return cmdConfigMigrate(args[1:])
	case "diff":
		return cmdConfigDiff(args[1:], jsonOut)
	default:
		fmt.Fprintf(os.Stderr, "config: unknown subcommand %q (merge, show, migrate, diff)\n", args[0])
		return 2
	}
}

func cmdConfigMerge(args []string) int {
	rest, out, ok := splitOutFlag(args)
	if !ok {
		fmt.Fprintln(os.Stderr, "config merge: --out needs a file path")
		return 2
	}
	if out == "" {
		out = "-"
	}
	if len(rest) < 2 {
		fmt.Fprintln(os.Stderr, "config merge: need a base file and at least one overlay")
		return 2
	}
	base := rest[0]
	overlayFiles := rest[1:]

	doc, err := overlay.Files(base, overlayFiles)
	if err != nil {
		fmt.Fprintln(os.Stderr, "config merge:", err)
		return 1
	}
	for _, w := range doc.Warnings {
		fmt.Fprintf(os.Stderr, "%s:%d: warning: %s: %s\n", w.File, w.Line, w.Code, w.Message)
	}
	text := doc.String()
	if out == "-" {
		fmt.Print(text)
		return 0
	}
	if dir := filepath.Dir(out); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "config merge: %v\n", err)
			return 1
		}
	}
	if err := os.WriteFile(out, []byte(text), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "config merge: %v\n", err)
		return 1
	}
	return 0
}

// cmdConfigShow prints the merged document (--effective adds the framework
// defaults the loader materialized). Redaction is on by default because the
// output is meant for terminals, CI logs and review; --no-redact is explicit.
func cmdConfigShow(args []string) int {
	fs := flag.NewFlagSet("config show", flag.ContinueOnError)
	configPath := fs.String("config", "", "pipeline configuration file")
	var overlays stringList
	fs.Var(&overlays, "overlay", "base+overlay merge: apply an overlay file after --config (repeatable, in order)")
	effective := fs.Bool("effective", false, "show loader defaults (decoder/encoder/workers/edge defaults)")
	format := fs.String("format", "yaml", "output format: yaml | json")
	noRedact := fs.Bool("no-redact", false, "show token/password/secret values instead of ***")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *configPath == "" {
		fmt.Fprintln(os.Stderr, "config show: --config is required")
		return 2
	}
	if *format != "yaml" && *format != "json" {
		fmt.Fprintf(os.Stderr, "config show: --format must be yaml or json, got %q\n", *format)
		return 2
	}

	res := verify.LoadOverlayFile(*configPath, overlays)
	for _, d := range res.Diagnostics {
		fmt.Fprintln(os.Stderr, d.Error())
		if d.Hint != "" {
			fmt.Fprintf(os.Stderr, "    hint: %s\n", d.Hint)
		}
	}
	if res.Pipeline == nil || res.Diagnostics.HasErrors() {
		return 1
	}
	doc := res.Pipeline.Document()
	if *effective {
		doc = res.Pipeline.EffectiveDocument()
	}
	if doc == nil {
		fmt.Fprintln(os.Stderr, "config show: no document to show")
		return 1
	}
	if !*noRedact {
		doc = res.Pipeline.RedactDocument(doc)
	}
	switch *format {
	case "json":
		data, err := json.MarshalIndent(doc, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "config show: %v\n", err)
			return 1
		}
		fmt.Println(string(data))
	default:
		data, err := yaml.Marshal(doc)
		if err != nil {
			fmt.Fprintf(os.Stderr, "config show: %v\n", err)
			return 1
		}
		fmt.Print(string(data))
	}
	return 0
}

// cmdConfigMigrate rewrites the deprecated CRON_TZ=/TZ= schedule prefix into
// run.timezone. It prints the document by default and only touches the file
// with --write; comments and node styles survive because the edit is made on
// the YAML node tree, not by re-encoding a generic map.
func cmdConfigMigrate(args []string) int {
	fs := flag.NewFlagSet("config migrate", flag.ContinueOnError)
	write := fs.Bool("write", false, "rewrite FILE in place instead of printing the result")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "config migrate: need exactly one pipeline file")
		return 2
	}
	path := fs.Arg(0)
	data, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config migrate: %v\n", err)
		return 1
	}
	out, changed, err := migrateCronPrefix(data)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config migrate: %s: %v\n", path, err)
		return 1
	}
	if !changed {
		fmt.Fprintf(os.Stderr, "config migrate: %s: no CRON_TZ=/TZ= prefix to migrate\n", path)
		return 0
	}
	if !*write {
		_, _ = os.Stdout.Write(out)
		return 0
	}
	info, err := os.Stat(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config migrate: %v\n", err)
		return 1
	}
	if err := os.WriteFile(path, out, info.Mode().Perm()); err != nil {
		fmt.Fprintf(os.Stderr, "config migrate: %v\n", err)
		return 1
	}
	fmt.Fprintf(os.Stderr, "config migrate: rewrote %s\n", path)
	return 0
}

// migrateCronPrefix performs the one supported migration: run.schedule's
// CRON_TZ=/TZ= prefix becomes run.timezone. A conflicting timezone field is
// refused rather than silently overwritten, and the zone is validated now so
// the rewritten file cannot fail verify for a typo.
func migrateCronPrefix(data []byte) ([]byte, bool, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, false, err
	}
	if len(doc.Content) == 0 {
		return data, false, nil
	}
	root := doc.Content[0]
	run := mappingValueNode(root, "run")
	if run == nil || run.Kind != yaml.MappingNode {
		return data, false, nil
	}
	schedule := mappingValueNode(run, "schedule")
	if schedule == nil || schedule.Kind != yaml.ScalarNode {
		return data, false, nil
	}
	spec := strings.TrimSpace(schedule.Value)
	rest := ""
	for _, prefix := range []string{"CRON_TZ=", "TZ="} {
		if strings.HasPrefix(spec, prefix) {
			rest = spec[len(prefix):]
			break
		}
	}
	if rest == "" {
		return data, false, nil
	}
	i := strings.IndexByte(rest, ' ')
	if i <= 0 || strings.TrimSpace(rest[i+1:]) == "" {
		return nil, false, fmt.Errorf("run.schedule %q has a timezone prefix but no cron expression", spec)
	}
	zone, expression := rest[:i], strings.TrimSpace(rest[i+1:])
	if _, err := time.LoadLocation(zone); err != nil {
		return nil, false, fmt.Errorf("run.schedule uses unknown timezone %q: %w", zone, err)
	}
	if existing := mappingValueNode(run, "timezone"); existing != nil {
		if existing.Kind != yaml.ScalarNode || existing.Value != zone {
			return nil, false, fmt.Errorf("run.timezone already exists with a different value; resolve the conflict manually")
		}
	} else {
		run.Content = append(run.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "timezone"},
			&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: zone},
		)
	}
	schedule.Value = expression

	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return nil, false, err
	}
	if err := enc.Close(); err != nil {
		return nil, false, err
	}
	return buf.Bytes(), true, nil
}

// mappingValueNode returns the value node for key in a YAML mapping, nil
// when the node is not a mapping or the key is absent.
func mappingValueNode(mapping *yaml.Node, key string) *yaml.Node {
	if mapping == nil || mapping.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			return mapping.Content[i+1]
		}
	}
	return nil
}

// splitOutFlag accepts --out anywhere among the positional files; the
// standard flag package stops at the first positional, and `config merge
// base.yaml prod.yaml --out effective.yaml` is the natural spelling.
func splitOutFlag(args []string) (rest []string, out string, ok bool) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--out" || a == "-out":
			if i+1 >= len(args) {
				return nil, "", false
			}
			out = args[i+1]
			i++
		case strings.HasPrefix(a, "--out="):
			out = strings.TrimPrefix(a, "--out=")
		case strings.HasPrefix(a, "-out="):
			out = strings.TrimPrefix(a, "-out=")
		default:
			rest = append(rest, a)
		}
	}
	return rest, out, true
}

// configVerb exposes `eventboat config merge`. It is a bare verb because the
// group has its own subcommand parsing, like jobs.
type configVerb struct{}

func (v *configVerb) Name() string { return "config" }
func (v *configVerb) Synopsis() string {
	return "configuration utilities: merge a base pipeline with ordered overlays, show the authored/effective document, migrate deprecated spellings, or diff two configs / a config against its deployed copy"
}
func (v *configVerb) Usage() string {
	return "eventboat config merge <base.yaml> <overlay.yaml> [<overlay.yaml> ...] [--out FILE] | eventboat config show --config <pipeline.yaml> [--overlay <overlay.yaml> ...] [--effective] [--format yaml|json] [--no-redact] | eventboat config migrate <pipeline.yaml> [--write] | eventboat config diff <before.yaml> <after.yaml> | eventboat config diff <source.yaml> --deployed NAME [--data-dir DIR]"
}
func (v *configVerb) Run(_ context.Context, env *commands.Environment, rest []string) error {
	return exitErr(cmdConfig(rest, env.RootBools["json"]), v.Usage())
}
