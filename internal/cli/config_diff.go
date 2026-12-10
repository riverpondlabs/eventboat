package cli

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/riverpondlabs/eventboat/internal/config"
	"github.com/riverpondlabs/eventboat/internal/fsname"
	"github.com/riverpondlabs/eventboat/internal/ops"
	"github.com/riverpondlabs/eventboat/internal/verify"
)

// configDiffOutput is the machine-readable `config diff` result: the
// semantic diff plus where each side came from. The embedded DeploymentDiff
// is the same shape the deploy dry run returns.
type configDiffOutput struct {
	Pipeline   string `json:"pipeline"`
	BeforeName string `json:"before_name,omitempty"`
	Before     string `json:"before"`
	After      string `json:"after"`
	*ops.DeploymentDiff
}

// cmdConfigDiff compares two pipeline files, or a source file against the
// copy the daemon deployed (`--deployed NAME`, read from
// `<data-dir>/pipelines/NAME.yaml`). Both sides run the same verify
// composition as a real deploy, so the diff describes loadable configs.
func cmdConfigDiff(args []string, jsonOut bool) int {
	fs := flag.NewFlagSet("config diff", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	deployed := fs.String("deployed", "", "compare the source file against this pipeline's deployed copy (key: name or namespace/name)")
	dataDir := fs.String("data-dir", "data", "data directory holding pipelines/ (with --deployed)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	rest := fs.Args()

	var beforePath, afterPath string
	if *deployed != "" {
		if len(rest) != 1 {
			fmt.Fprintln(os.Stderr, "config diff: --deployed takes one source file")
			return 2
		}
		afterPath = rest[0]
		beforePath = filepath.Join(*dataDir, "pipelines", fsname.KeyBase(*deployed)+".yaml")
	} else {
		if len(rest) != 2 {
			fmt.Fprintln(os.Stderr, "config diff: need two files, or a source file with --deployed NAME")
			return 2
		}
		beforePath, afterPath = rest[0], rest[1]
	}

	before, beforeBytes, ok := loadDiffPipeline(beforePath)
	if !ok {
		return 1
	}
	after, afterBytes, ok := loadDiffPipeline(afterPath)
	if !ok {
		return 1
	}

	diff := ops.DiffPipelines(before, after)
	diff.Deployed = true
	diff.Identical = bytes.Equal(beforeBytes, afterBytes)
	out := configDiffOutput{
		Pipeline:       after.Key(),
		BeforeName:     before.Key(),
		Before:         beforePath,
		After:          afterPath,
		DeploymentDiff: &diff,
	}
	if jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(out); err != nil {
			fmt.Fprintf(os.Stderr, "config diff: %v\n", err)
			return 1
		}
		return 0
	}
	printConfigDiff(out)
	return 0
}

func loadDiffPipeline(path string) (*config.Pipeline, []byte, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config diff: %v\n", err)
		return nil, nil, false
	}
	reg, err := commandRegistry()
	if err != nil {
		fmt.Fprintf(os.Stderr, "config diff: %v\n", err)
		return nil, nil, false
	}
	res := verify.Bytes(path, raw, filepath.Dir(path), reg, verify.Options{})
	for _, d := range res.Diagnostics {
		fmt.Fprintln(os.Stderr, d.Error())
		if d.Hint != "" {
			fmt.Fprintf(os.Stderr, "    hint: %s\n", d.Hint)
		}
	}
	if res.Pipeline == nil || res.Diagnostics.HasErrors() {
		fmt.Fprintf(os.Stderr, "config diff: %s does not verify\n", path)
		return nil, nil, false
	}
	return res.Config, raw, true
}

func printConfigDiff(out configDiffOutput) {
	d := out.DeploymentDiff
	fmt.Printf("pipeline: %s\n", out.Pipeline)
	if out.BeforeName != "" && out.BeforeName != out.Pipeline {
		fmt.Printf("before pipeline: %s\n", out.BeforeName)
	}
	fmt.Printf("before: %s\n", out.Before)
	fmt.Printf("after: %s\n", out.After)
	fmt.Printf("changed: %s\n", yesNo(d.Changed))
	fmt.Printf("identical bytes: %s\n", yesNo(d.Identical))

	printList("nodes added", d.AddedNodes)
	printList("nodes removed", d.RemovedNodes)
	for _, node := range d.ChangedNodes {
		fmt.Printf("node changed: %s (%s)\n", node.Node, strings.Join(node.Fields, ", "))
	}
	printList("edges added", d.AddedEdges)
	printList("edges removed", d.RemovedEdges)
	for _, edge := range d.ChangedEdges {
		fmt.Printf("edge changed: %s->%s (%s)\n", edge.From, edge.To, strings.Join(edge.Fields, ", "))
	}
	printKeyDiff("labels", d.Labels)
	printKeyDiff("constants", d.Constants)
	printList("fields changed", d.Fields)
}

func printList(label string, values []string) {
	if len(values) == 0 {
		return
	}
	fmt.Printf("%s: %s\n", label, strings.Join(values, ", "))
}

func printKeyDiff(label string, d ops.KeyDiff) {
	printList(label+" added", d.Added)
	printList(label+" removed", d.Removed)
	printList(label+" changed", d.Changed)
}

func yesNo(v bool) string {
	if v {
		return "yes"
	}
	return "no"
}
