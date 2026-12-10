package cli

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/lynx-go/commands"

	"github.com/riverpondlabs/eventboat/internal/overlay"
)

// cmdConfig dispatches the `config` group. Merge is deliberately a pure
// document operation: it does not substitute environment variables, resolve
// constants or validate plugins, so `eventboat config merge` can produce the
// input for a later `verify` without requiring the deployment's environment.
func cmdConfig(args []string, _ bool) int {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "config: missing subcommand (merge)")
		return 2
	}
	switch args[0] {
	case "merge":
		return cmdConfigMerge(args[1:])
	default:
		fmt.Fprintf(os.Stderr, "config: unknown subcommand %q (merge)\n", args[0])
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
	return "configuration utilities: merge a base pipeline with ordered overlays"
}
func (v *configVerb) Usage() string {
	return "eventboat config merge <base.yaml> <overlay.yaml> [<overlay.yaml> ...] [--out FILE]"
}
func (v *configVerb) Run(_ context.Context, env *commands.Environment, rest []string) error {
	return exitErr(cmdConfig(rest, env.RootBools["json"]), v.Usage())
}
