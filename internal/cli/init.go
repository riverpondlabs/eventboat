package cli

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/lynx-go/commands"

	"github.com/riverpondlabs/eventboat/internal/recipes"
	"github.com/riverpondlabs/eventboat/internal/verify"
)

// cmdInit writes one starter recipe, after verifying it through the same
// composition as every other write path. A recipe that does not verify is
// never written, so `eventboat init` cannot seed a broken pipeline.
func cmdInit(args []string, jsonOut bool) int {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	list := fs.Bool("list", false, "list available recipes")
	recipeName := fs.String("recipe", "", "recipe to render")
	name := fs.String("name", "", "pipeline metadata.name (also the default file name)")
	out := fs.String("out", "", "output file, directory, or - for stdout (default ./<name>.yaml)")
	force := fs.Bool("force", false, "overwrite an existing file")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	if *list {
		for _, r := range recipes.List() {
			fmt.Printf("%-18s %s\n", r.Name, r.Description)
		}
		return 0
	}
	if *recipeName == "" {
		fmt.Fprintln(os.Stderr, "init: --recipe is required (or --list)")
		return 2
	}
	if *name == "" {
		fmt.Fprintln(os.Stderr, "init: --name is required")
		return 2
	}
	content, err := recipes.Render(*recipeName, *name)
	if err != nil {
		fmt.Fprintf(os.Stderr, "init: %v\n", err)
		return 2
	}

	target := *out
	if target == "" {
		target = "./" + *name + ".yaml"
	}
	toStdout := target == "-"
	if !toStdout {
		if info, err := os.Stat(target); err == nil && info.IsDir() {
			target = filepath.Join(target, *name+".yaml")
		} else if filepath.Ext(target) == "" {
			// `--out pipelines` names a directory, not an extensionless file.
			target = filepath.Join(target, *name+".yaml")
		}
	}

	baseDir := ""
	diagName := "pipeline.yaml"
	if !toStdout {
		baseDir = filepath.Dir(target)
		diagName = target
	}
	reg, err := commandRegistry()
	if err != nil {
		fmt.Fprintf(os.Stderr, "init: builtin registration: %v\n", err)
		return 2
	}
	res := verify.Bytes(diagName, content, baseDir, reg, verify.Options{})
	if !res.OK {
		printDiagsStderr(res.Diagnostics)
		fmt.Fprintln(os.Stderr, "init: recipe did not verify; nothing written")
		return 1
	}

	if toStdout {
		fmt.Print(string(content))
		return 0
	}
	if _, err := os.Stat(target); err == nil && !*force {
		fmt.Fprintf(os.Stderr, "init: %s already exists (use --force to overwrite)\n", target)
		return 1
	}
	if dir := filepath.Dir(target); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "init: %v\n", err)
			return 1
		}
	}
	if err := os.WriteFile(target, content, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "init: %v\n", err)
		return 1
	}
	if jsonOut {
		data, _ := json.Marshal(map[string]string{"recipe": *recipeName, "name": *name, "file": target})
		fmt.Println(string(data))
		return 0
	}
	fmt.Printf("wrote %s (recipe: %s)\n", target, *recipeName)
	return 0
}

type initVerb struct{ flaggy }

func (v *initVerb) Name() string { return "init" }
func (v *initVerb) Synopsis() string {
	return "start a pipeline from a verified recipe (file-victorialogs, kafka-to-file, http-fanin)"
}
func (v *initVerb) Usage() string {
	return "eventboat init --list | eventboat init --recipe <name> --name <pipeline> [--out DIR|FILE|-] [--force]"
}
func (v *initVerb) SetFlags(fs *flag.FlagSet) {
	v.setJSON(fs)
	fs.Bool("list", false, "list available recipes")
	fs.String("recipe", "", "recipe to render")
	fs.String("name", "", "pipeline metadata.name")
	fs.String("out", "", "output file, directory, or - for stdout")
	fs.Bool("force", false, "overwrite an existing file")
}
func (v *initVerb) Run(_ context.Context, env *commands.Environment, rest []string) error {
	return exitErr(cmdInit(rebuildArgs(v.fs, rest), jsonOut(env, v.json)), v.Usage())
}
