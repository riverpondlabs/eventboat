package cli

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/riverpondlabs/eventboat/internal/registry"
	"github.com/riverpondlabs/eventboat/internal/schema"
)

// cmdSchema prints or writes the whole-document pipeline JSON Schema. The
// default skeleton knows plugin names but not their fields; --with-plugins
// embeds each registered plugin's schema in $defs (the same strings
// `plugin schema` exports).
func cmdSchema(args []string, _ bool) int {
	fs := flag.NewFlagSet("schema", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: eventboat schema [--with-plugins] [--out FILE]")
		fs.PrintDefaults()
	}
	withPlugins := fs.Bool("with-plugins", false, "embed registered plugin schemas and validate plugin blocks")
	out := fs.String("out", "-", "write to FILE (default: stdout; - is stdout)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "schema: unexpected argument %q\n", fs.Arg(0))
		fs.Usage()
		return 2
	}

	reg, err := commandRegistry()
	if err != nil {
		fmt.Fprintf(os.Stderr, "schema: %v\n", err)
		return 1
	}
	data, err := schema.Document(pluginSet(reg.Catalog()), schema.Options{WithPlugins: *withPlugins})
	if err != nil {
		fmt.Fprintf(os.Stderr, "schema: %v\n", err)
		return 1
	}
	if *out == "-" || *out == "" {
		if _, err := os.Stdout.Write(data); err != nil {
			fmt.Fprintf(os.Stderr, "schema: %v\n", err)
			return 1
		}
		return 0
	}
	if dir := filepath.Dir(*out); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "schema: %v\n", err)
			return 1
		}
	}
	if err := os.WriteFile(*out, data, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "schema: %v\n", err)
		return 1
	}
	return 0
}

// pluginSet converts the registry catalog into the schema generator's
// registry-free input. It is the one place the CLI knows the four section
// names; the generator owns their placement in the document.
func pluginSet(c registry.Catalog) schema.PluginSet {
	set := schema.PluginSet{}
	for _, p := range c.Sources {
		set["sources"] = append(set["sources"], schema.PluginSchema{Name: p.Name, Version: p.Version, Schema: p.Schema, Capabilities: p.Capabilities})
	}
	for _, p := range c.Transforms {
		set["transforms"] = append(set["transforms"], schema.PluginSchema{Name: p.Name, Version: p.Version, Schema: p.Schema, Capabilities: p.Capabilities})
	}
	for _, p := range c.Sinks {
		set["sinks"] = append(set["sinks"], schema.PluginSchema{Name: p.Name, Version: p.Version, Schema: p.Schema})
	}
	for _, p := range c.Codecs {
		set["codecs"] = append(set["codecs"], schema.PluginSchema{Name: p.Name, Version: p.Version, Schema: p.Schema})
	}
	return set
}
