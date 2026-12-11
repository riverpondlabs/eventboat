// Package recipes holds the starter pipeline templates behind `eventboat
// init`. Templates are embedded and rendered with text/template; callers
// verify the result before writing it, so a recipe can never ship a document
// that the loader rejects.
package recipes

import (
	"bytes"
	"embed"
	"fmt"
	"sort"
	"text/template"

	"github.com/riverpondlabs/eventboat/internal/config"
)

//go:embed templates/*.yaml
var templates embed.FS

// Recipe is one starter template.
type Recipe struct {
	Name        string
	Description string
}

type recipe struct {
	Recipe
	text string
}

var all = []recipe{
	{
		Recipe: Recipe{Name: "file-victorialogs", Description: "tail JSON logs from files and ship batches to VictoriaLogs"},
		text:   mustTemplate("file-victorialogs"),
	},
	{
		Recipe: Recipe{Name: "kafka-to-file", Description: "consume a Kafka topic and append JSON lines to a file"},
		text:   mustTemplate("kafka-to-file"),
	},
	{
		Recipe: Recipe{Name: "http-fanin", Description: "accept HTTP POSTs on two listeners, normalize and write JSON lines"},
		text:   mustTemplate("http-fanin"),
	},
}

func mustTemplate(name string) string {
	data, err := templates.ReadFile("templates/" + name + ".yaml")
	if err != nil {
		panic(fmt.Sprintf("recipes: embedded template %q: %v", name, err))
	}
	return string(data)
}

// List returns the recipes in stable name order.
func List() []Recipe {
	out := make([]Recipe, 0, len(all))
	for _, r := range all {
		out = append(out, r.Recipe)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Render expands one recipe with the pipeline name. Unknown recipes and
// invalid names are errors; the caller still verifies the rendered document.
func Render(name, pipelineName string) ([]byte, error) {
	for _, r := range all {
		if r.Name != name {
			continue
		}
		if !config.ValidName(pipelineName) {
			return nil, fmt.Errorf("recipes: invalid pipeline name %q (1-64 characters of [a-zA-Z0-9._-], starting alphanumeric, no \"..\" or Windows reserved name)", pipelineName)
		}
		t, err := template.New(r.Name).Option("missingkey=error").Parse(r.text)
		if err != nil {
			return nil, fmt.Errorf("recipes: %s: %w", r.Name, err)
		}
		var buf bytes.Buffer
		if err := t.Execute(&buf, map[string]string{"Name": pipelineName}); err != nil {
			return nil, fmt.Errorf("recipes: %s: %w", r.Name, err)
		}
		return buf.Bytes(), nil
	}
	return nil, fmt.Errorf("recipes: unknown recipe %q (use --list)", name)
}
