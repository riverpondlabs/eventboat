package recipes_test

import (
	"testing"

	"github.com/riverpondlabs/eventboat/internal/recipes"
	"github.com/riverpondlabs/eventboat/internal/registry"
	"github.com/riverpondlabs/eventboat/internal/registry/builtin"
	"github.com/riverpondlabs/eventboat/internal/verify"
)

func TestEveryRecipeVerifies(t *testing.T) {
	reg := registry.New()
	if err := builtin.RegisterAll(reg); err != nil {
		t.Fatal(err)
	}
	list := recipes.List()
	if len(list) == 0 {
		t.Fatal("no recipes")
	}
	for _, r := range list {
		t.Run(r.Name, func(t *testing.T) {
			content, err := recipes.Render(r.Name, "starter")
			if err != nil {
				t.Fatal(err)
			}
			res := verify.Bytes(r.Name+".yaml", content, t.TempDir(), reg, verify.Options{})
			if !res.OK || res.Pipeline == nil {
				t.Fatalf("recipe does not verify: %+v\n%s", res.Diagnostics, content)
			}
			if res.Config.Name != "starter" {
				t.Fatalf("metadata.name = %q", res.Config.Name)
			}
		})
	}
}

func TestRenderErrors(t *testing.T) {
	if _, err := recipes.Render("nope", "starter"); err == nil {
		t.Fatal("unknown recipe accepted")
	}
	if _, err := recipes.Render("file-victorialogs", "  "); err == nil {
		t.Fatal("blank pipeline name accepted")
	}
	if _, err := recipes.Render("file-victorialogs", "../escape"); err == nil {
		t.Fatal("path-like pipeline name accepted")
	}
}
