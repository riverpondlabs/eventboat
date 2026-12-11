package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInitListsRecipes(t *testing.T) {
	out, code := captureStdout(t, func() int { return cmdInit([]string{"--list"}, false) })
	if code != 0 {
		t.Fatalf("init --list exit = %d", code)
	}
	for _, want := range []string{"file-victorialogs", "kafka-to-file", "http-fanin"} {
		if !strings.Contains(out, want) {
			t.Errorf("--list missing %q:\n%s", want, out)
		}
	}
}

func TestInitWritesVerifiedRecipe(t *testing.T) {
	dir := t.TempDir()
	out, code := captureStdout(t, func() int {
		return cmdInit([]string{"--recipe", "file-victorialogs", "--name", "collector", "--out", dir}, false)
	})
	if code != 0 {
		t.Fatalf("init exit = %d\n%s", code, out)
	}
	path := filepath.Join(dir, "collector.yaml")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "name: collector") {
		t.Fatalf("recipe did not use the pipeline name:\n%s", data)
	}

	verifyOut, verifyCode := captureStdout(t, func() int {
		return cmdVerify([]string{"--config", path}, true)
	})
	if verifyCode != 0 {
		t.Fatalf("written recipe does not verify: %d\n%s", verifyCode, verifyOut)
	}
}

func TestInitStdout(t *testing.T) {
	out, code := captureStdout(t, func() int {
		return cmdInit([]string{"--recipe", "kafka-to-file", "--name", "archive", "--out", "-"}, false)
	})
	if code != 0 {
		t.Fatalf("init --out - exit = %d", code)
	}
	if !strings.Contains(out, "name: archive") || !strings.Contains(out, "kafka:") {
		t.Fatalf("stdout recipe is wrong:\n%s", out)
	}
}

func TestInitExistingFileNeedsForce(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "collector.yaml")
	if err := os.WriteFile(path, []byte("keep me\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if code := cmdInit([]string{"--recipe", "file-victorialogs", "--name", "collector", "--out", dir}, false); code != 1 {
		t.Fatalf("existing file without --force = %d, want 1", code)
	}
	data, _ := os.ReadFile(path)
	if string(data) != "keep me\n" {
		t.Fatal("existing file was overwritten without --force")
	}
	if code := cmdInit([]string{"--recipe", "file-victorialogs", "--name", "collector", "--out", dir, "--force"}, false); code != 0 {
		t.Fatalf("--force exit = %d", code)
	}
	data, _ = os.ReadFile(path)
	if !strings.Contains(string(data), "file:") {
		t.Fatal("--force did not write the recipe")
	}
}

func TestInitUsageErrors(t *testing.T) {
	if code := cmdInit([]string{"--recipe", "nope", "--name", "x"}, false); code != 2 {
		t.Fatalf("unknown recipe = %d, want 2", code)
	}
	if code := cmdInit(nil, false); code != 2 {
		t.Fatalf("missing recipe = %d, want 2", code)
	}
	if code := cmdInit([]string{"--recipe", "kafka-to-file"}, false); code != 2 {
		t.Fatalf("missing name = %d, want 2", code)
	}
}
