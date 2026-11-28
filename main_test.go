package main

import (
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestRootCommandsOwnGenerationOptions(t *testing.T) {
	first, second := newRootCommand(), newRootCommand()
	first.SetOut(io.Discard)
	first.SetErr(io.Discard)
	second.SetOut(io.Discard)
	second.SetErr(io.Discard)
	first.SetArgs([]string{"gen", "--workers", "0"})
	if err := first.Execute(); err == nil || err.Error() != "workers must be at least 1" {
		t.Fatalf("expected worker validation failure, got %v", err)
	}
	output := filepath.Join(t.TempDir(), "dry-run")
	second.SetArgs([]string{"gen", "--model", "medical", "--size", "0.000001", "--format", "csv", "--output", output, "--seed", "0", "--as-of", "2026-11-21", "--dry-run"})
	if err := second.Execute(); err != nil {
		t.Fatalf("first command changed the second command's generation options: %v", err)
	}
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		t.Fatalf("dry run created output or could not inspect it: %v", err)
	}
}
