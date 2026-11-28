package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDatasetSizesRejectsConflictingModesBeforeCreatingEvidence(t *testing.T) {
	for _, mode := range []string{"offline", "doctor", "profiles", "metrics", "shared", "all-targets"} {
		t.Run(mode, func(t *testing.T) {
			evidence := filepath.Join(t.TempDir(), "evidence")
			targets := "direct"
			if mode == "shared" {
				targets = "shared"
			}
			if mode == "all-targets" {
				targets = "direct,shared,dedicated"
			}
			err := verify("missing.env", targets, evidence, mode == "offline", mode == "doctor", mode == "metrics", mode == "profiles", true)
			if err == nil || !strings.Contains(err.Error(), "-dataset-sizes requires the direct target") {
				t.Fatalf("expected conflicting-mode error, got %v", err)
			}
			if _, err := os.Stat(evidence); !os.IsNotExist(err) {
				t.Fatalf("invalid invocation created evidence or inspection failed: %v", err)
			}
		})
	}
}
