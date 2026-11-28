package environment

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadPrecedenceAndIsolation(t *testing.T) {
	t.Setenv("GENGO_ENVIRONMENT_OVERRIDE", "process-value")
	t.Setenv("GENGO_ENVIRONMENT_EMPTY", "")
	const fileOnly = "GENGO_ENVIRONMENT_FILE_ONLY"
	t.Setenv(fileOnly, "")
	if err := os.Unsetenv(fileOnly); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), ".env")
	contents := "gengo_environment_override=file-value\nGENGO_ENVIRONMENT_EMPTY=file-value\ngengo_environment_file_only='quoted file value'\n"
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	settings, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{
		"GENGO_ENVIRONMENT_OVERRIDE": "process-value",
		"GENGO_ENVIRONMENT_EMPTY":    "",
		fileOnly:                     "quoted file value",
	} {
		if got, present := settings[key]; !present || got != want {
			t.Fatalf("%s = %q, present = %t, want %q", key, got, present, want)
		}
	}
	if _, present := os.LookupEnv(fileOnly); present {
		t.Fatal("loading dotenv changed the process environment")
	}
	next, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	settings["GENGO_ENVIRONMENT_OVERRIDE"] = "caller-change"
	if next["GENGO_ENVIRONMENT_OVERRIDE"] != "process-value" {
		t.Fatal("settings snapshots share mutable state")
	}
	next["GENGO_ENVIRONMENT_OVERRIDE"] = "other-caller-change"
	if settings["GENGO_ENVIRONMENT_OVERRIDE"] != "caller-change" {
		t.Fatal("changing a later snapshot mutated an earlier one")
	}
	if _, present := next[fileOnly]; present {
		t.Fatal("empty dotenv path retained file settings")
	}
}

func TestLoadRejectsUnreadableOrInvalidFile(t *testing.T) {
	directory := t.TempDir()
	invalid := filepath.Join(directory, "invalid.env")
	if err := os.WriteFile(invalid, []byte("PRIVATE_KEY='private-fixture-without-closing-quote"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{filepath.Join(directory, "missing"), invalid} {
		settings, err := Load(path)
		if settings != nil || err == nil || err.Error() != "cannot read environment file; check its path and dotenv syntax" {
			t.Fatalf("expected sanitized settings error, got %v", err)
		}
	}
}
