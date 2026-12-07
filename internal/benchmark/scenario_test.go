package benchmark

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	datasetmeta "github.com/peekknuf/Gengo/internal/dataset"
)

const validScenario = `version: 1
name: lookup-test
dataset: dataset
schema: gengo_test
targets: [direct, shared, dedicated]
workload: customer-lookup
seed: 0
protocol: simple
concurrency: [1, 2]
warmup: 1s
duration: 2s
thresholds:
  max_p95_ms: 100
  max_error_rate: 0.01
  min_tps: 10
`

func scenarioFixture(t *testing.T, contents string) string {
	t.Helper()
	directory := t.TempDir()
	dataset := filepath.Join(directory, "dataset")
	if err := os.Mkdir(dataset, 0755); err != nil {
		t.Fatal(err)
	}
	manifest := datasetmeta.Manifest{Version: 1, Complete: true, Identity: datasetmeta.Identity{SchemaVersion: datasetmeta.SchemaVersion, Model: "ecommerce", Counts: map[string]int64{"dim_customers": 3}}}
	id, err := manifest.Identity.ID()
	if err != nil {
		t.Fatal(err)
	}
	manifest.DatasetID = id
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataset, "manifest.json"), encoded, 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "scenario.yaml")
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadScenario(t *testing.T) {
	path := scenarioFixture(t, validScenario)
	plan, err := LoadScenario(path)
	if err != nil {
		t.Fatal(err)
	}
	if *plan.Scenario.Seed != 0 || plan.Warmup != time.Second || plan.Duration != 2*time.Second || plan.Dataset.Identity.Counts["dim_customers"] != 3 || plan.Scenario.Dataset != filepath.Join(filepath.Dir(path), "dataset") {
		t.Fatalf("unexpected resolved plan: %+v", plan)
	}
	if len(plan.Scenario.Targets) != 3 || plan.Scenario.Targets[2] != "dedicated" || plan.Scenario.Concurrency[1] != 2 {
		t.Fatalf("incorrect endpoint/load plan: %+v", plan.Scenario)
	}
}

func TestLoadScenarioLibpqTarget(t *testing.T) {
	path := scenarioFixture(t, strings.Replace(validScenario, "targets: [direct, shared, dedicated]", "targets: [libpq]", 1))
	plan, err := LoadScenario(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Scenario.Targets) != 1 || plan.Scenario.Targets[0] != "libpq" {
		t.Fatalf("unexpected libpq target plan: %v", plan.Scenario.Targets)
	}
}

func TestLoadScenarioHotSubset(t *testing.T) {
	contents := strings.Replace(validScenario, "thresholds:", "hot_subset:\n  fraction: 0.5\n  weight: 0.8\nthresholds:", 1)
	plan, err := LoadScenario(scenarioFixture(t, contents))
	if err != nil {
		t.Fatal(err)
	}
	if plan.Scenario.HotSubset == nil || plan.Scenario.HotSubset.Fraction != 0.5 || plan.Scenario.HotSubset.Weight != 0.8 {
		t.Fatalf("unexpected hot subset: %+v", plan.Scenario.HotSubset)
	}
}

func TestLoadScenarioRejectsInvalidHotSubsets(t *testing.T) {
	for _, testCase := range []struct{ name, block string }{
		{"zero_fraction", "hot_subset:\n  fraction: 0\n  weight: 0.5\n"},
		{"large_fraction", "hot_subset:\n  fraction: 1.5\n  weight: 0.5\n"},
		{"nan_fraction", "hot_subset:\n  fraction: .nan\n  weight: 0.5\n"},
		{"zero_weight", "hot_subset:\n  fraction: 0.5\n  weight: 0\n"},
		{"large_weight", "hot_subset:\n  fraction: 0.5\n  weight: 1.5\n"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			contents := strings.Replace(validScenario, "thresholds:", testCase.block+"thresholds:", 1)
			if _, err := LoadScenario(scenarioFixture(t, contents)); err == nil {
				t.Fatal("expected hot subset rejection")
			}
		})
	}
	balance := strings.Replace(validScenario, "workload: customer-lookup", "workload: customer-balance", 1)
	balance = strings.Replace(balance, "thresholds:", "hot_subset:\n  fraction: 0.5\n  weight: 0.5\nthresholds:", 1)
	if _, err := LoadScenario(scenarioFixture(t, balance)); err == nil || !strings.Contains(err.Error(), "hot_subset") {
		t.Fatalf("expected workload restriction, got %v", err)
	}
}

func TestLoadScenarioRejectsInvalidInputs(t *testing.T) {
	for _, testCase := range []struct{ name, old, replacement string }{
		{"version", "version: 1", "version: 2"},
		{"unknown_field", "name: lookup-test", "name: lookup-test\npassword: never-echo-me"},
		{"documents", "version: 1", "version: 1\n---\nversion: 1"},
		{"missing_seed", "seed: 0\n", ""},
		{"negative_seed", "seed: 0", "seed: -1"},
		{"large_seed", "seed: 0", "seed: 18446744073709551615"},
		{"schema", "schema: gengo_test", "schema: public;DROP TABLE x"},
		{"workload", "workload: customer-lookup", "workload: write"},
		{"protocol", "protocol: simple", "protocol: unknown"},
		{"postgres_telemetry", "protocol: simple", "postgres_telemetry: sometimes\nprotocol: simple"},
		{"zero_jobs", "concurrency: [1, 2]", "concurrency: [1, 2]\njobs: 0"},
		{"jobs_exceed_clients", "concurrency: [1, 2]", "concurrency: [1, 2]\njobs: 4"},
		{"jobs_not_divisor", "concurrency: [1, 2]", "concurrency: [2, 3]\njobs: 2"},
		{"target", "targets: [direct, shared, dedicated]", "targets: [unknown]"},
		{"duplicate_target", "targets: [direct, shared, dedicated]", "targets: [direct, direct]"},
		{"no_target", "targets: [direct, shared, dedicated]", "targets: []"},
		{"zero_clients", "concurrency: [1, 2]", "concurrency: [0]"},
		{"unordered_clients", "concurrency: [1, 2]", "concurrency: [2, 1]"},
		{"duplicate_clients", "concurrency: [1, 2]", "concurrency: [1, 1]"},
		{"too_many_clients", "concurrency: [1, 2]", "concurrency: [1025]"},
		{"fractional_duration", "duration: 2s", "duration: 1500ms"},
		{"unbounded_duration", "duration: 2s", "duration: 6m"},
		{"zero_duration", "duration: 2s", "duration: 0s"},
		{"negative_warmup", "warmup: 1s", "warmup: -1s"},
		{"missing_warmup", "warmup: 1s\n", ""},
		{"negative_latency", "max_p95_ms: 100", "max_p95_ms: -1"},
		{"nan_latency", "max_p95_ms: 100", "max_p95_ms: .nan"},
		{"infinite_rate", "min_tps: 10", "min_tps: .inf"},
		{"bad_error_rate", "max_error_rate: 0.01", "max_error_rate: 2"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			path := scenarioFixture(t, strings.Replace(validScenario, testCase.old, testCase.replacement, 1))
			if _, err := LoadScenario(path); err == nil || strings.Contains(err.Error(), "never-echo-me") {
				t.Fatalf("expected credential-safe rejection, got %v", err)
			}
		})
	}
}

func TestLoadScenarioRejectsChangedManifest(t *testing.T) {
	path := scenarioFixture(t, validScenario)
	manifest := filepath.Join(filepath.Dir(path), "dataset", "manifest.json")
	contents, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	contents = []byte(strings.Replace(string(contents), `"dim_customers":3`, `"dim_customers":4`, 1))
	if err := os.WriteFile(manifest, contents, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadScenario(path); err == nil {
		t.Fatal("accepted manifest with inconsistent dataset identity")
	}
}
