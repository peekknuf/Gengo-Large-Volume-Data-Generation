package benchmark

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func balanceScenario(t *testing.T, fields string) Plan {
	t.Helper()
	contents := strings.ReplaceAll(validScenario, "workload: customer-lookup", "workload: customer-balance")
	plan, err := LoadScenario(scenarioFixture(t, contents+fields))
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func TestCustomerBalanceScenario(t *testing.T) {
	plan := balanceScenario(t, "")
	if accessMode(plan.Scenario) != "read-write" || statePolicy(plan.Scenario) != "managed-reset-per-phase" || plan.managed == nil {
		t.Fatalf("missing managed preset: %+v", plan)
	}
	for _, change := range []struct{ from, to string }{
		{"dataset: dataset\n", ""}, {"schema: gengo_test\n", ""},
		{"workload: customer-lookup", "workload: customer-balance\naccess_mode: read-only"},
		{"workload: customer-lookup", "workload: customer-balance\nstate_policy: reuse"},
		{"workload: customer-lookup", "workload: customer-balance\nsql_file: missing.sql"},
		{"workload: customer-lookup", "workload: customer-balance\nsetup_file: missing.sql"},
		{"workload: customer-lookup", "workload: customer-balance\nreset_file: missing.sql"},
	} {
		contents := strings.ReplaceAll(validScenario, change.from, change.to)
		contents = strings.ReplaceAll(contents, "workload: customer-lookup", "workload: customer-balance")
		if _, err := LoadScenario(scenarioFixture(t, contents)); err == nil {
			t.Fatalf("accepted invalid managed configuration: %s", contents)
		}
	}
}

func TestManagedLifecycleAndComparisons(t *testing.T) {
	installClientHelpers(t)
	t.Setenv("GENGO_BENCH_HELPER", "managed")
	for _, failure := range []string{"", "setup", "reset-1", "reset-2", "reset-3", "measurement", "observation", "cleanup", "measurement,cleanup", "cancel", "cancel-measurement"} {
		t.Run(failure, func(t *testing.T) {
			plan := balanceScenario(t, "")
			plan.Scenario.Targets = []string{"direct"}
			plan.Scenario.Thresholds.MaxErrorRate = 0.2
			events := filepath.Join(t.TempDir(), "events")
			t.Setenv("GENGO_STATE_EVENTS", events)
			t.Setenv("GENGO_STATE_FAIL", failure)
			ctx := t.Context()
			if strings.HasPrefix(failure, "cancel") {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
			}
			output := filepath.Join(t.TempDir(), "result")
			result, err := Run(ctx, plan, "", output, &bytes.Buffer{})
			if result == nil || (err == nil) != (failure == "") {
				t.Fatalf("unexpected managed result: %+v, %v", result, err)
			}
			proof := result.Managed.Targets["direct"]
			if proof == nil || proof.Cleanup == nil {
				t.Fatal("missing final cleanup attempt")
			}
			contents, readErr := os.ReadFile(events)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if !strings.HasSuffix(string(contents), "cleanup\n") {
				t.Fatalf("cleanup did not run last: %s", contents)
			}
			if failure == "" {
				want := "setup\nreset\nwarmup\nreset\nmeasurement\nreset\nreset\nwarmup\nreset\nmeasurement\nreset\ncleanup\n"
				if string(contents) != want {
					t.Fatalf("managed lifecycle: got %q, want %q", contents, want)
				}
				loaded, readErr := ReadResult(filepath.Join(output, "result.json"))
				if readErr != nil {
					t.Fatal(readErr)
				}
				if _, err := Compare(result, loaded); err != nil {
					t.Fatal(err)
				}
				loaded.Managed.Targets["direct"].Cleanup = nil
				if _, err := Compare(result, loaded); err == nil {
					t.Fatal("compared a run without cleanup proof")
				}
				loaded.Managed.Targets["direct"].Cleanup = proof.Cleanup
				loaded.Steps[0].ManagedMeasurement.Writes++
				if _, err := Compare(result, loaded); err == nil {
					t.Fatal("compared mismatched committed write counts")
				}
				loaded.Steps[0].ManagedMeasurement.Writes--
				loaded.Managed.Templates.Reset = strings.Repeat("a", 64)
				if _, err := Compare(result, loaded); err == nil {
					t.Fatal("compared an unrecognized preset identity")
				}
			} else if _, err := ReadResult(filepath.Join(output, "result.json")); err == nil {
				t.Fatal("incomplete managed run accepted for comparison")
			}
			if strings.HasPrefix(failure, "cancel") {
				if result.Status != "canceled" || !completedStatePhase(proof.Cleanup) {
					t.Fatalf("cancellation did not preserve status and cleanup: %+v", result)
				}
				if failure == "cancel-measurement" && !strings.Contains(string(contents), "measurement\n") {
					t.Fatal("did not reach measurement cancellation")
				}
			}
			if strings.Contains(failure, "cleanup") && (proof.Cleanup.Status != "error" || !strings.Contains(err.Error(), "managed cleanup failed")) {
				t.Fatalf("cleanup error lost: %v", err)
			}
			if failure == "measurement,cleanup" && !strings.Contains(err.Error(), "load steps failed") {
				t.Fatalf("original failure lost: %v", err)
			}
		})
	}
}

func TestManagedAllocationsAreIndependent(t *testing.T) {
	plan := balanceScenario(t, "")
	a, err := prepareManaged(plan, "direct", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b, err := prepareManaged(plan, "direct", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if a.proof.Schema == b.proof.Schema || a.proof.Scripts == b.proof.Scripts {
		t.Fatal("runs share mutable state or rendered identity")
	}
	if !strings.Contains(plan.managed.cleanup, "RESTRICT") || strings.Contains(plan.managed.cleanup, "CASCADE") {
		t.Fatal("managed cleanup can remove unexpected objects")
	}
	for _, runtime := range []*managedRuntime{a, b} {
		contents, err := os.ReadFile(filepath.Join(runtime.directory, "workload.sql"))
		if err != nil || !strings.Contains(string(contents), `UPDATE "`+runtime.proof.Schema+`".balances SET balance = balance + 1`) || !strings.Contains(string(contents), "COMMIT;") {
			t.Fatalf("missing committed owned write: %s, %v", contents, err)
		}
	}
}

func TestManagedThresholdFailureRemainsComparable(t *testing.T) {
	installClientHelpers(t)
	t.Setenv("GENGO_BENCH_HELPER", "managed")
	t.Setenv("GENGO_STATE_EVENTS", filepath.Join(t.TempDir(), "events"))
	plan := balanceScenario(t, "")
	plan.Scenario.Targets = []string{"direct"}
	output := filepath.Join(t.TempDir(), "result")
	result, err := Run(t.Context(), plan, "", output, &bytes.Buffer{})
	if err == nil || result == nil || result.Status != "failed" {
		t.Fatalf("missing threshold failure: %+v, %v", result, err)
	}
	loaded, err := ReadResult(filepath.Join(output, "result.json"))
	if err != nil {
		t.Fatal(err)
	}
	comparison, err := Compare(result, loaded)
	if err != nil || comparison.ManagedTemplates == nil || len(comparison.Steps) != 2 {
		t.Fatalf("complete threshold-failed experiment did not compare: %+v, %v", comparison, err)
	}
}
