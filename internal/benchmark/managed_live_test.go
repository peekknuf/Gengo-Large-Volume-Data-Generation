package benchmark

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/peekknuf/Gengo/internal/postgres"
)

func TestManagedWritesLive(t *testing.T) {
	envFile := os.Getenv("GENGO_POSTGRES_TEST_ENV_FILE")
	if envFile == "" {
		t.Skip("set GENGO_POSTGRES_TEST_ENV_FILE for managed write lifecycle checks")
	}
	client, err := postgres.NewClient("direct", envFile)
	if err != nil {
		t.Fatal(err)
	}
	query := func(sql string) (string, error) {
		var out, diagnostics bytes.Buffer
		err := client.Run(t.Context(), []string{"-At", "--command", sql}, &out, &diagnostics)
		return strings.TrimSpace(out.String()), err
	}
	source := fmt.Sprintf("gengo_managed_test_%d", time.Now().UnixNano())
	if _, err := query(fmt.Sprintf(`CREATE SCHEMA %[1]s; CREATE TABLE %[1]s.dim_customers(customer_id int PRIMARY KEY, first_name text, last_name text, email text); INSERT INTO %[1]s.dim_customers VALUES(1,'A','B','a@example.invalid'),(2,'C','D','c@example.invalid'),(3,'E','F','e@example.invalid');`, source)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		var out bytes.Buffer
		if err := client.Run(ctx, []string{"--command", "DROP TABLE " + source + ".dim_customers; DROP SCHEMA " + source + " RESTRICT;"}, &out, &out); err != nil {
			t.Errorf("source cleanup: %v", err)
		}
	})
	contents := strings.ReplaceAll(validScenario, "workload: customer-lookup", "workload: customer-balance")
	contents = strings.ReplaceAll(contents, "schema: gengo_test", "schema: "+source)
	contents = strings.ReplaceAll(contents, "targets: [direct, shared, dedicated]", "targets: [direct]")
	contents = strings.ReplaceAll(contents, "max_p95_ms: 100", "max_p95_ms: 1000000000")
	contents = strings.ReplaceAll(contents, "min_tps: 10", "min_tps: 0")
	contents += "supabase_metrics: off\n"
	path := scenarioFixture(t, contents)
	plan, err := LoadScenario(path)
	if err != nil {
		t.Fatal(err)
	}
	assertAbsent := func(result *Result) {
		t.Helper()
		for _, proof := range result.Managed.Targets {
			count, err := query("SELECT count(*) FROM pg_namespace WHERE nspname='" + proof.Schema + "';")
			if err != nil || count != "0" || !completedStatePhase(proof.Cleanup) {
				t.Fatalf("managed state survived cleanup: %s, %v", count, err)
			}
		}
	}
	t.Run("overlapping_runs", func(t *testing.T) {
		type outcome struct {
			result *Result
			err    error
		}
		outcomes := make(chan outcome, 2)
		root := t.TempDir()
		for _, name := range []string{"a", "b"} {
			go func(name string) {
				result, err := Run(t.Context(), plan, envFile, filepath.Join(root, name), &bytes.Buffer{})
				outcomes <- outcome{result, err}
			}(name)
		}
		a, b := <-outcomes, <-outcomes
		if a.err != nil || b.err != nil {
			t.Fatalf("overlapping runs failed: %v, %v", a.err, b.err)
		}
		if a.result.Managed.Targets["direct"].Schema == b.result.Managed.Targets["direct"].Schema {
			t.Fatal("runs shared a schema")
		}
		assertAbsent(a.result)
		assertAbsent(b.result)
		if _, err := Compare(a.result, b.result); err != nil {
			t.Fatal(err)
		}
	})
	for _, phase := range []string{"warmup", "measurement"} {
		t.Run("cancel_"+phase, func(t *testing.T) {
			canceledPlan := plan
			canceledPlan.Duration, canceledPlan.Scenario.Duration = time.Minute, "1m"
			canceledPlan.Scenario.Concurrency = []int{1}
			canceledPlan.Warmup, canceledPlan.Scenario.Warmup = 0, "0s"
			if phase == "warmup" {
				canceledPlan.Warmup, canceledPlan.Scenario.Warmup = time.Minute, "1m"
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			output := filepath.Join(t.TempDir(), "result")
			type outcome struct {
				result *Result
				err    error
			}
			done := make(chan outcome, 1)
			go func() {
				result, err := Run(ctx, canceledPlan, envFile, output, &bytes.Buffer{})
				done <- outcome{result, err}
			}()
			deadline := time.After(20 * time.Second)
			ticker := time.NewTicker(50 * time.Millisecond)
			defer ticker.Stop()
			committed := false
			for !committed {
				select {
				case result := <-done:
					t.Fatalf("run ended before committed traffic: %v", result.err)
				case <-deadline:
					cancel()
					<-done
					t.Fatal("timed out waiting for committed writes")
				case <-ticker.C:
					data, err := os.ReadFile(filepath.Join(output, "result.json"))
					if err != nil {
						continue
					}
					var running Result
					if json.Unmarshal(data, &running) != nil || running.Managed == nil || running.Managed.Targets["direct"] == nil {
						continue
					}
					schema := running.Managed.Targets["direct"].Schema
					value, err := query("SELECT COALESCE(sum(balance),0) > 0 FROM " + schema + ".balances;")
					committed = err == nil && value == "t"
				}
			}
			cancel()
			finished := <-done
			if finished.err == nil || finished.result == nil || finished.result.Status != "canceled" {
				t.Fatalf("missing canceled result: %+v, %v", finished.result, finished.err)
			}
			assertAbsent(finished.result)
		})
	}
	t.Run("cleanup_ownership", func(t *testing.T) {
		runtime, err := prepareManaged(plan, "direct", t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if phase := runStateScript(t.Context(), client, filepath.Join(runtime.directory, "setup.sql"), filepath.Join(runtime.directory, "setup")); phase.Status != "completed" {
			t.Fatal(phase.Error)
		}
		schema := runtime.proof.Schema
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			var output bytes.Buffer
			repair := fmt.Sprintf(`DO $gengo$ BEGIN IF to_regnamespace('%[1]s') IS NOT NULL THEN UPDATE "%[1]s".ownership SET token='%[1]s'; DROP TABLE IF EXISTS "%[1]s".unexpected; END IF; END $gengo$;`, schema)
			if err := client.Run(ctx, []string{"--command", repair}, &output, &output); err != nil {
				t.Errorf("test-owned marker recovery failed: %v", err)
				return
			}
			phase := runStateScript(ctx, client, filepath.Join(runtime.directory, "cleanup.sql"), filepath.Join(runtime.directory, "test-cleanup"))
			if phase.Status != "completed" {
				t.Errorf("test-owned schema cleanup failed: %s", phase.Error)
			}
		})
		if _, err := query("UPDATE " + schema + ".ownership SET token='other-owner';"); err != nil {
			t.Fatal(err)
		}
		bad := runStateScript(t.Context(), client, filepath.Join(runtime.directory, "cleanup.sql"), filepath.Join(runtime.directory, "mismatch"))
		if bad.Status != "error" {
			t.Fatal("cleanup accepted the wrong owner")
		}
		if _, err := query("UPDATE " + schema + ".ownership SET token='" + schema + "'; CREATE TABLE " + schema + ".unexpected(id int);"); err != nil {
			t.Fatal(err)
		}
		bad = runStateScript(t.Context(), client, filepath.Join(runtime.directory, "cleanup.sql"), filepath.Join(runtime.directory, "unexpected"))
		if bad.Status != "error" {
			t.Fatal("cleanup deleted unexpected objects")
		}
		if value, err := query("SELECT count(*) FROM " + schema + ".balances;"); err != nil || value != "3" {
			t.Fatalf("failed cleanup did not roll back: %s %v", value, err)
		}
		if _, err := query("DROP TABLE " + schema + ".unexpected;"); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"cleanup", "cleanup-again"} {
			phase := runStateScript(t.Context(), client, filepath.Join(runtime.directory, "cleanup.sql"), filepath.Join(runtime.directory, name))
			if phase.Status != "completed" {
				t.Fatal(phase.Error)
			}
		}
		phase := runStateScript(t.Context(), client, filepath.Join(runtime.directory, "setup.sql"), filepath.Join(runtime.directory, "setup-again"))
		if phase.Status != "completed" {
			t.Fatal(phase.Error)
		}
		blocked := *runtime
		blocked.directory = filepath.Join(runtime.directory, "blocked-evidence")
		if err := os.Mkdir(blocked.directory, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(blocked.directory, "cleanup"), []byte("block cleanup log directory"), 0600); err != nil {
			t.Fatal(err)
		}
		phase = cleanupManaged(client, &blocked)
		if phase.Status != "error" {
			t.Fatal("missing cleanup evidence error")
		}
		if count, err := query("SELECT count(*) FROM pg_namespace WHERE nspname='" + schema + "';"); err != nil || count != "0" {
			t.Fatalf("cleanup depended on writable evidence: %s, %v", count, err)
		}
	})
	if value, err := query("SELECT string_agg(first_name,',' ORDER BY customer_id) FROM " + source + ".dim_customers;"); err != nil || value != "A,C,E" {
		t.Fatalf("imported data changed: %s, %v", value, err)
	}
}
