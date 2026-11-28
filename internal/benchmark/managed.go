package benchmark

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/peekknuf/Gengo/internal/postgres"
)

const balanceWorkload = "customer-balance"
const managedPolicy = "managed-reset-per-phase"

type ManagedHashes struct {
	Workload string `json:"workload"`
	Setup    string `json:"setup"`
	Reset    string `json:"reset"`
	Cleanup  string `json:"cleanup"`
}

type ManagedState struct {
	Templates ManagedHashes             `json:"template_sha256"`
	Targets   map[string]*ManagedTarget `json:"targets"`
}

type ManagedTarget struct {
	Schema  string        `json:"schema"`
	Scripts ManagedHashes `json:"script_sha256"`
	Cleanup *Phase        `json:"cleanup,omitempty"`
}

type BalanceObservation struct {
	Phase  *Phase `json:"phase"`
	Rows   int64  `json:"rows"`
	Writes int64  `json:"writes"`
}

type managedScripts struct {
	workload, setup, reset, cleanup string
}

func (s managedScripts) hashes() ManagedHashes {
	return ManagedHashes{sqlHash(s.workload), sqlHash(s.setup), sqlHash(s.reset), sqlHash(s.cleanup)}
}

func customerBalanceScripts(source, owned string, count int64) managedScripts {
	reset := fmt.Sprintf(`TRUNCATE TABLE "%[1]s".balances;
INSERT INTO "%[1]s".balances SELECT customer_id, 0 FROM "%[2]s".dim_customers;
SELECT 1 / CASE WHEN count(*) = %[3]d AND min(balance) = 0 AND max(balance) = 0 THEN 1 ELSE 0 END FROM "%[1]s".balances;
ANALYZE "%[1]s".balances;
`, owned, source, count)
	return managedScripts{
		workload: fmt.Sprintf(`\set customer_id random(1, :customer_count)
BEGIN READ WRITE;
SELECT customer_id, first_name, last_name, email FROM "%[1]s".dim_customers WHERE customer_id = :customer_id;
UPDATE "%[2]s".balances SET balance = balance + 1 WHERE customer_id = :customer_id;
COMMIT;
`, source, owned),
		setup: fmt.Sprintf(`CREATE SCHEMA "%[1]s";
CREATE TABLE "%[1]s".ownership(token text PRIMARY KEY);
INSERT INTO "%[1]s".ownership VALUES ('%[1]s');
CREATE TABLE "%[1]s".balances(customer_id integer PRIMARY KEY, balance bigint NOT NULL CHECK (balance >= 0));
`, owned) + reset,
		reset: reset,
		cleanup: fmt.Sprintf(`DO $gengo$
BEGIN
  IF to_regnamespace('%[1]s') IS NULL THEN RETURN; END IF;
  IF to_regclass('%[1]s.ownership') IS NULL THEN RAISE EXCEPTION 'Gengo ownership marker missing'; END IF;
  IF (SELECT count(*) FROM "%[1]s".ownership) <> 1 OR NOT EXISTS (SELECT 1 FROM "%[1]s".ownership WHERE token = '%[1]s') THEN
    RAISE EXCEPTION 'Gengo ownership marker mismatch';
  END IF;
  DROP TABLE "%[1]s".balances;
  DROP TABLE "%[1]s".ownership;
  DROP SCHEMA "%[1]s" RESTRICT;
END
$gengo$;
SELECT 1 / CASE WHEN to_regnamespace('%[1]s') IS NULL THEN 1 ELSE 0 END;
`, owned),
	}
}

type managedRuntime struct {
	directory  string
	proof      *ManagedTarget
	cleanupSQL string
}

func prepareManaged(plan Plan, target, output string) (*managedRuntime, error) {
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		return nil, err
	}
	schema := "gengo_rw_" + hex.EncodeToString(id)
	scripts := customerBalanceScripts(plan.Scenario.Schema, schema, plan.Dataset.Identity.Counts["dim_customers"])
	directory := filepath.Join(output, "managed-"+target)
	if err := os.Mkdir(directory, 0700); err != nil {
		return nil, err
	}
	for name, contents := range map[string]string{"workload.sql": scripts.workload, "setup.sql": scripts.setup, "reset.sql": scripts.reset, "cleanup.sql": scripts.cleanup} {
		if err := os.WriteFile(filepath.Join(directory, name), []byte(contents), 0600); err != nil {
			return nil, err
		}
	}
	return &managedRuntime{directory: directory, proof: &ManagedTarget{Schema: schema, Scripts: scripts.hashes()}, cleanupSQL: scripts.cleanup}, nil
}

func cleanupManaged(client *postgres.Client, runtime *managedRuntime) *Phase {
	phase := &Phase{Status: "error", StartedAt: time.Now().UTC()}
	defer func() { phase.FinishedAt = time.Now().UTC() }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := filepath.Join(runtime.directory, "cleanup")
	logErr := os.Mkdir(directory, 0755)
	var output, diagnostics bytes.Buffer
	start := time.Now()
	err := client.Run(ctx, []string{"--single-transaction", "--command", runtime.cleanupSQL}, &output, &diagnostics)
	phase.ElapsedSeconds = time.Since(start).Seconds()
	if logErr == nil {
		logErr = os.WriteFile(filepath.Join(directory, "psql.txt"), []byte(output.String()+"\n"+diagnostics.String()), 0600)
	}
	if err = errors.Join(err, logErr); err != nil {
		phase.Error = err.Error() + "; " + strings.TrimSpace(diagnostics.String())
		return phase
	}
	phase.Status = "completed"
	return phase
}

func observeBalances(ctx context.Context, client *postgres.Client, schema, directory string) *BalanceObservation {
	observation := &BalanceObservation{Phase: &Phase{Status: "error", StartedAt: time.Now().UTC()}}
	phase := observation.Phase
	defer func() { phase.FinishedAt = time.Now().UTC() }()
	if err := os.Mkdir(directory, 0755); err != nil {
		phase.Error = err.Error()
		return observation
	}
	query := fmt.Sprintf(`SELECT count(*), COALESCE(sum(balance), 0) FROM "%s".balances;`, schema)
	if err := os.WriteFile(filepath.Join(directory, "observe.sql"), []byte(query), 0600); err != nil {
		phase.Error = err.Error()
		return observation
	}
	queryContext, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var output, diagnostics bytes.Buffer
	start := time.Now()
	err := client.Run(queryContext, []string{"-At", "--command", query}, &output, &diagnostics)
	phase.ElapsedSeconds = time.Since(start).Seconds()
	if writeErr := os.WriteFile(filepath.Join(directory, "psql.txt"), []byte(output.String()+"\n"+diagnostics.String()), 0600); writeErr != nil {
		phase.Error = writeErr.Error()
		return observation
	}
	if err != nil {
		phase.Error = err.Error() + "; " + strings.TrimSpace(diagnostics.String())
		return observation
	}
	fields := strings.Split(strings.TrimSpace(output.String()), "|")
	if len(fields) != 2 {
		phase.Error = "invalid managed balance observation"
		return observation
	}
	observation.Rows, err = strconv.ParseInt(fields[0], 10, 64)
	if err == nil {
		observation.Writes, err = strconv.ParseInt(fields[1], 10, 64)
	}
	if err != nil || observation.Rows < 1 || observation.Writes < 0 {
		phase.Error = "invalid managed balance counts"
		return observation
	}
	phase.Status = "completed"
	return observation
}

func validateManagedState(result *Result) error {
	if result.Scenario.Workload != balanceWorkload {
		if result.Managed != nil {
			return fmt.Errorf("unexpected managed state metadata")
		}
		for _, step := range result.Steps {
			if step.ManagedWarmup != nil || step.ManagedMeasurement != nil {
				return fmt.Errorf("unexpected managed balance observations")
			}
		}
		return nil
	}
	if result.WorkloadSHA256 != "" || result.SetupSHA256 != "" || result.ResetSHA256 != "" {
		return fmt.Errorf("managed preset contains custom SQL identities")
	}
	count := result.DatasetIdentity.Counts["dim_customers"]
	templates := customerBalanceScripts(result.Scenario.Schema, "__gengo_managed__", count).hashes()
	if result.Managed == nil || result.Managed.Templates != templates || len(result.Managed.Targets) != len(result.Scenario.Targets) {
		return fmt.Errorf("managed preset identity or target coverage is incomplete")
	}
	seen := map[string]bool{}
	for _, target := range result.Scenario.Targets {
		proof := result.Managed.Targets[target]
		if proof == nil || !regexp.MustCompile(`^gengo_rw_[0-9a-f]{32}$`).MatchString(proof.Schema) || seen[proof.Schema] {
			return fmt.Errorf("invalid or shared managed schema")
		}
		seen[proof.Schema] = true
		if proof.Scripts != customerBalanceScripts(result.Scenario.Schema, proof.Schema, count).hashes() || !completedStatePhase(proof.Cleanup) {
			return fmt.Errorf("managed scripts or cleanup evidence is incomplete")
		}
	}
	for _, step := range result.Steps {
		observation := step.ManagedMeasurement
		if observation == nil || !completedStatePhase(observation.Phase) || observation.Rows != count || step.Measurement == nil || step.Measurement.Metrics == nil || observation.Writes != step.Measurement.Metrics.CompletedIterations {
			return fmt.Errorf("managed committed writes disagree with measured iterations")
		}
		if step.Warmup != nil {
			if step.ManagedWarmup == nil || !completedStatePhase(step.ManagedWarmup.Phase) || step.ManagedWarmup.Rows != count || step.ManagedWarmup.Writes < 0 {
				return fmt.Errorf("managed warm-up observation is incomplete")
			}
		} else if step.ManagedWarmup != nil {
			return fmt.Errorf("unexpected managed warm-up observation")
		}
	}
	return nil
}
