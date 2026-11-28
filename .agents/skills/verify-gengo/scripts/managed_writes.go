package main

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/peekknuf/Gengo/internal/postgres"
)

func (v *verification) managedWriteExperiments(client *postgres.Client) error {
	fingerprintSQL := fmt.Sprintf(`SELECT md5(string_agg(row_to_json(c)::text, ',' ORDER BY customer_id)) FROM %s.dim_customers c;`, v.Schema)
	before, err := v.query(v.ctx, client, "managed-source-before", fingerprintSQL)
	if err != nil {
		return err
	}
	scenario := fmt.Sprintf("version: 1\nname: verification-managed-write\ndataset: dataset\nschema: %s\ntargets: [%s]\nworkload: customer-balance\nseed: 0\nprotocol: prepared\nconcurrency: [1]\nrepetitions: 2\ntarget_order: rotate\nwarmup: 1s\nduration: 1s\nthresholds:\n  max_p95_ms: 1000000000\n  max_error_rate: 0\n  min_tps: 0\n", v.Schema, strings.Join(v.Targets, ","))
	if err := v.write("managed.yaml", scenario); err != nil {
		return err
	}
	schemas := map[string]bool{}
	for _, name := range []string{"managed-baseline", "managed-candidate"} {
		result, err := v.bench(name, "managed.yaml", 2*len(v.Targets))
		if err != nil {
			return err
		}
		if result.Managed == nil {
			return fmt.Errorf("managed state evidence missing")
		}
		for _, target := range v.Targets {
			proof := result.Managed.Targets[target]
			if proof == nil || proof.Cleanup == nil || proof.Cleanup.Status != "completed" || schemas[proof.Schema] {
				return fmt.Errorf("managed state cleanup or isolation missing")
			}
			schemas[proof.Schema] = true
			targetClient, err := postgres.NewClient(target, v.envFile)
			if err != nil {
				return err
			}
			count, err := v.query(v.ctx, targetClient, name+"-cleanup-"+target, "SELECT count(*) FROM pg_namespace WHERE nspname='"+proof.Schema+"';")
			if err != nil {
				return err
			}
			if count != "0" {
				return fmt.Errorf("managed schema survived cleanup")
			}
		}
		for _, step := range result.Steps {
			if step.ManagedWarmup == nil || step.ManagedWarmup.Writes < 1 || step.ManagedMeasurement == nil || step.ManagedMeasurement.Writes != step.Measurement.Metrics.CompletedIterations {
				return fmt.Errorf("managed writes do not prove warm-up isolation and committed measured iterations")
			}
		}
	}
	if _, err := v.cli("managed-compare", "bench", "compare", filepath.Join(v.Evidence, "managed-baseline", "result.json"), filepath.Join(v.Evidence, "managed-candidate", "result.json"), "--output", filepath.Join(v.Evidence, "managed-comparison.json")); err != nil {
		return err
	}
	after, err := v.query(v.ctx, client, "managed-source-after", fingerprintSQL)
	if err != nil {
		return err
	}
	if after != before {
		return fmt.Errorf("managed writes changed imported customer data")
	}
	return nil
}
