package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/peekknuf/Gengo/internal/benchmark"
	"github.com/peekknuf/Gengo/internal/dataset"
	"github.com/peekknuf/Gengo/internal/postgres"
)

type sizeExperiment struct {
	Customers         int              `json:"customers"`
	DatasetID         string           `json:"dataset_id"`
	RowPlan           map[string]int64 `json:"row_plan"`
	CSVBytes          int64            `json:"csv_bytes"`
	GenerationSeconds float64          `json:"generation_process_seconds"`
	ImportSeconds     float64          `json:"import_process_seconds"`
	CleanupVerified   bool             `json:"cleanup_verified"`
	Runs              []sizeWorkload   `json:"runs"`
}

type sizeWorkload struct {
	Name       string                `json:"name"`
	Result     string                `json:"result"`
	Aggregates []benchmark.Aggregate `json:"aggregates"`
}

func (v *verification) datasetSizeExperiments(client *postgres.Client) error {
	var experiments []sizeExperiment
	for _, customers := range []int{10000, 100000, 1000000} {
		fmt.Printf("Dataset experiment: %d customers\n", customers)
		result, err := v.datasetSize(client, customers)
		experiments = append(experiments, result)
		if saveErr := v.save("dataset-sizes.json", experiments); saveErr != nil {
			return errors.Join(err, saveErr)
		}
		if err != nil {
			return err
		}
	}
	var report strings.Builder
	report.WriteString("# Dataset-size experiment\n\nDirect endpoint; seed 0; as-of 2026-11-21; simple protocol; persistent connections. Each workload uses clients 1 and 4, three repetitions, 2s warm-up and 5s measurement. Sizes run in ascending order; lookup precedes full join/aggregation. These are short observations, not statistically established capacity or isolated size effects. Cache state, shared server load, and run order can affect results.\n\n")
	report.WriteString("| Customers | CSV MiB | Generation seconds | Import seconds |\n| --- | --- | --- | --- |\n")
	for _, experiment := range experiments {
		fmt.Fprintf(&report, "| %d | %.1f | %.2f | %.2f |\n", experiment.Customers, float64(experiment.CSVBytes)/(1024*1024), experiment.GenerationSeconds, experiment.ImportSeconds)
	}
	report.WriteString("\nTPS and p95 values are medians of the three per-repetition measurements. Ranges show min/max, not confidence intervals. p95 is successful iteration latency, not server-only query latency. The join includes Gengo's read-only transaction wrapper; the built-in lookup executes its SELECT script.\n\n| Customers | Workload | Clients | TPS median [min, max] | p95 ms median [min, max] |\n| --- | --- | --- | --- | --- |\n")
	for _, experiment := range experiments {
		for _, run := range experiment.Runs {
			for _, aggregate := range run.Aggregates {
				fmt.Fprintf(&report, "| %d | %s | %d | %.2f [%.2f, %.2f] | %.2f [%.2f, %.2f] |\n", experiment.Customers, run.Name, aggregate.Concurrency, aggregate.TPS.Median, aggregate.TPS.Min, aggregate.TPS.Max, aggregate.P95MS.Median, aggregate.P95MS.Min, aggregate.P95MS.Max)
			}
		}
	}
	report.WriteString("\nEach size retains its manifest, exact row plan, CLI logs, SQL, import phase timings, database count/constraint/join audit, and result.json files. All size schemas were independently checked absent after cleanup. dataset-sizes.json links the results; bench compare intentionally continues to reject differing dataset identities.\n")
	return v.write("dataset-sizes.md", report.String())
}

func (v *verification) datasetSize(client *postgres.Client, customers int) (result sizeExperiment, err error) {
	result.Customers = customers
	directory := filepath.Join(v.Evidence, fmt.Sprintf("size-%d", customers))
	if err = os.Mkdir(directory, 0700); err != nil {
		return result, err
	}
	s := &verification{Evidence: directory, Schema: v.Schema + "_size", Targets: []string{"direct"}, ctx: v.ctx, binary: v.binary, envFile: v.envFile}
	defer func() {
		err = errors.Join(err, s.save("experiment.json", result))
	}()
	rows := []string{
		fmt.Sprintf("customers=%d", customers), fmt.Sprintf("customer_addresses=%d", customers),
		fmt.Sprintf("suppliers=%d", customers/100), fmt.Sprintf("products=%d", customers/10),
		"product_categories=10", fmt.Sprintf("order_headers=%d", customers), fmt.Sprintf("order_items=%d", customers*3),
	}
	args := []string{"gen", "--model", "ecommerce", "--size", "0.0001", "--format", "csv", "--seed", "0", "--as-of", "2026-11-21", "--workers", "2", "--rows-per-file", "100000", "--output", filepath.Join(directory, "dataset")}
	for _, row := range rows {
		args = append(args, "--rows", row)
	}
	started := time.Now()
	if _, err = s.cli("generate", args...); err != nil {
		return result, err
	}
	result.GenerationSeconds = time.Since(started).Seconds()
	var manifest dataset.Manifest
	if err = readJSON(filepath.Join(directory, "dataset", "manifest.json"), &manifest); err != nil {
		return result, err
	}
	if !manifest.Complete || manifest.Identity.Counts["dim_customers"] != int64(customers) || manifest.Identity.Counts["fact_order_items"] != int64(customers*3) {
		return result, fmt.Errorf("size experiment manifest does not match the row plan")
	}
	if err = verifyCSV(filepath.Join(directory, "dataset"), manifest); err != nil {
		return result, err
	}
	result.DatasetID, result.RowPlan = manifest.DatasetID, manifest.Identity.Counts
	for _, file := range manifest.Files {
		result.CSVBytes += file.Bytes
	}
	exists, err := s.query(v.ctx, client, "schema-preflight", "SELECT count(*) FROM pg_namespace WHERE nspname='"+s.Schema+"';")
	if err != nil {
		return result, err
	}
	if exists != "0" {
		return result, fmt.Errorf("size experiment refuses an existing schema")
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		_, cleanupErr := s.query(ctx, client, "cleanup-drop", "DROP SCHEMA IF EXISTS "+s.Schema+" CASCADE;")
		if cleanupErr == nil {
			var count string
			count, cleanupErr = s.query(ctx, client, "cleanup-check", "SELECT count(*) FROM pg_namespace WHERE nspname='"+s.Schema+"';")
			if cleanupErr == nil && count != "0" {
				cleanupErr = fmt.Errorf("size experiment schema survived cleanup")
			}
		}
		result.CleanupVerified = cleanupErr == nil
		err = errors.Join(err, cleanupErr)
	}()
	started = time.Now()
	if _, err = s.cli("load-run", "load", "run", "--dataset", filepath.Join(directory, "dataset"), "--schema", s.Schema, "--env-file", s.envFile, "--target", "direct", "--output", filepath.Join(directory, "load-run"), "--timeout", "30m"); err != nil {
		return result, err
	}
	result.ImportSeconds = time.Since(started).Seconds()
	audit := fmt.Sprintf(`SELECT (SELECT count(*) FROM %s.dim_customers), (SELECT count(*) FROM %s.fact_orders_header), (SELECT count(*) FROM %s.fact_order_items JOIN %s.fact_orders_header USING(order_id) JOIN %s.dim_customers USING(customer_id) JOIN %s.dim_products USING(product_id)), (SELECT count(*) FROM pg_constraint WHERE connamespace='%s'::regnamespace AND contype='p'), (SELECT count(*) FROM pg_constraint WHERE connamespace='%s'::regnamespace AND contype='f' AND convalidated);`, s.Schema, s.Schema, s.Schema, s.Schema, s.Schema, s.Schema, s.Schema, s.Schema)
	observed, err := s.query(v.ctx, client, "import-audit", audit)
	if err != nil {
		return result, err
	}
	if observed != fmt.Sprintf("%d|%d|%d|7|8", customers, customers, customers*3) {
		return result, fmt.Errorf("size experiment import audit disagrees with declared counts: %s", observed)
	}
	join := fmt.Sprintf(`SELECT p.category_id, count(*) AS items, sum(i.quantity * i.unit_price * (1-i.discount)) AS revenue
FROM %s.fact_order_items i
JOIN %s.fact_orders_header o USING (order_id)
JOIN %s.dim_customers c USING (customer_id)
JOIN %s.dim_products p USING (product_id)
GROUP BY p.category_id;
`, s.Schema, s.Schema, s.Schema, s.Schema)
	if err = s.write("join.sql", join); err != nil {
		return result, err
	}
	for _, workload := range []string{"lookup", "join"} {
		kind, sql := "customer-lookup", ""
		if workload == "join" {
			kind, sql = "custom-sql", "sql_file: join.sql\n"
		}
		scenario := fmt.Sprintf("version: 1\nname: dataset-size-%s\ndataset: dataset\nschema: %s\ntargets: [direct]\nworkload: %s\n%sseed: 0\nprotocol: simple\nconnection_mode: persistent\nconcurrency: [1, 4]\nrepetitions: 3\ntarget_order: fixed\nwarmup: 2s\nduration: 5s\nsupabase_metrics: off\nthresholds:\n  max_p95_ms: 1000000000\n  max_error_rate: 0\n  min_tps: 0\n", workload, s.Schema, kind, sql)
		if err = s.write(workload+".yaml", scenario); err != nil {
			return result, err
		}
		run, runErr := s.bench(workload, workload+".yaml", 6)
		if runErr != nil {
			return result, runErr
		}
		if len(run.Aggregates) != 2 {
			return result, fmt.Errorf("size experiment is missing aggregates")
		}
		for _, aggregate := range run.Aggregates {
			if aggregate.TPS == nil || aggregate.P95MS == nil || aggregate.Measured != 3 || aggregate.Passed != 3 {
				return result, fmt.Errorf("size experiment has incomplete measurements")
			}
		}
		result.Runs = append(result.Runs, sizeWorkload{Name: workload, Result: fmt.Sprintf("size-%d/%s/result.json", customers, workload), Aggregates: run.Aggregates})
	}
	return result, nil
}
