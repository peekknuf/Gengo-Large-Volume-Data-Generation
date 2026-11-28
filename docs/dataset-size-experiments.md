# Run dataset-size experiments

Use the explicit verification-helper mode to measure dataset scaling on the
configured direct PostgreSQL endpoint:

```sh
go run ./.agents/skills/verify-gengo/scripts -env-file .env -dataset-sizes
```

The helper runs routine tests, vet, build, and live smoke verification first.
The size experiment then generates and imports three e-commerce CSV datasets,
runs both workloads, and drops each isolated schema before the next size.
Credentials use the existing dotenv and process environment handling.
Generated datasets and measurement logs stay in the printed evidence directory.

## Fixed experiment controls

| Control | Value |
| --- | --- |
| Customer counts, in execution order | 10,000; 100,000; 1,000,000 |
| Addresses and order headers | One each per customer |
| Order items | Three per customer |
| Products | One per ten customers |
| Suppliers | One per hundred customers |
| Product categories | Ten at every size |
| Generation seed and reference date | 0; 2026-11-21 |
| Workers and rows per file | 2; 100,000 |
| Endpoint | Direct only |
| Protocol and connections | Simple; persistent |
| Clients | 1 and 4 |
| Repetitions per workload/client level | 3 |
| Warm-up and measurement per repetition | 2 seconds; 5 seconds |
| Supabase metrics | Off for the size experiments |

The first workload selects one customer by a seeded uniformly selected key.
The second joins all order items to orders, customers, and products, then reports
item counts and revenue by product category. The full join makes related-table
size affect the work. Both use the existing CLI workload execution path.
The join includes the custom-SQL read-only transaction wrapper; lookups execute
the built-in SELECT script. Their TPS and latency describe different units of
work. Compare sizes within a workload, rather than comparing the two workloads
as equivalent operations.

## Inspect the evidence

Require exit status zero, `status: passed`, `database: verified`,
`cleanup_verified: true`, and `dataset_sizes_verified: true` in `summary.json`.
Every size's `experiment.json` must also have `cleanup_verified: true`.

`dataset-sizes.md` reports separate generation/import process wall times,
CSV bytes, median TPS, and median per-repetition p95, with min/max ranges.
`dataset-sizes.json` retains the exact row plans, dataset identities, aggregates,
and relative paths to the six raw workload results. Import logs retain the
existing SQL phase timings. Each `size-N` directory also contains the manifest,
CSV files, SQL/scenario snapshots, CLI command records, transaction logs,
count/constraint/join audits, and cleanup SQL and observations.

The helper stops on execution failures, missing measurements, failed iterations,
or cleanup failure, and retains partial evidence. Its two-hour deadline includes
a 30-minute import deadline per size. Normal errors and Ctrl+C attempt cleanup
using a fresh context. Hard termination or a database outage can prevent cleanup;
use the retained exact `cleanup-drop.sql` and verify schema absence afterward.

## Interpret the measurements

These short experiments describe observed behavior on the configured server.
They do not establish production capacity or statistical significance.
Sizes run in ascending order and lookups precede joins. Import, integrity audits,
and warm-up affect cache state. Shared server activity and run order can affect
measurements, so a difference cannot be attributed solely to dataset size.
Ranges describe three observations, not confidence intervals. Long joins can
finish after the requested measurement duration; saved pgbench elapsed time
remains the throughput denominator.

Cross-size reporting deliberately remains separate from `bench compare`.
Each size has a different dataset identity, which the existing comparison command
correctly rejects as an incompatible regression comparison. No generation schema,
algorithm version, or saved benchmark result contract changes for this experiment.
