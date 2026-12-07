# Run PostgreSQL workload benchmarks

For application queries, see [custom SQL workloads](custom-sql.md). This guide
uses the built-in customer lookup to explain shared controls and measurements.

For optional project-wide telemetry using `SUPABASE_API_KEY`, see
[Supabase metrics collection](supabase-metrics.md).
For named defaults with explicit overrides, see
[quick/thorough experiment profiles](experiment-profiles.md).

Build Gengo and install PostgreSQL client tools with `psql` and `pgbench` 17 or
later on `PATH`. Configure the endpoint variables described in
[PostgreSQL loading](postgres-loading.md). The workload is read-only, but running
it still consumes database connections and compute. Start with small concurrency
levels on a database where test traffic is permitted.

## Prepare the dataset and scenario

Generate and import an e-commerce CSV dataset into a new private schema:

```sh
gengo gen --model ecommerce --size 0.001 --format csv --seed 42 \
  --as-of 2026-11-22 --output data/ecommerce
gengo load run --dataset data/ecommerce --schema gengo \
  --output data/ecommerce-import --env-file .env
```

Edit `examples/postgres/lookup.yaml` to match the dataset directory and imported
schema. Dataset paths are relative to the scenario file, not the working
directory. No connection URLs or passwords belong in the scenario. The configured
target names select environment-based connections.

```yaml
version: 1
name: ecommerce-customer-lookup
dataset: ../../data/ecommerce
schema: gengo
targets: [direct, shared, dedicated]
workload: customer-lookup
seed: 42
protocol: simple
concurrency: [1, 2, 4]
warmup: 2s
duration: 10s
thresholds:
  max_p95_ms: 250
  max_error_rate: 0
  min_tps: 1
```

Each iteration chooses a uniform customer ID from `1..customer_count` and runs
one point lookup. The built-in workload version is 1. The workload seed is
separate from the dataset generation seed; both are recorded in results. Seed
zero is valid. A seed does not make timing or concurrent scheduling reproducible.

For an optional hot subset, add `hot_subset` with `fraction` (share of the lowest
customer keys) and `weight` (share of iterations sent there). The rest of the
iterations stay uniform over the full key range:

```yaml
hot_subset:
  fraction: 0.05
  weight: 0.8
```

The generated script branches on a pgbench random roll, so the saved
`workload.sql` shows the exact distribution. Comparisons treat differing hot
subsets as incompatible experiments.

Version 1 accepts `customer-lookup`, `customer-balance`, and `custom-sql` with simple, extended, or
prepared SQL protocols. Persistent connections and one pgbench worker are the
baseline. See [connection experiments](connection-experiments.md) for reconnects,
bounded bursts, and their timing contracts. For customer lookups,
dataset metadata must describe a completed e-commerce dataset with
a matching dataset identity. Before each target, Gengo checks that database
customer keys are unique and cover the manifest's contiguous `1..N` range. This
checks customer suitability, not the identity of every imported table.

## Run the sweep

```sh
gengo bench run --scenario examples/postgres/lookup.yaml \
  --env-file .env --output data/lookup-run-001
```

The output directory must not exist. Gengo never replaces saved experiments.
It runs targets in their listed order, then each target's increasing concurrency
levels. Each level has a separate warm-up process followed by a measurement
process. Warm-up does not contribute measurement samples. Those processes use
different connections; warm-up prepares database and pooler state, not the exact
connections used for measurement. No data reset is needed for this read-only
workload.

The load model is closed-loop concurrency: each client starts another iteration
after finishing its previous one. Client count is not a backend connection count
or a simultaneous executing-query count. For a specified request rate, use
[arrival-rate tests](arrival-rates.md). Connection churn and bursts are also
available through explicit connection modes.

`warmup` and `duration` must be explicit whole-second durations. Warm-up may be
`0s`; measurement must be at least `1s`. Each is limited to five minutes. Up to 32
strictly increasing concurrency levels are accepted, with 1 to 1024 clients per
level. These are input bounds, not recommendations for a hosted database.

pgbench's duration can include initial client connection setup. Slow remote
connections can leave little or no time for queries in a short phase. Results
record initial connection time separately, client-process wall time, and the
active pgbench interval inferred from completed iterations divided by reported
TPS. This interval is subject to pgbench's printed TPS precision. A measurement
with no completed iterations is an error, not a successful zero-latency run.
Increase duration if startup consumes the test window.

Ctrl+C stops the active client and saves cancellation status when Gengo can still
write the result. Version and dataset checks have a 30-second timeout. Each load
phase has its configured duration plus a 30-second execution allowance. A killed
process or power failure can leave a result marked `running`; it must not be
treated as completed.

## Parallel pgbench threads

`jobs` sets pgbench's thread count (default 1). With one thread, connection setup
is serialized, which can consume a short measurement window at high client
counts. Set `jobs` to a value that divides every configured client count:

```yaml
concurrency: [8, 16, 32]
jobs: 4
```

Higher thread counts change client scheduling and connection setup; they do not
change the dataset. `jobs` is rejected for connection bursts, which already use
one thread per client.

## Read the results

The terminal summary reports status, TPS, successful-iteration p95, failure
counts, and the highest passing tested concurrency per target. A threshold breach
marks that step failed, but subsequent configured levels and targets still run.
Execution and preflight failures also mark the experiment failed. A failure gives
the command a nonzero exit code after saving results. Cancellation ends the sweep.

The output directory contains:

- `result.json`, a version-1 result updated after each completed phase and step.
- `workload.sql`, the exact executed built-in or wrapped custom script.
- Per-phase directories with redacted `pgbench.txt` client output.
- Per-measurement `transactions.*` logs with numeric per-iteration timings.

`result.json` records resolved scenario settings, dataset identity and generation
seed, workload version and seed, PostgreSQL and pgbench versions, target labels,
phase statuses, timings, thresholds, and capacity. It does not store the dotenv
file or connection URLs. Hostnames may appear in redacted connection diagnostics.

For persistent connections, TPS comes from pgbench and excludes initial
connection time. Reconnect and burst TPS includes connection time and uses a
separately labeled field. Mean and
nearest-rank p50/p95/p99 come from all successfully completed iteration log rows,
in milliseconds. Gengo checks that success and failure log counts match the
pgbench summary. Failed iterations do not contribute latency percentiles. The
error rate is failed divided by completed plus failed iterations. Transaction
retries are disabled.

Thresholds pass when p95 is at most `max_p95_ms`, error rate is at most
`max_error_rate`, and TPS is at least `min_tps`. Capacity is the highest tested
client count passing all thresholds, not an estimate beyond tested levels. Zero
means no measured level passed. A target preflight error has no capacity entry.
These numbers do not establish saturation when the sweep never reaches a failing
level.

Requested iteration counts are unknown for closed-loop duration load and serialize as
`null`. Separate timeout counts are unavailable and also serialize as `null`.
Skipped iterations are zero for concurrency scenarios. Arrival-rate scenarios
record scheduled and skipped work separately. Client-observed iteration latency
includes script processing and network
effects. It is not isolated server SQL latency. Server query time, pooler waiting,
client queuing, backend telemetry, and dataset creation/import timings are listed
as unavailable rather than fabricated.

Log analysis rejects phases exceeding 64 MiB of transaction logs or one million
successful iterations. Raw logs remain for inspection. These analysis limits do
not bound disk use during execution. Use short scenarios until streaming budgets
and log-management controls are implemented.

## Realistic mixed workloads

Point lookups on a cached dataset are latency-bound: they measure round trips and
connections, not server capacity. Use [weighted SQL mixes](custom-sql.md) with a
larger dataset when you need CPU, memory, disk, or WAL to move:

- `examples/postgres/mixed.yaml` mixes customer lookups with a category-revenue
  aggregation. The aggregation returns millions of tuples per execution, so
  per-client throughput drops sharply while server work rises.
- Add a write action with `access_mode: read-write` and explicit setup/reset
  scripts to generate WAL and dirty pages.
- Force external sorts with `SET LOCAL work_mem = '64kB'` inside an action to
  observe temporary-file writes.
- Set `jobs` above one so connection setup does not consume the measurement
  window at high client counts.

Read the `postgres-telemetry.jsonl` deltas beside the TPS and p95 values. A flat
memory/disk/network chart with flat `blks_read`, `temp_bytes`, and `wal_bytes` is
evidence that the workload stayed in cache and did little server work, not that
the database is idle.

## Server-side telemetry

By default (`postgres_telemetry: auto`), each warm-up and measurement phase is
bracketed by short read-only psql queries. They run before and after the phase,
so they never overlap measured traffic. Samples are saved to
`postgres-telemetry.jsonl` with:

- `pg_stat_activity` grouped by state, wait event type, and wait event.
- `pg_stat_database` counters for the current database, with start-to-end deltas.
- `pg_stat_wal` WAL records, bytes, full-page images, and buffer-full counts,
  with start-to-end deltas.
- `pg_stat_statements` totals for statements whose text mentions the scenario
  schema, when that extension is installed.

Database counters are database-wide and WAL counters are cluster-wide; both
include other sessions, so they do not isolate this benchmark's queries. Set `postgres_telemetry: off` to skip
collection. A collection failure never fails the experiment; `result.json`
records whether server telemetry was available, partial, or unavailable.

## Verification and remaining work

Unit tests cover strict YAML validation, explicit seed zero, dataset identity,
summary/log agreement, exact percentile fixtures, threshold boundaries, analysis
limits, cancellation persistence, and output reuse rejection. The opt-in live CLI
test also runs passing and deliberately failing two-level sweeps, checks saved
measurements, and verifies continuation after threshold failures:

```powershell
$env:GENGO_POSTGRES_TEST_ENV_FILE = (Resolve-Path .env).Path
go test ./tests -run '^TestGenerationControls/load_run_live$' -count=1
Remove-Item Env:GENGO_POSTGRES_TEST_ENV_FILE
```

On 22 November 2026, a ten-second, one/two-client smoke sweep passed all six load
steps across direct, shared transaction, and dedicated transaction endpoints on
Supabase PostgreSQL 17.12 with pgbench 19. Intermittent DNS failures affected earlier
attempts. Verification used temporary libpq `hostaddr` URL parameters with resolved
addresses while retaining the original hostnames and TLS. These were process-only
overrides, not changes to the stored environment file. Do not permanently pin a
hosted endpoint's current IP; it can change.
The opt-in CLI integration test also passed its successful and deliberately
failing sweeps with a temporary direct-endpoint hostaddr override.

Short live runs prove execution and result handling, not endpoint performance.
Run comparisons without overlapping experiments or unrelated database load.
Saved experiments can be compared offline with
`gengo bench compare BASELINE_JSON CANDIDATE_JSON`; see
[benchmark comparisons](benchmark-comparisons.md) for compatibility checks and
interpretation limits.

Custom [read/write experiments](write-workloads.md) support setup, reset, and
declared state reuse. [Repeated experiments](repeated-experiments.md) add warm-up
and measurement per repetition, rotating endpoint order, aggregate variation,
and an explicit capacity pass rule. [Named profiles](experiment-profiles.md), the
[built-in balance workload](managed-write-workload.md), and available
[Supabase metrics](supabase-metrics.md) also work. Additional backend telemetry
and a local PostgreSQL/PgBouncer reference environment remain roadmap work.
