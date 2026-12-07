# Run custom SQL workloads

Set `workload: custom-sql` and `sql_file: query.sql` in a version-1 benchmark
scenario. SQL paths resolve relative to the YAML file, regardless of the working
directory. Start with `examples/postgres/custom.yaml` and replace its SQL with
queries against your application tables:

```sh
gengo bench run --scenario examples/postgres/custom.yaml \
  --env-file .env --output data/custom-run-001
```

The existing [benchmark controls and measurements](postgres-benchmarking.md)
apply, including concurrency levels, warm-up, duration, thresholds, cancellation,
and saved results. Scripts use pgbench syntax, including seeded variables such
as `\set id random(1, 1000)` and multiple SQL statements. One iteration executes
the entire script.

## Read-only transaction contract

By default, Gengo wraps each iteration in `BEGIN READ ONLY` and `COMMIT`. Reported latency
includes that transaction and all statements. Ordinary persistent writes fail.
Do not include transaction control, change read-only settings, or use pgbench
shell commands. Scripts are trusted code; the wrapper is not a sandbox for
untrusted SQL. Use a database role limited to reads when restrictions must hold
independently of the script. For writes and setup/reset scripts, see
[read/write experiments](write-workloads.md).

Custom SQL requires neither `dataset` nor `schema`. Qualify table names, such as
`public.orders`, in the SQL. The `schema` field does not set a search path or
substitute identifiers. If supplied, `dataset` must satisfy the existing completed
e-commerce manifest checks. It provides the pgbench variable `:customer_count`
and records dataset identity. The custom preflight checks connectivity and server
version only; it does not validate customer ranges, application tables, or
application data identity. Without a dataset, operators must verify equivalent
starting data themselves.

## Weighted SQL mixes

Instead of one `sql_file`, a custom workload can mix 2 to 16 weighted actions:

```yaml
workload: custom-sql
sql_mix:
  - file: point-lookup.sql
    weight: 7
  - file: range-scan.sql
    weight: 3
```

Weights are positive relative shares and need not sum to 100. Each iteration
draws one action, wraps it in its own read-only (or read-write) transaction, and
executes it. Every action file is snapshotted when the scenario loads. The
generated `workload.sql` records the exact selection thresholds, so its SHA-256
covers the mix. Weights too small to reach one part per million, duplicate files,
and combining `sql_file` with `sql_mix` are rejected.

## Saved workload identity

SQL files must be nonempty regular files of at most 1 MiB without NUL bytes.
Gengo snapshots the file when loading the scenario. Later edits cannot alter
that run. The output directory retains the exact wrapped script as `workload.sql`
and its SHA-256 as `workload_sha256` in `result.json`. Keep secrets out of SQL,
since the script is retained verbatim.

Use `gengo bench compare BASELINE_JSON CANDIDATE_JSON` for offline comparisons.
Workload kind and script hash must match, along with the existing compatibility
settings, access mode, state policy, and setup/reset hashes. Changing SQL,
comments, or whitespace changes the hash and rejects the
comparison. Moving identical SQL to another path is allowed. Original source
files need not exist when comparing. Runs without dataset metadata can only
compare with other runs without it. Hashes detect workload differences; they do
not authenticate result files.

SQL errors preserve diagnostics and mark the phase as errored. Subsequent load
levels still run. These results cannot be compared as completed measurements.

## Verify against PostgreSQL

The opt-in CLI test runs three custom sweeps, verifies transaction read-only
status, warm-up, measured iterations, saved hashes and tested capacity, compares
identical SQL, and rejects changed SQL:

```powershell
$env:GENGO_POSTGRES_TEST_ENV_FILE = (Resolve-Path .env).Path
$env:GENGO_POSTGRES_TEST_TARGETS = 'direct, shared, dedicated'
go test ./tests -run '^TestCustomSQLLive$' -count=1 -v
go test ./tests -run '^TestCustomSQLFailuresLive$' -count=1 -v
```

The target list defaults to `direct`. Unit tests also cover invalid files,
optional dataset metadata, seeded pgbench variables, and source edits after
scenario loading.

On 22 November 2026, live CLI verification passed all 18 measured steps and
their warm-ups across direct, shared Supavisor, and dedicated PgBouncer targets.
Offline CLI comparisons accepted identical scripts and rejected a changed script.
Separate live checks passed table reads, rejected persistent writes with the
expected read-only transaction error, and preserved SQL errors while continuing
the sweep. Build, vet, and the full Windows test suite passed with
`GENGO_TEST_SIZE_GB=0.00001` for the eight generation cases. These short runs
verify functionality, not database capacity or endpoint performance.
