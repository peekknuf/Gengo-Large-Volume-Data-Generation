# Run the built-in customer balance workload

`customer-balance` reads one imported customer and increments a synthetic balance
in one committed read/write transaction. Gengo creates and restores the balance
data. The preset does not update imported e-commerce rows.

Start with [the example scenario](../examples/postgres/customer-balance.yaml).
Set `dataset` to a completed e-commerce dataset and `schema` to its imported
PostgreSQL schema, then run:

```sh
gengo bench run --scenario examples/postgres/customer-balance.yaml \
  --env-file .env --output data/balance-run-001
```

No workload, setup, or reset SQL files are required or accepted. Effective access
is `read-write` and the starting-state policy is `managed-reset-per-phase`.
Explicit matching access/policy values are accepted; conflicting values fail
validation. Seed, profiles, repetitions, endpoint ordering, protocols, connection
modes, arrival rates, and thresholds use the existing benchmark controls.

## Work and state ownership

Each iteration chooses a customer key with pgbench's seeded uniform selection,
reads the customer's fields, increments that key's balance by one, and commits.
The balance table has the same customer IDs as the imported dataset, with a
primary key and a zero starting balance. Concurrent increments use PostgreSQL's
atomic `balance = balance + 1` update. TPS describes these complete read/write
transactions, including commit; it is not comparable to lookup-only operations.

Every run and endpoint receives its own randomly named `gengo_rw_` schema, even
when endpoint labels reach the same database. Setup creates the schema, an
ownership marker, and the balance table in one transaction. It refuses an
existing namespace. The role needs permission to create schemas and tables.
Dataset preflight checks the imported customer key range before setup.

For each sample, Gengo:

1. Truncates and reseeds balances to zero before warm-up, when enabled.
2. Runs warm-up and observes the committed balance sum.
3. Truncates and reseeds balances to zero before measurement.
4. Runs measured traffic and requires the committed balance sum to equal the
   recorded successful iteration count.
5. Truncates and reseeds balances to zero after the step.

Reset checks the row count and zero balances and runs `ANALYZE`. Reset and
observation timings are separate from traffic measurements. Logical starting
values are restored; cache contents and physical database state can differ.
Reseeding costs scale with the customer count and are retained in lifecycle logs.

After traffic ends, including setup/reset errors, workload errors, threshold
failures, and cancellation, Gengo attempts final cleanup with a fresh 30-second
context per allocated endpoint. Cancellation remains a canceled result even when
cleanup succeeds. Cleanup errors also fail the command and retain diagnostics.
The original execution failure remains in the returned error.

Cleanup accepts an absent schema. For an existing schema it verifies the exact
ownership marker, drops the known balance and ownership tables, and drops the
schema with `RESTRICT`. It checks schema absence in the same transaction.
An ownership mismatch or unexpected object causes rollback and a reported cleanup
failure. Cleanup never uses `CASCADE`.

Hard process termination or an unavailable database can prevent cleanup. The
saved target allocation and exact `managed-TARGET/cleanup.sql` identify the owned
state for recovery. Inspect and run that retained SQL with the same credential
source, then verify the exact namespace is absent. No global orphan deletion is
performed. Custom SQL retains its [existing cancellation policy](write-workloads.md).

## Inspect and compare evidence

The result directory contains:

- `workload.template.sql`, the canonical workload with a schema placeholder.
- `managed-TARGET/workload.sql`, `setup.sql`, `reset.sql`, and `cleanup.sql`, the
  exact rendered scripts for each endpoint.
- `managed_state.template_sha256`, identifying all four canonical scripts.
- `managed_state.targets`, with allocated schemas, rendered script hashes, and
  final cleanup phases.
- Existing per-target setup and per-step reset phases.
- `managed_warmup` and `managed_measurement` observations with row counts, balance
  sums, separate timings, and retained SQL/output.

This preset starts at workload version 1. Canonical hashes include the source
schema and declared customer count but exclude random scratch schema names.
Rendered hashes identify the exact executed scripts. Changed SQL requires a
workload version and compatibility review. Custom SQL hash semantics are unchanged.

Use `gengo bench compare BASELINE/result.json CANDIDATE/result.json` normally.
Comparisons require the same dataset, preset identity, and resolved controls,
complete setup/reset/cleanup phases, and matching committed write accounting.
Random scratch allocations may differ. Missing cleanup, edited observations, or
unrecognized canonical/rendered identities are rejected. Existing lookup and
custom-SQL version-1 results remain supported. Result version 1 gains optional
managed evidence fields; older Gengo readers do not understand the new workload.

## Design rationale

Three design candidates converged on isolated synthetic write state. The selected
design keeps the existing `Plan` and custom lifecycle contracts, puts preset SQL,
allocation, and evidence validation in `internal/benchmark/managed.go`, and leaves
scheduling in `run.go`. It adds one private preset description rather than a
general workload registry or state-controller interface.

The cross-review selected the ownership-marker and `RESTRICT` cleanup design,
with committed-write observations adapted from the accounting-heavy alternative.
Updating imported rows would require restoring snapshots in the presence of
external writes and triggers. A shared balance table would require coordinating
overlapping runs. A general controller and identity migration would expand this
bounded preset into a rewrite. Separate endpoint schemas cost extra setup and
storage in exchange for independent mutable data and direct recovery evidence.

## Verification

Routine `verify-gengo` runs two prepared-protocol experiments and compares them,
checks imported customer fingerprints, and independently verifies scratch schema
absence. Require `managed_writes_verified: true` in its final summary.

For live direct-endpoint overlap, cancellation, ownership, transactional cleanup
refusal, repeat cleanup, and unwritable cleanup evidence checks:

```powershell
$env:GENGO_POSTGRES_TEST_ENV_FILE = (Resolve-Path .env).Path
go test ./internal/benchmark -run '^TestManagedWritesLive$' -count=1 -v
Remove-Item Env:GENGO_POSTGRES_TEST_ENV_FILE
```

These checks passed on 28 November 2026. An explicit helper run with
`-targets direct,shared,dedicated` also passed all 12 measured managed steps and
comparison checks, with six distinct scratch schemas verified absent. These
tiny runs establish behavior, not production capacity. Process-fixture tests
cover setup/reset/workload failures, cleanup errors, canceled phases, edited
observations and identities, and comparison of complete threshold-failed runs.
