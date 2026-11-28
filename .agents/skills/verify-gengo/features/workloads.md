# Run controlled PostgreSQL workloads

Run versioned scenarios against direct and pooled connections, observe saved
measurements, and verify write/reset effects independently in the database.

## Sub-features

- `bench-lookup`: built-in customer lookup, repetitions, and rotating endpoints.
- `bench-custom`: scenario-relative custom SQL and lifecycle snapshots/hashes.
- `bench-write`: reset-per-phase writes, warm-up isolation, reuse, and rollback.
- `bench-managed-write`: built-in balance transactions, owned state, committed
  write observations, and automatic final cleanup.
- `bench-load`: concurrency and Poisson arrival-rate controls.
- `bench-connect`: persistent, reconnect, burst, and simple/extended/prepared protocols.
- `bench-metrics`: optional project-wide Supabase Metrics API snapshots.
- `bench-profiles`: quick/thorough defaults, explicit overrides, saved identities.

## How to get to it (user POV)

Run `gengo bench run --scenario scenario.yaml --env-file .env --output results`.
Scenarios are versioned YAML. Custom workloads use separate SQL files; built-in
presets generate their SQL.

## Driving it with verify-gengo

Preconditions: Go/psql/pgbench, direct credentials, and credentials for requested poolers.

- For routine checks, run `go run ./.agents/skills/verify-gengo/scripts -env-file .env`.
  This uses direct only and a three-customer fixture. Select
  `-targets direct,shared,dedicated` explicitly for pooler or endpoint coverage.
- Add `-profiles` to execute both named profiles without overrides on a seeded
  1,000-customer fixture. Inspect `profile-quick/result.json` and
  `profile-thorough/result.json` for 9 and 36 samples respectively with three
  targets. Thorough must rotate endpoint order across three repetitions. This
  takes about 12 minutes beyond the short smoke check.
- Add `-require-metrics` with `SUPABASE_API_KEY` configured to require successful
  snapshots and verify file checksums. Inspect `metrics/result.json` and its
  `.prom` files for at least two scrapes during the added 65-second read-only run.
- Inspect `lookup.yaml`, `baseline/result.json`, and `candidate/result.json`.
  Each experiment has two repetitions per endpoint, one client, simple protocol,
  and rotating endpoint order. Require completed measurements and zero failures.
- Inspect `burst.yaml` and `burst/result.json`. Prepared-protocol bursts execute
  exactly one iteration per client on each target.
- Inspect `write.yaml`, lifecycle SQL snapshots, and `write/result.json`.
  The extended-protocol write runs five requested arrivals per second with one
  client, one second of warm-up, and two seconds of measurement per endpoint.
- Read `write-audit.sql/log` and `write-restored.log`. The audit stores the counter
  before warm-up, after warm-up, and after measurement. Warm-up must write rows;
  measured writes must match the saved successful iterations. The final counter
  must be zero. Warm-up phases record status and time, not iteration metrics.
- Inspect `managed.yaml`, `managed-baseline/result.json`, and
  `managed-candidate/result.json`. Prepared-protocol balance runs use one client,
  two repetitions, 1s warm-up, and 1s measurement. Observed measured balance sums
  must match successful iterations. Each target/run must have a distinct owned
  schema, successful cleanup, and an independently observed zero namespace count.
  Require matching `managed-source-before.log` and `managed-source-after.log`,
  a successful `managed-comparison.json`, and `managed_writes_verified: true`.
- For direct overlap, cancellation, ownership refusal, idempotent cleanup, and
  cleanup with unwritable evidence, set `GENGO_POSTGRES_TEST_ENV_FILE` and run
  `go test ./internal/benchmark -run '^TestManagedWritesLive$' -count=1 -v`.
- For the wider existing live matrix, set `GENGO_POSTGRES_TEST_ENV_FILE` to an
  absolute dotenv path and `GENGO_POSTGRES_TEST_TARGETS=direct,shared,dedicated`,
  then run `go test ./tests -run 'Live$' -count=1 -v -timeout=20m`.
  Retain the transcript. This additionally exercises overload/threshold failures,
  reconnect, all protocols, declared reuse, SQL errors, repetitions, and rollback.
  A skipped test does not count as verified. Unset the opt-in variables afterward.

## Gotchas

- The short helper is a functional smoke check, with generous latency thresholds.
  It is not a capacity result or exhaustive load/protocol matrix.
- Threshold failures can save a completed experiment while returning a nonzero
  command status. The smoke helper requires every selected step to pass.
- Bursts require zero warm-up. Arrival-rate latency includes scheduling delay.
- Cancellation and abrupt termination need separate verification when relevant;
  they are not established by a normal successful run.
