# Architecture and state ownership

The intended architecture keeps product policy in the module that understands it.
Generation and experiments share persisted dataset contracts; neither subsystem
needs the other's implementation. PostgreSQL client execution is the external
process and credential boundary. Existing package names remain where moving them
would add coordination without removing complexity.

## Dependency direction

```mermaid
flowchart TD
    CLI[Cobra commands] --> Core[core: row planning, generation, import scripts]
    CLI --> Benchmark[benchmark: scenarios, execution, results, comparisons]
    CLI --> Postgres[postgres: credentials and client processes]
    Core --> Dataset[dataset: persisted manifest and identity]
    Benchmark --> Dataset
    Benchmark --> Postgres
    Benchmark --> Environment[environment: dotenv and process snapshots]
    Postgres --> Environment
    Core --> Simulation[simulation per model]
    Core --> Schema[schema: PostgreSQL mapping]
    Core --> Formats[formats: shared encoders]
    Core --> Generation[generation: streams, partitions, inventory]
    Simulation --> Generation
    Simulation --> Formats
    Simulation --> Models[models per domain]
    Formats --> Models
    Schema --> Models
```

`internal/architecture/dependencies_test.go` records the permitted internal edges
and reports the actual graph. Go rejects compiled package cycles. The source
check covers production files across platform build tags, and the compiled
benchmark closure check rejects generation and Arrow dependencies. Tests may
cross boundaries to assert end-to-end contracts.

Core's input, sizing, validation, and row-count files also reject simulation
imports. Those files own plans; orchestration is the caller of simulation.

## Modules and state

| Owner | Responsibility and public contract | State and lifetime |
| --- | --- | --- |
| Root command files | Cobra factories, flags, interactive generation entry, cancellation for PostgreSQL commands, terminal output | Each root and subcommand owns local option variables; no generation option singleton |
| core input/sizing/validation/row_counts | Own all four model plans; pure ResolveRowPlan and shared scalar parsing; size, overrides, prerequisites | Resolved row plan per run; no terminal or database state |
| core orchestration/run | `GenerateRun`, dependency ordering, staged publication, observed counts, identity construction | Resident dimensions and staging directory per run; fresh inventory replaces any supplied inventory |
| dataset | `Identity`, `Manifest`, `OutputFile`, version constants, `Identity.ID` | Plain persisted values; no defaults, I/O, generation, or validation policy |
| generation | `Config`, streams, stable `Partitions`, `Inventory` | Table-owned random streams; bounded fact workers; locked completed-writer records per run |
| simulation per model | Dimension values, correlations, fact row construction and optimized streaming | Table-local faker and random state; financial price sequence per company; fact partition buffers |
| models per domain | Row field types and serialization tags | Values only |
| formats | Generic CSV/Parquet encoding and shared typed Arrow lifecycle | Writer and Arrow buffers per file; no business planning |
| schema | `ECommerce` PostgreSQL column/key mapping derived from model structs | Fresh metadata per call; explicit CSV timestamp override |
| core import planner | `WriteCSVLoadPlan`, manifest/file/header/count checks, staged psql script publication | Read-only dataset inspection; new script destination |
| benchmark scenario/profiles | Strict YAML, defaults for omitted fields, SQL snapshots, executable `Plan` | Resolved scenario and immutable script text per plan |
| benchmark run/state/managed | `Run`, scheduling, setup/reset policy, scratch ownership proof and cleanup | Result and clients per experiment; managed schema per target; final cleanup uses a fresh bounded context |
| benchmark metrics/repetitions | Client log reconciliation, thresholds, aggregates, capacity | Individual steps are authoritative; aggregates and capacity are derived |
| benchmark comparison | `ReadResult`, `Compare`, integrity checks and compatibility policy | Offline saved values only; no database access |
| benchmark telemetry | Optional project-wide Supabase metric snapshots | One collector per experiment; one-minute sampling; availability never affects capacity |
| postgres | `TargetURLVariable`, `NewClient`, `Run`, `RunPgbench`, redacted process output | Environment settings snapshot, extracted credentials, subprocesses bounded by contexts |
| environment | `Load`, uppercase keys and process-over-dotenv precedence, sanitized parse failure | New mutable settings map per call; no changes to process environment |
| generation_input.go | Borrowed-stream CLI prompt sequencing, count presentation, output directory input | One adapter call per generation command; no global stdin/stdout access |
| utils | Terminal logo and count formatting | No domain or run state |
| cmd/profile | Deliberate fixed 10 GiB profiling entry | Profiling file and generation run |
| verification helpers/tests | Real CLI smoke, independent database audits, cleanup, full model/format tests | New evidence directory/schema per live helper run; Go build cache is tool-owned |

## Contracts and deliberate parallel implementations

Dataset identity includes schema/algorithm versions, model, seed, reference date,
partition size, and resolved counts. It excludes format, worker count, and timings.
Struct order, JSON escaping, sorted map encoding, and nil counts affect the hash.
Dataset schema, algorithm, manifest, scenario, result, workload, and profile
versions protect different compatibility contracts.

Generic writers serve dimensions and financial/medical facts. Direct ecommerce
and retail encoders avoid reflection and large intermediate row collections on
active hot paths. Ecommerce CSV timestamps use Unix seconds and an explicit
header override; Parquet timestamps use microseconds. Removing these distinctions
would change behavior or memory use. Shared writer lifecycle already lives in
`WriteCSVFile`, `WriteOwnedCSV`, and `WriteTypedParquet`, with private Parquet
batch handling shared across generic and typed writers.

`WriteCSVFile` owns generic path creation and its 1 MiB default. `WriteOwnedCSV`
owns final flushing and closing of acquired CSV streams. Retail opens its files
for its existing diagnostics and passes its unchanged 64 MiB buffer policy;
periodic flushing and row/cancellation semantics remain with each channel.

Generic and typed ecommerce Parquet schemas use one model-tag mapper in
`formats/parquet.go`. Generic fields remain nullable and typed fields remain
required. Optimized append loops remain separate; their position/type contracts
are checked by reading actual Parquet files.

Manifest validation differs intentionally. Import planning requires ecommerce CSV,
exact schema tables, real regular files, matching sizes/headers, and reconciled
rows. It checks a nonempty dataset ID without rehashing. Benchmark loading requires
a completed ecommerce identity with positive customers and verifies its hash, but
does not inspect CSV files. Saved comparisons add artifact integrity, complete
samples, and measurement consistency. These are separate trust boundaries.

Load models, persistent/reconnect/burst connections, SQL protocols, and reset/reuse
state policies encode different measurement semantics. Their implementations must
remain distinct where they have distinct contracts. Managed SQL templates and
custom SQL snapshots have persisted hashes; equivalent SQL formatting can still
break saved-result compatibility.

## Cross-cutting inventory

`formats.WriteTypedParquet` owns typed Parquet creation and cleanup. Ecommerce
and retail callbacks borrow the record builder and bound batch function; schemas,
row production, 65,536-row batching, and inventory registration stay with their
callers. The private batch writer is shared with generic Parquet, whose
dictionary-enabled construction remains distinct. Architecture checks prohibit
resource cleanup in the five typed producers and construction outside the two
formats writer files.

Financial price invariants are checked through `GenerateDailyStockPrices` CSV
output. The unused in-memory generation traversal has been removed; `priceSeries`
remains the shared price algorithm used by the production writer. Core tests
also check continuity across file boundaries in CSV and Parquet.

| Area | Current mechanism and constraint |
| --- | --- |
| UI/design system | Terminal CLI only; Cobra, direct formatting, and lipgloss logo. No web UI or component system |
| Configuration | CLI resolves generation defaults once; scenario profiles fill omitted YAML fields; environment owns dotenv/process precedence for PostgreSQL and telemetry snapshots |
| Storage/cache | CSV/Parquet, JSON manifests/results, YAML scenarios, SQL snapshots. No application cache or ORM |
| Errors/retries | Explicit error returns, context-bound external processes, step-level continuation, lifecycle failure abort, atomic result checkpoints. No generic retry subsystem |
| Observability | Terminal progress, retained redacted process logs, per-phase UTC times and client metrics, optional checksummed Prometheus files |
| Authentication/permissions | PostgreSQL/libpq environment and dotenv credentials; optional metrics key. No application identities or user authorization layer |
| Concurrency | Stable logical generation partitions; inventory mutex; retail channels can each consume their own worker limit; telemetry collector runs alongside experiment execution |
| Toolchain | Go 1.25+, Arrow, gofakeit, Cobra, yaml.v3, godotenv; psql and pgbench 17+ for live workloads |
| Verification | Full correctness tests, normal CLI tests, tiny direct-endpoint live hook, optional larger experiments; GitHub Actions CI paused, Linux/race checks require explicit runs |

## History and limits of evidence

`933a902` introduced reproducible runs and their persisted identity. `e6338bc`
removed inactive generator/writer frameworks. Benchmark scenarios, offline
comparison, SQL lifecycle, load/connection variants, repetitions, telemetry,
profiles, and managed writes arrived in separate increments ending at `8756b8c`.
The dependency on core types followed that history; no documented requirement
requires benchmarks to depend on generation implementation.

This map uses repository source, tests, product direction, and Git history.
External issue trackers, chat, production telemetry history, and CI execution
results were not consulted. Future product abstractions remain deferred until
there is a working caller.
