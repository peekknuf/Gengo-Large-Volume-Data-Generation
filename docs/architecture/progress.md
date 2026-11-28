# Architecture governance progress

Started 28 November 2026 from `8756b8c` in the isolated
`refactor/architecture-governance` worktree. The original checkout's local changes
are outside this work.

## Completion gate

Each batch must remove a demonstrated ownership or duplication problem, migrate
all callers, preserve observable behavior, pass independent review and routine
live verification, and commit without legacy aliases. The overall program remains
open while high-value work in the task pool is unverified.

## Workflow

1. Trace current source, callers, tests, product decisions, and history.
2. Record ownership, alternatives, compatibility constraints, and a bounded scope.
3. Capture a baseline and implement the complete migration.
4. Review the diff independently, repair accepted findings, and verify the CLI.
5. Record evidence and commit before selecting another batch.

## Baseline

The starting tree has 78 tracked Go files and 8,566 production Go lines, excluding
hidden verification helpers. Counts come from `rg --files -g '*.go'` and line sums
over files without the `_test.go` suffix. Source exploration covered generation,
serialization, imports, experiments, comparisons, PostgreSQL execution, metrics,
configuration, and tooling. See [ownership map](ownership.md).

Routine verification passed before changes. The evidence directory is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-653957781`.
Its summary records database verification, managed writes, and verified cleanup.
The cleanup query returns zero schemas; the temporary binary is absent.
Full profiles, required telemetry, endpoint comparisons, and larger datasets were
not requested for this refactoring baseline.

## Batches

| Batch | Scope | Status |
| --- | --- | --- |
| 1 | Dataset contract ownership and canonical identity hashing, with dependency and historical compatibility checks | Contract/output checks passed; independently reviewed; live commit gate pending |

## Prioritized task pool

| Priority | Task | Evidence and next gate | Status |
| --- | --- | --- | --- |
| 1 | Separate dataset contracts from generation orchestration | Benchmark imports core only for manifest types; three production hash implementations | Batch 1 |
| 2 | Give resolved row plans consistent ownership | Financial and medical row-plan structs live in simulation; core owns the other two. Trace fact callers before choosing a package | Investigate |
| 3 | Consolidate environment precedence and target metadata | PostgreSQL client and metrics independently load dotenv then process values and map target names | Investigate; preserve redaction and telemetry isolation |
| 4 | Share scalar scenario rules across input and saved-result boundaries | Durations and thresholds are repeated; keep distinct completeness and compatibility policies | Investigate |
| 5 | Reduce repeated phase recording | Workload, setup/reset, and balance observations repeat timing and log plumbing; cleanup needs a fresh context | Investigate; require lifecycle audit tests |
| 6 | Consolidate table-name metadata | Identity construction and writers repeat logical names; optimized encoders remain intentional | Investigate; historical output proof required |
| 7 | Review retail writer lifecycle reuse | Three active channel writers share mechanics but have different row semantics | Investigate; failure and cross-format proof required |
| 8 | Resolve generation cancellation and process budgets | Existing product backlog; changes affect execution contracts and allocation policy | Pending product/architecture confirmation |
| 9 | Normalize scenario state or replace runner orchestration | Broad redesign risks saved-result defaults, checkpoint timing, continuation, and cleanup | Pending architecture confirmation |

No new runner framework, status transition framework, generic validation modes,
or format unification is approved by this inventory. New abstractions need a
demonstrated reduction in caller knowledge.

## Records and rerunnable checks

- [Decision trail](decisions.tsv).
- [Dataset boundary decision](adr-001-dataset-contract.md).
- `go test ./internal/architecture -v` checks dependency direction and prints the internal package graph.
- `python scripts/check_generation_compatibility.py BEFORE_BINARY AFTER_BINARY` compares all eight model/format pairs and retains evidence in a new temporary directory.
- Routine verification and the tracked pre-commit hook remain authoritative for live checks.

## Batch 1 evidence

Literal identity tests passed against the original core implementation before
migration. The new dataset contract tests pass, including nil/empty counts and
the captured pre-change manifest. Architecture tests pass. Fault probes proved
that direct benchmark-to-core imports and indirect generation dependencies fail
the expected checks. Probe evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-architecture-probes-9004nfxd/rejections.log`.

The baseline and candidate CLI binaries produced 90 byte-identical data files
across all eight model/format pairs, with matching identities and manifest file
metadata. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-compatibility-nm0y4lk0/summary.json`.
An independent gpt-6-astra reviewer found no actionable issues and independently
rehashed all retained data files. The comment review retained the ID contract
comment. Its proposed module-docstring deletion was rejected because argparse
uses that text as the compatibility tool's help description.

The tracked hook must pass full tests, vet, build, and direct-endpoint CLI
verification before this batch can be committed. Linux and race execution remain
unverified.
