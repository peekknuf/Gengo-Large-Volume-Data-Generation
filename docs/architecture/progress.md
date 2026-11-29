# Architecture governance progress

Started 28 November 2026 from `8756b8c` in the isolated
`refactor/architecture-governance` worktree. The original checkout's local changes
are outside this work.

## Completion gate

Each batch must remove a demonstrated ownership or duplication problem, migrate
all callers, preserve observable behavior, pass independent review and routine
live verification, and commit without legacy aliases. This run closes after reviewed high-value changes that preserve current contracts
are committed. Items requiring new product or architectural decisions remain in
the task pool with their next gate.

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
| 1 | Dataset contract ownership and canonical identity hashing, with dependency and historical compatibility checks | Committed as `cff7b66`; live hook passed |
| 2 | Core-owned row plans and direct scalar fact APIs | Committed as `c221158`; live hook passed |
| 3 | Canonical dotenv/process settings loader | Committed as `69de038`; live hook passed |
| 4 | Canonical PostgreSQL target lookup across clients and experiments | Committed as `2628416`; live hook passed |
| 5 | Model-derived schemas for typed ecommerce Parquet writers | Committed as `c783094`; live hook passed |
| 6 | Common duration and base-threshold rules at both artifact boundaries | Committed as `bc9b17f`; live hook passed |
| 7 | Command-local generation state and root factories | Committed as `61aaf77`; live hook passed |
| 8 | One canonical generation entry point | Committed as `5221c35`; live hook passed |
| 9 | Canonical buffered CSV resource lifetime | Committed as `6e6f9fd`; live hook passed |
| 10 | Pure row planning with CLI-owned prompt/display | Committed as `05c1b2e`; live hook passed |
| 11 | Price invariants through the production writer; delete test-only generator | Committed as `45588e2`; live hook passed |
| 12 | Remove unreachable sizing repairs | Committed as `f3faebe`; live hook passed |
| 13 | Canonical typed Parquet resource lifetime | Committed as `22ab761`; live hook passed |

## Prioritized task pool

| Priority | Task | Evidence and next gate | Status |
| --- | --- | --- | --- |
| 1 | Dataset contract ownership and hashing | Removed benchmark's type-only core dependency and all three hash copies | Complete, `cff7b66` |
| 2 | Resolved row-plan ownership | Core owns all four plans; simulation consumes only fact counts | Complete, `c221158` |
| 3 | Environment precedence and PostgreSQL targets | One loader and one target lookup; all consumers migrated | Complete, `69de038`, `2628416` |
| 4 | Common scalar scenario rules | Both boundaries use the same predicates with existing diagnostics | Complete, `bc9b17f` |
| 5 | Command-local options | Two command trees have independent generation flag state | Complete, `61aaf77` |
| 6 | Canonical generation entry | Profiler/tests migrated; policy-free wrapper removed | Complete, `5221c35` |
| 7 | Ecommerce Parquet field mapping | Generic/typed schemas share model-derived mapping; writer policies remain distinct | Complete, `c783094` |
| 8 | Phase recording | Context choice, log permissions, parsing, and cancellation cleanup differ. A timestamp-only wrapper adds another place to trace three explicit lines | Assessed; retain explicit functions |
| 9 | Logical-table registry | Current naming is a persisted cross-model contract. A registry needs a concrete schema/identity migration design and historical fixtures | Pending architecture confirmation |
| 10 | Retail CSV lifecycle reuse | Focused three-candidate design preserves creation policies and 64 MiB buffers while sharing terminal flush/close ownership | Complete, `6e6f9fd`; row encoders retained |
| 11 | Generation cancellation and process budgets | Existing product backlog; affects execution contracts and allocation policy | Pending product/architecture confirmation |
| 12 | Resolved scenario state or runner replacement | Changes defaults, checkpoints, continuation, reset placement, and fresh-context cleanup | Pending architecture confirmation |
| 13 | Standalone simulation input contract | Core guards current callers. Medical direct calls retain existing unchecked negative/empty-dimension behavior | Pending a separate API-contract decision; no new behavior introduced |
| 14 | Pure generation input boundary | Terminal interaction moved to CLI; shared raw-input rules and pure planning remain in core | Complete, `05c1b2e` |
| 15 | Test-only financial generation path | Price invariants now inspect production CSV rows; unused traversal removed | Complete, `45588e2` |
| 16 | Unreachable sizing fallbacks | Exact plans pinned for subnormal, tiny, and ordinary budgets; clamps already own minimums | Complete, `f3faebe` |
| 17 | Typed Parquet resource lifetime | Five callers migrated to one scoped operation; one private batch implementation remains shared with generic output | Complete, `22ab761` |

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

The tracked hook passed full tests, vet, build, and direct-endpoint CLI
verification for commit `cff7b66`. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-199415184/summary.json`.
Cleanup returned zero schemas and the private binary is absent. Linux and race
execution remain unverified.

## Batch 2 evidence

All four row-plan structs now live in core. Financial and medical fact APIs
consume scalar counts, matching existing ecommerce and retail calls. Input, sizing,
and validation no longer import simulation. The old types and financial wrapper
are removed. See [row-plan decision](adr-002-row-plan-ownership.md).

Core and financial tests, architecture checks, and before/after CLI comparison
passed. All 90 data files and all eight identities match. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-compatibility-pmxk2he_/summary.json`.

Preflight review found an existing direct-call validation gap in medical facts.
Negative appointment counts can return success, and positive counts with empty
dimensions can panic. Normal core/CLI validation prevents these inputs. This is
a tracked follow-up for the internal API, not a behavior change in batch 2.

Independent gpt-6-astra review found no actionable batch-2 findings and rehashed
all 90 file pairs. A deliberately injected simulation import in core sizing was
rejected by the new source rule. Evidence is `C:/Users/peekk/AppData/Local/Temp/gengo-row-plan-probe-3kklvv46/rejection.log`.

The batch-2 live hook passed full tests, vet, build, import/workloads/comparison,
and managed writes for commit `c221158`. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-2776342242/summary.json`.
Cleanup is verified and the private binary is absent.

## Batch 3 evidence

The shared environment loader preserves current precedence and fresh-map
semantics. Both callers migrated; the metrics-specific loader is removed.
See [environment decision](adr-003-environment-settings.md). Environment,
PostgreSQL, complete benchmark, and architecture tests passed. A fault probe
proved the dotenv ownership check rejects decoding in a consumer. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-environment-probe-znz7hory/rejection.log`.
Baseline live results record available metrics snapshots. Batch-3 live verification
will inspect that availability again without changing collection requirements.

Independent gpt-6-astra review reran the environment, PostgreSQL, benchmark, and
architecture tests with no actionable findings. Its optional isolation-test
suggestion was applied: two live maps are now mutated in both directions.

Batch 3 committed as `69de038` after the live hook passed. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-3230688645/summary.json`.
The saved baseline reports available telemetry; its initial Prometheus snapshot
exists and matches its recorded SHA-256. Cleanup returns zero schemas and the
private binary is absent. This verifies initial collection, not periodic scraping.

## Batch 4 evidence

All four production target consumers use the PostgreSQL-owned lookup. The
verification-helper and import-operation subsets remain distinct policies.
See [target decision](adr-004-postgres-targets.md). Architecture, PostgreSQL,
and complete benchmark tests passed before the two added boundary cases.
A duplicate target-variable fault probe was rejected. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-target-probe-_66scmyx/rejection.log`.

Independent gpt-6-astra review reran all PostgreSQL, benchmark, and architecture
tests, including the new target cases, with no actionable findings. Its test
limitation prompted a stronger unsupported-target fixture: preflight, capacity,
and step names now agree on the unknown target, and the test requires the
unsupported-target diagnostic rather than accepting a later metadata error.

Batch 4 committed as `2628416` after the live hook passed. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-3187415358/summary.json`.
Cleanup is verified and the private binary is absent.

## Batch 5 evidence

An independent source preflight confirmed the typed and generic ecommerce Arrow
schemas differ only in nullability. The new actual-file contract test passed
against the old literals, then passed after mapper reuse. Existing format, core,
and architecture tests passed. See [schema decision](adr-005-arrow-schema-mapping.md).

The original `8756b8c` CLI and batch-5 candidate produce all 90 data files with
identical bytes; all eight identities and manifest file metadata match. Evidence
is `C:/Users/peekk/AppData/Local/Temp/gengo-compatibility-jxdce44b/summary.json`.
A duplicate-constructor probe was rejected by the AST rule. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-schema-probe-849xvbt7/rejection.log`.

Independent gpt-6-astra review confirmed the schema migration and rehashed all
90 file pairs. Its low-severity guard finding was fixed by resolving the Arrow
import alias before matching `NewSchema`. A follow-up probe accepted an unrelated
receiver method and rejected an aliased Arrow call. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-schema-alias-probe-0c_7pxan/checks.log`. No production correctness findings remain.

Batch 5 committed as `c783094` after the live hook passed. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-4061143174/summary.json`.
Cleanup is verified and the private binary is absent.

## Batch 6 evidence

The scalar contract table passed at both normal input/artifact boundaries before
and after replacing their duplicate predicates. Existing input and saved-result
diagnostics remain exact. See [scalar-rule decision](adr-006-scalar-scenario-rules.md).

## Residual rescan

Independent source rescan identified command-local generation flag state as the
next bounded batch. Existing benchmark/load/database command factories establish
the pattern. There are no repository callers of the exported root singleton.

The rescan retained retail row loops and identified the shared writer's 1 MiB
buffer versus retail's 64 MiB policy. A generic phase runner was rejected because
context choice, log permissions, parsing, checkpoints, and cancellation cleanup
remain different. Extracting only three timestamp/status lines would replace
explicit code with another call without removing caller knowledge. Logical-table
registry work changes a persisted cross-model contract and remains pending a
separate design decision.

Independent gpt-6-astra review reran complete benchmark and architecture tests
with no findings. The scalar table now also pins warm-up-first precedence when
both duration inputs are invalid and checks both raw strings at both boundaries.

Batch 6 committed as `bc9b17f` after the live hook passed. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-2589047954/summary.json`.
Cleanup is verified and the private binary is absent.

## Batch 7 evidence

Root and generation command factories now own all option bindings. The real
two-tree test passes. A deliberate shared-worker regression makes its second
command fail as expected; restoring local state passes. Probe evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-command-state-probe-jp0_5pbd/rejection.log`.
See [command-state decision](adr-007-command-state.md).

The original `8756b8c` binary and batch-7 candidate match six CLI help cases, all
90 data files, all eight dataset identities, and manifest file metadata. Evidence
is `C:/Users/peekk/AppData/Local/Temp/gengo-compatibility-jp_v2t5r/summary.json`.

Independent gpt-6-astra review found no batch-7 findings, reran the two-instance
test, and independently compared all six help pairs, 90 data-file pairs, and
eight identity/file-metadata pairs. No production or comment findings remain.

Batch 7 committed as `61aaf77` after the live hook passed. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-2104439554/summary.json`.
Cleanup is verified and the private binary is absent.

## Batch 8 evidence

The final deletion pass found a policy-free generation forwarder used only by
the profiling command and tests. Every caller migrated to `GenerateRun` and the
wrapper is removed. See [generation-entry decision](adr-008-generation-entry.md).
Core and architecture tests passed. The profiling command compiled; its fixed
10 GiB workload was not executed.

The batch-8 candidate matches original `8756b8c` across all six help cases, all
90 generated data files, eight identities, and manifest file metadata. Evidence
is `C:/Users/peekk/AppData/Local/Temp/gengo-compatibility-c_qwe3xe/summary.json`.
The original checkout still has only its pre-existing `.env.example` change and
untracked `verify_db.py`.

Independent gpt-6-astra review confirmed all seven caller mappings, found no
remaining code callers or compatibility requirement for the wrapper, and reran
core/architecture tests plus profiler compilation. No findings remain.

Batch 8 committed as `5221c35` after the live hook passed. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-1661347908/summary.json`.
The final baseline reports available telemetry; every recorded initial snapshot
exists and matches its SHA-256. Cleanup returns zero schemas and the private
binary is absent. A separate `go build ./...` also passed.

## Audit and continuation

All eight implementation batches are independently reviewed, committed, and
verified through the tracked live hook. The earlier stopping decision was a
prioritization judgment after the reviewed scan, not evidence that all useful
refactoring opportunities were exhausted. TSV row 51 is superseded by the audit
clarification below; its history remains append-only.

The gpt-5.6-terra trail audit checked rows 1-52, the ownership map and eight ADRs,
Git history/diffs, final live and compatibility artifacts, and selected parent
thread activity. It confirmed the eight-commit sequence, direct verification and
cleanup, initial metrics checksum evidence, and six help/90 data-file cases.
Its two flags were circular evidence for the stopping judgment and uncommitted
closure records. The judgment is now labeled explicitly, and these records are
being committed before further code changes.

The user renewed the continuation request after usage reset. The task pool is
reopened for focused investigation, starting with retail CSV resource ownership.
No new buffer policy or broad phase/runner framework is approved by this step.
Retail already joins flush and close errors; the question is canonical ownership,
not an assumed missing error check.

Linux and race execution remain unverified. Full profiles, larger datasets,
periodic required telemetry, and endpoint comparisons were outside the completed
batches. The normal CLI, direct imports/workloads/comparisons, managed-write
cleanup, initial available metrics, fixed-seed bytes, and help output were observed.

## Batch 9 continuation

Audit corrections committed as `74099fd` after the routine live hook passed.
Evidence is `C:/Users/peekk/AppData/Local/Temp/gengo-verify-1557278213/summary.json`.
This records the earlier stopping decision as judgment, not verified exhaustion.

Three design candidates and a separate cross-judge selected the owned-stream
shape. `WriteCSVFile` retains path creation, diagnostics, and 1 MiB buffering;
retail retains its creation diagnostics and 64 MiB policy. `WriteOwnedCSV` owns
final flush/close/error joining, with all four producers migrated. No RNG draws,
row loops, periodic flush points, or cancellation checks changed.
See [CSV ownership decision](adr-009-csv-resource-ownership.md).

All-channel creation/cancellation/inventory tests passed before migration.
Owned-resource tests cover success and each error stage, all errors together,
buffer sizes, and panic cleanup. A shard integration test proves close failure
prevents registration. Core, format, retail, and architecture tests pass.
Deliberate duplicate-buffer and missing-close mutations fail the expected gates.
Probe evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-csv-ownership-probes-1379albt`.

The pre-change binary was rebuilt from a clean detached `74099fd` checkout,
with `vcs.modified=false`. The candidate matches six help cases, all eight normal
generation cases, and an explicit retail flush-boundary case. All 110 files and
nine identities/file metadata match. Physical CSV parsing verifies 50,001 ordered
rows in each retail channel. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-compatibility-abx4qtyr/summary.json`.
This is an I/O correctness check, not a capacity or performance experiment.

Independent gpt-6-astra review found no batch-9 findings, confirmed unchanged
row/RNG/cancellation/periodic-flush code with a whitespace-insensitive diff, and
reran format, retail, and architecture tests. The ownership comment was retained
as an API contract. The live hook remains the commit gate.

Batch 9 committed as `6e6f9fd` after full tests/vet/build and the routine live CLI
hook passed. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-2932305415/summary.json`.
Cleanup is verified and the private binary is absent.

## Batch 10: planning and terminal separation

The generation input facade was core's only utils dependency. Three sketches and
a cross-judge selected shared scalar validators plus one pure `ResolveRowPlan`
returning canonical model/counts/format, and a CLI-owned borrowed-stream adapter.
There are no new wrapper types, partial RunPlan objects, modes, or registries.
The old `GetUserInput` API is removed and all callers migrated.
See [input-boundary decision](adr-010-generation-input.md).

A clean `6e6f9fd` binary captured 20 transcripts before implementation. The
candidate matches all stdout, stderr, exit codes, and absence of file writes.
Cases cover all summaries, aliases, interactive/blank/EOF input, early validation,
counts before directory input, overrides, and overflow. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-input-compatibility-mpwljjh5/summary.json`.

Pure planner, borrowed-stream adapter, core, and architecture tests pass. The
normal binary comparison retains all six help cases, 90 data files, identities,
and manifest file metadata. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-compatibility-m4hjt3qd/summary.json`.
Injected terminal I/O and core->utils imports fail the expected ownership checks.
Probe evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-planning-boundary-probes-8aehm80w`.

Independent gpt-6-astra review found no batch-10 findings, reran root/core/
architecture tests, checked all 20 saved transcript pairs and empty case
directories, and independently rehashed 90 data-file pairs. No code/comment
findings remain; the tracked live hook is the commit gate.

Batch 10 committed as `05c1b2e` after the live hook passed. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-2029081803/summary.json`.
The summary reports passed direct database and managed-write verification,
cleanup returns zero schemas, and the private binary is absent.

## Batch 11: financial production-output invariants

The in-memory `generateStockPricesForCompanies` helper has exactly one Go caller,
the price invariant test. That test now inspects actual production CSV rows,
including a 30,001-row sample matching the removed traversal's sample size.
It checks finite values and price bounds alongside the existing ID/count checks.
The shared `priceSeries` and production writer remain unchanged.
See [financial test decision](adr-011-financial-production-tests.md).

The stronger production-output test passed before deleting the helper. Financial,
core, and architecture tests pass afterward. Before/after logs and the baseline
test patch are retained in
`C:/Users/peekk/AppData/Local/Temp/gengo-financial-path-d9339d899c7948d9b761ff189be53f57`.
Independent gpt-6-astra review found no findings, confirmed the sole caller and
unchanged production logic, and reran price, both-format contracts,
reproducibility, and file-boundary continuity tests. No changed comments or
comment findings remain. The tracked live hook is the final commit gate.

Batch 11 committed as `45588e2` after the live hook passed. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-476843807/summary.json`.
Direct database and managed-write verification passed, cleanup returns zero
schemas, and the private binary is absent.

## Batch 12: unreachable sizing repairs

Ecommerce order items, financial prices, and financial companies already use
minimum-one clamps before their zero-count repair branches. NaN/overflow return
before integer conversion. Remove only the unreachable repairs, preserving all
arithmetic and diagnostics. No new API or caller choreography replaces them.
See [sizing decision](adr-012-sizing-minimums.md).

Literal planning fixtures passed before deletion for the smallest positive float,
a tiny budget, and an ordinary budget. They preserve the actual minimum plans,
including ecommerce's two addresses and 25 products rather than the dead repair's
all-one plan. Core and architecture tests pass afterward. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-sizing-deletion-77ec7387eb6e435a891cb6134a975d18`.
Independent gpt-6-astra review confirmed the branches are unreachable on 32-bit
and 64-bit Go by numeric reasoning, traced the direct profiler calculator caller
as well as planning, and reran core/architecture tests. No findings or changed
code comments remain. Cross-architecture execution was not performed. The live
hook remains the final commit gate.

The residual source scan recommends typed-Parquet resource ownership next.
It retains distinct generic/typed writer policies, row encoders, phase execution,
and utils placement. Larger contracts remain in the pending task pool.

Batch 12 committed as `f3faebe` after the live hook passed. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-599727065/summary.json`.
Direct database and managed-write verification passed, cleanup returns zero
schemas, and the private binary is absent.

## Batch 13: typed Parquet resource ownership

Three sketches and a separate judge selected a synchronous scoped operation with
a borrowed builder and bound batch function. Formats owns construction and
cleanup; row producers retain schemas, append loops, RNG, cancellation, batching,
and registration. All five constructor callers migrated, the old constructor is
deleted, and the batch helper is now private and still shared with generic
Parquet. See [typed Parquet decision](adr-013-typed-parquet-ownership.md).

The design review corrected the initial grounding: retail Parquet batches are
65,536 rows, while 50,000 is a CSV-only flush interval. The corrected 65,537-row
Parquet fixtures and real-file readbacks for all five writers passed before
production changes. The saved baseline binary has clean `f3faebe` provenance.
Design reports, baseline/fault-test logs, and mutation evidence are in
`C:/Users/peekk/AppData/Local/Temp/gengo-parquet-design-83ee7dcbc9034f31b5ccfafc6058c26f`.

The migration preserves existing body/close-error precedence and post-construction
panic cleanup rather than joining errors or changing fallback closes. Fault tests
exercise the real Arrow writer with local failing streams. Ownership checks
reject aliased out-of-owner construction and cleanup in typed row producers.
Deliberate constructor, producer-cleanup, and missing-release mutations fail
their expected gates; restored format and architecture tests pass.

All-model/format compatibility plus CSV and Parquet boundaries matches six help
cases, 137 data files, and 11 identities/file metadata sets. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-compatibility-pndzdxf_/summary.json`.
Independent gpt-6-astra review found no blocking findings, reran the relevant
uncached tests, and independently rehashed all 137 file pairs and checked the
manifest/help pairs. No changed comments require deletion. The typed-producer
guard intentionally rejects all Close/Release calls in those five named bodies;
it is syntactic rather than a type or escape analysis. It has no current false
positives; dot imports or indirect function calls can evade constructor checks.
The tracked live hook remains the final commit gate.

Batch 13 committed as `22ab761` after the live hook passed. Evidence is
`C:/Users/peekk/AppData/Local/Temp/gengo-verify-2019312541/summary.json`.
Full tests/vet/build and direct database/managed-write verification passed,
cleanup returns zero schemas, and the private binary is absent.

## Final task-pool disposition

All 13 implementation batches are independently reviewed, committed, and
verified through the tracked live hook. The current safe task pool is closed as
a prioritization judgment after the residual source scan and final cross-model
audit. This does not establish that every future improvement has been found.

The final gpt-5.6-terra audit found no additional concrete high-value safe
refactor that clearly avoids a new design decision. Its two record flags were
stale batch-13 status and an indirect review citation. The status and commit
checkpoint now identify `22ab761` and its passed live evidence. The actual
[independent review](review-013.md) is retained with its source thread/model/time;
an appended TSV evidence row supersedes the earlier ADR-only pointer.
The original [audit result](audit-final.md) is retained with these dispositions.

The remaining decisions are the logical-table registry, generation cancellation
and process budgets, resolved scenario/runner changes, and the standalone
medical input contract. Their current callers and behavioral risks remain in
the task pool. Distinct row encoders, generic/typed Parquet settings, phase
execution functions, and utils placement are intentionally retained.

Linux/race execution remains unobserved. AST ownership guards are syntactic and
have the recorded scope limits. Routine live verification covers the direct
endpoint; wider endpoint/profile/scaling/periodic-metrics experiments remain
separate. The original checkout still has only its pre-existing `.env.example`
change and untracked `verify_db.py`; this branch has not been pushed or merged.
