# CLI owns prompting and row-plan presentation

Status: accepted for batch 10, 28 November 2026.

`GetUserInput` combines model/format parsing, sizing/overrides/prerequisites,
terminal reads, and count presentation. It is core's only dependency on terminal
utils. Its only callers are the generation command and three core input tests.

## Shape and callers

Core exposes one pure planning operation using the existing row-count structs:

```go
func ResolveRowPlan(model string, targetGB float64, format string, overrides ...string) (canonicalModel string, rows any, canonicalFormat string, err error)
```

Shared `NormalizeModel`, `ValidateTargetSize`, and `NormalizeFormat` functions own
the existing scalar rules and diagnostics. The planner applies them, calculates
the concrete counts, applies overrides, and validates relationships. It returns
canonical metadata so noninteractive callers need no parser choreography.

The private CLI adapter borrows input/output streams and owns the sequence:
read/validate model, read/validate size, read/validate format, plan/display counts,
then read/trim/validate the output directory. It uses the shared scalar validators
immediately to preserve early errors and all existing prompt ordering. Cheap
checks repeat at planning's independent boundary; their implementations do not.
Seed resolution and the dry-run directory default remain in the command.

All presentation literals move unchanged to the CLI. Core loses terminal reads,
count display, and its utils import. The old `GetUserInput` API is deleted, with
every caller migrated. Existing sizing, override reflection, concrete row types,
generation validation, and dataset identity remain unchanged.

## Alternatives and synthesis

Three model sketches and a separate cross-judge selected the primitive-helper
shape. The astra candidate supplies the small API/CLI adapter; the terra candidate
supplies canonical model/format results. There is one planner, not separate
overlapping counts and plan APIs. The judge's illustrative targetGB string typo
is corrected to the existing float64 input contract.

Opaque model/size/format structs plus a request object add wrapper types and Go
zero-value concerns while RunPlan still needs its existing representation.
Collecting all input before one validation call changes prompt/error timing.
Injected I/O in core retains the mixed responsibility. Staged resolver objects,
callbacks, new registries, and extra reflection were rejected.

## Baseline and gates

A clean `6e6f9fd` binary with `vcs.modified=false` captured 20 CLI transcripts
before implementation. Cases cover all summaries, aliases/case/trim, Parquet,
underscore formatting, interactive fields, EOF/blank/malformed input, directory
prompt after counts, overrides, and overflow. No case generates a dataset.
The checker compares stdout, stderr, exit status, and absence of filesystem writes.

Pure planner tests, borrowed-stream adapter tests, the transcript comparison,
normal generation compatibility, architecture checks, independent review, and
the tracked live hook gate the migration. Core's execution validation remains
necessary for callers constructing RunPlan directly.
