# GenerateRun is the generation entry point

Status: accepted for batch 8, 28 November 2026.

`GenerateModelData` only constructs a `RunPlan` and forwards to `GenerateRun`.
The normal CLI already uses `GenerateRun`; the remaining callers are the profiling
command and core tests. The wrapper owns no validation, defaults, lifecycle, or
compatibility policy.

All remaining callers now construct the existing named `RunPlan` directly, and
the wrapper is deleted. Keeping a compatibility alias would leave two equivalent
entry points without a real caller requirement. Moving the wrapper to a test
helper would retain positional arguments and another place to trace the same
operation. Named plan fields make the model/count/format/config relationship
explicit at each call.

Core validation, publication-failure, import, and complete model/format contracts
still exercise the same `GenerateRun` path. The profiling command is compiled,
not executed: its fixed 10 GiB workload is outside routine verification. Final
candidate comparison against `8756b8c` checks six help cases and all 90 generated
files, identities, and manifest file metadata. The full live hook remains the
commit gate.
