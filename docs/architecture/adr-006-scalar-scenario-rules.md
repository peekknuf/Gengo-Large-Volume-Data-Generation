# Share scalar scenario validity rules

Status: accepted for batch 6, 28 November 2026.

## Problem

Scenario loading and saved-result comparison duplicate the same whole-second
warm-up/duration bounds and base latency/error/throughput threshold rules. These
rules define both executable plans and accepted persisted artifacts.

## Decision and usage

Two private helpers in scenario.go own the shared rules:

```go
func parsePhaseDurations(warmupText, durationText string) (time.Duration, time.Duration, error)
func validateBaseThresholds(limits Thresholds) error
```

`LoadScenario` uses the parsed durations for its existing `Plan` and propagates
the existing input diagnostics. `validateComparableResult` uses the same rules
and preserves its existing saved-artifact diagnostics. Both old predicate copies
are removed. Raw strings in scenarios and saved results remain unchanged.

The duration parser checks warm-up first, then duration, matching input validation
order. The saved boundary previously parsed both before rejecting either; parsing
has no side effects, and its combined rejection message remains identical.

## Alternatives and boundaries

A resolved-scenario subsystem would change more state and callers than this
duplicate contract requires. Generic validation modes or a typed error hierarchy
would add coordination only to preserve two existing diagnostic styles. Private
helpers with boundary-specific error translation are sufficient.

Connection bursts still own their stricter zero-warm-up requirement. Arrival-rate
and connection-specific threshold rules stay in load.go and connection.go.
Saved-result completeness, workload/hash identity, phases, aggregates, and
compatibility remain separate from fresh-input validation.

## Verification

A table of scalar boundary cases first passed against the independent old
implementations. It drives normal `LoadScenario` and `ReadResult` calls, checking
minimum/maximum durations, equivalent units, missing/fractional/out-of-range
controls, base threshold limits, and exact boundary-specific diagnostics.
It passes after consolidation. Existing NaN/Inf input tests, strict JSON tests,
profiles, connection/load validation, and full experiment tests remain in place.
