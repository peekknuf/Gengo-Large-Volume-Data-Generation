# One loader owns environment precedence

Status: accepted for batch 3, 28 November 2026.

## Problem

PostgreSQL clients and optional metrics collection each read dotenv, uppercase
keys, and overlay process values. The copies implement the same rule and can
drift independently. Both callers already need independent mutable snapshots.

## Decision and usage

`environment.Load(envFile) (map[string]string, error)` owns this operation.
An empty path skips dotenv. A nonempty path must parse successfully. Process
values override file values, including explicitly empty values; keys retain the
existing uppercase normalization. Loading never changes the process environment.
Every call returns its own map. The existing dotenv parser remains authoritative
for syntax and interpolation.

`postgres.NewClient` calls the loader, then owns endpoint selection, URL/password
extraction, child-process environment construction, and redaction.
`benchmark.startMetrics` calls the same loader, then owns project inference and
optional telemetry availability. The old `metricsSettings` function is removed.

The loader returns PostgreSQL's existing sanitized file error, without raw parser
details or path contents. Metrics translates failure to its existing
`cannot read metrics environment file` reason. This preserves caller diagnostics
without a new error hierarchy or configurable loader modes.

## Alternatives

| Shape | Assessment |
| --- | --- |
| Expose settings loading through postgres | Makes generic file/process precedence appear PostgreSQL-specific and exposes a credential module for unrelated settings |
| Load settings once in CLI and thread them through plans/runners | Changes API and snapshot lifetimes, broadens this migration, and adds coordination unrelated to the duplicate rule |
| Use one environment loader with independent caller snapshots | Removes the duplicate implementation without changing lifetimes or downstream policy |

The third shape hides parser choice, precedence, normalization, and safe error
handling behind one operation. Deleting it would restore that complexity to both
callers. A target registry is a separate ownership decision and remains open.

## Verification and limits

Loader tests cover case normalization, process precedence, explicit empty values,
quoted file values, map isolation, unchanged process state, and sanitized missing
or invalid-file errors. Existing PostgreSQL tests still exercise password
extraction and redacted subprocess execution. Metrics tests retain optional
availability, project isolation, scrape authentication/redaction, and shutdown;
an explicit settings-failure test pins its existing reason.

The architecture check permits dotenv decoding only in environment. The live
CLI hook exercises both database clients and available metrics collection. The
refactor does not change the Supabase API endpoint, request/authentication rules,
schema, or collection interval. The current Supabase changelog was checked; its
branch, SDK, and CLI breaking changes do not affect this local settings migration.
