# PostgreSQL owns target definitions

Status: accepted for batch 4, 28 November 2026.

## Problem

Client construction, scenario loading, saved-result validation, and metrics
inference each enumerate the same PostgreSQL target names. Clients and metrics
also separately map those names to database URL environment variables.

## Decision and usage

`postgres.TargetURLVariable(target) (string, bool)` owns the mapping. The boolean
distinguishes unknown names from `libpq`, a known target that intentionally has
no URL variable and uses `PG*` settings instead. A switch returns values without
exporting mutable global metadata.

Clients use the returned variable for URL lookup. Scenario and comparison
boundaries use the supported flag and retain their existing distinct errors.
Metrics uses the mapping after scenario validation and retains its existing
`libpq` host/user inference. Every old target predicate/map in these callers is
replaced in the same batch.

## Alternatives and limits

An exported map would expose shared mutable state. A typed target enum and parsed
target objects would require changing scenario, result, and comparison contracts
for no current caller benefit. One value lookup centralizes the domain definition
without an interface hierarchy or representation conversion.

The verification helper's direct/shared/dedicated subset and the import command's
direct/libpq restriction express different operation capabilities. Their narrower
policies remain explicit. Terminal help and error text remain unchanged.

## Verification

Client tests exercise all URL-backed targets and `libpq`, including password
extraction and invalid names. Scenario tests retain duplicate/unknown rejection
and add a normal `libpq` plan. Saved-result tampering tests include unsupported
targets. Metrics tests retain hosted-project and mixed-project cases.
An AST rule prevents database-URL variable literals outside postgres from
reintroducing parallel mappings. The live hook remains the commit gate.
