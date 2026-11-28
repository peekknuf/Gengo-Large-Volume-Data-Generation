# Derive ecommerce Parquet schemas from model tags

Status: accepted for batch 5, 28 November 2026.

## Problem

The generic Parquet writer derives Arrow names, order, and types from tagged model
structs. Both typed ecommerce writers repeat those same six-field schemas.
Source review confirmed that nullability is their only schema difference.

## Decision

The existing `buildArrowSchema(reflect.Type, nullable bool)` owns the mapping.
The generic writer passes `true`; both typed writers pass `false`. Model tags
remain the authority for names and order, and the mapper remains the authority
for Go-to-Arrow type conversion. The typed literal schemas are deleted.

Typed append loops, batch sizes, microsecond timestamp conversion, dictionary
settings, compression, writer lifecycle, and empty-input behavior remain as they
are. Schema derivation runs during writer setup, outside the row append loop.
No registry, encoder interface, or shared row materialization is introduced.

## Alternatives and risks

Retaining literals keeps an extra schema authority. A descriptor registry would
add another copy of information already represented by model tags. Reusing the
existing mapper removes the duplicate mapping without replacing optimized row
encoding. Explicit nullability preserves the different format contracts.

Typed builder positions still depend on field order. Model reordering, new fields,
or changed tags/types require an intentional schema decision and corresponding
encoder changes. Actual-file contract tests pin field order, types, nullability,
and values for headers and items under both writer implementations. The AST
check keeps Arrow schema construction in the canonical mapper file.

## Verification

The new actual-Parquet contract test first passed against the old literal schemas,
then passed after migration. Format, core, and architecture tests passed.
Baseline `8756b8c` and the candidate CLI again produced 90 byte-identical data
files across all eight model/format pairs, with identical manifest identities and
file metadata. Independent review and the live hook remain the commit gates.
