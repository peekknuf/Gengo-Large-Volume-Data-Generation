# Formats owns typed Parquet resource lifetime

Status: accepted for batch 13, 29 November 2026.

Five typed writers repeat a three-resource cleanup protocol after calling
`CreateTypedParquetWriter`. Formats already owns construction and batch-record
release, but ecommerce headers/items and three retail channels each release the
builder, close the writer, and conditionally close the file themselves.

## Shape and migration

Use one synchronous operation:

```go
func WriteTypedParquet(path string, schema *arrow.Schema, write func(*array.RecordBuilder, func() error) error) error
```

The callback borrows the builder and a bound batch-write function. Formats owns
file creation, dictionary-disabled Snappy properties, default Arrow properties,
writer construction, record release, builder release, and finalization. Callers
retain schemas, positional fields, row loops, RNG, cancellation checks, logging,
and explicit full/partial batch writes. No implicit final batch is added.

A private `writeTypedParquetStream` takes an `io.WriteCloser` so tests inject
local write/close failures through the real Arrow implementation. There is no
global opener, configuration framework, or public resource object.

All five callers migrate together. Delete the tuple constructor. Make the batch
helper private as `writeParquetBatch`, retaining one implementation shared with
generic `parquet.go`. Generic dictionary-enabled construction and reflection
remain separate. Registration still follows a successful complete worker call.

## Compatibility and design choice

Three candidates and a separate gpt-5.6-terra judge selected candidate A's borrowed
builder and bound function. Candidate B's capability object adds a type and
forwarding methods while its field builders still expose release methods.
Candidate C also exposes the record builder and proposes duplicating generic
batch writing. Keep A's one private batch implementation. Graft B's explicit
failure matrix and C's migration checklist, without their session objects.

Keep the existing separate defers and their execution order: release builder,
close writer, then fallback-close the output only if the named result is nonnil.
A body error wins unchanged over close errors. A close error is wrapped with the
existing diagnostic only when the body succeeded. Fallback-close errors remain
ignored. Callback panic unwinding retains these defers and the original panic;
constructor-panic guarantees are unchanged. No unrelated hardening is included.

The initial grounding confused CSV's 50,000-row periodic flush with Parquet's
65,536-row batches. Source review corrected it before implementation. Both
ecommerce and retail Parquet fixtures use 65,537 rows; the existing 50,001-row
CSV case remains a separate check.

## Gates

Real-file tests passed before migration for all five typed writers and check
every ordered key across a full batch and trailing row. Fault tests cover body,
cancellation, batch-write, construction, creation, close, combined body/close,
and panic outcomes. The private stream helper exercises real Arrow, not a fake
writer. Alias-aware AST checks restrict resource construction to the two formats
writer files and reject cleanup in the five typed row producers.

Before/after CLI comparison covers all models/formats and both boundary kinds.
Independent review, normal contracts/reproducibility tests, deliberate ownership
fault probes, and the tracked live hook gate the commit. No algorithm or schema
version changes are needed when the byte/manifest comparison passes.
