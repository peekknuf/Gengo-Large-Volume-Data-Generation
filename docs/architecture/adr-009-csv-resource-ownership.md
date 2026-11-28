# One operation owns buffered CSV resources

Status: accepted for batch 9, 28 November 2026.

## Problem and baseline

Generic CSV output and all three retail channels separately construct buffers,
flush remaining output, close files, and join errors. All current paths already
handle flush/close errors. The duplication concerns ownership, not a missing
error check. Generic buffering is 1 MiB; retail buffering is 64 MiB with explicit
flushes every 50,000 rows. File-creation diagnostics also differ.

The existing store failure test was extended to all channels and both formats,
including exact CSV create prefixes, cancellation, and absent inventory records.
It passed before the production migration. A clean detached `74099fd` worktree
produced the pre-change binary with `vcs.modified=false`.

## Caller usage and shape

`WriteCSVFile(filename, callback)` keeps opening the path, its existing error
message, and the 1 MiB policy. It calls:

```go
func WriteOwnedCSV(destination io.WriteCloser, bufferSize int, write func(*bufio.Writer) error) error
```

Retail workers keep `os.Create` and their exact creation error, then call
`formats.WriteOwnedCSV(file, bufferSize, callback)`. Header/row encoding, random
draws, cancellation checks, and periodic flushes stay in their existing bodies.
The operation invokes the callback synchronously, then flushes and closes before
returning, including during panic unwinding. Callback, flush, and close errors
remain discoverable through `errors.Is` in that order.

The three retail lifecycle copies are deleted. `writeSaleShards` is unchanged:
it records a shard only after the worker returns success, after close succeeds.
The default path wrapper earns its existence by hiding opening, its diagnostics,
and default buffer policy. Removing the shared operation would spread terminal
flush/close/error coordination back to four callers.

## Alternatives and synthesis

Three sketches used gpt-6-astra, gpt-5.6-sol, and gpt-5.6-terra. A separate terra
cross-judge chose the sol candidate's ownership-explicit name and the astra
candidate's retained path policy. Both shared an owned-stream design.

The third sketch put filename, buffer size, and an error-prefix string into one
path API. It was rejected because formatting fragments leak caller diagnostics
into resource ownership and make portable close-failure tests harder. Its claim
that no retail failure test existed was corrected against `failure_test.go`.
Options bags, global file factories, close-function protocols, and a general I/O
framework were also rejected. No nil guards or new configuration modes are needed
for the existing validated callers and their acquired streams.

Retail's formerly nested joined-error tree becomes flat. Rendered ordering and
`errors.Is` are preserved; repository search found no caller relying on the
internal `Unwrap() []error` tree shape. No dataset/schema/algorithm version changes.

## Verification

Owned-resource tests cover success, callback/flush/close failures together,
cancellation, buffer capacities, panic propagation, and flush-before-single-close
ordering. Shard integration proves a close error prevents inventory registration.
An AST check keeps CSV buffer construction in formats and recognizes import aliases.

The compatibility helper's explicit `--retail-flush-boundary` option adds one
50,001-row shard per channel. This is a bounded I/O-contract check, not a capacity
experiment or routine-profile change. The nine cases match 110 data files,
identities, file metadata, and six help outputs against the clean pre-change binary.
Independent review and the tracked live hook remain the commit gates.
