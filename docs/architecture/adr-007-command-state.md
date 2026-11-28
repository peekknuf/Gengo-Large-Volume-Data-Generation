# Each command tree owns its generation options

Status: accepted for batch 7, 28 November 2026.

## Problem

Generation uses ten package-level option variables and singleton root/generation
commands registered by init. Benchmark, load, and database commands already use
factories with local options. Shared generation bindings make independent command
instances difficult to construct and test.

## Decision

`newRootCommand()` creates a complete command tree. `newGenerateCommand()` owns
its option variables and flag bindings. Main prints the existing logo and executes
a new root. The old globals, singletons, and registration init are removed.
Repository search found no external or in-module caller that requires `RootCmd`.
No alias or compatibility facade remains.

All flag names, defaults, help strings, handlers, prompts, seed-zero handling,
dry-run behavior, and subcommand registration order remain unchanged. The existing
generation planning and execution path stays in core. This change does not add
generation cancellation or move interactive I/O out of core.

## Alternatives and verification

Resetting globals between invocations would retain shared mutable state and
require callers to remember lifecycle order. A reusable options singleton would
retain the same problem under a new type. Factories follow the established
command pattern and remove that coordination entirely.

A real command test constructs two trees before executing either, sets invalid
workers on the first, then executes a valid dry run on the second with default
workers. It verifies successful execution and an absent output directory.
Temporarily moving workers back to a package global makes the second command fail
with the expected validation error; restoring command-local state passes.

The compatibility helper now compares six root/subcommand help cases and all
eight generation model/format pairs across two binaries. Original `8756b8c` and
the final candidate have identical help output, all 90 data files, identities,
and manifest file metadata. Independent review and the live hook gate the commit.
