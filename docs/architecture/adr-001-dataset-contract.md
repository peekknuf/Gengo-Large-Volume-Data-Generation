# Dataset contracts belong to dataset

Status: accepted for batch 1, 28 November 2026.

## Problem

Benchmark planning and results import `core` only for manifests and identity types.
That import also depends on every generator and Arrow encoding. Three production
sites independently hash JSON identities. Ownership follows the first generator
implementation rather than the shared persisted concept.

## Usage and shape

Generation keeps constructing identity from its resolved plan, then calls
`identity.ID()` and writes `dataset.Manifest`. Benchmark loading decodes
`dataset.Manifest` and calls the same method. Saved results embed
`dataset.Identity` and use the method to check their stored ID.

`internal/dataset` owns `Identity`, `OutputFile`, `Manifest`, `SchemaVersion`,
`ManifestVersion`, and `func (Identity) ID() (string, error)`. It depends only on
the standard library. ID means lowercase hexadecimal SHA-256 of the existing
`encoding/json.Marshal` identity bytes. It applies no defaults or validation.

`core` retains identity construction, generation inventory checks, file inspection,
and publication. Import and benchmark validation remain at their respective
boundaries. All callers migrate directly; old core types and hash sequences are
deleted without aliases or forwarding functions.

This package has a small concrete contract rather than an interface hierarchy.
Deleting it would spread persisted field definitions and hash semantics back to
its consumers. It earns its existence through shared ownership, not through a
claim that a data record alone is a deep abstraction.

## Alternatives and synthesis

Three independent sketches used gpt-6-astra, gpt-5.6-sol, and gpt-5.6-terra.
All chose a separate dataset contract package. The first two chose an identity
method; the third chose a package function. The method keeps identity encoding
with its value. A separate gpt-5.6-terra cross-judge chose the astra candidate as
base and recommended the sol candidate's separate manifest-version constant.
All versions retain their current value.

| Alternative | Why it loses |
| --- | --- |
| Move generation out of core and retain core as the contract owner | Moves substantially more code; a forwarding core facade would retain the dependency |
| Nest contracts under core/manifest | Removes the Go package dependency but keeps misleading ownership under generation |
| Add dataset readers with validation modes | Merges different trust-boundary policies and exposes modes that consumers must understand |
| Keep aliases in core | Leaves two discoverable owners without real compatibility callers |

The synthesis retains the astra candidate's historical-output proof and transitive
dependency guard. A whole-internal-package source dependency check additionally
makes owner directions reviewable. No reader interfaces or validation options
are introduced.

## Compatibility and risks

Field declaration order and JSON tags move unchanged. Manifest/result layouts,
nil versus empty counts, escaping, numeric encoding, lowercase hashes, versions,
generation bytes, and each consumer's acceptance policy remain unchanged.
An actual pre-change CLI manifest and literal identity digests pin the old wire
contract. The compatibility script compares baseline and candidate binaries over
all eight model/format combinations.

Plain records remain mutable because this is the existing persistence contract.
Making identity immutable, strengthening import hash validation, or replacing the
wire format would require separate decisions and compatibility work.
