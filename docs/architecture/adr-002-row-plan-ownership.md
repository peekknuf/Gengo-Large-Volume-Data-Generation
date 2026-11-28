# Core owns resolved row plans

Status: accepted for batch 2, 28 November 2026.

## Problem

Core owns sizing, overrides, prerequisite validation, identity construction, and
generation orchestration. Ecommerce plans already belong to core. Financial and
medical plans instead live in fact simulation files, forcing input, sizing, and
validation to import execution packages for data definitions.

The financial `GenerateFinancialModelData` function only forwards one count to
the daily-price writer. Medical's equivalent uses only the appointment count.
Neither fact generator needs dimension counts or a complete model plan.

## Usage and decision

All four existing row-plan structs live in `internal/core/row_counts.go`. Their
field names, order, and types remain unchanged. Sizing, overrides, validation,
identity construction, and orchestration consume those core-owned values.

Orchestration calls
`financial.GenerateDailyStockPrices(counts.DailyStockPrices, companies, exchanges, format, outputDir, cfg)`
and
`medical.GenerateAppointments(counts.Appointments, patients, doctors, clinics, format, outputDir, cfg)`.
The financial writer is exported directly, its forwarding wrapper is deleted,
and the medical fact function accepts its consumed scalar count.
Existing ecommerce and retail fact functions already use scalar counts.

Simulation owns generation algorithms and consumes the dimensions/counts it
actually needs. It does not own full-model planning types. No new package,
interface, adapter, defaults, or generated schema is necessary.

## Alternatives

| Shape | Assessment |
| --- | --- |
| Keep simulation-owned financial/medical plans | Preserves the current reverse ownership and unrelated-count parameters |
| Move every plan into generation or domain model packages | Makes those packages own orchestration policy they do not consume; a new planning package has no additional caller |
| Keep plans in core and pass fact counts directly | Matches existing ecommerce/retail interfaces and deletes the financial forwarding layer |

The third option applies the Deletion Test directly. Removing the financial
wrapper does not spread coordination to callers; callers already have the scalar
count and dimensions. Core already owns whole-model planning.

## Verification and compatibility

No random streams, partitions, serialization, row-plan fields, model/schema
versions, or public CLI flags change. Internal Go symbols migrate completely,
without aliases. Diagnostics that print internal type package names can now name
`core.FinancialRowCounts` or `core.MedicalRowCounts`; CLI-resolved plans do not
trigger those mismatched-plan paths.

The architecture source check rejects simulation imports from core's input,
sizing, validation, and row-count files. Existing sizing/override/prerequisite,
publication-failure, financial-continuity, relational-contract, and reproducibility
tests remain the behavioral gate. The binary compatibility script and live
pre-commit workflow verify normal CLI behavior after migration.
