# Financial price invariants use the production writer

Status: accepted for batch 11, 28 November 2026.

`generateStockPricesForCompanies` builds an in-memory price slice but has no
production caller. Its only caller checks price bounds in `TestPriceDistribution`.
The production `GenerateDailyStockPrices` writer already uses the same
`priceSeries` implementation and owns distribution, streaming, and registration.

Move the invariant assertions to CSV rows written by `GenerateDailyStockPrices`.
Retain the existing zero/small/uneven count and unique-ID checks, and add a
30,001-row sample matching the removed helper's sample size. Check each written
open/high/low/close value is finite, the low is positive, and open/close fall
between low and high. Delete the helper and its sole caller in the same batch.

Keeping the helper would maintain a second traversal used only to test the
shared series. Moving it into a test file would remove production dead code but
still bypass the real writer. The production-output test needs neither a new
interface nor another generator. `priceSeries`, scheduling, serialization,
registration, and exported APIs remain unchanged.

The stronger CSV test passes before deletion. It remains the behavioral guard
afterward; existing core contracts and reproducibility tests cover both formats
and financial continuity across file boundaries. No symbol-specific architecture
ban is needed for an unused private function that the migration deletes.
