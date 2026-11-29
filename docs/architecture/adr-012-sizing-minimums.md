# Sizing minimums belong to the existing clamps

Status: accepted for batch 12, 28 November 2026.

Ecommerce sizing computes order items with `math.Max(1, math.Round(...))` and
rejects NaN and values above MaxInt32 before conversion. Financial sizing clamps
prices and companies to at least one, with integer bounds checked before
conversion. Their later zero-count repair branches cannot execute.

Delete the unreachable branches. Keep the existing arithmetic, conversion
bounds, errors, model-specific ratios, and calculator APIs. No caller migration
or new abstraction is needed. Each minimum remains defined at its clamp.

Retaining the branches suggests a second minimum policy, including financial's
unreachable five-year history fallback. Moving repairs after conversion would
weaken the current conversion boundaries. Consolidating model calculators would
merge different format factors, limits, and ratios without reducing policy.

Before deletion, literal row-plan fixtures pin ecommerce and financial results
for the smallest positive float, a tiny positive budget, and a representative
budget. The existing overflow test covers all four models. These planning-boundary
tests remain the behavioral guard after deletion; an AST ban on a specific
conditional would add a second description of the algorithm.
