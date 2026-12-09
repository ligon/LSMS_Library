# GH #1696 and #1485 - finite joined fertilizer denominator

## Scope and existing authority

Use the `fertilizer_rate` and `nitrogen_kg` machinery already covered by
`1110-fertilizer-land-keys.md`, `1160-pooled-rate.md`, and
`1485-fertilizer-partial-wave-charter.md`. Inherit `STANDING.md` sections 3
and 4, `CLAUDE.md`, and the canonical `plot_features.Area` unit in
`lsms_library/data_info.yml`. No data/source wiring is part of this change.

The generated #1696 receipt negative control found that the unchanged
explicit plot route could divide by infinite area and serve zero fertilizer
rate. That zero is not an observation of no application. The existing
denominator is a sum of positive area rows at the already selected keys.
A nonfinite sum (including overflow of finite inputs) is not measurable
area. Do not remove an invalid positive member before summing, which would
quietly promote the rest of an invalid aggregate to a full denominator.

## Invariants and pre-implementation acceptance

Keep both route modes, input/country aliases, land joins, numerator and
nitrogen assumptions, finite positive aggregates, and pre-division join
warnings as they are. Reject only the resulting rate on nonfinite joined
area, using the existing final missing/finite output handling. A true zero
numerator with a valid area still serves zero. Candidate tests cover a
single infinity, textual infinity, infinity mixed with finite area, and
summation overflow, using the existing four-wave generated fixture, both
nutrient bases and both route modes. Existing mismatch tests and passing
finite cases should remain byte-exact when their operands are unchanged.

No default parcel admission, anonymous recovery policy, duplicate finite
area policy, unit conversion, known-only numerator policy, crop yield,
provider decision or claim about native incidence follows from this fix.

## No land admission for the existing structural sentinel

A separate generated counterexample on actual protected development
matches a household-grain `Farm-level` fertilizer row to a finite area
labeled with the same sentinel. It produces a spurious rate and can conceal
an otherwise correctly diagnosed whole-wave mismatch. `data_info.yml`
defines this value as not a plot, `fertilizer_rate` already states that
it receives no rate, and `_parcel_operand` excludes it from both exact
parcel receipts. Use the existing `_PLOT_FARM_LEVEL` constant on both
resolved original plot axes before route mapping, grouping or eligibility.
Keep the numerator, including its pre-land assumed-share receipt,
unchanged. No new treatment of a null plot or unknown_plot is proposed.

The existing DAP rate-positive fixture assigned synthetic healthy area to
`Farm-level`. Keep its exact numeric and provenance assertions by using real
synthetic plot IDs there. A separate sentinel test requires a shaped empty
result while preserving the documented assumption count before the land join.
Filtering can leave two empty anonymous operands. Keep the parcel
comprehension's land key typed as string for empty numerator rows (as
already done for pooled empties) so pandas can join both typed empties.
