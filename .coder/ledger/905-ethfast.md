# GH #905 — Ethiopia seed quantity on a holder's crop

Based on `60ea6d4430acec0672b92e2dcdf0c9ac17ee74ee`. Git, ripgrep and AST
inspection serve as the search tier per AGENTS.md §Code intelligence.
The shared prior-art skill and GitNexus are unavailable here. This follows
the repository README, TEMPLATE and STANDING.md.

## §1 Task

Evaluate removing the Python call per singleton for **Quantity_purchased**
in the section 5 holder/crop reduction in Ethiopia's `plot_inputs_for_wave`.
Only a private candidate for the next Ethiopia batch is in scope. Require
unchanged rows, order, schema, masks, attrs, warnings and raw answers.
The #905 ceiling is four ULP per finite result. Aim for exact agreement.

## §2 Existing machinery

Paths below are relative to `lsms_library/countries/Ethiopia` at the base.

| Symbol or contract | Anchor and tests | Decision |
|---|---|---|
| Wave drivers | `*/_/plot_inputs.py`, `_/data_scheme.yml:402`, tests for #1118, #1183, #1184 | Reuse all five. Only W2–W5 go through the holder/crop sum. |
| Purchase operands and attachment | `_/ethiopia.py:4636–4736`, #1184 and #2395 tests | Reuse decoder, explicit No handling, nullable Float64, key drop, plot count, join and retention. |
| Holder/crop sum | `_/ethiopia.py:4703–4711`, #1184 (`36a0a52b4`) | Extend the quantity reduction only. Keep the flag max, payment sum and first derivation. |
| Unattached lines | `_farm_level_seed` at 4456 and caller at 4728, #2395 | Reuse unchanged, including its separate household/crop sums. |
| Payment and grams | `_/ethiopia.py:4343–4454`, `2011-12/_/mapping.py:96–161`, `tests/test_gh2395_ethiopia_input_payments.py` | Reuse all corrections and original input access. |
| Framework | STANDING.md §2, `country.py:16130`, `transformations.py:9782` | The framework scalar sum still calls Python. The seed-use transform sums a different field. Keep both unchanged. |

## §3 Definitions and conventions

Inherit STANDING.md §§3–4, CLAUDE.md §§Data Access, Derived Values and Cache
Behavior, and `lsms_library/data_info.yml:4155–4202`. See `_/CONTENTS.org`
§plot_inputs, especially lines 1523–1545, 1565–1588, 1677–1699, 1847–1851
and 1878–1919. The ledgers for 1183-1184, sweep-ethiopia-input-payments-20261224
and 2432 establish the sequence of decisions.

## §4 Invariants

* Preserve the distinction between Yes without quantity, a missing gate,
  an explicit zero and a positive amount beside No. Sum known components
  in their original order. Keep an entirely unanswered group missing.
* The W1 direct field join precedes the #2432 correction. W2–W5 attach
  only to a unique retained plot. Eligible remaining lines go once to
  a Farm-level row. Preserve #2395 payment and derivation operands.
* Compare axes (including unused levels and codes), nulls, non-null values
  and attrs directly. Keep the exact historical oracles. Test cancellation,
  subnormals, overflow, invalid sums and the warning sequence.
* The country module participates in all Ethiopia wave hashes
  (`country.py:2475,6939`). Measure the scope. Warm country reads skip this
  computation. Keep deployment paired with the next Ethiopia change.

## §5 Reuse decision

Follow the singleton precedent in 905-mali-eaci-purchase-sums.md and
905-tanzania-labor-singletons-20261109.md. Grouped summation can change
a signed result at zero. Keep the original Series reduction for every
repeated group, including missing and nonfinite operands. Keep it also
for a singleton NaN outside the nullable mask. A signalling NaN there
elicits a warning from the original sum. The other singletons use
`GroupBy.sum(min_count=1)`. The caller already makes nullable Float64
from either quantity source. No numeric cutoff, new cleaning rule or
provider path.

## §6 Open questions

No new scientific decision. Keep this private until the coordinator checks
both revisions with held sources and measures a gain on the affected
waves. Reject a regression or a change to any served result. Bundle any
rollout with the next Ethiopia change. All 32 declared, non-derived,
non-JSON table hashes and all 132 declared table/visit hashes moved.
Already warm country calls skip the reducer.

### Phase 3 — verification

* `_seed_purchase_quantities` — OK (§§2, 4–5). Across 240 synthetic
  comparisons with the exact base aggregation, all 10,279 results matched
  bit for bit, including masks and the order of 496 warnings per version.
  The signed cancellation control failed for a grouped sum over all rows.
* `plot_inputs_for_wave` — OK (§§2–4). Insert by the original group's
  result number before the plot lookup. The W1 path, payment and Farm-level
  reductions are unchanged. Synthetic W2 builds at 2% repeated groups ran
  1.65 times as fast. At 100% repeated groups the builder took 3.7% longer.
* `CONTENTS.org` §plot_inputs — OK (§3). The earlier one-line description
  contradicted the repeated pair documented in the 2015–16 payment review.
* `tests/test_gh905_ethfast.py` — OK (§4). Thirty new cases plus 145
  existing source-free cases passed in both ordinary and no-cache settings,
  with no skips. No historical helper or pinned reference changed.
* Held-source verification remains outstanding. The dispatch worker has
  zero of the 25 tracked blobs and no reader. Private evidence includes
  `verify.py`, `compare.py` and `benchmark.py` for the paired checks.
