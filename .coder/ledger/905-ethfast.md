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
repeated group, including missing and nonfinite operands. No numeric
cutoff, new cleaning rule or provider path.

## §6 Open questions

No scientific decision is needed for an equivalent implementation.
Acceptance depends on a private source comparison and measured benefit.
The worker has an empty private source cache and no authorized reader.

### Phase 3 — verification

Pending source-free tests, a benchmark, hash scope and the coordinator's
held-source run.
