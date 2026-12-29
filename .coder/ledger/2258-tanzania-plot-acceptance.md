# Tanzania NPS original plot releases (GH #2258)

Search used Git and ripgrep. See [the standing baseline](STANDING.md),
[the labor ledger](2097-tanzania-plot-labor.md) and
[the input ledger](tanzania-inputs-early.md).

## §1 Task

Reconcile original NPS labor and inputs against plots and the interview
sample. Separate the decisions on what is served from open questions
about the releases. Check both R4 samples separately.

## §2 Existing machinery

- `examples/tanzania_nps_agriculture.py:41,305,354` supplies pinned native
  questions, family roster matches and task-specific hired grids.
  See `test_gh2097_tanzania_nps_agriculture.py`.
- Tanzania's `_/tanzania_nps_inputs.py:56–85,222,365` maps purchase and
  use separately and retains each coded crop observation. The public
  counts and original questions are checked by `test_tanzania_early_inputs.py`.
- `tests/test_tanzania_nps_labor.py:187,261,320` checks each native slot,
  day mask and payment and verifies sample, plot and cluster joins.
  The corresponding input checks cover counts, totals and units.

## §3 Definitions

Use STANDING §§3–4, `lsms_library/data_info.yml` under Index Info,
`examples/tanzania_nps/fields.md` and Tanzania's `_/CONTENTS.org` under
“Plot labor by rainy season” and “Plot inputs in the first four rounds”.
The index for matching plot attributes is household, visit, plot and
season. The measurement roster covers a plot across seasons.

## §4 Invariants

Use the original interview before the panel walk (#114). Keep unknown
clusters (#323). Preserve the R1 sex-label disagreement and the hold on
99-day cells. A reported No supplies zero only over an empty hired day
grid. Never supply the unit of use for a purchase with no verified unit.

## §5 Reuse decision

Reuse existing source readers, fixtures and public series. Check joins
with left-side row counts and separate missing keys, repeated lines,
unmatched plots and unverified units. No new estimates or API changes.

## §6 Open questions

Comparing the two R1 language releases requires both sets of answers.
Source evidence is still needed to assign sex there, interpret R1 day
99 or choose a unit for R2 Q42. Off-roster observations alone cannot
establish a cause or a corrected key.

### Verification

- OK (§§2–4). Pinned original Section 3 slots include 139 recorded workers
  absent from Section 1 after removing the missing ID code. The native
  reader preserves 101 day answers and assigns no age or sex. R1 Q63
  has six observed day columns in each season.
- OK (§§3–5). Of 54,823 unique input rows, 58 have no seasonal plot.
  All are short-rains seed reports. An inner join would drop 124,300
  shillings across 13 payments. A further 45 report no purchase.
  Two have no matching plot in either season.
- OK (§§3–4). The organic Q42 purchase amount in R2 is below Q40 use
  on 15 rows and equal on 84. None equals Q43 payment. The 14 Refresh
  short-rains plots reporting both chemicals retain both payments.
  The one positive Refresh seed purchase lacking a unit also lacks a
  payment. Leave the missing unit, missing payment and R1 day 99 as
  previously ruled.

The checks extend the two existing test modules in §2. Country notes
record the join risks. No producer, schema, valuation or cache input changes.
