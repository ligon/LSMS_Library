# #1999 Food visits and declared exposure, 2026-12-16

Search tier was git and ripgrep. GitNexus is unavailable. Start at
`ade1c0a45` with [STANDING.md](STANDING.md), the [#851 ledger](851-period-api-current-port.md)
and the [#1148 ledger](1148-burkina-interview-status.md).

## §1 Task

Document which sources can supply the shortfall proxy for Burkina Faso
2014. Reconcile the Mali EACI passage descriptions with the two seven-day
asks in the existing recall record. Preserve the API and all data.

## §2 Existing machinery

- `recall.py:743–820` counts visits carrying a finite nonzero amount
  from the supplied frame. `to_period` at 824–950 uses the declared factor.
  `tests/test_recall_period.py` covers the formula, missing visits, overrides
  and a collapsed Mali series. Exercise an own-production-only visit too.
- `country.py:11479–11497,11835–11860` passes the full served acquisition
  frame as visit evidence. `transformations.py:4034–4055` separately selects
  the expenditure basis. Generated Country docs have an API discovery test.
- `Mali/2014-15/_/mapping.py:95–101` omits passage from the long index.
  `Mali/_/data_scheme.yml:60–88` distinguishes the EHCVM interview rounds
  in the date comment. `tests/test_mali_1594_raw_food_sentinel.py` exercises
  the EACI mapper and existing reducer.

## §3 Definitions

Use [STANDING.md §§3–4](STANDING.md), `lsms_library/data_info.yml` and
the dated entries in `Burkina_Faso/_/CONTENTS.org:2005–2050,3571–3582,3643–3656`
and `Mali/_/CONTENTS.org:3798–3814`. The former says “A food-row count
cannot count interviews.” The latter says “The approved period denominator
for 2014-15 is two seven-day asks, or 14 days.”

## §4 Invariants

Keep Burkina Faso's four spending asks and one quantity ask. Keep
Mali's two asks and no public visit level. The proxy counts households
with values on the supplied rows. It never selects a different denominator.
No changes to amounts, weights, household keys, coverage or public grain.

## §5 Reuse decision

Reuse the existing period path and test it with a visit represented by
nonpurchase expenditure alone. Qualify the purchase-only historical count.
Use the actual EACI passage keys to verify the documentary correction.

## §6 Remaining decisions

Changing which sources the proxy uses, or imputing household interview
status from incomplete records, would require a separate decision (#1148).
