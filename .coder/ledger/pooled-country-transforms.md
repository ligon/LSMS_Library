# Prior-Art Ledger: transforms on a frame of several countries

> Inherits `STANDING.md`. Search tier: ripgrep and git (no GitNexus index here).

## Task
`total_labor_days` on a `Feature('plot_labor')` frame groups by `(t, i)` and adds households of
different countries. Find every public function that does the like, and make it keep countries
apart or refuse. The kilogram ladder comes in its own change (its edits rebuild Ethiopia,
GhanaLSS and Uganda).

## Prior art
| what | where | used how |
|---|---|---|
| `_crop_inferred_kg_factors` | `transformations.py` (GH #1475) | reused: the sold, nitrogen and seed factors now go through it |
| `_country_index_for_transform`, `_LEVEL_ORDER` | `transformations.py` (GH #1159, #1160) | unchanged; the crop reducers already keep `country` |
| `food_audit._scope`, `prepare_demand_inputs` | refuse several countries | the refusals here follow them |
| Site Q ladders of the newer tables | `quantity_audit.py` | already keyed on `country`; the default ladder now is too |

## Design
- `_pooled.per_country` runs the unchanged function on each country's rows, so a pooled result is
  the separate results by construction. A frame without `country` never reaches it.
- `country` comes first in the index. A missing country label raises. An error names its country.
- `attrs` a function writes become `{country: record}`; those it passes on stay. The crop, input and
  `tlu` functions, which kept `country` before, still write one record for the whole frame.
- A side input holding one country's data (`geo=`, `price=`) must be keyed by `country` when the
  frame holds several. A definition (`groups=`, `weights=`) may be shared.
- `median_price_valuation` takes `country` as a grouping key instead: one pass over the frame.
- `asset_index` ignores a `Quantity` column that is empty for a country, since `Feature` adds it.
- Site Q: `country` bounds each cell but is not part of a rung's name, so a report reads as before.

## Measured
Base `06f9c9ddc`, 2026-12-24 (development `d302d4a1f` merged afterwards), cold private data roots, the same pickled frames under both.
E+M+N is Ethiopia, Malawi, Nigeria; EHCVM is Benin, Burkina Faso, Mali, Niger, Senegal, Togo.
"Wrong" counts result rows (per country) that base served with another value, or lost.

| function | E+M+N wrong / rows | EHCVM wrong / rows | rows lost in EHCVM |
|---|---|---|---|
| `total_labor_days` | 0 / 60,790 | 2,821 / 48,051 | 1,453 |
| `total_family_labor_days` | 0 / 60,051 | 2,719 / 47,056 | 1,401 |
| `total_hired_labor_days` | 0 / 32,454 | 1,122 / 30,469 | 569 |
| `roster_to_characteristics` | 0 / 145,517 | 16,579 / 116,078 | 11,619 |
| `dependency_ratio` | 0 / 139,798 | 13,917 / 114,488 | 7,686 |
| `farm_size` | 0 / 78,996 | 4,393 / 43,181 | 2,255 |
| `nb_plots` | 0 / 88,704 | 2,827 / 44,604 | 2,325 |
| `livestock_engaged` | 0 / 51,147 | 0 / 40,671 | 501 |
| `asset_index` | 8,745 / 105,674 | 78,354 / 101,715 | 7,732 |
| `food_expenditures_from_acquired` | 0 / 1,795,047 | 59,754 / 1,867,633 | 30,295 |
| same, `basis='total', valuation='median_price'` | 122 / 2,365,183 | 153,845 / 2,353,671 | 30,153 |
| `food_acquired_valued`, `median_price` | 122 / 2,378,093 | 93,909 / 2,740,300 | none |
| `food_acquired_valued`, `own_price` | 0 / 2,378,093 | 1,697 / 2,740,300 | none |
| `median_price_valuation` of harvests | 11,842 / 361,448 | 79,932 / 206,276 | none |
| Site Q, `food_acquired.Quantity`, high / low verdicts | 1 / 12 | 14 / 24 | none |
| Site Q, `crop_production.Quantity`, high / low verdicts | 0 / 0 | 1 / 2 | none |
| `crop_disposition.summary` (Mali, Burkina Faso) | not served | 8 / 8 | 4 |

Even where no household id is shared (E+M+N) base dropped the `country` level of every function
whose rows it merges.
- `sold_kg_factors`, `nitrogen_kg`, `seed_kg`: 0 rows differ in either set; the fault shows on
  synthetic frames only. `fertilizer_rate`, `hdds`, `fcs`: synthetic only, not run on real ones.
- `rcsi` raises on these two frames before and after: some countries field strategies outside the
  five-term battery. On Burkina Faso and Mali together it works, and equals the separate calls.
- Head: every function above equals its separate calls on both sets, 0 rows differing. A separate
  call is one on the country's rows with `attrs['country']` set. A bare `.xs()` slice can differ:
  without the name, `median_price_valuation` finds no `unit_kg` table and gives another value for
  30,480 of Ethiopia's 98,350 harvests, `fertilizer_rate` by parcel loses rows (Malawi 14,909 of
  47,308 left), and `asset_index` gives no row where `Quantity` is all empty.
  `crop_disposition.summary` gives 0 for a response a country never has, where one country alone
  has no such column.
- Without `country`: 516 calls (each country's own frame, and its slice) give a frame and `attrs`
  identical to base, or the same error. Site Q's reports for each country alone are identical.
- Slice against `Country(...)`: `Feature` adds `currency`, renames levels and stores some as
  `string` rather than `str`. It also drops Niger's `visit`, so 49 of 428,634 Niger cells of
  `median_price` differ from the Country frame's. That is the frame, not the transform.
- Memory, GhanaLSS and Malawi `food_acquired`, 3,041,166 rows, peak GB base / head: expenditures
  1.11 / 0.92, `food_acquired_valued` 3.03 / 2.00, total basis 3.03 / 2.00, Site Q 1.08 / 1.11.
  Times are equal within 2 s.
- Caches: 0 of 585 table, 0 of 2,475 wave, 0 of 53 build and 0 of 38 framework hashes move.

## Not covered
`conversion_to_kgs`, `food_kg_factors`, `food_quantities_from_acquired` and
`food_prices_from_acquired` still merge countries; the test lists them as `FAULTY`. The guard
sees the modules in its `MODULES`; a transform added to another module is not noticed, though a
new module is.
