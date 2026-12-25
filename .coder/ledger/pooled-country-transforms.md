# Prior-Art Ledger: transforms on a frame of several countries

> Inherits `STANDING.md`. Search tier: ripgrep and git (no GitNexus index here).

## Task
`total_labor_days` on a `Feature('plot_labor')` frame groups by `(t, i)` and adds households of
different countries. Find every public function that does the like, and make it keep countries
apart or refuse. The kilogram ladder came in its own change (its edits rebuild Ethiopia,
GhanaLSS and Uganda): see the last sections.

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

## The kilogram ladder
- `food_kg_factors`, `food_quantities_from_acquired` and `food_prices_from_acquired` go through
  `per_country`, so a country's factors come from its own purchases only.
- `conversion_to_kgs` refuses several countries: its answer, `{unit: kg}` or an `(item, unit)`
  frame, has nowhere to say whose unit it is.
- `unit_kg=` and `no_kg=` declare something about some countries. On several they are given as
  `{country: declaration}`, and a country left out has none. A plain one is refused: 100 kg to the
  quintal is Ethiopia's (GH #919).
- `serve_waves=` with several countries: each country's factors still read all its waves (GH #1487).

Measured on the frames above, base `c0f88c3f4`. "Wrong" counts rows with another value; the rows
lost are among them.

| function | E+M+N wrong / rows | EHCVM wrong / rows | rows lost in EHCVM |
|---|---|---|---|
| `food_kg_factors` | 24,419 / 2,378,093 | 819,570 / 2,740,300 | none |
| `food_quantities_from_acquired`, `'kgs'` | 24,404 / 2,376,445 | 877,538 / 2,381,200 | 44,143 |
| same, `'units'` | 0 / 2,373,409 | 21,362 / 2,429,226 | 10,759 |
| `food_prices_from_acquired`, `'kgvalue'` | 18,878 / 1,791,553 | 627,530 / 1,792,307 | 8,009 |
| same, `'unitvalue'` | 0 / 1,791,554 | 10,242 / 1,792,338 | 8,014 |
| `conversion_to_kgs` | 34 / 1,084 | 414 / 641 | now refused |

- Head: 0 rows differ from the separate calls. No country here records `Price`, so `'kgprice'`
  and `'unitprice'` raise as before; synthetic frames cover them.
- Without `country`: 162 calls give a frame and `attrs` identical to base, or the same error.
- Niger: `Feature` merges the `visit` level of `food_acquired`, so factors estimated from its frame
  differ from those of `Country('Niger').food_quantities()` (110,043 of 457,381 rows, 0.14% of the
  kilograms) when the call is given Niger's own declarations. Without them 124,401 rows differ and
  the kilograms are 11.9% higher, because Niger's `no_kg` excludes stock cubes. That is the frame, not the transform; the other five agree in every row.
- Caches (base `6f2ac938e`): 86 of 587 table hashes move, all 30 of Ethiopia, 22 of GhanaLSS and 34 of Uganda, with
  576 of 2,489 wave hashes and those three framework hashes; 0 of 53 build hashes.
  On one data root, base and then head: the three countries' `nutrition`, `food_quantities` and
  `food_prices` are rebuilt and equal base exactly, `attrs` included.
- Memory, GhanaLSS and Malawi `food_acquired`, 3,041,166 rows, peak GB base / head: factors
  2.76 / 1.95, quantities 3.64 / 2.20, prices 2.74 / 1.72; no slower.
- The food functions read no unit declaration from `attrs`: a direct call uses `unit_kg=` or none.
  `Country(...)` and `Feature('food_quantities')` pass each country's own.

## Messages, after the review of the kilogram ladder
Reuses `UnmatchedNoKgCellWarning`'s pattern (`Mali: ...`, from `attrs['country']`). No value moves.
- `UnmatchedCountryWarning` (`_pooled.py`): a declaration names a country with no rows in the frame.
- `StatedVsInferredKgWarning` and `UnpriceableRowsWarning` start with the country where the frame
  says it, so also on `Country(...)` and `Feature(...)` tables. The crop side's estimate names it too.
- `is_record` now reads any mapping to something other than numbers or text as keyed by country, `None`
  included, and a table of numbers is always plain, even when its labels are the frame's countries.
- Empty pooled frames have no country to select. In `_pooled.per_country`, use the existing
  empty-result path without country-keyed declarations. A row-wise function needs no
  country-indexed geography there. Reducers retain side tables for schema metadata. Passing the country
  record through again sent `food_kg_factors` or `food_acquired_valued` back to the dispatcher.
  Preserve the index and counts of a call with no declaration. Test the empty slice alongside
  the existing one-country and several-country cases in `tests/test_pooled_country_transforms.py`.
- A single-country slice supplies its own warning name and structured country field,
  even if a stale attribute names another country.
- Not changed: a generator as `serve_waves=` is used up on one country as well; it takes a collection.

## Not covered
The guard sees the modules in its `MODULES`; a transform added to another module is not noticed,
though a new module is.
