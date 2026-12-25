# Prior-Art Ledger — 2297 market_prices, Mali 2021-22

**Search tier used:** ripgrep + git (GitNexus not used).
**Base:** `1ab8d3a92`.

## §1 Task, restated

Serve `ehcvm_prix_mli2021.dta` as a new registered table `market_prices`, one row per
recorded price, at the region x milieu geography the file has. The maintainer ruled a table of
its own, Mali first. The shape must take Burkina Faso 2021-22 later. Burkina is not wired here.

## §2 Existing machinery

| symbol | path | what it does | decision |
|---|---|---|---|
| `community_prices` | `lsms_library/data_info.yml`, Mali `_/data_scheme.yml` | community questionnaire prices, `(t, v, j, u, variety, visit, obs)` | not used; see §3 |
| `row:<source-fingerprint>:<ordinal>` | `data_info.yml` Single Index (`production_obs`) | constructed source-row coordinate | reuse as `price_obs` |
| `source_fingerprint` | `local_tools.py` | source name and sidecar SHA256 | reuse |
| `harmonize_food`, `u` | Mali `_/categorical_mapping.org` | food and unit labels | reuse, unedited |
| `crop_disposition` hook | Mali `2021-22/_/mapping.py` | YAML declares the file, hook reads it labelled and coded | same pattern |
| Site Q | `quantity_audit._SCREENED_COLUMNS` | reports implausible values | extend with `market_prices.Price` |

## §3 Definitions and conventions in force

- **Why this is not `community_prices`.** That table holds what a community questionnaire
  records in a sampled cluster, and it joins households on `v`. This file records prices taken at
  sales points on a monthly calendar. 107,377 of its rows are extracts of the national
  consumer price index. It names no cluster and no market, and it prices non-food goods, services and
  rent. Putting it in `community_prices` would need an invented `v`. This agrees with the
  ruling that it gets its own table.
- Mali `CONTENTS.org`, "2021-22 availability remains unresolved at cluster grain" (GH #821): the
  file "cannot supply this cluster-price contract without a separate design". This is that design,
  and #821's `unsure` verdict is untouched.
- Mali `CONTENTS.org`, GH #1453: community units are respelled and not folded. The food tables do
  fold bone-in and boneless meat to `Kg`. The brief says to follow the food tables, so `u` folds
  and `SourceUnit` keeps the difference (§6).
- Burkina `CONTENTS.org`, "PRICE vs FOCUS instruments" and the catalog 6277 note: its price file is
  a separate collection too, held in `Data/Cross_Section/`.

## §4 Invariants

- No `i`, no `v`. The earlier `map_index` treated an item index without a
  cluster as a legacy household key. Country repaired the name, while a
  direct Wave call exposed `i`. The old build also passed products through
  the household crosswalk. No current label matched a household ID.
- For the framework rebuild, use `price_obs` in `data_info.yml` as evidence
  of a price observation, alongside the existing `v` test for cluster prices.
  With no `i` present, retain `j` at the shared mapping step. This preserves
  the household convention in older files and avoids a second renaming
  rule in `Wave.__getattr__`. The latter approach was withdrawn earlier
  because it would invalidate the whole cache on its own.
- Mali's Makefile is digest-pinned (`Independent Wave Leaves`), so the table takes the YAML path.
- Year, month and week are integers, not calendar columns (`CALENDAR_TABLES` is unchanged).
- Privacy: the hook accepts exactly the twelve known columns. The error counts an extra column and does
  not name it.

## §5 The index, from the data

| key | rows on a repeated key | repeated keys |
|---|---|---|
| region, milieu, year, month, week, product, variety, unit, reading, source | 935 | 422 (383 with different prices) |
| the same without source, or without year | 935 | 422 |
| the same with the served `j` and `u` for the native codes | 14,526 | 6,858 |
| `(t, Region, Rural, j, u)` | 175,111 | |
| `(t, Region, Rural, j, u, price_obs)` | 0 | 0 |

915 of the 935 are rent and 20 are watches. 49 rows are exact copies of an earlier row. All are kept.

So no recorded key is unique, and the index needs a coordinate. Once it has one, the other
fields need not be levels, and leaving them as columns lets a blank stay blank:
`PriceSource` is blank on 4,148 Mali rows.

**Burkina's fit** (profiled without its interviewer column; not wired). 214,270 rows, each
with up to three readings. Prices above zero: 185,954 / 104,789 / 101,465.

- The period is blank on 84,608 rows and mixes weeks and fortnights; the market code is blank on
  the same rows. Neither could be an index level without a sentinel. They become optional columns, with
  province and commune.
- `price_obs` becomes `row:<fingerprint>:<n>/slot:<1-3>`, one row per populated slot.
- Its unit is blank on 129,662 rows, so `u` needs the `Unknown` sentinel.
- What its weight slots measure is not established. They must not go into `Quantity` until it is.

## §6 Open questions for the human

1. **Recorded `Gramme`.** 82,814 rows say 1 gram at about a kilogram's price. Built: as recorded and
   disclosed. Alternative: a registered derivation serving kilograms. It would rest on price
   comparisons for 37 of the 79 foods and would assume the rest.
2. **Unit folding.** Built: `u` as `food_acquired`. Alternative: as `community_prices` (#1453),
   bone-in and boneless apart in `u`.
3. **Collection date.** Built: columns. Alternative: `Year` and `Month` as index levels, which are
   never blank in Mali or Burkina.
4. **Item level on the Wave path.** The framework rebuild now retains `j` on
   price observations. Check cold and warm paths, plus a legacy household
   file using the old `j` name.
5. **All products.** Built: food, goods, services and rent together, told apart by
   `SourceProductCode`. Alternative: food only.

---
### Phase 3 — verification

- `market_prices` — OK (anchored on §3, §5): 175,352 rows from 175,352, unique; every numeric field
  equal to the source row its `price_obs` names. The 14 tests in
  `tests/test_gh2297_market_prices.py` pass cold and in a second process, warm, on `c0954b871`.
- Labels — OK (§2): 134,629 food rows have a `j` that `food_acquired` serves; 4 foods and 128
  non-food items do not match.
- `price_obs` — OK (§2): the `production_obs` form.
- Site Q — OK (§2): 7 rows named, five of code 609 (water connection) and two of 651 (house
  insurance), all in `Kg`. The table raises under `LSMS_QUANTITY_STRICT=1`, and `Feature` then
  drops Mali with a warning.
- Hashes, `1ab8d3a92` to `5ec075694`: 27 of 575 country tables (all Mali), 27 of 2,411 wave tables
  (all Mali 2021-22), 0 of 48 build fingerprints, 0 of 38 import fingerprints. They move because the
  wave's `mapping.py` and the country scheme are inputs of every Mali table. Positive control: the
  withdrawn `Wave.__getattr__` edit moved 575, 2,381 and 48.
- Other tables, cold, `1ab8d3a92` against `1424e9aa3`: 26 of 26 other Mali tables frame-equal (2,983,189
  rows). The reviewer found `panel_ids` and `updated_ids` identical too. Later
  commits change comments, `CONTENTS.org`, docs and tests only.
- Mutants, on `d9da348c4`, each failing at least one test: wiring removed, rows de-duplicated, column
  check loosened, a food spelling removed, a unit spelling removed, screen removed, weeks altered.
- No mutant covers the coverage-matrix docs grouping; it was checked by hand (`Food`).
- Suites on `d9da348c4`: 57 Mali test files, 1,188 passed; 333 configuration and Mali test files
  without the data-gated and slow tests, 9,693 passed and 1 failed. The failure was the pinned list
  of tables without a cluster join (`tests/test_no_v_join_declarative.py`), which now names
  `market_prices`.

### Review round, 2026-12-23 (on `8a2c81291`): text and tests only

- Corrected: the seven rows Site Q names were called one water connection fee. They are five of code
  609 and two of 651. The first version read only the first offenders in the warning.
- `numeraire=` uses the 2021 factor on all rows, though 158,944 of 175,352 are of 2022. Checked
  for all six targets: 2022 prices are 9.6% to 21.5% too high. `convert` is not changed here; the guide
  shows a conversion by `Year`, and a test runs it.
- Disclosed: the household survey's records in `attrs`, the 3,366 fuel rows in `Gramme`, the food rows that match
  `food_acquired` (44,913 of 137,048), and the two unit folds.
- Tests added: source name in `price_obs`, case of the column names, the screen's closing sentence, the
  codes of the seven rows, conversion by `Year`. 17 pass, cold and warm.
- Mutants, each failing the test meant for it: another file's fingerprint in `price_obs`
  (`test_one_row_per_source_row`), column names compared in lower case
  (`test_the_column_check_is_case_sensitive`, both cases), closing sentence changed
  (`test_implausible_prices_are_reported_and_kept`). A first lower-case mutant refused every file,
  because `produitID` has capitals; it was discarded.
- Hashes, `8a2c81291` to `5704ad03d`: 0 of 576 country tables, 0 of 2,415 wave tables, 0 of 49 build
  fingerprints, 0 of 38 import fingerprints.

### Framework follow-up on the item index

The single-wave reader used to rename the product to `i` because the
market observation has neither a household nor a cluster. The presence of
`price_obs` now preserves `j`. Generic legacy household files still receive
the old correction. The only registered table with that marker is
`market_prices`.

At `26587cb75`, compared with `294973497`, the 175,352 rows on all three
routes matched exactly on cold and warm reads after correcting the wave
level name. The only attribute change was the disappearance of the
inapplicable `id_converted` flag from Country and Feature. A separate
source comparison on `132bdcdc0` found 73,594 unit labels normalized
by the country reader, including 39,462 from `kg` to `Kg`. The source unit
text, codes and recorded measurements agree throughout. All 18 market
tests passed. No change to currency conversion or the Burkina Faso scope.
