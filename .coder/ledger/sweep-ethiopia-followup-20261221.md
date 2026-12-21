# Prior-Art Ledger — sweep-ethiopia-followup-20261221 (GH #2133, GH #1959, GH #2156)

> Per-task ledger (copy of `TEMPLATE.md`). Inherits `STANDING.md`; cites
> `CLAUDE.md`, `lsms_library/data_info.yml` and `Ethiopia/_/CONTENTS.org`
> rather than re-copying them. Lane: "Sue (Ethiopia follow-up owner)", the
> follow-up to PR #2228 (merged on development as `24100be54`). Branch
> `sweep/ethiopia-followup-20261221`, base GitHub development `8034b77db`.
> Prior ledger read first: `.coder/ledger/sweep-ethiopia-kg-20261221.md`.
> Rulings: `DECISIONS.org` A3 (lines 453-455): #2133 "optional native
> crop-code column"; #1959 "OVERRIDE (unit facts only): adopt all four as
> registered derivations"; #2156 "namespace ... District by Region at source
> (padded); served District labels change".

**Search tier used:** ripgrep+git floor. The gitnexus MCP server did not
connect (`CONNECTION_CLOSED`); `rg` call-site sweeps stand in for
`gitnexus_impact`, and `git diff --stat` plus the tests for
`gitnexus_detect_changes`.

## §1 Task, restated

Three Ethiopia items, one commit each.

- **#2133.** `crop_production.j` folds ESS crop codes onto one Preferred Label
  (`harmonize_crop`: KALE 56, SPINACH 69 and CABBAGE 52 are all `Leafy
  Greens`). `crop_conversion_factors()` therefore drops the 10 `(t, Leafy
  Greens, Esir *)` keys whose kale and spinach factors disagree, and those
  harvests get no shipped kilogram. Serve the wave's own crop code as an
  optional column `crop_code` on every row, and key the shipped table on it
  by default, so each code gets its own factor.
- **#1959.** Four constructions on W1/W2 sales and W1-W5 sale rows, each a
  REGISTERED derivation (`Ethiopia/_/derivations.yml`): (a) the gram
  component of a kilo/gram answer, read as grams / 1000 (W1 §9 harvest, W1
  §11 sale, W2 §11 sale); (b) W1 §11 `BIRR Decimal` read as hundredths; (c)
  a §9 row holding a sale value but no sold quantity because the sale's unit
  differs from the harvest unit gets the sale's quantity in its own
  `Unit_sold`; (d) the W1 §12 sale with Q7 = 0 and Q8 > 0 is served as 0 kg.
- **#2156.** `cluster_features.District` is ESS `saq02`, a zone code
  repeated across regions. Serve it as region code and zone code, both
  zero-padded (`RRZZ`), so a code names one zone. Check every consumer of
  Ethiopia `District`; report (do not remove) whether
  `transformations.PURCHASE_GAP_QUALIFIED_GEO` becomes redundant for Ethiopia.

## §2 Existing machinery (this task's area)

| symbol | path | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `crop_production_for_wave` | `Ethiopia/_/ethiopia.py` | one wave's `crop_production`; carries a private `_code` (the wave's crop code) on every row it builds (§9, Farm-level, §12 Q3 rows) until the final drop | `tests/test_ethiopia_crop_production_*.py` | extend: serve `_code` as `crop_code`; read the gram / decimal components |
| `_crop_cf_table`, `crop_conversion_factors` | `Ethiopia/_/ethiopia.py` | WB Crop_CF files decoded per wave; `(t, j, u)` national table, drops the Leafy Greens collision keys with a warning | `tests/test_ethiopia_shipped_factors.py` | extend: key on `crop_code` by default, old table behind a kwarg (Malawi's `by_variety` precedent) |
| `malawi.crop_conversion_factors(by_variety=True)` | `Malawi/_/malawi.py` | the same problem solved for Malawi: default keyed on the native grain `crop_variety`, `by_variety=False` returns the collapsed table | `tests/test_malawi_shipped_factors.py` | precedent |
| `SHIPPED_FACTOR_JOIN_LEVELS`, `_shipped_factor_lookup` | `lsms_library/transformations.py` | join keys a shipped table may use; a key the frame lacks is dropped (warned), an ambiguous remainder is refused | `tests/test_shipped_factors.py` | extend by one token, `crop_code` |
| `crop_cf_candidates` | `Ethiopia/_/ethiopia.py` | #2194: reads the W2 crop code out of `production_obs` for the same reason | `tests/test_gh2194_ethiopia_w2_unit_cf.py` | unchanged |
| `_no_sale_reading`, `derive_sect12_sale`, `derive_hh_crop_sale_attachment`, `_attach_sect12_sales`, `_farm_level_rows`, `_move_sect12_sales`, `_inputs_hh_crop_sale` / `_S11_RAW` | `Ethiopia/_/ethiopia.py` | §11/§12 sale reading, attachment and its registered keys (`hh-crop-sale-*`, `sect12-sale-period`) | crop-production tests, `tests/test_derivations.py` | extend for #1959 |
| `quantity_audit._sold_reports`, `transformations._sold_kg_factors`, `comparable_sets` A5 | `lsms_library/` | every sold-quantity consumer keys on `Unit_sold`, never harvest `u` (GH #824, #1569, #2140) | yes | reuse unchanged: the #1959 (c) fill relies on it |
| `ethiopia.cluster_features` (df_edit hook), `_decode_codes`, `CLUSTER_AGRICULTURE_SOURCES` | `Ethiopia/_/ethiopia.py` | appends agriculture-only households and decodes `Region`/`District`/`Rural` by code | `tests/test_1120_ethiopia_locating_covers.py` | extend for #2156 |
| `PURCHASE_GAP_QUALIFIED_GEO`, `_qualified_geo_tokens`, `_median_price_rung`, `Country._valuation_geo`, `Country._add_market_index` | `transformations.py`, `country.py` | District consumers: purchase-gap keys `(Region, District)`, `median_price` keys bare `District`, `market='District'` | `tests/test_purchase_gap_valuation.py`, `tests/test_own_production_valuation.py` | unchanged; measured |

## §3 Definitions & conventions in force

- A shipped conversion table is read at read time and never written into
  `crop_production` (`data_info.yml` `KgFactor`; CONTENTS "Crop-side WB
  conversion factors", GH #852). `crop_code` is a survey answer, not a factor.
- `crop_variety` is "the crop at its NATIVE, un-collapsed grain"
  (`transformations.py`, `SHIPPED_FACTOR_JOIN_LEVELS` comment); Malawi serves
  it as a variety LABEL. Ethiopia's native grain is a CODE whose meaning is
  wave-scoped (GH #1252: 9, 19, 86).
- `Quantity_sold` is in `Unit_sold`, never harvest `u` (`data_info.yml`
  `Unit_sold`; `quantity_audit.py` "SOLD AMOUNTS", GH #1569; GH #824).
- A registered derivation names an operation; its key is stamped AFTER any
  collapse; `inputs` must join to served rows (`CLAUDE.md` "Derived Values";
  `lsms_library/derivations.py`).
- `cluster_features.District` "is not a district" (CONTENTS, "cluster_features
  District is not a district"): `saq02`, labelled "Zone Code" in all five
  cover files (measured, §6 table).

## §4 Invariants & assumptions

- Ethiopia's script-path tables: editing `ethiopia.py` re-warms every Ethiopia
  table (#2228: 25 `_table_cache_hash`, 125 `Wave._input_hash`, 1 fwimp).
- `production_obs` identifies every served line; the index must stay unique
  (`crop_production_for_wave` raises otherwise).
- §12 never overwrites a §11 cell (asserted in `_attach_sect12_sales`).
- The W1 instrument fixes sale and harvest quantities in kilos (+ grams); W2
  fixes the §11 sale in kilos (+ grams); W3 `ph_s11q03_b` is a UNIT selector,
  not grams (wave script colmaps).

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| native crop code | extend (serve `_code`) | already on every row; no new reading |
| code-keyed shipped table | extend `crop_conversion_factors` | Malawi `by_variety` precedent; old table kept behind `by_code=False` |
| join on the code | extend `SHIPPED_FACTOR_JOIN_LEVELS` by `crop_code` | no existing optional native-CODE column fits (`crop_variety` holds labels and is not canonically declared; `Unit_cf_code` is a unit) |
| gram / decimal components | extend the wave colmaps + `crop_production_for_wave` | the readers already exist; a component is one more column |
| sale quantity in its own unit | extend the attach paths | `Unit_sold` already carries the sale's unit downstream |
| namespaced District | extend the `cluster_features` hook | `saq01` reaches the hook as a label; the raw cover holds both codes |

## §6 Open questions for the human

(filled below as measured)

---
### Measurements

All cold, private data roots on n0175 (job 43638242), base `8034b77db`.
Scripts: `/global/scratch/users/ligon/tmp/sue-compute/scripts-ethfu/`
(`build_all.py`, `cmp_tables.py`, `kg2133.py`, `valueonly.py`), outputs under
`out/efu-*`.

**Base build** (`out/efu-base`): every Ethiopia table plus the consumer calls
(`food_expenditures` median_price / purchase_gap / market=District,
`food_prices` and `household_characteristics` market=District, `harvest_kg`
bare and with the shipped table).  `crop_production` 98,350 rows.

#### GH #2133 (`out/efu-h2133a`, the #2133 diff on base)

- `crop_production`: frame-equal to base on every base column; one column
  added, `crop_code` (Int64, 98,350 of 98,350 non-null; equal to the code in
  `production_obs` on all 60,270 W1-W3 rows that state one).
- `harvest_kg` bare, `harvest_kg_factors` bare: frame-equal.
- `crop_conversion_factors()`: index `(t, j, crop_code, u)`, 4,119 rows
  (4,086 under `(t, j, u)`), unique; no DISAGREE drop.
- `harvest_kg_factors(cp, shipped_factors=crop_conversion_factors())`:
  partition shipped 62,727 -> 64,492, none 24,577 -> 22,812, metric 11,046
  unchanged.  Moves: none -> shipped 1,813; shipped -> none 48; no factor
  changes value (62,675 positive harvests shipped under both keys, all agree).
  - gained by wave (positive harvests): 2013-14 503, 2015-16 650, 2018-19
    321, 2021-22 339 = 1,813 (the issue's figures).  By crop: kale 56 on Esir
    1,784, spinach 69 on Esir 29.
  - lost: 48 Leafy Greens rows whose own code has no table row for the unit
    and which the label key served another code's factor (cabbage 52: 41,
    spinach 69: 6, kale 56: 1; Madaberia, Kerchat, Medeb, Joniya, Pieces).
  - `Harvest_kg` total with the table: 13,041,779.67 -> 13,054,539.84 kg
    (+14,227.82 gained, -1,467.65 lost).  `harvest_kg` with the table: 69,794
    -> 71,556 rows (44 only in base, 1,806 only in head, 7 changed on the
    common rows: a Leafy Greens row that gained or lost its factor beside
    another Leafy Greens row that is summed with it there).
- Hash probe of the token alone (`SHIPPED_FACTOR_JOIN_LEVELS` + `crop_code`,
  sed in a clone, uncommitted): 25 / 559 `_table_cache_hash`, 125 / 2,345
  `Wave._input_hash`, 0 / 45 btf, 1 / 38 fwimp, all Ethiopia.  So the
  transformations edit costs nothing outside Ethiopia; the `crop_variety`
  fallback was not needed.
- Tests (node, warm private root of the measured build, `-n 4
  --dist=loadfile`): `test_gh2133_ethiopia_crop_code.py`,
  `test_ethiopia_shipped_factors.py`, `test_ethiopia_crop_codes_1252_wave_meaning.py`,
  `test_ethiopia_crop_production_observations.py`, `test_shipped_factors.py`,
  `test_malawi_shipped_factors.py`, `test_gh2194_ethiopia_w2_unit_cf.py`,
  `test_gh2124_ethiopia_kg_estimate.py`, `test_schema_consistency.py`: 517
  passed.  Two shared tests moved: `test_shipped_factors.py`'s "keyed on
  nothing joinable" fixture named its raw column `crop_code`, which is now a
  join level (renamed `crop_cd`); `test_ethiopia_shipped_factors.py`'s pinned
  harvest totals (above).  `crop_code` sits after `Derivation` and before the
  §9-line columns, so the GH #2124 / #2194 column-order tests are untouched.
- Mutants (`mutate.py`, own data root): code not served (all 0) KILLED;
  table label-keyed by default KILLED; `crop_code` not a join level KILLED;
  a Farm-level row's code lost KILLED.

---
### Phase 3 — verification (fill at task end)
