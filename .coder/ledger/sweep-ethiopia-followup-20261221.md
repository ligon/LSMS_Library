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

**Q1 (GH #2156, ruling A3 (a)): add the (Region, District) key to
`median_price` too?**  A3: "only if another country shares codes across
Regions."  Census (cold, every country whose `cluster_features` serves both
columns -- Burkina Faso, GhanaAHIES, India, Malawi, Niger, Nigeria, Tanzania,
Uganda; `scripts-ethfu/district_census.py`, `out/efu-dcen*/`): no country
shares a District value across Regions in any wave, except Tanzania 2020-21,
where the one shared value is `Mbozi` (Mbeya and Songwe) -- most likely ONE
district under two Region labels (Songwe was carved out of Mbeya), which a
(Region, District) key would split rather than separate.
- Options: (a) add it in `_median_price_rung` (framework); (b) do not.
- Recommendation: (b).  The literal condition is met only by a label that a
  split would make worse; Ethiopia's collisions are removed at source.
- Cost of (a): a `transformations.py` edit; moves Tanzania 2020-21 Mbozi's
  District cells (not measured); the purchase-gap rung already splits it "at
  no fill today" (CLAUDE.md).
- Not done here.

**Q2 (GH #1959 (a)): a GRAMS box beside a BLANK KILOS box.**  W1 section 9
has 12 such lines (3.331 kg), W2 section 11 has 3 (0.054 kg), W1 section 11
none; W1 has 3 BIRR Decimals beside a blank BIRR.  Built: a blank whole stays
blank (the line is served as before).  A3 says "grams/1000" and does not say
what a blank KILOS means.
- Options: (a) keep blank (built); (b) read the blank as 0 and serve the
  grams.
- Recommendation: (a).  Storage tells a recorded 0 (52 / 3 / 7 lines) from a
  blank, and nothing in the instrument says a blank KILOS is 0.
- Cost of (b): +3.385 kg over 15 lines and 3 Birr values; a one-line change
  in `_whole_plus_part`.

**Q3 (GH #1959 (c)): a sale quantity in another unit with NO sale value.**
The fill is "section-9 value-only rows", so it needs the row to hold the
sale's value; a holder-crop whose sale line has a quantity in another unit and
a blank value still serves no sale quantity on its row.  Counted with the
inputs superset (`q3count.py`): lines with a positive quantity and a blank
value -- W2 0 (§11) + 2 (§12), W3 0 + 3, W4 4, W5 1; at most 10 rows.
- Options: (a) leave (built); (b) serve the quantity there too.
- Recommendation: (a), within the ruling's words.
- Cost of (b): a second fill condition and a measurement.

**Q5 (GH #1959 (c)): a fill beside a recorded 0 value.**  One W2 row (Sorghum
`12030100704038`, §11 "Yes", 2 kg 350 g, 0 Birr, beside a 4 Quintal harvest)
held Value_sold 0 and no quantity; built: filled (2.35 Kg), since a 0 is a
recorded value and the row held it.  It now counts as a sale row (A5 W2
5,079 -> 5,080).
- Options: (a) keep (built); (b) fill only beside a positive value.
- Recommendation: (a); the line says it sold 2.35 kg.
- Cost of (b): one row; `& value > 0` in `derive_sale_quantity_in_sale_unit`,
  a rebuild, and the W2 counts re-pinned (2,020 -> 2,019).

**Q4 (GH #1959 (d)): the issue names one W1 Q7 = 0 line; the file has two.**
Both are served as 0 kg (one Farm-level, one W1 section 12 Q3 harvest row),
and W2 has two more.  Informational; nothing to decide unless the ruling meant
only the one line.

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

#### GH #2156 (`out/efu-h2156a`, #2133 + the #2156 diff)

- Idiosyncrasy: the served "District" is the cover's `saq02` "Zone Code",
  numbered within `saq01` (Region): 17 / 19 / 19 / 20 / 20 codes under more
  than one Region; '1' (W1-W3, int8) vs '01' (W4/W5, str).  The EA id begins
  with the two codes padded on 100% of covers (3,969 / 5,262 / 4,954 / 6,770 /
  4,959 households).
- `cluster_features`: 2,179 rows both sides; only `District` moved (all
  2,179).  Distinct District 69 / 84 / 84 / 105 / 93; each in one Region.
- `sample`: frame-equal.
- `market='District'` (`food_expenditures` 264,091, `food_prices` 263,627,
  `household_characteristics` 25,528): rows and values equal ignoring `m`;
  `m` a strict refinement (17 / 19 / 19 / 20 / 20 base labels split, 0
  merge; distinct 21 / 22 / 22 / 27 / 27 -> 69 / 84 / 84 / 105 / 93).  The
  head `household_characteristics` call also printed a `RuntimeWarning`
  ("Issue with categorical mapping: s1q06"): the roster's cold build, which the
  base run had paid in an earlier call of the same session; not this change.
- `purchase_gap_median`: frame-equal (264,885).  So
  `PURCHASE_GAP_QUALIFIED_GEO` is REDUNDANT for Ethiopia now; kept.
- `median_price` (basis='total'): same rows valued (`valuation_sources`
  identical), 24,316 Expenditure cells moved (5,486 / 6,502 / 4,019 / 4,926 /
  3,383); totals -0.84% / -1.68% / -0.83% / -1.30% / -1.33% (Birr in
  CONTENTS).  `_median_price_rung` keys bare District: it used to pool zones of
  several Regions.
- Not a registered derivation: two recorded codes re-spelled, visible as the
  row's own `v[:4]`; the ruling asked for none.  (A judgement; say so in the
  PR.)
- Tests (node, `-n 2 --dist=loadfile`): `test_gh2156_ethiopia_district_zone.py`
  16 passed; `test_purchase_gap_valuation.py -m "not requires_s3"` 87 passed,
  2 skipped, 1 xfailed.
- Mutants (`mut2156.py`, step `efu-m2156` at `207218c73`): unpadded codes,
  zone code alone, hook skips namespacing, agriculture-only rows keep the bare
  code, EA-prefix check silent, a household with two keys kept -- 6 / 6
  KILLED.

#### GH #1959 (`out/efu-h1959a` / `efu-h1959b`, #2133 + #2156 + the #1959 diff)

Base for the crop tables is `out/efu-h2133a` (`crop_production` does not read
`cluster_features`, so #2156 does not move it).  Scripts `meas1959.py`,
`detail1959.py`, `rows1959.py`, `vo1959.py`, `vo1959b.py`.

- Idiosyncrasy: W1/W2 write a crop quantity as KILOS + GRAMS boxes and W1 a
  sale value as BIRR + BIRR Decimal; the same name `ph_s11q03_b` is GRAMS in
  W1/W2 and a UNIT selector in W3.  The sale has its own unit (W1/W2 kg by
  instrument, W3-W5 a selector) while the W2-W5 harvest is in any unit, and a
  sale quantity attached only where the two agreed.
- Raw component counts (read by `vo1959.py`): W1 s9 609 lines with KILOS and
  GRAMS > 0, 247.113 kg (one with no crop code, 0.1 kg; 52 with KILOS 0); 12
  with KILOS blank, 3.331 kg.  W1 s11 230 lines, 109.771 kg (3 KILOS 0; none
  blank).  W2 s11 179 lines, 79.51 kg (7 KILOS 0); 3 KILOS blank, 0.054 kg.
  W1 decimals 239 lines, 20.18 Birr; 3 beside a blank BIRR.  The issue's 250.4
  / 109.8 / 79.6 kg and "242 decimals, 3 without Birr" reconcile exactly.
- `crop_production`: 98,350 rows both sides; cells Quantity 608,
  Quantity_sold 3,876, Value_sold 239, Unit_sold 3,542, Derivation 4,650.
  Keyed rows: kilos-plus-grams 817 / 179 (W1/W2), birr-plus-decimal 239,
  sale-quantity-in-sale-unit 2,020 / 736 / 360 / 418 (W2-W5; 1,074 / 355
  from section 12 in W2 / W3), sect12-q7-zero-sold 2 / 2 (W1/W2).
- Totals: W1 Quantity +247.013 kg (608 rows, 51 were 0); Quantity_sold by wave
  450,171.47 -> 450,281.241, 616,710 -> 1,019,239.51, 232,182.78 ->
  294,845.88, 51,947.1 -> 63,548.2, 88,113 -> 120,374; W1 Value_sold +20.18
  Birr.  Sold kg (`_sold_kg_factors`): 450,171.47 -> 450,281.241; 616,710 ->
  1,019,239.51; 436,766.55 -> 535,616.888; 338,230.301 -> 353,820.801;
  804,636 -> 843,638.5 (rows 9,232 -> 9,236; 5,737 -> 7,758; 1,561 -> 2,025;
  982 -> 1,142; 1,230 -> 1,449).
- Value-only field rows (positive value, no quantity, not Farm-level, not a W1
  s12 Q3 row): 1 / 2,020 / 736 / 361 / 420 -> 1 / 1 / 0 / 1 / 2.  Left: W1
  linseed and W2 s12 sugar cane (quantity blank), W4 coffee and W5 kale (0 with
  no unit), W5 mangoes (two units).
- `harvest_kg` bare and shipped: +51 rows, 557 changed, W1 only, +247.013 kg;
  `harvest_kg_factors` bare / shipped and `crop_conversion_factors`
  frame-equal.
- Site Q: new W1 Quantity low 7 (kilos 0 + 2-120 g), W2 Quantity_sold high 2
  -> 3 (s12 Chat 114,800 kg for 5,330 Birr), W5 Quantity_sold high 1 (Bananas
  12,000 kg for 500 Birr), W2 Sale_price high 1 (Potato 4 kg for 4,000 Birr
  beside a 5 Quintal harvest).  Every wave already had a report, so no wave
  newly raises under `LSMS_QUANTITY_STRICT=1`.
- A5: W2 (142, 12, 10, 13) -> (155, 13, 10, 0); the new "above" is Barley 50
  kg + 1 g sold against 50 kg harvested (`07110401603037`).  no_part ->
  unit_mismatch 473 / 185 / 68 / 68, W2 474.  The extra W2 row (sale rows
  5,079 -> 5,080) is `12030100704038` Sorghum: harvest 4 Quintal, §11 "Yes",
  2 kg + 350 g, value 0 Birr recorded.  It held Value_sold 0 and no quantity,
  so the fill serves 2.35 Kg there (2,019 of W2's 2,020 keyed rows held a
  positive value; `odd1959.py`, `odd1959raw.py`).
- Tests moved (all re-pinned with the measured value and a dated comment):
  `test_ethiopia_shipped_factors.py` (W1 +247.013 kg on every total),
  `test_a5_sale_above_harvest.py` PINNED Ethiopia W2,
  `test_ethiopia_crop_production_1253_sect11_sales.py` W1 q0 3,144 -> 3,143,
  `test_ethiopia_crop_production_empty_row_filter.py` (synthetic H1 / H4 serve
  their sale quantity; value-only counts 338 / 70 / 141 / 245),
  `test_ethiopia_crop_production_sect12.py` (synthetic H9),
  `test_ethiopia_crop_production_sect12_harvest.py` (one moved W1 sale carries
  the Q7 key), `test_gh2194_ethiopia_w2_unit_cf.py` (the Other harvest's 4 kg
  sale), `test_gh1457_ethiopia_multi_plot_sales.py` and
  `test_ethiopia_crop_production_observations.py` (their raw oracles add the
  decimal / grams).

---
### Phase 3 — verification (fill at task end)
