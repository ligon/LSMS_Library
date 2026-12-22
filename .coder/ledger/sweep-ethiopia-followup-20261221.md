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

**Rulings of 2026-12-21** (maintainer, relayed by the coordinator): Q1 "no
change to `median_price`"; Q2 "serve grams/1000 ... blank kilos = 0, but only
when grams > 0.  Both boxes blank stays blank"; Q3 "serve these sale
quantities in their own unit, with `Value` NA ... key that entry or a
sibling, your call; say which.  Count them per wave"; Q5 "keep the W2 sorghum
row as recorded (2.35 kg, 0 Birr).  Note it in CONTENTS, and say whether Site
Q or a price screen sees it"; Q7 "record the `sample()` race observation in
the ledger as unexplained.  No action"; Q6 the coordinator's, after the PR is
open.  Each entry below keeps its question as asked and says what was done.
Q8 is new and open.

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
- **RULED (b), 2026-12-21: no change.**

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
- **RULED (b) for grams, 2026-12-21; done in `9e1e3481f`.**  `_whole_plus_part`
  takes a required `blank_whole_is_zero`: True at every grams site, False at
  every Birr site (the ruling names grams only; Q8).  The 15 lines are served
  under `kilos-plus-grams` and pinned by
  `test_grams_beside_a_blank_kilos_are_a_sub_kilo_quantity`: W1 section 9, 12
  field rows (3.331 kg); W2 section 11, 3 sales (0.054 kg), two Farm-level and
  one 14 g Sun Flower sale for 0 Birr that now sits on its Kunna row in Kg
  (`sale-quantity-in-sale-unit` too, since its value is a recorded 0).

**Q3 (GH #1959 (c)): a sale quantity in another unit with NO sale value.**
The fill is "section-9 value-only rows", so it needs the row to hold the
sale's value; a holder-crop whose sale line has a quantity in another unit and
a blank value still serves no sale quantity on its row.  Counted with the
inputs superset (`q3count.py`): lines with a positive quantity and a blank
value -- W2 0 (§11) + 2 (§12), W3 0 + 3, W4 4, W5 1; at most 10 rows.
- Options: (a) leave (built); (b) serve the quantity there too.
- Recommendation: (a), within the ruling's words.
- Cost of (b): a second fill condition and a measurement.
- **RULED (b), 2026-12-21; done in the Q3 commit.**  Same key,
  `sale-quantity-in-sale-unit`, not a sibling: the operation is the same (the
  sale's own quantity and unit on the holder-crop's one served row), and the
  blank value is visible in the frame, so a second key would split one
  operation by row shape (CLAUDE.md: "A key names an OPERATION, not a row
  shape").  `derive_sale_quantity_in_sale_unit` loses its `value_sold`
  argument; the section 12 fill takes the line's one served row instead of
  the row holding its value, and those rows carry the section 12 stamp.  Per
  wave (cold, `efu-q23b`): W2 2 (section 12: Chat/Kat 40 Kg, Sugar Cane 150
  Kg), W3 3 (section 12: Berbere 6 Kg, Papaya 20 Bunch Small, Enset 6 Kg), W4
  4 (section 11: Rue, Enset, Sorghum, Banana), W5 1 (section 11: Coffee); W1
  0.  The count matches `q3count.py`'s line count exactly.  Pinned by
  `NO_VALUE` in `test_a_sale_with_no_value_serves_its_quantity`.

**Q5 (GH #1959 (c)): a fill beside a recorded 0 value.**  One W2 row (Sorghum
`12030100704038`, §11 "Yes", 2 kg 350 g, 0 Birr, beside a 4 Quintal harvest)
held Value_sold 0 and no quantity; built: filled (2.35 Kg), since a 0 is a
recorded value and the row held it.  It now counts as a sale row (A5 W2
5,079 -> 5,080).
- Options: (a) keep (built); (b) fill only beside a positive value.
- Recommendation: (a); the line says it sold 2.35 kg.
- Cost of (b): one row; `& value > 0` in `derive_sale_quantity_in_sale_unit`,
  a rebuild, and the W2 counts re-pinned (2,020 -> 2,019).
- **RULED (a), 2026-12-21: kept as recorded.**  Noted in CONTENTS.  No screen
  sees it: Site Q's `Sale_price` (`quantity_audit.py`, `value > 0` in the
  eligibility) and the survey kilogram price screen (a sale is
  `Value_sold > 0`) judge only a positive value; Site Q's `Quantity_sold`
  screens judge its 2.35 Kg and no report names the household (probe
  `efu-tq3`, `probe_siteq.json`); A5 counts it `unit_mismatch`.

**Q6 (coordination, not a ruling): two open branches pin what #1959 moves.**
`git merge-tree` is clean against both, but their tests fail after merge
(measured at `b9e2d145d`, step `efu-tcd`, with crop-disposition's diff
applied: `test_crop_disposition.py -k Ethiopia` gives 1 failed
(`test_I3_sold_identity`) and 11 passed.  The first assertion fails:
`len(missing) == ETHIOPIA_SALES_NOT_IN_CP`, 5 against 6, with no W2 key
left, so the W2 sale it no longer finds is the 0-Birr Sorghum.  The later
Birr and kilogram comparisons were not reached.  Their failure, below, is
expected from reading the code and was not measured.  Crop-kg's key scan,
using the reviewed list read from `3289bf812`, finds exactly
`birr-plus-decimal` unreviewed):
- `sweep/crop-disposition-20261221` (`b1523456b`, still so at `547c651f5`),
  `tests/test_crop_disposition.py::TestServedEthiopia::test_I3_sold_identity`
  compares crop_disposition's section 11 sale with crop_production's.
  crop_disposition serves W1 `Value` as `ph_s11q04_a` only, and W1/W2
  `Quantity` as the kilo part with the grams beside it in `Quantity_g`
  ("never added"; its module docstring gives the reason "as `crop_production`
  does not serve it", which stops being true).  After merge, the Birr of up
  to 239 W1 holder-crops differs by the decimal, the kilograms of the W1 /
  W2 grams lines (230 / 179) differ by the grams, and
  `ETHIOPIA_SALES_NOT_IN_CP` goes 6 -> 5 (the W2 0-Birr Sorghum, Q5).
  Options: compare against `ph_s11q04_a + _b / 100` and `Quantity +
  Quantity_g / 1000`, or serve them.  That branch's call.
- `sweep/crop-kg-20261221` (`a3b7a06e0`, still so at `3289bf812`),
  `tests/test_gh2210_metrology_sales.py::test_every_registered_crop_sale_key_is_reviewed`
  fails on `Ethiopia::crop_production::birr-plus-decimal` (columns include
  `Value_sold`) until it is added to `REVIEWED_OWN_SALE_KEYS`.  It is the
  seller's own answer, BIRR plus its decimal, not an estimate from other
  households.  `sale-quantity-in-sale-unit` and `sect12-q7-zero-sold` do not
  list `Value_sold`, so the scan does not see them.

**Q7 (unexplained test failure, not a ruling): `test_sample.py` lost
Ethiopia's 2018-19 once.**  In one of three full-sequence sweeps at head
(`efu-sweep`, `30f62d970`), `TestSample::test_covers_all_waves_Ethiopia` and
`test_covers_all_waves_Ethiopia_2018_19` saw a `sample()` frame without
2018-19.  Two more full sweeps at `acc34554f`, a fresh-root rerun of the
`requires_s3` part, and the file alone all passed; base ran once and passed.
This branch does not change `sample` (frame-equal), and the root's parquet is
complete afterwards.  The likely cause is concurrent xdist workers
cold-building `sample` in one root, but the transient frame was not caught,
so that is not shown.
- Options: (a) ship, with the record; (b) hold for a `-n 1` reproduction.
- Recommendation: (a).  The failure did not recur, and a race on the shared
  root would not be this branch's.
- Cost of (b): a loop of the same sequence at `-n 3` until it fails, then
  `-n 1`; about 25 minutes per run on a loaded node.
- **RULED (a), 2026-12-21: recorded here as UNEXPLAINED; no action.**

**Q8 (GH #1959 (b), NEW, open): a BIRR Decimal beside a blank BIRR.**  W1
section 11 has 3 lines with a positive decimal and a blank BIRR.  The Q2
ruling reads a blank KILOS beside grams as 0 and names grams only, so these
stay blank (`blank_whole_is_zero=False` at every Birr site; pinned by the
rule test and by `KEYED[BPD]` = 239).
- Options: (a) keep blank (built); (b) read the blank BIRR as 0 and serve
  the hundredths, under `birr-plus-decimal`.
- Recommendation: (a) unless the maintainer meant the Q2 rule for both
  boxes.  A decimal alone is a sale of under one Birr, which is less
  plausible than a sub-kilo quantity.
- Cost of (b): flip one keyword at two sites (the build and the inputs);
  3 lines, under 1 Birr each; a rebuild.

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
  2,179).  Distinct District 69 / 84 / 84 / 105 / 94; each in one Region.
  (This line said 93 for 2021-22 until the final run: that is the
  `market='District'` count below.  Zone `0415` has one EA whose 9 sample
  households have no row in those tables.)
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
  KILLED.  Four by a data-free test that passes unmutated (`n1`, `n2`
  `test_zone_key_pads_both_codes`; `n5`
  `test_a_key_that_is_not_the_ea_prefix_raises`; `n6`
  `test_a_household_with_two_keys_raises`).  The other two, `n3` and `n4`, by
  the build's own EA-prefix guard: the `served` fixture raises
  `ValueError` (2013-14: 5,262 and 1 rows), so the data tests error.
  Neither kill rests on the two tests that were red at that commit (the
  2021-22 pin and test_1120, fixed in `b9e2d145d`).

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

**Second rulings and the development merge (2026-12-21, evening).**  On
`d6cbc6b5a`, as new commits: `9e1e3481f` (Q2, grams beside a blank KILOS),
`3408f0f8c` (the two pins outside the 1959 file that Q2 moves), `4a9a76768`
(Q3, no-value sales; Q5 noted), then `33f41bde1`, a merge of GitHub
development `d84f5ee6d` (cloned from GitHub into
`/local/job43405246/gh-ethfu-dev`; no conflicts).  The merge commit is
published with the next commit (the post-commit hook does not run on a
merge).  Verification of the merged head is below; the record that follows
this paragraph is the first round's, at `acc34554f`.

Cold build, table comparison and base-vs-head hash probe ran at `4c4b38ae6`
(the #1959 commit), which is the last commit to touch code.  Seven commits
in all: one per issue (`857a5ebc2` #2133, `207218c73` #2156, `4c4b38ae6`
#1959), then four corrections.  Each correction is a new commit because a
published commit is never amended:
- `601590370` moves this lane's three CONTENTS entries off the end of the file
  (a merge conflict with crop-disposition).
- `30f62d970` adds a blank-KILOS case to the rules test (mutant `g3`) and
  names the 0-Birr fill and the Q3 counts.
- `b9e2d145d` sets the 2021-22 District pin to 94 and gives the 1120 fixture
  EA ids that begin with their zone.
- `acc34554f` is this ledger.
No hash moves after `4c4b38ae6`: 0 / 559 `_table_cache_hash`, 0 / 2,345
`Wave._input_hash`, 0 / 45 btf and 0 / 38 fwimp, `4c4b38ae6` -> `30f62d970`
(`efu-hhead` vs `efu-hh3`) and `30f62d970` -> `acc34554f` (`efu-hh3` vs
`efu-hh4`).

- **Full cold build, base `8034b77db` vs head** (`efu-base` vs `efu-final`,
  `cmp_tables.py`, 35 tables and calls): 24 frame-equal (every other
  Ethiopia table, `food_expenditures` default and `purchase_gap_median`,
  `factors_bare`).  Moved, each by the item that should move it and by the
  same counts as the per-item runs (the three compose additively):
  `cluster_features` District 2,179 (#2156); `crop_conversion_factors`
  4,086 -> 4,119 on `(t, j, crop_code, u)` (#2133); `crop_production`
  + `crop_code` (#2133) and Quantity 608 / Quantity_sold 3,876 / Value_sold
  239 / Unit_sold 3,542 / Derivation 4,650 (#1959); `factors_shipped` 1,861
  rows (#2133: 1,813 + 48); `harvest_kg_bare` +51 rows, 557 changed (#1959);
  `harvest_kg_shipped` -44 / +1,857 rows, 564 changed (#2133 -44 / +1,806 / 7,
  #1959 +51 / 557); `median_price` 24,316 Expenditure cells (#2156);
  `market='District'` three calls, `m` relabelled only (#2156).
- **Hash probe** (`hashprobe.py` / `hashcmp.py`), clean base `efu-hbase`
  (`8034b77db`, no patch) vs head `4c4b38ae6`: `_table_cache_hash` 25 / 559,
  `Wave._input_hash` 125 / 2,345, btf 0 / 45, fwimp 1 / 38 -- all Ethiopia.
  Positive control (a no-op statement in `local_tools.df_data_grabber`, in
  the step's clone only): 559 / 559, 2,315 / 2,345 (30 `None` both sides),
  45 / 45, 11 / 38.
- **Mutants**: #2133 4 / 4 killed; #2156 6 / 6 killed; #1959 14 run, 12
  killed at `4c4b38ae6` (`mut1959.py`); `g3_blank_whole_filled` SURVIVED (a
  blank KILOS with no grams read as 0), so `30f62d970` adds that case to the
  rules test and it and a second form (`g3b`) are KILLED there
  (`mut1959b.py`); `s6_inputs_drop_grams` SURVIVED and is equivalent: the
  `inputs` selection keeps any line with KILOS recorded, so the grams cannot
  change membership (a blank KILOS stays blank either way).  So the grams
  read in `inputs_sale_quantity_in_sale_unit` is dead for membership; it
  only makes `_q` the quantity the build fills.  A mutant
  removing the served-line mask from the §11 fill was not run: equivalent
  (an unserved line's value is already blanked, so nothing is filled there).
- **Tests**:
  - Every Ethiopia-named test file plus `test_derivations.py`,
    `test_schema_consistency.py`, `test_shipped_factors.py`,
    `test_malawi_shipped_factors.py`, `test_gh218*`, `test_gh1578*`,
    `test_purchase_gap_valuation.py`, `test_gh1603*` (step `efu-final` at
    `4c4b38ae6`, cold private root, `-n 4 --dist=loadfile`): 1,875 passed, 3
    skipped, 1 xfailed, **2 failed**, both in #2156: the 2021-22 District pin
    (93; it is 94, see the #2156 measurements) and
    `test_1120_ethiopia_locating_covers.py`'s synthetic hook, whose EA ids
    `'E'` / `'N'` the new prefix assertion refuses.  Fixed in `b9e2d145d`
    (pin 94; fixture ids `'0401E'` / `'0401N'`, District asserted as
    `'0401'`); those two files then 46 passed (`efu-tfix`).  The #2156 commit
    had run its own file data-free only, which is how the pin went unmeasured.
  - **Green at `acc34554f`** (step `efu-final2`, the same selection, COLD
    private root, `-n 4 --dist=loadfile`): 1,876 passed, 4 skipped, 1
    xfailed, 0 failed.  The fourth skip is
    `test_gh1038_ethiopia_interview_date_na.py::test_warm_interview_date_has_no_placeholder`,
    which skips when no `var/interview_date.parquet` is cached (the root was
    cold; `efu-final` had built first).
  - `test_a5_sale_above_harvest.py` whole file: 50 passed at `4c4b38ae6` and
    again at `acc34554f`.
  - Content sweep, files not named for Ethiopia that read Ethiopia or the sale
    columns (`rg -l Ethiopia tests | xargs rg -l 'Quantity_sold|...'`, 23
    files; `tsweep.sh`) at `30f62d970`: data-free 2,012 passed, 2 skipped;
    `requires_s3 -k Ethiopia` 61 passed, 3 skipped.  The first `requires_s3`
    run (`efu-sweep`) failed twice in `test_sample.py`: Ethiopia's `sample()`
    frame lacked 2018-19.  Full sequence (data-free part, then `requires_s3`,
    one root): head failed 1 of 3 runs (`efu-sweep` at `30f62d970`;
    `efu-sweep2` and `efu-sweep3` at `acc34554f` passed, 2,012 + 61 each);
    base failed 0 of 1 (`efu-sweep-b`, 2,003 + 40).  The `requires_s3` part
    alone in a fresh root passed at head (61) and base (40), and so did
    `test_sample.py -k Ethiopia` alone at both.  The failed root's
    `var/sample.parquet` holds all five waves under a five-wave manifest, and
    `sample` is frame-equal base vs head.  Unexplained: see Q7.
  - `rg -l CONTENTS.org tests`: `test_no_build_input_in_contents_org.py`,
    `test_notes.py`, `test_pr_docs_lane.py` ran in the sweep's data-free part.
- **Merge-tree at `b9e2d145d`**: clean against development `094e4e68c` (the
  sucoder origin), framework-g123 `fe296216d` and its GitHub tip
  `6e3ea2a68`, crop-disposition `547c651f5`, crop-disposition-note
  `4fe04453b`.  GitHub development is now `cb79949e3` (21 commits past
  `8034b77db`; object not held, no fetch): the only file both sides touch is
  `transformations.py`, and `git merge-file` of its three versions (GitHub
  raw via `gh api`) is clean.  crop-kg `3289bf812` conflicts with this head
  in `AGENTS.md` and Ethiopia `CONTENTS.org`, and with the base `8034b77db`
  in the same two files (its merge-base is `5b50bfdea`): inherited.  With
  base + crop-kg resolved by union (`696850649`, a local commit object, no
  ref), this head merges clean.
- `git diff --check 8034b77db...HEAD`: clean.

### Draft PR body (NOT posted)

Title: Ethiopia: crop code served, unit facts read (grams, Birr decimals, sale
units, Q7 = 0), District keyed by Region

Resolves #2133.  Resolves #1959.  Addresses #2156 (stop-question Q1 below).

Follow-up to #2228.  Rulings: DECISIONS.org A3.

**#2133.** `crop_production` serves the wave's own ESS crop code as an
optional `crop_code` column (Int64, every row).  `crop_conversion_factors()`
is keyed on `(t, j, crop_code, u)` by default, so kale and spinach, both
`Leafy Greens`, keep their own factors: 4,086 -> 4,119 keys, no DISAGREE drop.
With the shipped table, 1,813 harvests gain a factor (kale on Esir 1,784,
spinach 29) and 48 lose one that another code's factor had served; no factor
changes value.  Harvest_kg 13,041,779.67 -> 13,054,539.84 kg.

**#2156.** `cluster_features.District` is `RRZZ`: Region code and zone code,
two digits each, from the household cover; it is the first four characters of
`v`, asserted.  Served labels change on all 2,179 rows; distinct 69 / 84 / 84
/ 105 / 94 by wave, each in one Region (17-20 bare codes per wave named a
different zone in each Region).  `sample` and `purchase_gap_median` are
frame-equal (so `PURCHASE_GAP_QUALIFIED_GEO` is now redundant for Ethiopia;
kept).  `median_price` moves 24,316 cells (-0.8% to -1.7% by wave): it used to
pool zones of several Regions.  `market='District'` relabels `m` only.  Not a
registered derivation (two recorded codes re-spelled, visible in `v`).

**#1959.** Four registered derivations (`Ethiopia/_/derivations.yml`):
`kilos-plus-grams` (W1 section 9 and 11, W2 section 11: 817 / 179 rows),
`birr-plus-decimal` (W1: 239), `sale-quantity-in-sale-unit` (a section 9 row
holding a sale value but no quantity because the sale was in another unit now
carries the sale quantity in its own `Unit_sold`: 2,020 / 736 / 360 / 418,
W2-W5), `sect12-q7-zero-sold` (Q7 = 0 beside a positive Q8 is 0 kg: 2 / 2).
W1 harvest +247.013 kg; sold kilograms by wave 450,281 / 1,019,240 / 535,617 /
353,821 / 843,639 (from 450,171 / 616,710 / 436,767 / 338,230 / 804,636).
Value-only sale rows 1 / 2,020 / 736 / 361 / 420 -> 1 / 1 / 0 / 1 / 2.  Site Q
names 7 + 1 + 1 + 1 new rows; no wave newly raises under
`LSMS_QUANTITY_STRICT=1`.  A5 Ethiopia W2 (142, 12, 10, 13) -> (155, 13, 10,
0).

**Cost.** Ethiopia only: 25 / 559 `_table_cache_hash`, 125 / 2,345
`Wave._input_hash`, 0 / 45 btf, 1 / 38 fwimp (positive control moves all).

**Tests.** New: `test_gh2133_ethiopia_crop_code.py`,
`test_gh2156_ethiopia_district_zone.py`, `test_gh1959_ethiopia_unit_facts.py`.
Re-pinned with measured values: shipped-factor totals, A5 Ethiopia W2, the
section 11/12 counts, synthetic H1 / H4 / H9, and the 1120 fixture's EA ids.
Mutants: #2133 4 / 4, #2156 6 / 6, #1959 14 / 15 killed (`g3`, a blank
KILOS read as 0, only after a new test case; `s6` survives and is
equivalent).

**Stop-questions (ledger section 6).** Q1 (a) for `median_price`: the literal
condition is met only by Tanzania 2020-21's `Mbozi`, recommend not.  Q2 a blank
KILOS beside GRAMS stays blank (15 lines, 3.385 kg).  Q3 a sale quantity in
another unit with no value is not served (at most 10 lines).  Q5 one W2 row is
filled beside a recorded 0 Birr.  Q6 crop-disposition's `test_I3_sold_identity`
and crop-kg's reviewed-key scan fail after merge with this branch.  Q7
`test_sample.py` lost Ethiopia 2018-19 in 1 of 3 full sweeps at head (0 of 1
at base); unexplained.

### Draft close comments (NOT posted)

- **#2133**: "Fixed in PR <n>: `crop_production` serves `crop_code`, and
  `crop_conversion_factors()` is keyed on it, so kale and spinach keep their
  own factors (4,119 keys, no drop; 1,813 harvests gain a shipped factor, 48
  lose one another code had served). -- Sue (Ethiopia follow-up owner)"
- **#1959**: "Fixed in PR <n> under ruling A3: grams / 1000, Birr decimal as
  hundredths, section-9 value-only rows filled with the sale's own quantity
  and unit, and Q7 = 0 served as 0 kg, each a registered derivation.
  Value-only rows by wave 1 / 2,020 / 736 / 361 / 420 -> 1 / 1 / 0 / 1 / 2.
  Edge cases left as built are listed in the PR (blank KILOS, no-value sales,
  one 0-Birr fill). -- Sue (Ethiopia follow-up owner)"
- **#2156** (only after Q1 is answered (b)): "District is now Region + zone,
  `RRZZ`, in PR <n>; `median_price` keys it without change since no other
  country shares a code across Regions except Tanzania's Mbozi, one district
  under two Region labels. -- Sue (Ethiopia follow-up owner)"
