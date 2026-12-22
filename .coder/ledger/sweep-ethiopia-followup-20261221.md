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
- Cost of (b): flip one keyword at the four Birr sites (the rule function,
  the section 11 build, and the two inputs callables); 3 lines, under 1 Birr
  each; an Ethiopia re-warm.

**Observation for the maintainer (Q2, no question).**  Two of the 15 lines
the Q2 ruling serves are W2 Farm-level sales of 20 g for 416 Birr (Sorghum)
and 20 g for 170 Birr (Teff), both household `01040101204081`.  Site Q names
both (`Sale_price` high, 20,800 and 8,500 Birr per kg, ratios 2,189.5 and
607.1).  My reading, not tested: 20 kg written in the GRAMS box.  Served as
ruled; Site Q's report is the disclosure.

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

#### Second rulings, Q2 and Q3 (`out/efu-q23` vs `out/efu-q23b`)

`d6cbc6b5a` against the same tree with both rulings applied (`q23code.patch`,
the code of `9e1e3481f` + `4a9a76768`), cold, one node, private roots;
`dq23.py`, `meas1959.py`, `probe_q.py`, `probe_siteq.py`:
- `crop_production` 98,350 rows both sides.  Cells: Quantity 12 (W1),
  Quantity_sold 13, Unit_sold 13, Derivation 25.
- Q2: W1 section 9, 12 field rows NA -> GRAMS / 1000 (3.331 kg; Kg), key
  KPG 817 -> 829; W2 section 11, 3 lines (0.054 kg): two Farm-level rows of
  household `01040101204081` (Sorghum 20 g for 416 Birr, Teff 20 g for 170
  Birr) and Sun Flower 14 g for 0 Birr (`03040301401110`) on its Kunna row,
  KPG 179 -> 182.  The Sun Flower row also takes `hh-crop-sale-single-row`
  and `sale-quantity-in-sale-unit` (W2 SQU 2,020 -> 2,021).
- Q3: 2 / 3 / 4 / 1 rows (W2-W5), listed in CONTENTS; SQU 2,021 / 736 /
  360 / 418 -> 2,023 / 739 / 364 / 419; sect12-sale-period +2 / +3 (W2 /
  W3); hh-crop-sale-single-row +4 / +1 (W4 / W5; W2's +1 is the Q2 Sun
  Flower row).
- Sums: W1 Quantity +3.331; Quantity_sold W2 +190.054, W3 +32, W4 +70, W5
  +2; sold kg W2 +190.054 (rows +5), W3 +12 (rows +2).  Value_sold
  unchanged everywhere.  Farm-level value-only W2 3 -> 1.
- `harvest_kg` bare and shipped: +12 rows (the W1 field rows); crop factor
  tables frame-equal.
- Site Q (offenders read from the reports): W1 Quantity low 7 -> 10, the
  three new ones Linseed 3 g, Niger Seed 8 g, Wheat 50 g; W2 Sale_price high
  1 -> 3, the two Farm-level grams sales (20,800 and 8,500 Birr per kg).  The
  W2 0-Birr Sorghum row (`12030100704038`) is named by no report.
- A5: sale rows +3 / +3 / +4 / +1, none judged; W4 unit_mismatch 68 -> 69.
- Tests moved: `test_ethiopia_crop_production_observations.py` (W1 grams
  oracle), `test_ethiopia_shipped_factors.py` (W1 +3.331 kg on five totals;
  `3408f0f8c`), `test_ethiopia_crop_production_sect12.py` (stamp +2 / +3;
  `4a9a76768`).  Found by the Ethiopia set at `9e1e3481f` (`efu-tq2`: 2
  failed, 1,875 passed; A5 50 passed) and with the Q3 delta (`efu-tq3`: the
  same 2 plus the stamp count, 1,875 passed; A5 50 passed).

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
it is the first round's, at `acc34554f`.

- **Base.**  The coordinator named `094e4e68c` (sucoder development).  It is
  not an ancestor of this branch's base `8034b77db` (merge-base `04325397a`;
  214 commits of `8034b77db` are not in it, #2228 among them), and it has
  diverged from GitHub development (449 of its commits, sucoder handoffs,
  are not in `d84f5ee6d`; 271 of `d84f5ee6d`'s are not in it): built cold (`efu-b094`), it lacks the #2124 /
  #2194 `crop_production` columns and the A5 module, and its
  `household_roster` differs from the head in 570 `Age` cells (GH #2057 via
  PR #2213, `f730b0ab7`, and GH #2204 via PR #2222; both reach the head
  through `d84f5ee6d`, whose roster equals the head's).  So the attributable base is GitHub development `d84f5ee6d`, the
  merge target (`efu-bdev`); the `094e4e68c` comparison is kept in
  `out/efu-mhb/cmp_vs_b094.json`.  On the per-wave `crop_production`
  measures below, `094e4e68c` and `d84f5ee6d` are identical.
- **Full cold build, `d84f5ee6d` vs the merged head `ff3bfa570`**
  (`efu-bdev` vs `efu-mhb`, `cmp_tables.py`, 35 tables and calls): 24
  frame-equal.  Moved: `cluster_features` District 2,179 (#2156);
  `crop_conversion_factors` 4,086 -> 4,119 on `(t, j, crop_code, u)`
  (#2133); `crop_production` + `crop_code`, Quantity 620 / Quantity_sold
  3,889 / Value_sold 239 / Unit_sold 3,555 / Derivation 4,673 cells (round 1
  608 / 3,876 / 239 / 3,542 / 4,650, plus the second rulings' 12 / 13 / 0 /
  13 / 25, of which 2 Derivation cells overlap); `factors_shipped` 1,861;
  `harvest_kg_bare` +63 rows, 557 changed; `harvest_kg_shipped` -44 / +1,869,
  564 changed; `median_price` 24,316; `market='District'` relabels `m` only.
  The per-wave measures (`meas1959.py`) of the merged head equal the
  pre-merge build's (`efu-q23b`) exactly: the merge moves none of them.

  | wave | W1 harvest kg | sold kg | rows with sold kg | value-only field rows | value-only Farm-level | KPG | BPD | SQU | Q7Z |
  |---|---|---|---|---|---|---|---|---|---|
  | 2011-12 | 996,851 -> 997,101.344 | 450,171.47 -> 450,281.241 | 9,232 -> 9,236 | 8 -> 7 | 25 -> 22 | 829 | 239 | 0 | 2 |
  | 2013-14 | | 616,710 -> 1,019,429.564 | 5,737 -> 7,763 | 2,020 -> 1 | 4 -> 1 | 182 | 0 | 2,023 | 2 |
  | 2015-16 | | 436,766.55 -> 535,628.888 | 1,561 -> 2,027 | 736 -> 0 | 0 -> 0 | 0 | 0 | 739 | 0 |
  | 2018-19 | | 338,230.301 -> 353,820.801 | 982 -> 1,142 | 361 -> 1 | 0 -> 0 | 0 | 0 | 364 | 0 |
  | 2021-22 | | 804,636 -> 843,638.5 | 1,230 -> 1,449 | 420 -> 2 | 25 -> 25 | 0 | 0 | 419 | 0 |

  "Value-only" here counts every row with a positive value and no quantity,
  W1 section 12 Q3 rows included (the 1959 test excludes them: W1 1).  The
  no-value sales of Q3 (`Value_sold` NA, SQU): 0 / 2 / 3 / 4 / 1.
- **Site Q** (`quantity_reports`, merged head against `d84f5ee6d`): new W1
  `Quantity` low 10 (7 from the KILOS-0 grams, 3 from Q2), W2
  `Quantity_sold` high 2 -> 3 (the W2 section 12 Chat), W5 `Quantity_sold`
  high 1 (Bananas 12,000 kg for 500 Birr), W2 `Sale_price` high 3 (the Potato
  4 kg for 4,000 Birr, and Q2's two Farm-level 20 g sales); A5's
  sale-above-harvest W2 12 -> 13.  Every wave already carried a report, so
  none newly raises under `LSMS_QUANTITY_STRICT=1`.  A5 W2 (checked, above,
  above 2x, indeterminate) (142, 12, 10, 13) -> (155, 13, 10, 0); W2-W5 sale
  rows 5,079 / 4,595 / 2,574 / 2,631 -> 5,083 / 4,598 / 2,578 / 2,632.
- **Hash probe**, clean base `d84f5ee6d` (`efu-hdev`) vs head `ff3bfa570`
  (`efu-hmh`): `_table_cache_hash` 25 / 559, `Wave._input_hash` 125 / 2,345,
  btf 0 / 45, fwimp 1 / 38 -- all Ethiopia.  Positive control (a no-op in
  `local_tools.df_data_grabber`, in the step's clone only): 559 / 559, 2,315 /
  2,345 (30 `None` both sides), 45 / 45, 11 / 38.
- **Mutants at the merged head** (`efu-mhm`, `42d61ab8e`, whose code equals
  `ff3bfa570`'s): every round-1 spec re-applied; `mutate.py` does not run a
  pattern that no longer occurs exactly once and reports it `BAD SPEC`
  (only `mut2133.py`'s m4, replaced by `mut2133b.py`'s as in round 1).  #1959 (`mut1959h.py`, round 1
  adapted to the `blank_whole_is_zero` signature): 13 / 13 killed.  `g3`
  (blank KILOS read as 0) is dropped, since Q2 made it the rule; `s6` (the
  SQU inputs drop the grams), equivalent in round 1, is now killed, because
  the Sun Flower 14 g line with a blank KILOS reaches the inputs only
  through its grams.  #2133 (`mut2133.py` m1-m3 + `mut2133b.py` m4): 4 / 4.
  #2156 (`mut2156.py`): 6 / 6 (n3 and n4 by the build's own prefix check).
- **Mutants of the second rulings** (`mutq23.py`, at `4a9a76768`): 10 / 10
  killed.  Q2: the old blank-KILOS rule, both boxes blank read as 0, the Birr
  rule given the grams reading (rule tests); the W1 harvest site, the W2 sale
  site, the W1 Birr site and the KPG inputs site each flipped (data tests;
  the Birr flip is caught by the BPD inputs test).  Q3: the section 11 fill
  requiring a value, the section 12 fill requiring a value (both by the
  `NO_VALUE` pins), the section 12 fill unstamped (by the stamp assertion).
- **Tests on the merged tree** (`efu-mht`, `ff3bfa570`, cold private root,
  the Ethiopia set as in round 1 plus the three new files, `-n 4
  --dist=loadfile`): 1,888 passed, 4 skipped, 0 failed (22.6 min).  The
  1 xfailed of the pre-merge runs is gone because development fixed GH #2038
  and removed that strict xfail from `test_purchase_gap_valuation.py`; the
  count includes development's `test_gh2204_ethiopian_leap.py`.
  `test_a5_sale_above_harvest.py`: 50 passed.
- **Merge-tree at `ff3bfa570`** against every held branch that touches a file
  of this branch (20, sucoder tips): clean against crop-disposition
  `9d6a08aee`, the five agw branches,
  framework-small, missing-code-decisions, plot-labor-keys,
  tanzania-nps-plots, trivial and uganda-u15.  Conflicts that development
  `d84f5ee6d` has with the same branch, i.e. inherited: fix/1570 `2da9a3dd4`,
  review/1741 `a5dbdced1`, review/1748-1763 (two), crop-kg `75aeeba9c`
  (AGENTS.md, two CONTENTS, `transformations.py`, `test_crop_kg_factor.py`),
  followups-20261219 and review-followups-20261219.  One is this branch's
  own: framework-20261220 `e87340a2c` (GH #2084 group 4) conflicts in
  Ethiopia `CONTENTS.org` only, because both insert a dated 2026-12-21
  section at the same point; keeping both sections resolves it.
  crop-disposition on GitHub (`7cdf5c480`, PR #2237; fetched into the
  private GitHub clone) conflicts with the head in
  `Burkina_Faso/_/CONTENTS.org` only, and `d84f5ee6d` has the same conflict
  with it: inherited, none of this branch's.

Round 1: cold build, table comparison and base-vs-head hash probe ran at
`4c4b38ae6` (the #1959 commit), then the last commit to touch code.  Seven
commits in round 1: one per issue (`857a5ebc2` #2133, `207218c73` #2156, `4c4b38ae6`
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

Resolves #2133.  Resolves #2156.  Addresses #1959: every ruled part is in;
one edge case the rulings do not reach (Q8 below, 3 W1 lines) is open.
Change this to "Resolves #1959" once Q8 is answered.

Follow-up to #2228.  Rulings: DECISIONS.org A3, and the maintainer's rulings
of 2026-12-21 on this lane's stop-questions.  Merged with development
`d84f5ee6d` (#2223, #2232, #2213); every number below is that commit
against this head, measured cold in private roots.

**#2133.** `crop_production` serves the wave's own ESS crop code as an
optional `crop_code` column (Int64, every row).  `crop_conversion_factors()`
is keyed on `(t, j, crop_code, u)` by default, so kale and spinach, both
`Leafy Greens`, keep their own factors: 4,086 -> 4,119 keys, no DISAGREE drop.
With the shipped table, 1,813 harvests gain a factor (kale on Esir 1,784,
spinach 29) and 48 lose one that another code's factor had served; no factor
changes value.  Shipped `harvest_kg` 13,041,779.67 -> 13,054,539.84 kg from
this change alone, 13,054,790.19 at the head (the rest is W1, below).

**#2156.** `cluster_features.District` is `RRZZ`: Region code and zone code,
two digits each, from the household cover; it is the first four characters of
`v`, asserted.  Served labels change on all 2,179 rows; distinct 69 / 84 / 84
/ 105 / 94 by wave, each in one Region.  `sample` and `purchase_gap_median`
are frame-equal, so `PURCHASE_GAP_QUALIFIED_GEO` is now redundant for
Ethiopia (kept).  `median_price` moves 24,316 cells (-0.8% to -1.7% by wave):
it used to pool zones of several Regions.  `median_price` keeps its key (ruled
2026-12-21: no other country shares a District code across Regions, except
Tanzania 2020-21's `Mbozi`, one district under two Region labels).
`market='District'` relabels `m` only.  Not a registered derivation (two
recorded codes re-spelled, visible in `v`).

**#1959.** Four registered derivations (`Ethiopia/_/derivations.yml`):
- `kilos-plus-grams`: KILOS + GRAMS / 1000 wherever GRAMS is positive, a
  blank KILOS read as 0 (ruling of 2026-12-21: a sub-kilo quantity; both
  boxes blank stays blank).  W1 section 9 and 11, W2 section 11: 829 / 182
  rows.
- `birr-plus-decimal`: W1 BIRR + DECIMAL / 100: 239 rows.
- `sale-quantity-in-sale-unit`: the one served section 9 row of a holder-crop
  whose sale is recorded in another unit carries the sale quantity in its own
  `Unit_sold`, beside the sale's value as recorded: 2,023 / 739 / 364 / 419,
  W2-W5.  Of these, 2 / 3 / 4 / 1 record no value and are served with
  `Value_sold` NA (ruling of 2026-12-21; same key, since it is the same
  operation and the blank value is in the frame).
- `sect12-q7-zero-sold`: Q7 = 0 beside a positive Q8 is 0 kg: 2 / 2.

W1 harvest +250.344 kg (996,851 -> 997,101.344; `harvest_kg` bare +63 rows,
shipped +1,869 / -44 with #2133).  Sold kilograms by wave
450,171 / 616,710 / 436,767 / 338,230 / 804,636 -> 450,281 / 1,019,430 /
535,629 / 353,821 / 843,639.  Field rows with a positive value and no
quantity 1 / 2,020 / 736 / 361 / 420 -> 1 / 1 / 0 / 1 / 2 (W1 section 12 Q3
rows excluded).  The W2 Sorghum row with 2 kg 350 g sold for 0 Birr is kept
as recorded (ruled); no Site Q or price screen judges a 0 value.

Site Q names new rows, all flags with values served as recorded: W1
`Quantity` low 10 (sub-kilo harvests now served), W2 `Quantity_sold` high +1
(a section 12 Chat 114,800 kg for 5,330 Birr), W5 `Quantity_sold` high 1
(Bananas 12,000 kg for 500 Birr), W2 `Sale_price` high 3 (Potato 4 kg for
4,000 Birr; two 20 g sales for 416 and 170 Birr, served as ruled).  No wave
newly raises under `LSMS_QUANTITY_STRICT=1`.  A5 Ethiopia W2 (checked, above,
above 2x, indeterminate) (142, 12, 10, 13) -> (155, 13, 10, 0).

**Cost.** Ethiopia only: 25 / 559 `_table_cache_hash`, 125 / 2,345
`Wave._input_hash`, 0 / 45 btf, 1 / 38 fwimp (positive control moves 559,
2,315, 45, 11).  Every Ethiopia table re-warms.

**Tests.** New: `test_gh2133_ethiopia_crop_code.py`,
`test_gh2156_ethiopia_district_zone.py`, `test_gh1959_ethiopia_unit_facts.py`.
Re-pinned with measured values: shipped-factor totals, A5 Ethiopia W2, the
section 11 / 12 counts, synthetic H1 / H4 / H9, the 1120 fixture's EA ids.
On the merged tree, the Ethiopia set and the derivation drift tests: 1,888
passed, 4 skipped; A5 50 passed.  Mutants at the merged head: #2133 4 / 4,
#2156 6 / 6, #1959 13 / 13 (round 1's set, its blank-KILOS mutant now the
rule), plus 10 / 10 for the 2026-12-21 rulings.

**Open.**
- Q8 (#1959): a BIRR Decimal beside a blank BIRR (3 W1 lines) stays blank;
  the 2026-12-21 grams ruling names grams only.  Reading the blank as 0 is a
  two-site change.
- Q6 (coordination): crop-disposition's `test_I3_sold_identity` and
  crop-kg's reviewed-key scan (`birr-plus-decimal`) need their own updates
  once this merges; the coordinator is handling it.
- Q7: `test_sample.py` lost Ethiopia 2018-19 in 1 of 3 full sweeps in round 1
  (0 of 1 at base); recorded as unexplained, no action (ruled).

### Draft close comments (NOT posted)

- **#2133**: "Fixed in PR <n>: `crop_production` serves `crop_code`, and
  `crop_conversion_factors()` is keyed on it, so kale and spinach keep their
  own factors (4,119 keys, no drop; 1,813 harvests gain a shipped factor, 48
  lose one another code had served). -- Sue (Ethiopia follow-up owner)"
- **#2156**: "Fixed in PR <n>: District is Region + zone, `RRZZ`, so no code
  names two zones.  `median_price` keeps its key, as ruled: no other country
  shares a District code across Regions except Tanzania's Mbozi, one district
  under two Region labels.  `PURCHASE_GAP_QUALIFIED_GEO` is now redundant for
  Ethiopia and is kept. -- Sue (Ethiopia follow-up owner)"
- **#1959** (after Q8 is answered; if (b), after that change too): "Fixed in
  PR <n> under ruling A3 and the 2026-12-21 rulings: grams / 1000 (a blank
  KILOS beside grams is 0 kilos), Birr decimal as hundredths, section 9 rows
  serve their sale's quantity in its own unit (with or without a recorded
  value), and Q7 = 0 is 0 kg, each a registered derivation.  Field rows with
  a value and no quantity by wave 1 / 2,020 / 736 / 361 / 420 -> 1 / 1 / 0 /
  1 / 2.  The W2 0-Birr Sorghum sale is kept as recorded. -- Sue (Ethiopia
  follow-up owner)"
