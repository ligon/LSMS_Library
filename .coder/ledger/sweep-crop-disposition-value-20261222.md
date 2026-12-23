# Prior-Art Ledger — sweep/crop-disposition-value-20261222 (GH #2015 stage 2, #2263, #2264)

**Search tier used:** ripgrep + git floor.  The gitnexus MCP server did not connect
this session (connection closed), so `rg` call-site sweeps stand in for impact
analysis (CLAUDE.md "Code intelligence").

Branch `sweep/crop-disposition-value-20261222`, stacked on PR #2237's round-3 head
`6b8caa711` (stage 1: the uses exposed).  Design-stage measurements are cold-built in
private roots on n0168 (job 43569066), steps `cdb-s2-meas`, `cdb-s2-m3`; scripts
`scripts-cdb/s2_measure.py`, `s2_measure2.py`.

## §1 Task, restated

Stage 1 (#2237) serves `crop_disposition`: one row per EHCVM-2 `s16d` record and use
(`consumed`, `given`, `sold`, `stored`), each in its own unit `u` and state
`condition`, with `Response`.  Only the sold row has a value (`s16dq06`) and kilograms
(`s16dq05c`, a total).  Stage 2 (coordinator, 2026-12-22) asks that every use row
carry kilograms and a value **in its own unit and state**, as registered derivations
with coverage counts, plus a tested **gross-output check**:

- It must reproduce the one-unit totals: Mali 3,360 and Burkina 3,952 household-crops.
  These are `crop_production`'s `harvest-from-dispositions` rows; Burkina serves 3,955
  until #2260 lands.
- For the multi-unit household-crops of #2015's filter (Mali 1,168, Burkina 2,257), it
  must report how many are valued fully, partly or not at all, and the gap to the
  derived or harvested total.

A price or factor estimated in one state must not silently value another.  The lane
folds in:

- #2263: Site Q on `crop_disposition`, on the ladder `(t, use, u, j)` → `(t, use, u)`
  → `(t, use)`, never pooling uses.
- #2264: the per-wave map of uses asked, as an `attrs` carrier through `Feature()`.

The coordinator's constraints: reuse `quantity_audit._sale_price_reference`,
`harvest_kg_factors` and `crop_production`'s kg ladder.  Use crop-kg's
`Metrology.capeau_dercon_sales` and its `price_implied` rung (PR #2261, unmerged at
`8d40ea702`) only once that PR merges.  Stop at the design and ask.

## §2 Existing machinery (this task's area)

| symbol | path (development / #2261) | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `median_price_valuation` | `transformations.py:10533` | Values rows at the median sale price of the finest geography cell with at least `threshold` priced sales (default 10), ladder v → District → Region → national; the national rung is an **unconditional** fallback (WB `valuation_median_crops`). `item_keys` stratify; `donor_keys={'condition': 'Condition_sold'}` prices a sale under its sold state with **no cross-key fallback** (GH #1698). `kg_qty=` takes any denominator, so a native-unit price is `kg_qty=Quantity` | `test_median_price_valuation.py` | **reuse, called** (the value rungs) |
| `food_acquired_valued` / `_own_price_rung` / `_median_price_rung` | `transformations.py:3670, 4178, 4229` | GH #585: values own production at the same household's purchase price for `(t, j, u)`, then the geography median per native unit. **Opt-in, read-time, never stored**, because a purchase sits above the farm gate (Uganda +23%) | `test_food_valuation*.py` | the **pattern** (own price, then median; per-row source; attrs counts); the code is food-keyed (`s`, purchase pool), so the crop rungs call `median_price_valuation` directly |
| `purchase_gap_median`, R2/R11 | `transformations.py:3487-3566` | #2147: a floor of 3 distinct other households at every rung, no unconditional fallback; a gap Site Q flags is left blank and counted (R11), and a flagged purchase never donates | `test_purchase_gap_valuation.py` | the **rules** carried over by question (§6 Q6) |
| `quantity_audit._sale_price_reference` | `quantity_audit.py:1599` | #1559/#1755: implied kg per unit = median sale price per unit / median sale price per kg, rungs `t,j,state,u` then `t,j,u` (**the second pools states**), 5 sales on each side, spread ≤ 10 | `test_gh1755_*` | reuse **through** #2261's rung, not directly (§6 Q2) |
| `harvest_kg_factors(..., price_implied=False)` | `transformations.py:6312`; #2261 adds `price_implied=True` | Crop kg ladder `survey_kg` → `reported` → `shipped` → `survey_median` → `metric` → `inferred` (→ `price_implied`, opt-in, #2261) → `none`, `KgFactorSource` per row. #2261's rung adds `PRICE_IMPLIED_CATCH_ALL_UNITS`, the 250 kg cap, uncapped carts with a 682 kg bound (`PRICE_IMPLIED_CART_MAX_KG`) | `test_crop_kg_factor.py`, `test_shipped_factors.py`, #2261's tests | **reuse, called** on use rows shaped as `crop_production` rows (`u`, `condition`, `Quantity`) |
| `quantity_audit._stated_masses` | `quantity_audit.py:1380` | kg a label states (`Kg`, `Sac (100 Kg)`); volumes are not masses | yes | read only, as `harvest_kg_factors`' `metric` layer already does |
| Site Q (`_SCREENED_COLUMNS`, `_screen_cells`, `implausible_quantities`) | `quantity_audit.py:573, 1075, 1219` | upper/lower-tail screen with a per-table ladder; `implausible_quantities` is the shared predicate R11 calls | yes | **extend** (#2263: a `use` axis and a `crop_disposition` ladder) |
| `feature._ATTRS_CARRIERS` | `feature.py:145` | per-record `attrs` re-attached after the Feature concat | `test_feature_attrs_carriers.py` | **extend** by one entry (#2264) |
| `population.yml` / `sampling.yml` loaders | `population.py`, `sampling.py` | per-wave `.yml` siblings of `data_scheme.yml`, validated, read at read time (0 hashes) | yes | the **pattern** for #2264's file |
| `crop_disposition.py` (stage 1) | `lsms_library/crop_disposition.py` | shared builder; **imported by the Mali, Burkina and Ethiopia hooks**, so any edit moves their build hashes | `test_crop_disposition.py` | **left alone**: stage-2 code goes in a module no country script imports |
| `tests/test_crop_disposition.py::test_2015_filter_counts`, `_s16c_lines` | tests | reproduces #2015's filter from raw `s16c` (finished, no `s16cq16a/c`) | yes | reuse in the check's tests |
| `Metrology.capeau_dercon_sales` | #2261 only (`metrology/_fit_sales.py`) | equation (8) fit on the sale role of `crop_production` | #2261 | **not used**: unmerged; and it is a unit-to-kg fit for harvest-side sales, where this lane needs a price per use row, which `median_price_valuation` gives on development.  Revisit if a ruling asks for a fitted kg |

Prior art read: `.claude/skills/add-feature/food-acquired/units/SKILL.md` (unit
toolkit, residuals); `.coder/ledger/sweep-crop-kg-20261221.md` on
`origin/sweep/crop-kg-20261221` (§1-§6; rulings Q1559-1/-3/-6/-8/-11, Q2210-2/-3/-6);
`SkunkWorks/crop_disposition.org` §§2-5; `data_info.yml` `crop_production.Quantity_sold_kg`
note (#1560 / #1571 / F4); CLAUDE.md "Derived Tables" (#585, #2147 R2/R11), "Site Q",
"Derived Values"; `Mali::crop_production::harvest-from-dispositions` (Mali
`derivations.yml:356`).  Country idiosyncrasies are in §4.

## §3 Definitions & conventions in force

- **A use's state** is its own question: suffix c (`s16dq02c`, `s16dq03c`, `s16dq13c`),
  the sale's is d (`s16dq05d`).  `condition` is the library fold (Grain, Décortiqué →
  `shelled`; Epis, Non-décortiqué → `unshelled`; Non concerné →
  `shell_not_applicable`); `condition_native` is the label (`data_info.yml`
  `crop_disposition`; tested by `test_each_use_serves_its_own_state`).
- **`Quantity_kg` on `crop_disposition`** is "a kilogram total the INSTRUMENT records
  for this use" (`SkunkWorks/crop_disposition.org` §2).  On EHCVM-2 that is `s16dq05c`
  on sold rows only.  `test_I4_unknown_never_a_number` pins non-sold `Value` and
  `Quantity_kg` as NA.
- **`s16dq05c` is a total, never divided into a per-unit factor**
  (`data_info.yml` `Quantity_sold_kg`, ruling "Treat 2021 as totals", GH #1560).
  `Value_sold / Quantity_sold_kg` is a per-kg price that "nothing computes by default",
  and the note warns that some totals are one sack's weight or the sack count (F4:
  Mali 15 + 30 rows): screen them before using it as a denominator.
- **Derived values are first-class**; one key per branch; a derivation visible in a
  per-row source column is exempt from `Derivation`, and two carriers never both fire
  on one row (CLAUDE.md "Derived Values").  No options on a derivation function.
- **The food valuation precedent** (#585, CLAUDE.md "Derived Tables"):
  - opt-in, read-time and never stored, because the price choice (farm gate or
    market) is contested;
  - own price, then the geography median;
  - per-row source and per-rung counts in `attrs`.
- **#2147's precedent:**
  - R2: a floor of 3 other households at every rung, national included, and no
    unconditional fallback;
  - R11: a quantity Site Q flags is left blank and counted, and never donates.
- **#1698: no cross-key fallback on state.**  A row whose own state cell holds no
  donor stays unpriced.

## §4 Invariants & assumptions

- **Sold rows never change** (I3: they equal `crop_production`'s `Quantity_sold`,
  `Value_sold`, `Unit_sold`, `Quantity_sold_kg`, key for key).  The check never adds
  `crop_disposition` to `crop_production` ("the uses are parts of that harvest, never
  additions to it", `crop_disposition.org` §4).
- **The overwrite recipe** (§4 of the note, `overwrite_derived_total`): a caller's
  total goes on the one `harvest-from-dispositions` row and is never split among plots.
  The check reads that row; it writes nothing into `crop_production`.
- **Hash placement.** `lsms_library/crop_disposition.py` is imported by the Mali,
  Burkina and Ethiopia hooks (`rg`: `Mali/2021-22/_/mapping.py:349`,
  `Burkina_Faso/2021-22/_/mapping.py:1087`, `Ethiopia/_/ethiopia_crop_disposition.py:72`),
  so editing it moves those countries' build hashes.  Burkina's `mapping.py` also
  imports names from `transformations.py`.  Stage-2 code therefore goes in a NEW
  module imported by no country script.  The hash probe must confirm 0 for read-path
  options.
- **Country idiosyncrasies** (`CONTENTS.org` read for Mali and Burkina Faso):
  - **Mali 2021-22.**
    - Most uses are in sacks that state their mass: 7,620 of 9,317 positive non-sale
      rows.
    - The sale's `s16dq05c` per unit agrees with the sack's stated mass at the median
      (100, 50 and 25 kg).  It is within 5% on 300 of 464, 50 of 92 and 7 of 10 sack
      sales.  It equals the sack count on 25 and 6 sales, the F4 class.
    - Geography has `Region` but no `District`.
    - The four `harvest-from-dispositions` caveats in `derivations.yml:356` apply to
      any one-unit comparison: Autre, states summed in one unit, and the 7,502
      `Sac (100 Kg)` row.
  - **Burkina Faso 2021-22 panel.**
    - Few uses state a mass: 987 of 12,212.  `Plat yorouba` (4,039), `Sac gros`
      (3,975), `Sac moyen` (1,050) and `Tine` (923) do not.
    - 15 `UML` codes are unlabelled (`Unknown [Burkina_Faso 2021-22 UML=<n>]`), and
      `Autres (à préciser)` is the catch-all, which #2261 refuses.
    - The sale kg carries `sold-kg-estimate` or `emc-plate-kg`.
    - The served one-unit total is 3,955; the filter gives 3,952 (I5, #2202 / #2260).
    - Geography has `Region` and `District`.
- **No state conversion exists in the library**; a per-kg price from one state does not
  value another (§6 Q3).

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| kg of a use row in a mass-stating or declared unit | reuse `harvest_kg_factors` (its `metric` layer) on use rows | one ladder for harvest and uses; nothing copied |
| kg of a use row in a unit stating no mass | reuse #2261's `price_implied` rung once merged (§6 Q2) | the ruled guards (catch-all, 250 kg, cart 682) come with it; calling `_sale_price_reference` bare would drop them, copying them is forbidden |
| value per native unit / per kg | reuse `median_price_valuation` (`kg_qty=` native quantity or sale kg) | the WB/EPAR ladder already in the library; `item_keys` carry `condition` |
| own sale price | new, ~15 lines, shaped as `_own_price_rung` | that function is keyed on food's purchase pool and `s` |
| Site Q (#2263) | extend `_SCREENED_COLUMNS` / `_screen_cells` | the issue's ladder needs a `use` axis |
| uses map (#2264) | new `.yml` sibling + loader + one `_ATTRS_CARRIERS` entry | `population.yml` pattern |
| gross-output check | new function in the new module | no existing check spans the two tables |

## §6 Design, and the questions that need a ruling

### Design (as proposed; every choice marked Qn waits on that question)

New module `lsms_library/crop_valuation.py` (imported by no country script):

1. **`disposition_kg(cd, *, price_implied=...)`** puts a kg on each positive use row:
   - The instrument's own `Quantity_kg` (sold rows: `s16dq05c`) is kept as it is.
   - Otherwise `harvest_kg_factors` runs on the row shaped as a `crop_production` row
     (`u`, `condition`, `Quantity`, `country`, `t`, `j`; `attrs['unit_kg']` from the
     country).  It serves the `metric` and declared layers today.
   - Then, under Q2, #2261's `price_implied` rung, state-matched only (Q3).
   - Each row gets a `KgSource` from `KG_FACTOR_LAYERS`.
2. **`disposition_valued(cd, *, geo, ...)`** values each positive non-sale use row in
   precedence order (Q4).  `ValuationSource` records the rung on each row:
   1. `own_sale_unit`: the same household's sales of the same `(t, j, condition, u)`,
      sum of value over sum of quantity.
   2. `own_sale_kg`: the same household's `(t, j, condition)` price per kg, times the
      row's kg.
   3. `median_sale_unit`: `median_price_valuation`, `item_keys=(t, j, condition, u)`,
      `kg_qty=` the native sold quantity, ladder v → District → Region → national,
      threshold 10.
   4. `median_sale_kg`: the same ladder on `(t, j, condition)` with `kg_qty=` the
      sale's kg, times the row's kg.
   5. `none`, with its reason: `unit_catch_all` (a catch-all unit with no stated
      mass), `no_sale_of_crop`, `no_sale_in_state`, `sale_in_state_other_unit_no_kg`
      (the crop sold in this state, but not in this unit, and the row has no kg),
      `kg_no_kg_sale_in_state`, and (Q6) `quantity_flagged`.  The reasons partition
      the unvalued rows (measured below).

   Further rules:
   - **Which units carry a per-unit price.** A unit must be usable on both sides
     (`quantity_audit._usable_units`: not the missing-unit sentinel, not blank, not a
     currency) and not the country's catch-all (#2261's `PRICE_IMPLIED_CATCH_ALL_UNITS`:
     Mali `Autre`; Burkina `Autre`, `Autres (à préciser)`), by Q1559-6's reason: an
     "other, specify" names no container.  Burkina's unlabelled codes
     (`Unknown [Burkina_Faso 2021-22 UML=<n>]`) are NOT sentinels and are priced as
     their own unit: one code is one container, unnamed.  The catch-all list is
     #2261's; stage 2 reads it once #2261 merges (Q2), and never copies it.
   - **States are never pooled (Q3).** A row with no sale in its state is `none`,
     counted as `no_sale_in_state`, with `no_sale_of_crop` separate.
   - Donors are positive reported sales with a positive value, less Site Q flags (Q6).
   - Sold rows keep their reported value and are tagged `reported`.
   - Counts go to `attrs['crop_disposition_valuation']`, per wave and use, with each
     rung's rows and amount, and the rows refused or withheld and why.
3. **Where it is served (Q1):** recommended as an opt-in read-time call,
   `Country.crop_disposition(valuation=...)`, forwarded by `Feature`.
   - The default frame stays byte-identical.
   - On a valued call, `Quantity_kg` and `Value` are filled on non-sale rows, and
     `KgSource` / `ValuationSource` are added.
   - Each rung is a framework derivation in `lsms_library/derivations.yml`
     (`::crop_disposition::value-own-sale-price`, `value-median-sale-price-unit`,
     `value-median-sale-price-kg`, `kg-price-implied`).  It is listed only on calls
     that ran it, as `purchase-gap-median` is.
   - Carriers: source columns or keys, per CLAUDE.md, never both on one row.  The
     choice is settled at build, by the rule "one carrier per row".
4. **`gross_output_check(cd_valued, crop_production)`** returns one row per
   `(t, i, j)`.  Columns:
   - `population`: `one-unit` (the derived set), `multi-unit` (#2015's filter,
     uses in more than one unit) or `other`, as decided by Q7;
   - the number of positive uses and units;
   - `kg_total` and `value_total` (sums over uses, NA unless every use is valued);
   - `kg_valued_share` and `value_valued_share`;
   - the class `full` / `partial` / `none`;
   - `crop_production`'s derived total (`Quantity`, `u`, `Quantity_kg`) and any
     recorded harvest;
   - the gap (Q7).

   Its `attrs` give per-population counts.  Its tests must reproduce:
   - (4,528 / 1,168 / 3,360) for Mali and (6,209 / 2,257 / 3,952) for Burkina;
   - I2's one-unit sums against the served derived rows;
   - the class counts;
   - a `gate-no` use contributes a known 0 (Quantity, kg and Value), and never makes
     a crop partial;
   - a `coded` or `gate-yes-blank` use makes `kg_total` and `value_total` NA (an
     unknown part, stage 1's I5): such a crop is never `full`, whatever its other
     uses hold.
5. **#2263.** `crop_disposition` enters `_SCREENED_COLUMNS` (Quantity, Quantity_kg,
   Value) on `(t, use, u, j)` → `(t, use, u)` → `(t, use)`.  `use` is never pooled:
   the ladder keeps `use` on every rung, as `plot_labor` keeps `source`.  Report-only;
   per-country firing reported before landing.  Columns and tails: Q8.
6. **#2264.** `countries/{C}/_/crop_disposition_uses.yml`, per wave: the uses asked,
   each with its stem and a questionnaire locator, and whether it shipped.
   - Validated at load against `use` in `data_info.yml`.
   - Read at read time and attached as `attrs['crop_disposition_uses']` = `{country:
     {wave: {...}}}`, with one `_ATTRS_CARRIERS` entry.
   - ~~The same entry carries Ethiopia's per-wave diagnostics (`records`,
     `records_answering`, `stray_units_behind_gate_no`, `repeated_lines`), which the
     five-wave concat drops today.~~  **Withdrawn at build (2026-12-22):** those
     numbers exist only inside the wave build, so carrying them needs a build-path
     change that moves every Ethiopia hash.  Not done; a residual (§7).
   - Expected cost: 0 hashes (the `.yml` is not a build input; the read path is in
     `_EXCLUDED_CALLABLES`).

**The read-time route for Q1(a), checked.**  The generated table method in
`Country.__getattr__` already takes `valuation=` and gates it per table through
`_check_table_kwargs` (food's #585 / #2147 rungs live there).  `Country.__getattr__` is
reached by no build walk (`_build_registry.py:163`), and #2147's identical placement was
measured at 0 hashes.  No-op probe (`cdb-s2-hbase` against `cdb-s2-hnoop`, at
`6b1163218`): a no-op statement in the generated method, one in `_check_table_kwargs`,
and a new unimported `lsms_library/crop_valuation.py` together moved **0 of 562**
`_table_cache_hash`, **0 of 2,357** `Wave._input_hash`, **0 of 46**
`build_transforms_fingerprint` and **0 of 38** `framework_imports_fingerprint`.  (No
positive control in this pair; round 3's pair showed the probe moves on a real edit.)
So Q1(a) and (b) are reachable at read time on a registered table.

### Measured at design (cold, private roots, `6b8caa711`; positive reported quantities)

| | Mali | Burkina |
|---|---|---|
| #2015 filter (household-crops / multi-unit / one-unit) | 4,528 / 1,168 / 3,360 (reproduced) | 6,209 / 2,257 / 3,952 (reproduced) |
| non-sale use rows to value | 9,317 | 12,212 |
| ... in a unit stating its mass (`metric`) | 7,620 | 987 |
| ... `_sale_price_reference` state-matched / state-pooled (`t,j,u`) | 0 / 63 (`Baignoire`, 33 kg) | 6,211 / 753 |
| ... kg state-matched / with pooled | 7,620 / 7,683 | 7,198 / 7,951 |
| priced sales (donors) | 1,139 (1,135 with kg) | 1,545 (1,536 with kg) |
| non-sale rows whose crop is never sold in the wave | 15 | 38 |
| non-sale rows with no sale in their `(j, condition)` / `(j, condition_native)` | 720 / 869 | 241 / 536 |
| own sale price serves (per unit / per kg only) | 1,016 / 353 | 1,641 / 455 |
| ... of which no median rung would serve | 0 | 0 |

Value candidates, through `median_price_valuation`.  Each cell gives non-sale rows
priced, then the rung that served them: v / District / Region / national at ≥ 10 /
national below 10.

| | Mali (of 9,317) | Burkina (of 12,212) |
|---|---|---|
| per native unit, `(t,j,condition,u)` | 7,394: 0 / – / 2,254 / 3,160 / 1,980 | 10,254: 0 / 1,636 / 1,587 / 4,651 / 2,380 |
| per kg, `(t,j,condition)` × kg | 7,517: 0 / – / 4,168 / 2,864 / 485 | 7,174: 0 / 2,660 / 2,488 / 1,945 / 81 |
| per native unit, states pooled `(t,j,u)` | 7,976 | 10,823 |

Policies, as non-sale rows valued, then the filter's household-crops (sold rows valued
by their own `Value`), full / partial / none:

| policy | Mali rows | Mali multi (1,168) | Mali one (3,360) | Burkina rows | Burkina multi (2,257) | Burkina one (3,952) |
|---|---|---|---|---|---|---|
| A: own → median unit → median kg, states matched, national needs ≥ 10 | 7,198 | 768 / 283 / 117 | 2,632 / 42 / 686 | 8,710 | 965 / 1,004 / 288 | 2,941 / 120 / 891 |
| B: as A, national unconditional (WB) | 7,673 | 854 / 259 / 55 | 2,798 / 10 / 552 | 10,322 | 1,509 / 629 / 119 | 3,372 / 55 / 525 |
| C: B, then states pooled | 8,124 | 873 / 266 / 29 | 2,963 / 0 / 397 | 10,837 | 1,668 / 503 / 86 | 3,576 / 0 / 376 |
| D: B without the per-kg rung | 7,449 | 748 / 352 / 68 | 2,749 / 15 / 596 | 10,262 | 1,500 / 635 / 122 | 3,337 / 77 / 538 |

Notes on these numbers:
- The kg in the per-kg rungs is the stated mass, or the state-matched price-implied
  kg called bare, without #2261's guards; see Q2.
- None of these counts has had a Site Q screen applied (Q6).
- They price catch-all units like any other; the unit rule above removes 10 Mali rows
  (`Autre`, priced from Mali's 5 `Autre` sales) and no Burkina row (no catch-all
  sale), measured in the partition below.

**Second round (step `cdb-s2-m4`, at `6b1163218`), after review:**

- **The filter population against `crop_production`, measured** (not inferred):
  - Multi-unit (Mali 1,168, Burkina 2,257): all are in `crop_production`, and 0 carry
    a positive or non-NA `Quantity`, 0 kg and 0 derived rows.
  - The 44 Mali / 34 Burkina multi-unit crops with a recorded harvest: 0 are in the
    filter.
  - One-unit (3,360 / 3,952): all derived; derived rows with kg: Mali 0, Burkina 1,229.
- **F4, reconciled with `data_info.yml`.**
  - Mali sold sacks with kg equal to the sack count: 30 with more than one sack (the
    note's 30; my 31 counted a single sack).
  - Mali one sack's weight on 5 or more sacks: 15 (the note's 15).
  - Burkina: 0 and 0, since few sales state a mass.
- **Units.** Non-sale rows in a catch-all unit: Mali 56 (`Autre`), Burkina 934
  (`Autres (à préciser)`).  Sales: 5 and 0.  Unlabelled Burkina codes: 229 non-sale
  rows, 89 sales.  `_usable_units` refuses none of these labels.
- **Hold-out accuracy.** Each priced sale is priced from OTHER households' sales by the
  ladder (10 per cell, national unconditional), against its own price.  Share within
  1.25x, by the rung that served it:

| price | Mali | Burkina |
|---|---|---|
| per native unit, same state: v / District / Region | – / – / 51.2% (547) | – / 73.9% (341) / 77.3% (322) |
| ... national ≥ 10 / national < 10 / none | 42.6% (310) / 30.8% (208) / 69 | 59.2% (515) / 42.2% (289) / 78 |
| ... any rung, floor of 3 other households (Q4(c)) | 46.6% of 982 | 64.9% of 1,373 |
| per kg, same state (F4 sales excluded): District / Region | – / 49.8% (781) | 57.9% (591) / 54.4% (340) |
| ... national ≥ 10 / national < 10 / none | 38.8% (165) / 20.0% (130) / 18 | 42.7% (489) / 28.4% (109) / 7 |
| per native unit, OTHER-state sales only, same `(t, j, u)`, any number | 37.4% of 839, median ratio 1.018 | 45.9% of 827, 1.023 |

  Median ratios are 1.00 on every same-state rung.  The below-10 national rung is the
  least accurate everywhere.  The other-state price is no worse at the median, but its
  spread is close to the below-10 national rung's.
- **Why rows stay unvalued** (policy B: own → per unit → per kg, states matched,
  catch-alls refused, kg from stated masses only).  The reasons partition the rows:

| | Mali (9,317) | Burkina (12,212) |
|---|---|---|
| valued per unit / per kg | 7,384 / 279 | 10,254 / 68 |
| catch-all unit, no stated mass | 56 | 934 |
| crop never sold in the wave | 15 | 38 |
| crop sold, never in this state | 704 | 152 |
| sold in this state, not in this unit; row has no kg | 879 | 766 |

  The last class is the one state pooling or a kg would reach.  The kg #2261's
  state-matched rung offers comes from the SAME `(t, j, state, u)` sales that already
  give a unit price, so it adds kilograms (Burkina 6,211 rows), not values: Burkina's
  value count is 10,322 with or without it.  Pooling states (Q3(b)) is what reaches
  that class.

### Questions for a maintainer ruling

Each stands alone.  Numbers are from the tables above (cold, `6b8caa711`; the second
round and the hash probe at `6b1163218`).

**Q1. Where do the use rows' kilograms and values live?**  Today only the sold row of
`crop_disposition` has a value and kilograms; `test_I4` pins the rest as NA.
- (a) Opt-in at read time: `crop_disposition(valuation=...)` on `Country` and
  `Feature`.
  - The default frame is unchanged.
  - A valued call fills `Value` and `Quantity_kg` on non-sale rows, with a per-row
    source and registered framework derivations listed only on calls that ran.
  - 0 build hashes: a no-op at that route moved 0 of 562 / 2,357 / 46 / 38 (probe
    above).
  - This is food's GH #585 pattern, which is opt-in because the price choice (farm
    gate or market) is contested.
- (b) The same computation served by default, at read time.  Every call carries the
  values; 0 hashes; `test_I4`'s pin and the `Quantity_kg` / `Value` notes in
  `data_info.yml` change.
- (c) Built into the parquet by the Mali / Burkina hooks.  Re-warms both countries
  cold (every table), and couples the hooks to the price code.

Sold rows are unchanged under all three (I3).  Recommendation: (a).

**Q2. Kilograms for a use in a unit that states no mass.**  This covers 1,697 of
9,317 Mali non-sale rows and 11,225 of 12,212 Burkina rows (`Plat yorouba`, `Sac gros`,
`Sac moyen`, `Tine`, the `UML` codes).
- (a) Use #2261's `harvest_kg_factors(price_implied=True)` once #2261 merges.  It
  brings the ruled guards (catch-all refused, the 250 kg cap, carts uncapped to
  682 kg), so stage 2's PR merges after #2261.  Until then those rows get no kg and
  are counted.
- (b) Call `quantity_audit._sale_price_reference` (on development) without those
  guards.  It would give Burkina 6,211 state-matched rows now, but it contradicts
  Q1559-1/-6/-8 or copies their code.
- (c) Add a rung: the median, over a wave's sales of the same `(j, condition, u)`, of
  the seller's own `s16dq05c / s16dq05a`.
  - This is the respondent's kilograms per unit.  `data_info.yml` forbids dividing
    `s16dq05c` into `KgFactor_sold` ("a number no instrument wrote").  This would be a
    separate, registered derivation, but it is still that division.
  - Measured, sale-own medians against price-implied ones (Burkina): `Sac gros` 100 kg
    (p10 40, p90 120) vs 111; `Plat yorouba` 3.0 vs 2.78; `Tine` 20 vs 14.3; `Sac moyen`
    50 vs 56.
  - Mali sacks: the per-unit median equals the stated 100 / 50 / 25 kg.

Recommendation: (a), with #2261 merged first.  (c) only as an explicit ruling.

**Q3. Crop state.**  A use in one state (`shelled`, `unshelled`,
`shell_not_applicable`) may have no sale in that state.
- Kg: #2261's price-implied rung has a second rung, `t,j,u`, that pools states.  It
  serves 63 Mali and 753 Burkina use rows.
- Value: pooling states would value 451 more Mali rows (7,673 → 8,124) and 515 more
  Burkina rows (10,322 → 10,837).  It reaches two classes of unvalued row: the crop
  never sold in this state (Mali 704, Burkina 152, catch-alls removed first), and the
  crop sold in this state but not in this unit, where the row has no kg (879 / 766).
  #2261's state-matched kg does not reach the second: it comes from the same sales
  that already give a unit price.
- Accuracy, holding each seller's household out: a sale priced from OTHER-state sales
  of its `(t, j, u)` falls within 1.25x of its own price on 37.4% of 839 Mali sales and
  45.9% of 827 Burkina sales (median ratio 1.02).  A same-state national price with 10
  or more sales does so on 42.6% and 59.2%.

Options:
- (a) Never pool states.  A row with no sale in its own state stays unvalued and is
  counted (`no_sale_in_state`: Mali 720, Burkina 241 rows).  The kg rung is
  restricted to its state-matched rung on use rows.  This is GH #1698's "no cross-key
  fallback".
- (b) Pool as a last rung, under its own key, so it is countable and droppable.
- (c) Estimate a conversion between states, for example the ratio of a crop's median
  kg prices across states in the wave.  Nothing like this exists in the library yet.

State is keyed on the library's fold `condition` (Grain and Décortiqué → `shelled`).
Keying on the native label instead would leave 149 more Mali and 295 more Burkina rows
without a same-state sale.  Recommendation: (a), on `condition`.

**Q4. Which price, and how thin may a cell be?**  Candidates use the sales of the same
wave, crop and state:
- (a) The household's own sale price, then the median sale price per native unit, then
  the median per kg times the row's kg.  The geography ladder is v → District → Region
  → national, with 10 sales per cell (`median_price_valuation`'s WB default), and the
  national rung **unconditional**: any sale prices.
  - This is policy B: Mali 7,673 of 9,317 rows; Burkina 10,322 of 12,212.
  - Below-10 national prices serve Mali 1,980 (per unit) and 485 (per kg), and
    Burkina 2,380 and 81.
- (b) As (a), but the national rung needs 10 sales too.  The rest are counted, as
  under #2147's R2.  This is policy A: Mali 7,198; Burkina 8,710.
- (c) #2147's floor: at least 3 distinct other households at every rung.  Its coverage
  of use rows is not measured; its accuracy is below.

Accuracy, holding each seller's household out (share of sales priced within 1.25x of
their own price, per native unit, same state):

| rung | Mali | Burkina |
|---|---|---|
| District / Region at 10 or more | – / 51.2% (547) | 73.9% (341) / 77.3% (322) |
| national at 10 or more | 42.6% (310) | 59.2% (515) |
| national below 10 (only under (a)) | 30.8% (208) | 42.2% (289) |
| any rung with at least 3 other households (c) | 46.6% of 982 | 64.9% of 1,373 |

Per kg the shares are lower (Mali Region 49.8%, national 38.8%, below 10 20.0%; Burkina
District 57.9%, Region 54.4%, national 42.7%, below 10 28.4%).  Every rung's median
ratio is 1.00.  The below-10 national price is the least accurate rung in both
countries.

Own price serves Mali 1,369 and Burkina 2,096 rows, and every one of them a median
rung would serve too.  Recommendation: (a), with the below-10 national price as its
own rung key, so a caller can drop it; (b) if the below-10 rung's accuracy (31% / 42%
within 1.25x) is judged too low to serve at all.

**Q5. A use with no sales evidence.**  For a crop never sold in the wave (Mali 15 rows,
Burkina 38) or never sold in the use's state (Q3):
- (a) Leave the row unvalued and count it.
- (b) Price it from `food_acquired` purchases of the same item.  That is a market
  price, about 23% above farm gate in Uganda (#585), and needs a crop-to-food item
  join.
- (c) Price it from the 2018-19 wave's sales.  That pools waves;
  `median_price_valuation` refuses this by default.

Recommendation: (a).

**Q6. Carry #2147's R11 and the F4 screen to crop sales?**
- (a) A use row whose quantity Site Q flags (#2263's ladder) is left unvalued and
  counted, and a sale Site Q flags on `Quantity`, `Quantity_kg` or `Value` never
  donates.  This is R11 applied to crops.
- (b) Also, a per-kg donor never uses a sale with an F4 signature (kg equal to the sack
  count, or one sack's weight on 5 or more sacks), as the `Quantity_sold_kg` note asks
  of any per-kg denominator.
  - Mali: 30 sales whose kg equals a count of more than one sack, and 15 with one
    sack's weight on 5 or more sacks.  These are the note's own counts, re-measured.
  - Burkina: 0 and 0; few of its sales state a mass, so few can be tested.

Recommendation: (a) and (b).

**Q7. The gross-output check: which population, and the gap to what?**
#2015's filter needs "every `s16c` line finished, none recording `s16cq16a`/`c`".  No
served table carries that, which is why stage 1's test reads raw `s16c`.

Population:
- (a) `crop_disposition` gains two record-level columns, `harvest_finished` and
  `harvest_recorded`, so the check finds 1,168 / 2,257 from served frames.  This is a
  build change: Mali and Burkina re-warm cold, every table.
- (b) The check classifies by what `crop_production` serves: a derived row, a recorded
  quantity, or neither.  "Neither" mixes the finished multi-unit crops with unfinished
  ones (Mali 332 and Burkina 206 unfinished household-crops are served here).  The
  test reproduces the filter from raw `s16c`.
- (c) The caller passes the population.

Gap: inside the filter, no multi-unit household-crop has a recorded harvest or a
derived total.  Measured: 0 of 1,168 and 0 of 2,257 carry a `crop_production`
quantity, kg or derived row, and the 44 Mali / 34 Burkina multi-unit crops with a
recorded harvest all fall outside the filter.  Options:
- (i) Report the gap as the unvalued remainder: share of uses, native quantities by
  unit, share of kg.  For one-unit crops, compare the valued uses with the derived row
  (equal quantities by I2; kg where `crop_production` has it).
- (ii) Name another comparator.

Recommendation: (a) with (i).  (b) if a re-warm of Mali and Burkina is unwanted now.

**Q8. Ethiopia, and Site Q's columns.**  Ethiopia's `crop_disposition` (5 waves,
310,184 rows) asks more uses (seed, animal feed, paid in kind, other) and records sale
values.
- (a) Stage 2 values EHCVM-2 Mali and Burkina only, #2015's scope.  Ethiopia gets #2263
  and #2264, and its valuation is a follow-up issue.
- (b) Value Ethiopia too with the same functions.

For #2263, the proposal is:
- Screen `Quantity`, `Quantity_kg` and `Value` on the upper tail.
- Screen `Quantity` and `Quantity_kg` on the lower tail too, as `crop_production` is.
- Never screen `Percent`, which is a share.

Recommendation: (a), and that screen.

## §7 Rulings, build and measurements (2026-12-22)

### Rulings (@ligon, 2026-12-22)

- Q1 (a): opt-in `crop_disposition(valuation='sale_price')`, at read time, on Country and Feature.
- Q2 (a): #2261's price-implied kg once #2261 merges; until then those rows get no kg and are counted.
- Q3 (c): estimate a state conversion, but design it and stop before building.  Only a counting stub
  is built: such rows are `no_sale_in_state`.
- Q4 (a): v -> District -> Region -> national at 10 sales; a national median of fewer than 10
  serves under its own key.
- Q5 (b): food purchase price as the last rung, for a never-sold crop.  Not built; Q5-1 to Q5-3 pending.
- Q6 (a)+(b): a Site-Q-flagged use is not valued and is counted; a sale flagged on Quantity,
  Quantity_kg or Value never donates; an F4 sack sale donates no price per kg.
- Q7 (a)+(i): record-level harvest flags (`503dcea97`); the gap is the unvalued remainder.
- Q8: value Ethiopia too; Site Q screens Quantity, Quantity_kg, Value (upper) and Quantity,
  Quantity_kg (lower), never Percent.  Q8-1 to Q8-5 pending.

Later the same day Q3 was ruled (a) (stays refused), Q5 was dropped, and Q8-1 to Q8-4 were
ruled; see §8.  Q8-5 is open.

### Built (commits on `sweep/crop-disposition-value-20261222`)

| commit | what | issue |
|---|---|---|
| `503dcea97` | `harvest_finished` / `harvest_recorded` (Mali, Burkina 2021-22 `mapping.py`) | 2015 |
| `bd50a87f7` | Site Q on `crop_disposition`, ladder `(t,use,u,j)` -> `(t,use,u)` -> `(t,use)` | 2263 |
| `30ba42822` | `crop_disposition_uses.yml` x3, loader, attach, `_ATTRS_CARRIERS` entry | 2264 |
| `f75976ac9` | `crop_valuation.value_disposition`, kwarg gate, seven framework derivations, carrier | 2015 |
| `852277f5b` | delivered Feature test; §6 item 6's Ethiopia-diagnostics claim withdrawn | 2015 |
| `06473d8cd` | `gross_output_check`; `contradicts_gate` reason; inputs on the served index | 2015 |
| `137e4ad80` | nullable-boolean fix in the derived join | 2015 |
| `f257217a3` | vectorised keys and counts (Ethiopia valued call 17.7 s -> 5.6 s warm) | 2015 |

Choices that are the implementation's, not a ruling's, and are stated in the code:
- the thin national rungs rank below every 10-sale cell, per-kg cells included;
- a `contradicts-gate` use is neither valued nor a donor (`contradicts_gate`; 116 Ethiopia rows,
  0 in EHCVM);
- in `gross_output_check`, a `blank` or `contradicts-gate` use makes the totals NA, as coded and
  gate-yes-blank do by ruling;
- Ethiopia's per-wave build diagnostics are not carried by #2264 (they exist only in the wave
  build; carrying them would move every Ethiopia hash).  Residual.

### Hashes (hashprobe, 562 tables / 2,357 waves / 46 btf / 38 fwimp)

- `2918d3ee9` -> `503dcea97`: 51 / 51 / 0 / 0 moved, Mali 25 and Burkina 26 tables (every table of
  both: their wave `mapping.py` moved).  The re-warm Q7 (a) accepted; also the probe's positive control.
- `503dcea97` -> `bd50a87f7` (#2263): 0 / 0 / 0 / 0.
- `bd50a87f7` -> `852277f5b` (#2264, valuation, `data_info.yml`, `derivations.yml`): 0 / 0 / 0 / 0.
- Later commits touch `crop_valuation.py`, `crop_disposition_uses.py` (docstring) and
  `data_info.yml` only.

### Site Q on default reads (warm, `bd50a87f7`)

| country | wave | Quantity high | Quantity low | Quantity_kg high | Quantity_kg low | rows |
|---|---|---|---|---|---|---|
| Mali | 2021-22 | 2 | 1 | 3 | 1 | 20,272 |
| Burkina Faso | 2021-22 | 1 | 1 | 1 | 3 | 26,412 |
| Ethiopia | 2011-12 | | 39 | | | 68,040 |
| Ethiopia | 2013-14 | | 9 | 1 | | 75,792 |
| Ethiopia | 2015-16 | 6 | | | | 65,336 |
| Ethiopia | 2018-19 | 6 | | | | 55,812 |
| Ethiopia | 2021-22 | 2 | | | | 45,204 |

`Value` names no row.  Under `LSMS_QUANTITY_STRICT=1` all seven waves now raise
`QuantityImplausibleError` on a default read (measured per wave, `137e4ad80`).  No test or CI job
sets the lever on a `crop_disposition` read (grep of `tests/`, `bench/`, `Makefile`).

### Valued coverage (warm, `f257217a3`): positive reported non-sale uses

| country | wave | uses | valued | own price | thin national |
|---|---|---|---|---|---|
| Mali | 2021-22 | 9,317 | 7,673 (82.4%) | 1,342 | 481 (5.2%) |
| Burkina Faso | 2021-22 | 12,212 | 10,321 (84.5%) | 1,678 | 1,742 (14.3%) |
| Ethiopia | 2011-12 | 14,709 | 14,652 (99.6%) | 3,487 | 208 (1.4%) |
| Ethiopia | 2013-14 | 23,312 | 23,210 (99.6%) | 6,640 | 320 (1.4%) |
| Ethiopia | 2015-16 | 19,540 | 18,007 (92.2%) | 3,773 | 4,586 (23.5%) |
| Ethiopia | 2018-19 | 15,117 | 13,048 (86.3%) | 3,079 | 3,759 (24.9%) |
| Ethiopia | 2021-22 | 11,342 | 10,046 (88.6%) | 3,697 | 2,059 (18.2%) |

Ethiopia W1/W2 record kilograms, so the per-kg ladder reaches almost every use.  The largest
withheld class everywhere is `sale_in_state_other_unit_no_kg` (Mali 924, Burkina 1,649, Ethiopia
1,246-1,971 per wave from W3): the crop sold in the use's state, not in its unit, and the use has
no kilograms.  #2261's price-implied kilograms are aimed at exactly these rows.  Mali has no
`District` in `cluster_features`, so its ladder is v -> Region -> national, with a
`ValuationLadderWarning` saying so.

Donors: Mali 1,139 priced sales, 6 excluded by Site Q, 41 with the F4 signature (40 of them
donors); the brief's 15 + 30 overlap in 4 rows (one-sack 15, count 30, both 4, union 41).
Burkina 1,545 priced sales, 4 excluded by Site Q, 0 F4 (its sacks state no mass).

Cost, warm, the valued call made second in one process: Mali 0.85 s, Burkina 0.76 s,
Ethiopia 5.7 s, against 0.34-0.47 s, 0.38-0.48 s and 2.4-2.6 s for a repeated default call
(the first call of a process, which loads the table, takes 3.1 s, 1.0 s and 3.5 s).

### The gross-output check (warm, `137e4ad80`)

| country | population | crops | value full / partial / none | matches derived |
|---|---|---|---|---|
| Mali | one-unit | 3,360 | 2,798 / 10 / 552 | 3,360 of 3,360 |
| Mali | multi-unit | 1,168 | 854 / 259 / 55 | - |
| Burkina Faso | one-unit | 3,952 | 3,372 / 55 / 525 | 3,952 of 3,952 |
| Burkina Faso | multi-unit | 2,257 | 1,508 / 630 / 119 | - |

The gap for the multi-unit crops (unvalued parts; their native quantities, largest units first):
Mali 451 of 3,103 parts (`Unité` 3,214, `Cart (donkey)` 595, `Baignoire` 344, `Panier` 336.5);
Burkina 1,031 of 5,854 (`Autres (à préciser)` 3,702, `Sac gros` 1,780, `Unité` 1,665).  The
kilograms on unvalued parts are 0.8% (Mali) and 0.01% (Burkina) of the parts' kilograms; Burkina's
multi-unit parts carry kilograms on 853 of 5,854 only.  Counts are not pinned in tests: #2261
moves them.

### Tests and mutants

- `852277f5b`: 459 passed, 3 skipped over `test_crop_disposition`, `test_feature_attrs_carriers`,
  `test_gh1911_feature_gated_kwargs`, `test_derivations`, `test_quantity_screen`,
  `test_purchase_gap_valuation` and the three new files (warm root).
- `f257217a3`: the three new files, 54 passed (delivered included).
- Mutants (`scripts-cdb/mutants_s2.sh`, `f257217a3`): unit tier 25 of 25 killed (M1-M18, Q1-Q4,
  U1-U3: value from value0, KgSource, state pooling, thin order, threshold, both Site Q donor and
  use exclusions, F4, own price, contradicts-gate, zero beside kg, unlist/settle, the gross check's
  gate-no, unknown, recorded and derived rules, the inputs keys, Site Q's use axis and rung order,
  the uses attach and Ethiopia spec).  Data tier 7 of 8 killed on the warm root; D4 (states pooled)
  survived its delivered test, which checked the inputs join and not the state.  The delivered
  default-unchanged test now also asserts that every priced use has a priced sale of its crop in its
  own state and wave.

### §7b Designs returned for a ruling (sent to the coordinator 2026-12-22, recorded here verbatim)

Rulings Q3 (c) and Q5 (b) asked for a design and a stop; Q8 asked to value Ethiopia.  The
message below went to the coordinator before the build.  **Ruled later the same day; see
§8: Q3 (a) refused, Q5 dropped, Q8-1 caller-passed factors, Q8-2 and Q8-3 as built, Q8-4
section 12 donors.  Q8-5 is still with the maintainer.**  The first build served the rows
each would reach as unvalued and counted.  It built Ethiopia on the Q8 proposals: no
shipped factors, W5's Q12 as the sale price, W2/W3 uses valued as recorded, section 11 sales
only and no gross-output check.  Cold builds at `2918d3ee9` /
`503dcea97`; scripts `scripts-cdb/s2_state*.py`, `s2_food.py`, `s2_eth*.py`; outputs
`out/cdb-s2-{st,st2,food,food3,eth2,ethcf,eths12b}/`.

#### Q3 (c): state conversion (design, as asked; stopped here)
Target rows:
- class A: the crop was sold in the wave, but never in this use's state. Mali 704, Burkina 152.
- class B: sold in this state, but in another unit, and the use row has no kg. Mali 879, Burkina 766.

Candidate estimators. Each is a ratio that moves a sale price from the sale's state to the use's state, within one wave.
- E1: per crop, the ratio of median per-kg sale prices between the two states. Needs at least 5 kg-priced sales on each side.
- E2: within a household, the ratio from its own sales of the crop in both states. Support is 0: each household-crop sale record carries one state.
- E3: per crop, the ratio of per-unit sale prices in a unit sold in both states.
- E4: one ratio per state pair, pooled over the wave's other crops (leave the crop out). Pooled shelled/unshelled ratio: Mali 1.276, Burkina 1.264.

Support (crop x state-pair cells with sales on both sides): Mali 29, Burkina 24. E1 can be computed on 8 / 10 of them, E3 on 8 / 7.

Rows each estimator values (Mali / Burkina):
- E1 and E3: class A 0 / 0, which is forced by the definition (no sale in that state); class B 15 / 90.
- E4: class A 424 / 138; class B 27 / 377. Raw cross-state pricing (the other state's price, unconverted) reaches the same rows.

Accuracy. Each sale is priced leave-own-household-out; the score is the share within x1.25 of its own price. Each estimator and raw cross-state are scored on the same sales, with Coton (an administered price) excluded:
- Mali: E1 30.1% vs raw 25.4% (n 335); E4 27.3% vs raw 30.8% (n 546).
- Burkina: E1 50.1% vs raw 35.1% (n 387); E4 35.2% vs raw 33.5% (n 687).
- Benchmark, the same-state national median: Mali 42.1% (n 775), Burkina 58.4% (n 1,326).

What class A is:
- Mali: 670 of the 704 rows are unshelled Mil, which the wave sells only shelled. The units are Gerbe 330, donkey cart 134, Baignoire 84, 100 kg sack 56, and others. 92 rows state their kg; 416 are in a unit sold in another state.
- Burkina: 103 of the 152 rows have shell_not_applicable on one side (Gombo, Niébé, Maïs, Mil).
- Mali's class B is mostly units the crop is never sold in, in any state (cart, Gerbe, Baignoire, Grenier). That is a kilogram problem, not a state problem.

If a rung is chosen, it gets the key ::crop_disposition::state-converted-sale-price, basis modelling-choice, with the accuracy above as evidence. The assumption it states:
- under E1: the per-kg price ratio between two states of a crop equals the ratio measured on that crop's own sales in both states in the same wave, with at least 5 sales on each side;
- under E4: it equals the ratio pooled over the wave's other crops.

Q3: which?
(a) Keep the rung refused. The rows stay unvalued, counted as no_sale_in_state / sale_in_state_other_unit_no_kg. I recommend this. No estimator both reaches class A and beats raw, and the one that beats raw (E1) reaches only class-B rows: 15 / 90.
(b) E1 only: values 15 / 90 class-B rows.
(c) E4: values 451 / 515 rows, at an accuracy below raw cross-state in Mali.

#### Q5 (b): the food-purchase rung (design points; 3 questions)
The join:
- No crop-to-food crosswalk exists for Mali or Burkina.
- In Ethiopia, the crop j and the food j are both harmonize_food Preferred Labels.
- Proposal: join on exact label equality between the served crop label and the same wave's served food_acquired j. That is one-to-one by construction. A crop with no equal food label stays unvalued and is counted (no_food_item).
- Crops with no equal food label:
  - Mali, 11 of 42: Autres cultures, Betterave, Calebasse, Coton, Céleri, Goyave, Jaxatu, Oseille, Pomme à pin, Soja, Voandzou.
  - Burkina, 21 of 43, including Arachide, whose food items are state-specific; Mil, whose food item is 'Petit mil'; Niébé; Riz Paddy, whose food items are milled rice; Souchet; Taro; Voandzou.
  - Ethiopia, 39 of 88.

State and processed form:
- Mali's food labels fold state and form: 'Maïs' is grain plus cob, 'Arachide' includes roasted, 'Gombo' is fresh plus dry.
- Mali's crop 'Riz' (paddy) has the same label as the food 'Riz' (milled).
- Proposal: refuse these four items in Mali, counted. No row the rung would value today uses them (0 rows move).
- Ethiopia, among the 101 never-sold rows a same-unit purchase would value:
  - Berbere, 25 rows: the crop is the pepper, the food item is the spice blend. A processed form.
  - Catch-all labels, 64 rows: Other pulse or nut 56, Other fruit 4, Other vegetable 3, Other cereal 1. A catch-all names no thing (Q1559-6's reason).
  - Proposal: refuse both, counted. That leaves 12 rows: Oats 7, Sun Flower 2, Chat, Godere, Banana.
- Burkina's state-specific food items (Maïs en grain / en épi, Arachides décortiquées / en coques) are never reached by an exact join. Its generic items ('Maïs', 'Gombo') carry no state.

Units, donors and cell:
- Units: the purchase must be in the use's own unit (a per-unit median), or priced per kg from the purchase's served Quantity_kg times the use's kg. Ethiopia's food_acquired has no Quantity_kg, so there it is per unit only.
- Donors: purchased rows with a positive quantity and amount, minus #2147's PURCHASE_GAP_DONOR_CLASSES and the Site Q flags (R11).
- Proposed cell: (t, j, u), national, the median of household prices, from at least 3 distinct households (R2's floor). Of Ethiopia's 101 same-unit rows, 8 sit in cells with fewer than 3 households and 14 with fewer than 10.

Reach on the never-sold rows:
- Mali, 2 of 15 valued: Carotte, Kg. Igname in Baignoire, 2 rows: no purchase in that unit and no kg. Voandzou, 11 rows: no food item.
- Burkina, 1 of 38 valued: Gingembre, Kg, per kg.
  - 32 rows: the crop is bought only in other units and the row has no kg (Petit pois, Blé, Fonio in Plat yorouba, Tine, Sac).
  - 5 rows: no food item (Souchet 3, Taro 2).
- Ethiopia, of 237:
  - 101 same unit (12 after the refusals above);
  - 49 other unit with no kg;
  - 22 with a food item but no purchase in the wave;
  - 65 with no food item.

Accuracy where it can be tested. Sold crops are priced from the same wave's purchases and compared with the household's own farm-gate price:
- Mali: per unit 19.9% within x1.25, median purchase/farm-gate 1.75 (n 161); per kg 10.8%, median 2.29 (n 731).
- Burkina: per unit 32.0%, median 1.25 (n 25); per kg 13.4%, median 1.88 (n 396).
- Ethiopia: per unit 30.9%, median 1.33 (n 6,392).
- Purchase prices therefore run 1.3 to 2.3 times farm-gate, far above Uganda's +23%. The key's assumptions will cite these figures beside Uganda's, and apply no adjustment.

Q5-1: the exact-label join with the refusals (Mali's 4 folded or processed items; Ethiopia's Berbere and its catch-all labels): yes or no?
Q5-2: the donor cell: national only at 3 households, or #2147's v -> District -> Region -> national ladder at 3 households?
Q5-3: does a stateless food item price a use of its crop in any state? Today this moves 0 rows: the 3 Mali/Burkina rows it values are shell_not_applicable, and Ethiopia has no state.

#### Q8: Ethiopia (5 questions)
Idiosyncrasies relied on, from Ethiopia/_/CONTENTS.org (the crop_disposition entry of 2026-12-21, and #824's sold-source table):
- no crop state in any wave (condition is NA on all 310,184 rows), so NA is its own key;
- sales are recorded in kg in W1/W2 and in local units in W3 to W5;
- W5's Q12 sale value includes in-kind payments;
- W2/W3 uses are "was (or will be)";
- W1 asks no consumption;
- section 12's tree and root crops are not read.

Built as design, not asked:
- every use with a positive quantity is valued, lost and stored included;
- a loss recorded only as a percentage (553 rows) is counted no_quantity;
- District is keyed with its Region, because District codes repeat across Regions.

The Q4 ladder on 84,020 positive non-sale rows:
- own sale, per unit 18,369; own sale, per kg 2,327;
- median per unit: v 55, District 4,423, Region 22,807, national 15,864, national<10 11,787;
- median per kg: v 5, District 599, Region 2,238, national 333, national<10 213;
- unvalued: no sale of the crop 237; sold in another unit with no kg 4,598; a kg but no kg-priced sale 100; an unusable unit 65.
- Hold-out accuracy per unit, within x1.25: v 81.9%, District 68.8%, Region 56.7%, national 45.2%, national<10 39.8%. It is weaker in W4/W5: District 45.7% and 38.8%.

Q8-1, the kg source. Ethiopia ships World Bank crop conversion factors for W2 to W5 (none for W1). ethiopia.crop_conversion_factors() loads them; nothing uses them by default. National factors would:
- give kg to 19,314 use rows (W3 9,766, W4 6,232, W5 3,309) and 2,615 sales that have none;
- cut "sold in another unit, no kg" from 4,598 to 1,242;
- move 1,909 rows from a median unit price to their own per-kg sale price;
- lower per-kg hold-out accuracy (Region 59.2 -> 50.8%, District 69.6 -> 62.3%), because sales whose kg comes from the factors join the donors.
Options:
(a) No shipped factors, as for Mali and Burkina. The 4,598 rows wait for #2261's price-implied kg and are counted.
(b) The shipped national factors as a kg layer above price-implied, under their own KgSource.

Q8-2, W5's sale value includes in-kind payments. My reading: Q12 is the Birr value of the sale, including sales paid in goods, so Birr / quantity sold is still that sale's price. paid_in_kind (Q19: crop used to pay for land, labour or inputs) is a separate quantity, valued at those prices like any other use, so nothing is counted twice. W5 has 499 paid_in_kind rows; 301 of their household-crops also sold. The W5/W4 per-kg sale price, a median over 19 crops with at least 20 sales in each wave, is 2.09, consistent with inflation. Confirm?

Q8-3, planned uses in W2/W3. Value them as recorded, with the assumption saying "was or will be"? Or leave W2/W3's non-sale uses unvalued?

Q8-4, section 12 sales as donors in W1 to W3. crop_production holds section 12 sales of tree and root crops: 1,780 / 1,047 / 1,205. Section 11 lists those crops only as 1-3 exceptions. As donors to the same (t, j, u) cells they would:
- give a sale to all 17 never-sold W2 rows and 56 of 121 in W3 (W1: 0);
- lift 91 of 437 W2 recipients and 49 of 307 W3 recipients on thin crops (fewer than 10 section 11 sales) to at least 10 sales.
Options: (a) section 11 sales only; (b) add section 12's.

Q8-5, the gross-output check. W1 asks no consumption, W2/W3 uses include planned ones, and Ethiopia has no harvest_finished record. Proposal: the check covers Mali and Burkina, and reports Ethiopia as not applicable, with those reasons. OK?

### Cold check and final measurements (`137e4ad80` cold; `fd164c03b` warm)

(Stage-2 first round.  The second round, after the Q3 / Q5 / Q8 rulings, is in §8.)

- Cold, private root `cdb-s2-cold` at `137e4ad80`: every table of Mali, Burkina Faso and
  Ethiopia dumped and compared with `cdb-s2-fhead` (`503dcea97`, Mali and Burkina) and
  `cdb-s2-ethbase` (`6b8caa711`, Ethiopia), both cold too: Mali and Burkina 49 of 49 equal,
  Ethiopia 25 of 25 equal (step `cdb-s2-ccmp`).  With `2918d3ee9` -> `503dcea97` (47 of 49
  equal; only Mali's and Burkina's `crop_disposition` differ, by the two harvest columns), the
  stage-2 default frames differ from base in those two columns only.  Later commits change
  only `crop_valuation.py` (valued calls), tests, this ledger and CONTENTS.org, which no
  default frame reads.  (`2918d3ee9` itself, on this branch and not on #2237's head, changes
  only stage 1's test and ledger wording.)
- Hashes `852277f5b` -> `fd164c03b`: 0 of 562 / 0 of 2,357 / 0 of 46 / 0 of 38.
- Tests at `fd164c03b` (warm root): `test_gh2015_crop_valuation`, `test_gh2264_*`,
  `test_gh2263_*`, `test_crop_disposition`, `test_feature_attrs_carriers`,
  `test_gh1911_feature_gated_kwargs`, `test_derivations`: 302 passed.
- Mutant D4 (states pooled) re-run at `fd164c03b`: killed by the new same-state assertion.
- The vectorisation (`f257217a3`) is value-neutral: the valued frames of all three
  countries and their `crop_disposition_valuation` / `derivations` records at
  `137e4ad80` and `3c5d59bf8` are equal (`assert_frame_equal`; records to 1e-12), steps
  `cdb-s2-vold`, `cdb-s2-vnew`, `cdb-s2-vcmp`.
- `valuation=` on every route (`cdb-s2-rt2`, `cdb-s2-vnew`, `cdb-s2-lab`):
  `Country(c, assume_cache_fresh=True)`, `market='Region'` (the `m` level added after
  pricing) and `LSMS_BUILD_BACKEND=make` (cold root, Mali and Ethiopia) all serve
  `ValuationSource` on every row, with the plain valued call's values.  `labels=` renames
  `j` after pricing (Ethiopia `labels='2015-16'`: 14,046 rows renamed, every value
  unchanged); the dict form and `'Aggregate'` raise `LabelUnavailableError` on this table.
- Config tier at `3c5d59bf8` (`-m 'not requires_s3'`, `-n 12 --dist=loadfile`, fresh root):
  21,594 passed, 43 skipped, 4 xfailed, 1 failed:
  `test_gh1136_roster_derived_attrs.py::test_two_waves_carry_what_the_roster_carries`,
  which enumerates every `_ATTRS_CARRIERS` key and needed the two new ones listed as not
  carried by the roster (fixed in `b406c095c`; that file and the five other files that
  enumerate the carriers, 574 passed, step `cdb-s2-r1136`).  `scripts/gen_data_method_docs.py` leaves
  `docs/` unchanged; `scripts/api_surface_audit.py --strict` exits 0.
- Site Q's cost on a warm default read (spy in `check_quantities`): Mali 25-32 ms of
  0.34-3.2 s, Burkina 32-36 ms of 0.38-0.93 s, Ethiopia 327-361 ms of 2.4-3.6 s (310,184
  rows; 10-14%).

### Merge state (2026-12-22, GitHub `development` at `98a72e59d`)

`git merge-tree` against GitHub development: clean (a textual check only; nothing was
built or tested on the merge).  Neither #2237 nor #2261 has merged.  Against the open
branches that share files:
- #2261 (`sweep/crop-kg-20261221`): CONTENTS.org of Mali, Burkina Faso and Ethiopia, from
  stage 1's entries (both append at the end of the file).
- #2262 (`agw-consumption`) and #2267 (`agw-participation-note`): `feature._ATTRS_CARRIERS`
  and `tests/test_feature_attrs_carriers.py`, both branches appending a carrier; #2267 also
  the tail of `Mali/2021-22/_/mapping.py` (stage 1's hook and its own both appended there).
- `sweep/framework-small-20261221` (GH #1964, no PR yet): `country.py`
  `_attach_table_derivations`, where it adds an `elif` for `crop_production` /
  `plot_inputs` beside this branch's `elif` for `crop_disposition`; the two are
  independent, so keep both.
All are append-against-append; whichever merges second keeps both sides.

## §8 Rulings Q3, Q5, Q8-1 to Q8-4, and the second build (2026-12-22)

### Rulings (@ligon, 2026-12-22, relayed by the coordinator)

- **Q3 (a): the state-conversion rung stays refused.**  Rows stay unvalued, counted as
  `no_sale_in_state` / `sale_in_state_other_unit_no_kg`.  The reason is §7b's evidence:
  - No estimator both reaches class A (a crop never sold in the use's state) and beats raw
    cross-state pricing.
  - E1 beats raw (Mali 30.1% vs 25.4%, n 335; Burkina 50.1% vs 35.1%, n 387), but it reaches
    only 15 / 90 class-B rows.
  - E4 reaches 451 / 515 rows at 27.3% vs raw 30.8% (Mali, n 546) and 35.2% vs 33.5%
    (Burkina, n 687).
  - Every one is below the same-state national median: Mali 42.1%, Burkina 58.4%.
  Served counts today: Mali 705 / 924, Burkina 203 / 1,649.  The design counted them with
  catch-all units set aside: 704 / 879 and 152 / 766.  Ethiopia records no state.
- **Q5: the food-purchase rung is dropped.**  Never-sold crops stay unvalued and counted
  (`no_sale_of_crop`).  The reason:
  - Purchase prices run 1.3-2.3x farm gate: Mali 1.75 per unit (n 161) and 2.29 per kg
    (n 731); Burkina 1.25 (n 25) and 1.88 (n 396); Ethiopia 1.33 per unit (n 6,392).
  - The rung would value about 15 rows: 2 / 1 / 12.
  Q5-2 and Q5-3 are moot.
- **Q8-1: the caller passes the factors.**  `crop_disposition(valuation=..., shipped_factors=...)`,
  as `harvest_kg` takes them.  The WB factors are used only when passed, under their own
  `KgSource`, and never by default.
- **Q8-2: confirmed.**  W5's Q12 value over the quantity sold is the sale's price, and
  `paid_in_kind` is valued like any other use.  As built.
- **Q8-3: W2/W3 planned uses are valued as recorded,** with the assumption saying "was or
  will be".  As built; the registry text now says so.
- **Q8-4: section 12 sales donate in W1-W3,** as donors only, with no new use rows.  This
  changed the build (section 11 only before); measured below.

With Q3 refused and Q5 dropped, the two unbuilt rungs are rulings, not gaps.  No residual
issues are needed for them, and "Resolves #2015" stands.  Q8-5 and three further questions
are with the maintainer.

### Built

| commit | what | issue |
|---|---|---|
| `fc50a876b` | merge GitHub development `e4b80dc3b` (PR #2237 merged as `e697fc21f`; #2245, #2243); no conflict | 2015 |
| `5a30256c9` | `shipped_factors=`: kwarg gate, `KgSource='shipped'`, `::crop_disposition::kg-shipped-factor`; section 12 donors (`EXTRA_SALE_DONORS`); Q3/Q5 refusals in the record; docs table rows | 2015 |
| `d5c7fdd07` | a table keyed on `country` is scoped to the country it names; the crop is offered to the join as both `j` and `crop` | 2015 |
| `b95803c56` | `rows_offered` counts served rows only; a missing state is NA to the shipped join, as in `harvest_kg` | 2015 |
| `09a980c03` | CONTENTS.org (Mali, Burkina: Q3/Q5 reasons; Ethiopia: Q8 measurements and cost); `KgSource` note in `data_info.yml`; two tests | 2015 |

How the two changes work (`lsms_library/crop_valuation.py`):
- **`shipped_factors=`** is checked at the kwarg gate (`_check_table_kwargs`):
  - only `crop_disposition` takes it, and only with `valuation=`;
  - it must be a frame carrying `KgFactor`.
  `_stated_kilograms` passes it to `harvest_kg_factors(shipped_factors=)`.
  - The `shipped` layer outranks `metric`, as in `harvest_kg`.
  - The join keys are those the table names among `t`, `j`/`crop`, `u` and `condition`.
    The ladder drops keys the frame lacks and says so (`ShippedFactorWarning`).
  - A table with no `u` key raises `CropValuationError`; the message names
    `crop_conversion_factors(by_code=False)`.
  - A table keyed on `country` serves only the countries it lists, so through `Feature` one
    table can be passed for all.
  - The record's `shipped_factors` gives:
    - `rows_offered`: served rows the table offered a factor to;
    - `rows_rejected_by_screen`: the ladder's `kg_shipped_rejected`;
    - `rows_served`;
    - `extra_sale_donors_served`.
- **Section 12 donors.**  `EXTRA_SALE_DONORS['Ethiopia']` names the source: `crop_production`'s
  `reported:s12:` rows in 2011-12 / 2013-14 / 2015-16.
  - The valued call reads them for the donor waves it serves.
  - They are appended as sale rows (`use='sold'`) for pricing only.
  - The served frame is sliced back to its own rows, so no use row is added.
  - A sale `crop_production`'s Site Q flags (`Quantity_sold`, `Sale_price` upper;
    `Quantity_sold_kg` both tails) donates nothing.
  - `attrs[...]['extra_sale_donors']` counts per wave: sales priced, excluded by Site Q,
    per-unit and per-kg donors, and the classes of the nested read's warnings.

### Measured (warm root `cdb-s2-fhead`; steps `cdb-s3-meas` at `d5c7fdd07`, `cdb-s3-chk` / `cdb-s3-rec` at `b95803c56` / `09a980c03`)

**Q8-4, against the same code with `EXTRA_SALE_DONORS` cleared** (`scripts-cdb/s3_measure.py`):
- Section 12 sales priced: 1,780 / 1,047 / 1,205.  Site Q excluded 0 / 2 / 1.  Per-kg donors:
  1,780 / 1,045 / 496.  The nested `crop_production` read warns: `QuantityImplausibleWarning`
  10, `DatetimeParseWarning` 2, `SaleAboveHarvestWarning` 2.  They are captured and counted
  in the record, not re-issued.
- W1: no row changes (its never-sold uses have no section 12 sale either).
- W2: valued 23,210 -> 23,226.
  - 16 of the 17 never-sold uses are valued (5 at a thin national median); the 17th is sold
    in another unit.
  - 57 thin values move to a 10-sale cell (43 per unit, 14 per kg).
  - 24 values change at the same rung.
- W3: valued 18,007 -> 18,063.
  - 56 of the 121 never-sold uses gain a sale: 33 are valued, and 23 are now
    `sale_in_state_other_unit_no_kg`.
  - 23 further uses are valued: 17 sold in another unit and 6 with kilograms but no per-kg
    sale.
  - Of the 56 newly valued, 26 are at a thin national median.  10 thin values move to a
    10-sale cell, so the thin rung goes 4,586 -> 4,602.
- W4 / W5: frame-equal.  Default columns equal; a repeated call is equal.
- Against `cdb-s2-vnew` (`3c5d59bf8`), the Ethiopia valued frame differs only in `Value`'s
  NA mask: 72 rows, 0.023%.  Those are W2's 16 and W3's 56.  Mali and Burkina are
  frame-equal.  Their records differ only in the new `extra_sale_donors` /
  `shipped_factors` keys and the Q3/Q5 wording.
- The design's "91 / 49 recipients lifted to 10 sales" counted sales per crop and wave.  The
  ladder's cells are crop x state x unit (or kg) x geography, and a section 12 sale in `Kg`
  fills only the `Kg` and per-kg cells, so the measured moves are 57 / 10.

**Q8-1, `shipped_factors=ethiopia.crop_conversion_factors(by_code=False)`** (4,086 rows,
`(t, j, u)`; `crop_code` is not served on `crop_disposition`, so the by-code table cannot
join):
- 57,424 rows take `shipped` kilograms: W2 9,536, W3 20,661, W4 15,229, W5 11,998.
  `survey_kg` is unchanged, and W1 has no table.
- 35,495 of them had a stated mass (`metric`): `Kg` 26,978, `Quintal` 8,401, `Gram` 116.
  - The table's factors for those units are 1, 100 and 0.001 to float32 precision.
  - So kilograms move on the 116 `Gram` rows only, by a ratio of 1 + 4.7e-8
    (`scripts-cdb/s3_ms.py`).
- 21,929 had no kilograms: W2 7, W3 10,625, W4 7,239, W5 4,058.  That is §7b's 19,314 uses
  plus 2,615 sales.
- `sale_in_state_other_unit_no_kg` falls 4,604 -> 1,238 (design 4,598 -> 1,242).
- Coverage: W3 92.4% -> 98.6%, W4 86.3% -> 95.3%, W5 88.6% -> 96.0%.  The thin rung falls to
  498 / 1,179 / 944.
- Per-kg donors: W3 1,035 -> 1,894, W4 1,140 -> 2,139, W5 1,524 -> 2,268.  About 1,909 rows
  move to their own per-kg sale price.  §7b's caveat stands: per-kg hold-out accuracy falls
  (Region 59.2% -> 50.8%, District 69.6% -> 62.3%), because sales whose kilograms come from
  the table become donors.  That was the evidence for (a), and the ruling put it in the
  caller's hands.
- Through `Feature(['Ethiopia','Mali'])(valuation='sale_price', shipped_factors=table)`:
  - Ethiopia serves 57,424 shipped rows.
  - Mali serves 0, with `ShippedFactorWarning`: "matched 0 of 9321 rows ... Joined on
    ['t', 'j', 'u']".
  - A table with a `country` key that lists only Ethiopia gives Mali no warning, and the
    record carries a note (unit test).
- Record at `09a980c03` (`cdb-s3-rec`): `rows_offered` 57,424, `rows_rejected_by_screen` 0,
  `rows_served` 57,424, `extra_sale_donors_served` 2,077.  The first measurement's
  `rows_offered` of 59,501 counted the donors too; `b95803c56` counts served rows only.
  `KgSource` over all 310,184 rows: zero 208,768, shipped 57,424, metric 16,635, survey_kg
  16,591, none 5,344.
- Catch-all units (`scripts-cdb/s3_ca.py`): Ethiopia rows valued per unit in
  `Other (Specify)` go 1,033 -> 1,034 with the section 12 donors (W3 293 -> 294).  Mali stays
  at 10 (`Autre`) and Burkina at 0.

**Cost, warm (Ethiopia).**  Each first call is in a fresh process, and the second is in the
same process (`cdb-s3-tm` at `c42addb15`, two runs each):
- Default call: first 5.6 s, second 2.4 s.
- Valued call: first 10.3-10.5 s, second 6.5 s.
- Valued call with the donors cleared: first 8.9-9.0 s, second 5.2-5.3 s.
So the W1-W3 `crop_production` read adds 1.2-1.5 s.  The earlier 4.2 s for that read was a
first call in its process, and most of it is per-process start-up, which a valued call pays
anyway.  With the shipped table, a second call takes 6.9 s (`cdb-s3-meas`).  A cold valued
call also builds `crop_production` W1-W3 where it is not cached.  Mali and Burkina are
unchanged: no extra donors are declared for them.

**Strict levers** (`scripts-cdb/s3_strict.sh`, `cdb-s3-st` at `debfae87b`; Ethiopia, one
wave per call):

| lever | 2013-14 default | 2013-14 valued | 2018-19 default | 2018-19 valued |
|---|---|---|---|---|
| `LSMS_DATE_STRICT` | ok | `DatetimeParseError` | ok | ok |
| `LSMS_QUANTITY_STRICT` | raises | raises | raises | raises |
| `LSMS_READ_STRICT` | ok | ok | ok | ok |
| `LSMS_GRAIN_STRICT` | ok | `GrainCollapseError` | ok | ok |

- The date error is new with the section 12 donors.  It comes from `crop_production`
  2013-14 `ph_s9q07_b`, a month with 2 out-of-range values, which is a planting date and not
  a sale.  A strict lever is the caller's request to fail on any defect in what was read, so
  the nested read is not shielded from it.
- The grain error predates this round.  It is the geography ladder's read of
  `cluster_features` 2013-14, which has a destructive cluster-grain projection.
- Site Q already makes every `crop_disposition` read raise under `LSMS_QUANTITY_STRICT`.
- A failed donor read fails the valued call (unit test
  `test_a_failed_donor_read_raises_and_is_not_read_as_no_donors`), as GH #1546 requires.

**W1: 1,780 section 12 donors, no row changed** (`cdb-s3-w1`).  No crop has both a W1 section
12 sale and a W1 use row, so the shared set is empty.  Section 12's crops are Coffee 413,
Chat/Kat 285, Banana 161, Hops 95, Leafy Greens 95 and so on.  W1's `crop_disposition`
(section 11) lists none of them.  Both sides are in `Kg`, so no label or key mismatch
hides a match.  The donors are inert in W1 by construction.

**Routes** (`scripts-cdb/s2_routes.py`, `cdb-s3-chk`): `assume_cache_fresh=True`,
`market='Region'` and `LSMS_BUILD_BACKEND=make` all serve `ValuationSource` on every row,
with the plain valued call's values, for all three countries.  `labels=` dict and
`'Aggregate'` still raise `LabelUnavailableError`.

**Hashes** (hashprobe, 563 tables / 2,365 waves / 47 btf / 38 fwimp):
- `fc50a876b` -> `5a30256c9`: 0 / 0 / 0 / 0.
- `fc50a876b` -> `09a980c03`: 0 / 0 / 0 / 0.
- For scale, `6b1163218` -> `fc50a876b` moved 133 / 601 / 1 / 0.
  - 51 of the 133 are this branch's harvest columns (Mali 25, Burkina 26).
  - 82 are development's own (Malawi 26, Tanzania 27, Uganda 29), and the btf is
    `members_present_last7days`.
  - Ethiopia: 0.

**Tests and mutants.**
- `cdb-s3-unit2` at `5a30256c9` (not `requires_s3`): 165 passed.  The files were
  `test_gh2015`, `test_gh2264`, `test_gh2263`, `test_gh1911_feature_gated_kwargs`,
  `test_api_discoverability`, `test_gh1136` and `test_derivations`.
- `cdb-s3-del` at `b95803c56`, delivered tiers of the three crop_disposition files on the
  warm root: 60 passed.
- Config tier `cdb-s3-cfg` at `09a980c03` (`-m 'not requires_s3'`, `-n 10 --dist=loadfile`,
  fresh root): 21,715 passed, 43 skipped, 4 xfailed, 0 failed.
  `scripts/api_surface_audit.py --kwargs --strict` exits 0 and lists `shipped_factors=` ok.
  `scripts/gen_data_method_docs.py --check` exits 0.
- Mutants (`scripts-cdb/mutants_s3.sh`), all killed:
  - At `88089180e`, 13 unit mutants:
    - shipped not accepted;
    - country scope ignored;
    - crop joined under `crop` only (S3);
    - NA state passed as the string `'NA'`;
    - the gate open to any table;
    - no `valuation=` required;
    - `rows_offered` counting the donors;
    - the donors' Site Q flag ignored;
    - no `reported:s12:` prefix filter;
    - every donor wave read for any request;
    - no slice back to the served rows;
    - donors served as `consumed` rows;
    - `Sale_price` not screened.
  - Two data mutants: no section 12 donors for Ethiopia; `shipped_factors` not passed
    through the generated method.
  - S3 survived the `09a980c03` test, which joined a one-crop table; the test now uses two
    crops sharing a unit and treats a `ShippedFactorWarning` as an error.
  - The first round's 25 unit mutants (`mutants_s2.sh unit`) were re-run at `88089180e`:
    every anchor still applies once, and all 25 are killed (step `cdb-s3-mo`).
  - Its 8 data mutants were re-run at `debfae87b` on the warm root (`cdb-s3-md2`): 7 killed
    as the script selects them.
    - D4 (states pooled) passed under the script's `-k "derivation_inputs and Mali"`.  That
      test never held the same-state assertion; the first round killed D4 with
      `test_a_valued_call_changes_no_default_value[Mali]`, run by hand.
    - Re-run against that test (`scripts-cdb/mut_d4.sh`, `cdb-s3-d4`), D4 is killed.  The
      script now selects it.
- `test_a_failed_donor_read_raises_and_is_not_read_as_no_donors` (`debfae87b`): the
  synthetic tier passes, 27 passed (`cdb-s3-u5`).

## §9 Q8-5, the three choices ruled, #2261 merged: price-implied kilograms (2026-12-22, later)

### Rulings (@ligon, 2026-12-22, relayed by the coordinator)

- **Q8-5: `gross_output_check` covers Mali and Burkina and reports Ethiopia as not
  applicable**, with three reasons: W1 asks no consumption; W2/W3 uses include planned ones;
  there is no harvest-finished record.  It is a structured N/A, not an error, pinned in a test.
- **The three choices are accepted as built:**
  - the thin national rungs rank below every 10-sale cell, per-kilogram ones included;
  - a `contradicts-gate` use is neither valued nor a donor;
  - a `blank` or `contradicts-gate` use leaves the gross totals NA.
- **After #2261 merges** (merged 2026-12-22 as `b2b59c8f1`, with #2268 and #2248):
  1. merge development;
  2. wire `price_implied` for use rows in a unit that states no mass (Q2 (a));
  3. let the catch-all names take effect;
  4. re-measure coverage and the gross-output gap, and pin them;
  5. rank `price_implied` below a caller's `shipped`, as in `harvest_kg`, unless there is a
     reason not to.

### Built

| commit | what | issue |
|---|---|---|
| `d93d8fdb1` | Q8-5: `GROSS_OUTPUT_NOT_APPLICABLE['Ethiopia']` (three coded reasons, the waves each covers), `GrossOutputNotApplicableWarning`, `attrs['crop_gross_output_not_applicable']`; a Feature frame checks Mali and Burkina and reports Ethiopia; the three choices moved to "ruled" in docs, registry text and CONTENTS.org | 2015 |
| `5f7e0a070` | merge GitHub development `b2b59c8f1` (#2261, #2268, #2248); no conflict | 2015 |
| `2ad14d193` | `price_implied` kilograms for uses (below) | 2015 |
| `a6eeb264e` | delivered test pinning coverage, the price-implied record and the gross-output gap | 2015 |
| `a92c079e2` | test: a sale read only for its price joins no shipped table | 2015 |
| `48965d190` | CONTENTS.org (Mali, Burkina, Ethiopia); this section; the PR body | 2015 |
| (next) | test, hash and cross-check results; unverified causes softened | 2015 |

**A closing keyword in a published message.**  `48965d190`'s body says the draft PR body
"now resolves #2015, #2263 and #2264".  The brief forbids closing keywords in commit
messages; GitHub may read it as one when the commit reaches the default branch.  It is
published, so it is not amended; flagged to the coordinator.

**How `price_implied` is wired** (`crop_valuation._stated_kilograms`):
- It calls `transformations.harvest_kg_factors(price_implied=True)`, once, with the ruled
  guards that come with it (catch-all units, the 250 kg cap, carts to 682 kg, granaries
  uncapped, a refused weight never replaced).  Nothing of #2261 is copied.
- The frame holds the rows that want kilograms (as before) plus the wave's donating sales,
  which carry `Quantity_sold`, `Value_sold`, `Unit_sold` and `Condition_sold`.  A sale that
  wants no kilograms enters with no harvest unit, so no layer serves it and no shipped table
  joins it (pinned by `test_a_sale_read_only_for_its_price_joins_no_shipped_table`).
- **Rank: below `shipped` and `metric`, as in `harvest_kg`.**  This holds by construction:
  the rung serves only rows every layer above left on `none`, and a shipped offer the screen
  rejected refuses it (`refused_evidence`).  No reason was found to differ.
- Only a use row (`use != 'sold'`, positive, reported, no served value) takes the rung.  A
  sale never does: it would then donate a price per kilogram computed from the price per
  unit it already donates.
- Reference sales are the valuation's donors (Q6: reported, positive quantity and value,
  not flagged by Site Q; Ethiopia W1-W3's section 12 sales included, Q8-4), less the F4
  sacks.  F4 is Q6 (b)'s bar on a per-kilogram price, and the rung's kilogram side is a
  price per kilogram.
- **States (Q3 (a)).**  The rung's first cell is `t,j,state,u`.  Its second, `t,j,u`, pools
  states.  It is accepted only where neither the use nor any of the wave's sales of the crop
  records a state, which is Ethiopia, where no state is recorded.  Elsewhere it is refused
  and counted `state_pooled`.
- New `KgSource` `price_implied`; registry key `::crop_disposition::kg-price-implied`;
  `attrs[...]['price_implied_kg']`, per wave: `asked` (use rows with no kilograms and no
  shipped or stated factor) = `served` (by rung) + `refused` (by reason) + `no_offer`.
  `valuation_inputs` gains `kg_price_rung`, `kg_price_implied`, `kg_price_unit_price`,
  `kg_price_kg_price`, `kg_price_n_unit`, `kg_price_n_kg` on the rows it served.
- The catch-all names now take effect without a code change: `_catch_all_units` reads
  `PRICE_IMPLIED_CATCH_ALL_UNITS`, which exists since the merge.

### Measured (warm root `cdb-s5-root`, a copy of `cdb-s2-fhead`; steps `cdb-s5-va` at `5f7e0a070`, `cdb-s5-mb` / `cdb-s5-xc` / `cdb-s5-xc2` at `2ad14d193`)

**The catch-all names** (the valued frame at `b95803c56` against the merge `5f7e0a070`;
`scripts-cdb/s5_cmp.py`).  Exactly the rows predicted move, all to `none`
(`unit_catch_all_no_kg`), and nothing else in any frame moves:

| | rows | from | value no longer served |
|---|---|---|---|
| Mali 2021-22 | 10 | own sale 7, thin national 3 | 35,073 FCFA |
| Burkina Faso | 0 | | |
| Ethiopia 2015-16 | 294 | thin 197, own 57, median 40 | 215,789 Birr |
| Ethiopia 2018-19 | 469 | thin 246, median 119, own 104 | 484,803 Birr |
| Ethiopia 2021-22 | 271 | thin 186, own 72, median 13 | 903,924 Birr |

Ethiopia W2's 239 catch-all rows priced per kilogram do not move.  The withheld class also
moves, on rows that were unvalued already (`valuation_withheld`, which `s5_cmp.py` leaves
out; `scripts-cdb/s5_wh.py`, step `cdb-s5-wh`): `sale_in_state_other_unit_no_kg` ->
`unit_catch_all_no_kg` on Mali 45, Burkina 883 and Ethiopia 248 (W2 1, W3 81, W4 85, W5 81).
So the Q3 counts "sold in the state, another unit" are now the design's: Mali 879, Burkina
766.

**Price-implied kilograms** (`5f7e0a070` against `2ad14d193`):

| | asked | served | refused | no offer |
|---|---|---|---|---|
| Mali 2021-22 | 1,697 | 0 | `state_pooled` 63 | 1,634 |
| Burkina Faso 2021-22 | 11,225 | 6,211 (`t,j,state,u`) | `state_pooled` 753 | 4,261 |
| Ethiopia 2013-14 | 79 | 0 | | 79 |
| Ethiopia 2015-16 | 10,518 | 5,969 (`t,j,u`) | `catch_all` 79 | 4,470 |
| Ethiopia 2018-19 | 8,184 | 1,614 (`t,j,u`) | `catch_all` 92 | 6,478 |
| Ethiopia 2021-22 | 4,885 | 1,322 (`t,j,u`) | `catch_all` 65 | 3,498 |

- Burkina's units: `Plat yorouba` 2,923 rows (median 2.78 kg, 2.08-4.18 by crop), `Sac gros`
  2,560 (111.1 kg, 70-134), `Tine` 422 (20.8 kg), `Sac moyen` 306 (56.25 kg).  These are
  the design's 6,211 and its sale-own medians (§6 Q2 (c): 100 / 3.0 / 20 / 50 kg).
- Ethiopia's largest: `Madaberia/Nuse/Shera/Cheret` Medium 4,501 rows (median 54 kg,
  5-100 by crop), Small 1,205 (42.5 kg), Large 868 (85.6 kg); `Tasa/Tanika/Shember/Selemon`
  Medium 778 (0.93 kg), Large 462 (2.67 kg).
- Mali gets none.  63 are refused as `state_pooled`, the design's count for the pooled cell
  (§6 Q3); the rung offers the other 1,634 nothing.  Why, row by row (sale counts or spread),
  was not tabulated.
- The kilograms of no other row change (`kg_changed_rows` equals the rows served).
- With Ethiopia's WB table passed, the shipped record is unchanged (57,424 offered, 0
  rejected, 57,424 served, 2,077 section 12 donors) and `price_implied` serves 535 rows
  below it.
- **Cross-check against crop_production's own rung** (`harvest_kg_factors(cp,
  price_implied=True)`, the same cells; `scripts-cdb/s5_xc.py`, `s5_xc2.py`):
  - Burkina: 19 cells, 6,211 rows.  crop_production offers a factor in 16 (5,987 rows), and
    all 16 are equal.  It has no harvest row in the other 3 (`Sésame` / `Soja` shelled
    `Plat yorouba`, `Soja` shelled `Sac moyen`; 224 rows), so it offers nothing there.
  - Ethiopia: 110 cells, 8,905 rows.  crop_production offers in 102 (8,642 rows); 91 are
    equal (8,356 rows).  11 differ (286 rows; ratio 0.82-1.52) and in 8 (263 rows) it offers
    nothing.  16 of the 19 cells are W5.
    - In the 11, the two sides count a different number of kilogram-priced sales in every
      cell, and of unit sales in 7.
    - In the 8, every `crop_production` row is on `none`, so no other layer serves it; its
      rung has fewer sales there (W5 Enset: 4 kilogram-priced against 7 here; W5 Coffee
      `Joniya/Kasha` Medium: 1 sale in the unit against 14 here).
    - W5's sales (`scripts-cdb/s5_xc3.py`, step `cdb-s5-xc3b`): `crop_disposition` has 2,742
      priced sale rows on 2,596 household-crops, `crop_production` 2,587 on 2,570.  All 2,570
      are shared; 26 household-crops are only here (Coffee 8, Avocado 5, Leafy Greens 3, Red
      Kidney Beans 3, ...) and none only there, and this table has more sale rows per
      household-crop.  Why the two tables carry different W5 sales was established later
      (§10): each is right at its own grain.
- **F4:** only Mali has F4 sales (41), and Mali gets no price-implied kilograms with or
  without them (0 and 0, toggled).  The exclusion moves nothing today.

**Values move on rows already valued** (the same comparison).  Price-implied kilograms value
no new row and unvalue none.  But a use that now has kilograms is eligible for the
per-kilogram rungs, and the ruled order (Q4 (a), with the thin rungs last, ruled as built)
puts `own_sale_kg` before `median_sale_unit` and a 10-sale `median_sale_kg` before the thin
unit rung:

| | rung moves | of which | values changed | their sum, before -> after |
|---|---|---|---|---|
| Burkina Faso | 523 | `median_sale_unit` -> `own_sale_kg` 393; thin unit -> `median_sale_kg` 106; thin unit -> `own_sale_kg` 24 | 514 | 17.13M -> 25.29M FCFA (+47.6%; country total +1.0%, 790.1M -> 798.3M) |
| Ethiopia 2015-16 | 1,832 | thin unit -> `median_sale_kg` 1,666; `median_sale_unit` -> `own_sale_kg` 145; thin -> own kg 21 | 1,030 | 693,222 -> 683,729 Birr (-1.4%) |
| Ethiopia 2018-19 | 541 | thin -> `median_sale_kg` 524; `median_sale_unit` -> `own_sale_kg` 11; thin -> own kg 6 | 194 | 162,867 -> 152,472 (-6.4%) |
| Ethiopia 2021-22 | 261 | thin -> `median_sale_kg` 228; `median_sale_unit` -> `own_sale_kg` 17; thin -> own kg 16 | 213 | 1,116,978 -> 946,620 (-15.3%) |

Per move, the ratio of new to old value (`scripts-cdb/s5_mv.py`, step `cdb-s5-mv`):
- Burkina, median per unit -> own per kg (393): median 1.04, p10-p90 0.52-2.29; 56 rows more
  than doubled, 29 more than halved; 7.43M -> 12.22M FCFA, so the rise is the upper tail.
- Burkina, thin per unit -> 10-sale median per kg (106): every one up, 1.07-1.57x, median
  1.33; 9.11M -> 12.30M FCFA.
- Ethiopia, thin per unit -> median per kg: W3 (1,666) median 1.00, p10-p90 0.89-1.13; W4
  (524) median 1.00, 18 more than halved; W5 (228) median 0.88, p10 0.59.

This follows the ruled order and is built as such; it is reported for review, not
reordered.  The alternative is that a price-implied kilogram serves kilograms only and
never opens a per-kilogram rung, which would leave these rows on their per-unit values.

**Coverage after** (positive reported non-sale uses; pinned in
`test_coverage_price_implied_kilograms_and_the_gap_are_pinned`):

| | valued | kilograms | largest unvalued classes |
|---|---|---|---|
| Mali 2021-22 | 7,663 of 9,317 (82.2%) | 7,620 (81.8%) | other unit, no kg 879; no sale in state 705; catch-all 55 |
| Burkina Faso 2021-22 | 10,321 of 12,212 (84.5%) | 7,198 (58.9%; was 987) | catch-all 883; other unit, no kg 766; no sale in state 203 |
| Ethiopia 2011-12 | 14,652 of 14,709 (99.6%) | 14,709 (100%) | low Site Q 39; never sold 18 |
| Ethiopia 2013-14 | 23,226 of 23,312 (99.6%) | 23,233 (99.7%) | unusable unit 63; other unit 15 |
| Ethiopia 2015-16 | 17,769 of 19,540 (90.9%) | 14,991 (76.7%) | other unit, no kg 1,290; catch-all 375 |
| Ethiopia 2018-19 | 12,579 of 15,117 (83.2%) | 8,547 (56.5%) | other unit, no kg 1,886; catch-all 554 |
| Ethiopia 2021-22 | 9,775 of 11,342 (86.2%) | 7,779 (68.6%) | other unit, no kg 1,165; catch-all 352 |

Thin national rungs: Mali 478, Burkina 1,612, Ethiopia 208 / 268 / 2,718 / 2,983 / 1,629.

**The gross-output gap after** (2021-22; pinned):

| | population | crops | value full / partial / none | kg full / partial / none | parts unvalued |
|---|---|---|---|---|---|
| Mali | one-unit | 3,360 | 2,796 / 12 / 552 | 2,795 / 28 / 537 | 1,125 of 6,756 |
| Mali | multi-unit | 1,168 | 852 / 261 / 55 | 823 / 298 / 47 | 456 of 3,103 |
| Burkina | one-unit | 3,952 | 3,372 / 55 / 525 | 2,441 / 220 / 1,291 | 793 of 7,573 |
| Burkina | multi-unit | 2,257 | 1,508 / 630 / 119 | 830 / 837 / 590 | 1,031 of 5,854 |

- Mali's multi-unit crops were 854 / 259 / 55 before the merge: the 10 catch-all rows move 2
  crops from full to partial (451 -> 456 unvalued parts).  All 3,360 one-unit crops still
  equal crop_production's derived harvest, and Burkina's 3,952 too.
- Burkina's value classes do not move: price-implied kilograms value no new row.  Its
  multi-unit parts with kilograms go 853 -> 3,347 of 5,854.
- The kilograms on unvalued multi-unit parts are 0.77% of the parts' kilograms in Mali and
  8.98% in Burkina (0.01% before).  105,208 of Burkina's 105,258 kg are one use: household
  345035 stored 1,500 `Sac gros` of groundnut, which Site Q flags (`quantity_implausibly_high`),
  so it is not valued; its kilograms are served, as Site Q changes no served value.

**Cost.**
Process CPU time, three repeats in one process after a first call (`scripts-cdb/s5_time.py`,
steps `cdb-s5-c5f7e` at the merge and `cdb-s5-ca92c` at `a92c079e2`, run one after the other):

| | valued, merge | valued, head | default |
|---|---|---|---|
| Mali | 0.63-0.78 s | 0.74-0.89 s | 0.26-0.27 s |
| Burkina Faso | 0.82-0.91 s | 0.93-1.04 s | 0.31 s |
| Ethiopia | 7.51-7.58 s | 7.95-8.09 s | 2.60-2.78 s |

So the rung adds about 0.1 s in Mali and Burkina and 0.45 s in Ethiopia.  Earlier wall-clock
figures (1.3-3.6 s) were taken with other steps running and are withdrawn.  Default calls do
not run it.

**Hashes** (hashprobe, 563 tables / 2,365 waves / 47 btf / 38 fwimp):
- `b2b59c8f1` (GitHub development) -> `2ad14d193`, and again -> `48965d190` (step
  `cdb-s5-hp`): 51 tables and 51 waves move, Mali 25 and Burkina 26: the Q7 (a) harvest
  columns accepted in §7.  0 btf, 0 fwimp.  Later commits touch only the ledger.
- `5f7e0a070` (the merge) -> `2ad14d193`: 0 / 0 / 0 / 0.  The wiring is read-path only.

**Tests and mutants:**
- Unit tier of `tests/test_gh2015_crop_valuation.py` at `a92c079e2`: 35 passed.  Five
  price-implied tests and the shipped-join test are new.
- Unit mutants (`scripts-cdb/mutants_s5.sh unit`, step `cdb-s5-mu`): 14 of 14 killed.
  - P1: sales take the rung.
  - P2: states pooled.
  - P3: F4 sales donate.
  - P4: the rung ranks above a shipped table.
  - P5: reference sales keep their unit.
  - P6: pooling is judged on the use's own state only.
  - P7: `no_offer` counts refused rows.
  - P8: the inputs' numbers are crossed.
  - P9: the sale value is not read.
  - P10: no country for the guards.
  - P11: the sale's state is dropped.
  - P12: `price_implied` is not accepted.
  - S1 and S4 (the shipped mutants of §8, re-pointed at the new code).
- Data mutants (`mutants_s5.sh data`, step `cdb-s5-md`): 2 of 2 killed (PD1: the rung not
  wired, killed by the Burkina pin; PD2: the catch-all names not read, killed by the Mali and
  Ethiopia pins).  Its baseline, the pinned test on all three countries at `a92c079e2`, passes
  (3 passed).
- Delivered and listed tests on root `cdb-s5-root` (step `cdb-s5-del` at `a6eeb264e`; the
  three crop_disposition test files, `test_crop_disposition.py`, `test_gh1911`,
  `test_api_discoverability`, both `test_gh1136*`, `test_derivations`,
  `test_feature_attrs_carriers`, `test_gh1559_price_implied_rung`,
  `test_purchase_gap_valuation`): 499 passed, 2 skipped.  The four crop_disposition files
  alone, with `-rs`, at `48965d190` (step `cdb-s5-own`): 179 passed, 0 skipped, so the
  pinned test runs on all three countries; the 2 skips are in the other files.
- Config tier (`-m 'not requires_s3'`, step `cdb-s5-cfg` at `a6eeb264e`): 21,823 passed, 43
  skipped, 4 xfailed.
  `api_surface_audit --kwargs --strict` rc 0 and `gen_data_method_docs.py --check` rc 0.

## §10 The `dec18ef52` merge, the rung ruling, and Ethiopia W5's sales (2026-12-22, evening)

### Rulings and instructions (coordinator, relaying @ligon, 2026-12-22)

- **Price-implied kilograms keep opening the per-kilogram rungs, as built.**  3,157 rows
  change rung and 1,951 change value (§9).  The alternative, kilograms only, is not built.
- The closing keyword in `48965d190`'s body stays; no history rewrite.

### The merge (`69e4d0475`)

GitHub development `dec18ef52` (#2262 consumption, #2269 Uganda follow-up) conflicted in
four files.  Both sides were kept:
- `country.py`: `_check_table_kwargs` and the generated table method take `shipped_factors=`
  (crop_disposition) and `harmonised=` (consumption), and return both.
- `feature.py`: `_ATTRS_CARRIERS` is the union of the two sides, 15 carriers, with
  `crop_disposition_valuation`, `crop_disposition_uses` and `consumption_harmonised` last,
  in that order.  Checked against each side's list.
- `tests/test_feature_attrs_carriers.py`, `tests/test_gh1136_roster_derived_attrs.py`: the
  carrier list, key set and not-carried entries name all three.
- Mali's and Burkina's 2021-22 `mapping.py` merged cleanly; against `dec18ef52` they differ
  only by this branch's harvest flags.

Hashes at `69e4d0475` against `dec18ef52` (steps `cdb-s6-hd`, `cdb-s6-hh`): 53 of 571
tables, Mali 26 and Burkina 27, every table of each (#2262 added `consumption` to both,
hence 26 / 27 rather than 25 / 26); 53 of 2,390 waves; 0 of 47 btf; 0 of 38 fwimp.

### Ethiopia W5's extra priced sales (step `cdb-s6-w5`, `scripts-cdb/s6_w5.py`)

`crop_disposition` has priced sales for 26 household-crops where `crop_production` has
none.  All 26 have a sale value in `crop_production` (2,597 valued household-crops against
2,570 priced), and in all 26 the value sits on the household-crop's Farm-level row with no
quantity and key `hh-crop-sale-two-units`.

The mechanism:
- W5 section 11 has one line per harvest line (`harvestedcrop_id`), each with its own unit,
  quantity and Birr.  `crop_disposition` keeps every line (`production_obs` gains the line
  id).
- `crop_production` serves one sale per (holder, crop), the SALES GRAIN CAVEAT in
  `ethiopia.py`.  It sums the lines' Birr, and their quantity only within one unit.  Across
  units it serves no quantity (Nigeria's ruling B on GH #843).
- Lines per household-crop among the 26: 2 lines 16, 3 lines 6, 4 lines 2, 5 lines 1, 7
  lines 1.

Example, household 040310088800903005, Coffee, from `sect11_ph_w5.dta` and the served rows:
- Three sale lines: 2 Quintal for 10,000 Birr, 55 Kg for 5,500, 9 Kunna/Mishe/Kefer/Enkib
  for 2,500.
- `crop_disposition` prices all three.
- `crop_production` serves Farm-level `Value_sold` 18,000, `Quantity_sold` NA.

Verdict: both tables are right at their own grain.  `crop_production` drops no sale; it
withholds a cross-unit quantity by ruling.  `crop_disposition` reads nothing it should not.
No issue and no fix, so the 19-cell cross-check stands as measured.  The same grain
difference (one summed sale per (holder, crop) there, every line here) is the mechanism in
the 16 W5 cells.  W3's 3 cells were not examined.

### Tests at `69e4d0475`

- Delivered, warm root `cdb-s6-root` (a copy of `cdb-s5-root`; Mali and Burkina rebuilt for
  the merge), step `cdb-s6-del`: the four crop_disposition test files,
  `test_feature_attrs_carriers` and `test_gh1136_roster_derived_attrs`, with `-rs`: 229
  passed, 0 skipped.  The pinned coverage, price-implied and gross-output numbers hold
  after the merge.
- Config tier (`-m 'not requires_s3'`), step `cdb-s6-cfg`: 21,916 passed, 43 skipped, 4
  xfailed.  `api_surface_audit --kwargs --strict` rc 0, `gen_data_method_docs.py --check`
  rc 0.

## §11 Review of PR #2287 (REQUEST_CHANGES) and next session's build (2026-12-22, pause point)

PR #2287 was opened at `d3d5e3cf4`.  Review `889c06b8` returned REQUEST_CHANGES for exactly
that SHA, against base `dec18ef52`.  Its full text is at
`/global/scratch/users/ligon/sucoder-dispatch/889c06b8c0cb444982d3177de0e7a8f1/evidence/review.md`,
with scripts and logs beside it.  Both blocking findings are Ethiopia only.  The reviewer
rebuilt the ladder from the rulings and ran it over every use:
- Mali and Burkina: 0 differences.
- Ethiopia: 4 values and 2 kilograms differ, all from the reviewer's own Site Q screen.
- Price-implied counts, catch-all effects, shipped factors, gross output, the W5 grain
  explanation, Site Q, the merge, hashes and the lane's three choices all check out.

**Nothing below is built yet.  This session stopped here by instruction; the list is the
next session's build, in order.**

### B1 (blocking): select Ethiopia's section 12 donors by derivation key, not by prefix

The defect:
- `EXTRA_SALE_DONORS['Ethiopia']` (`crop_valuation.py:165`) picks section 12 sales by the
  `production_obs` prefix `reported:s12:`.
- `crop_production` serves a section 12 sale on two kinds of row:
  - its own Farm-level row, `reported:s12:<holder>:<crop>`, when section 9 has no line or
    several for the holder and crop;
  - the section 9 harvest row, `reported:crop_code:<n>`, when there is exactly one line
    (`_attach_sect12_sales`, `ethiopia.py:2634`, class 7).
- Both kinds carry `Ethiopia::crop_production::sect12-sale-period`.  The prefix sees only
  the first.

Priced section 12 sales (reviewer's counts):

| | W1 | W2 | W3 |
|---|---|---|---|
| read as donors | 1,780 | 1,047 | 1,205 |
| missed | 160 | 1,547 | 1,403 |
| all | 1,940 | 2,594 | 2,608 |

None of the 3,110 missed sales is among `crop_disposition`'s own sold rows.  Example:
household 03010800701005, 2013-14, Coffee, 31 Kg for 2,800 Birr, on
`reported:crop_code:72`.

Build:
1. Select the donors on the key `Ethiopia::crop_production::sect12-sale-period`.  Match it
   as one member of a `MULTI_SEP`-joined `Derivation` (`+`), never by string equality,
   since these rows also carry window keys.
   - Keep the wave restriction to W1-W3.
   - Do NOT add a `reported:crop_code:` prefix instead: those rows also carry section 11
     sales, which `crop_disposition` already serves as its own sold rows, so they would be
     counted twice.
   - `ethiopia.py`'s SALES GRAIN CAVEAT says section 12 "on a §9 row only fills
     Quantity_sold / Value_sold that §11 left empty, and stamps those rows
     sect12-sale-period".  So a §9 row with the key holds a section 12 sale only.  Confirm
     on the data that no keyed row also holds a section 11 sale; an assert in the selector
     will hold it.
   - Check what the 805 W1 sale lines moved to their field row (R31 (iv)) carry, and
     whether they are among the 160 W1 rows missed.
2. Rename the record field `production_obs_prefix` (or replace it with a `derivation_key`)
   so the spec says what it selects on.  `_extra_record` and the `extra_sale_donors` attrs
   text follow.
3. Test: extend the `s12()` fixture with an attached section 12 sale, a
   `reported:crop_code:` row carrying the key.  It must donate.  A `reported:crop_code:` row
   with a section 11 sale and no key must not.  Keep a mutant for the old prefix rule; it
   must be killed.
4. Correct the text that says the `reported:s12:` rows are section 12's sales:
   - the PR body (ledger draft);
   - `Ethiopia/_/CONTENTS.org` (the "Section 12 sales donate" bullet);
   - `lsms_library/derivations.yml` lines 634, 662 and 683;
   - `crop_valuation.py` lines 56 and 160.
5. Re-measure W1-W3 against `d3d5e3cf4` on a warm root.
   - Reviewer's expectation, from a scratch clone with only the selector changed:

     | | newly valued | value changed | rung changed (already valued) | lost |
     |---|---|---|---|---|
     | W2 | 0 | 105 | 31 | 0 |
     | W3 | 20 (Berbere 15, Garlic 4, Godere 1) | 53 | 27 | 0 |
     | W1, W4, W5 | 0 | 0 | 0 | 0 |

   - W3 coverage goes 17,769 -> 17,789 of 19,540.
   - Site Q excludes 0 / 3 / 1 donors.
   - Re-pin `PINNED_COVERAGE` (Ethiopia W2 / W3) and, if it moves, `PINNED_PRICE_IMPLIED`
     (more donors means more reference sales for the W3 rung).
6. Re-run the crop_production cross-check (`scripts-cdb/s5_xc.py`, `s5_xc2.py`).
   - The reviewer finds all 55 W3 cells agree once the key is used.  That explains the three
     W3 cells §10 left unexamined: Coffee Madaberia Medium (38.92 kg here, no offer there),
     Hops Madaberia Medium (9.80 against 6.46) and Leafy Greens Esir Large (1.46 against
     1.73).
   - Record the corrected count.  The 16 W5 cells stay explained by the grain (§10).
7. Hashes: `crop_valuation.py`, `derivations.yml` and CONTENTS.org are in no fingerprint.
   Expect 0 / 0 / 0 / 0 against the current head, and 53 / 53 / 0 / 0 against `dec18ef52`.

### B2 (blocking): Q8-5 is reopened; Ethiopia's check is "not yet built", with true reasons

The maintainer reopened Q8-5 (2026-12-22): design a partial check for Ethiopia, as new work
in a later PR.  PR #2287 keeps "Resolves #2015" (split, per the backlog rule), and the new
issue (draft below) carries the Ethiopia residual.

Two of the three served reasons are false as worded (the reviewer read the files):
- **`no_consumption_asked` ("W1 asks no consumption") is false.**  Section 11 Q22 asks the
  proportion used for household consumption: `sect11_ph_w1.ph_s11q22_a`, 8,598 answers on
  9,226 lines, 7,806 positive.  W1 asks no consumed QUANTITY.
- **`no_harvest_finished_record` ("no wave records whether the harvest was finished") is
  false.**
  - Section 9 asks why less was harvested than planted, and one answer is that the harvest
    was not ready or not finished: W2 517 lines (first reason) and 49 (second), W3 467 and
    27, W4 357.
  - W5 asks a yes / no item on that same reason (`s9q12g`, 460 yes of 1,370 answers).
    [Corrected in §12: the item is conditional like the others, not a direct question put
    to every field; the reviewer's "asks it directly" was carried here first.]
  - W1's form has no such code.
  - These are per field, and asked only where less was harvested than planted; there is no
    household-crop yes/no like EHCVM's.
- **`planned_uses` is true**: the W2 / W3 forms ask what "was (or will be)" used.

Build:
1. The record says "not yet built", not "not applicable".
   - Rename `GROSS_OUTPUT_NOT_APPLICABLE` / `GROSS_OUTPUT_NOT_APPLICABLE_KEY`
     (`'crop_gross_output_not_applicable'`) / `GrossOutputNotApplicableWarning` /
     `_not_applicable_record` to a "not built" spelling.  For example:
     `GROSS_OUTPUT_NOT_BUILT`, `'crop_gross_output_not_built'`, `GrossOutputNotBuiltWarning`.
   - The names are new in this PR and unreleased, so renaming costs no user.
   - Keep the behaviour: no Ethiopia rows, a structured record, a warning, no raise, and
     Mali and Burkina checked in a `Feature` frame.
   - Grep every use first: `crop_valuation.py:84, 1161-1382`, `tests/test_gh2015_crop_valuation.py`,
     `derivations.yml`, `data_info.yml`, the three CONTENTS.org files, the ledger PR body.
2. Rewrite the reasons as true statements of what each wave records, plus `issue:
   <pointer>` (the residual issue's number once filed; until then, "residual issue, to be
   filed").  Per wave:
   - W1 (2011-12): consumption only as a share of the crop (Q22, `ph_s11q22_a`), not a
     quantity; no unfinished-harvest code in section 9.
   - W2 / W3: uses asked as "was (or will be)" (planned uses).  Section 9 records an
     unfinished harvest only per field, as a reason less was harvested than planted.
   - W4: section 9 records an unfinished harvest only per field, as above.
   - W5 (2021-22): section 9 asks, per field where less was harvested than planted, a yes /
    no item on the same reason (`s9q12g`).  [Corrected in §12; first written here as "asks
    per field whether the harvest is finished".]
   - The reviewer's suggested wording for the cross-wave reason: "no wave asks, per
     household and crop, whether the harvest was finished; section 9 (W2-W5) records an
     unfinished harvest only per field, where less was harvested than planted".
3. Fix the same text in:
   - `Ethiopia/_/CONTENTS.org` (the "Gross output is not applicable" bullet, ~7090-7102);
   - Mali's and Burkina's CONTENTS.org ("Ethiopia is reported not applicable");
   - `data_info.yml:2400` ("Ethiopia has no such question");
   - the `gross_output_check` docstring and the module docstring;
   - `derivations.yml` if it repeats the reasons;
   - the PR body: the Q8-5 ruling line becomes "Q8-5: reopened 2026-12-22; Ethiopia's check
     is not yet built (residual issue)", and the Gross-output section's Ethiopia bullet
     changes the same way.
4. Test: rename `test_ethiopia_is_not_applicable_with_its_three_reasons` and pin the new
   reason codes and the "not yet built" status.  Keep
   `test_a_feature_frame_checks_mali_and_reports_ethiopia`.
5. Pin the evidence the reasons cite, as a delivered test where it is cheap:
   - W1 `ph_s11q22_a` answered and positive counts;
   - W5 `s9q12g` yes / answered.
   Otherwise cite the reviewer's counts with their script path.

### Not blocking (same round)

1. **Two geography unit tests.**  They kill the two surviving mutants:
   - `District` keyed without its `Region`: a synthetic frame with one District code in two
     Regions must not pool across them;
   - clusters with missing geography pooling together: such clusters must not share a cell.
   Neither changes a served value today.
2. **The District-across-Regions comment** (`crop_valuation.py:170`; CLAUDE.md's
   purchase-gap paragraph says Ethiopia's District "is a bare code repeated across Regions").
   - The reviewer finds no District in more than one Region in `cluster_features` in any of
     the five waves.
   - Check `cluster_features` per wave: count District codes per Region.  Then correct the
     comment to what the data say; keep keying on the pair, which is safe either way.
   - If CLAUDE.md is wrong, report it to the coordinator.  CLAUDE.md is not this lane's to
     edit.
3. **CLAUDE.md's Site Q scope row should name `crop_disposition`** (`Quantity`,
   `Quantity_kg`, `Value` upper; `Quantity`, `Quantity_kg` lower).  CLAUDE.md is the
   coordinator's file.  Draft the exact row text in the ledger and hand it over, unless the
   coordinator says to edit it here.
4. **Stale CONTENTS figures.**  Ethiopia's "Section 12 sales donate" bullet (~7062):
   - "W3 18,007 -> 18,063" predates the catch-all name;
   - coverage is 17,769;
   - the donors as built add 55 uses, not 56.
   B1 moves these again, so rewrite the bullet once, after B1's re-measure.
5. **Crop-state rule wording.**  The text says a crop has a state if "any of the wave's
   sales" records one; the code looks at donor sales less the F4 sacks.  The two differ on
   0 rows.  Make the text say what the code does (CONTENTS.org x3, the PR body, §9, the
   `_stated_kilograms` docstring).
6. **A shipped factor of 0 or below counts as no offer**, so price-implied kilograms may
   serve that row.  An offer the screen rejected as implausible blocks them (ruled).  One
   line in the docs (`docs/guide`, the `shipped_factors=` paragraph) and in the
   `_stated_kilograms` docstring.
7. **An empty valued frame lacks the four added columns** (`KgSource`, `ValuationSource`,
   `valuation_level`, `valuation_withheld`), because `value_disposition` is not called on
   it.  Add them, typed as on a non-empty frame, in the generated method's empty branch or
   in `value_disposition` itself.  Add a test: a valued call on a wave subset with no rows
   has the columns.

### Not changed, recorded

- The closing keyword in `48965d190`'s body stays (coordinator, 2026-12-22).
- Reviewer's fingerprint denominators were 46 and 26 against this lane's 47 and 38.  Not
  reconciled by either side.  Table and wave denominators match exactly, and those fold
  both fingerprints in.
- The reviewer's CI-style run had 10 failures from its own shell (`python` not on PATH).
  With the venv on PATH both files pass (16 and 2).  Not a PR defect.

### Residual issue draft (Tier C; not filed; the coordinator files it after approval)

[Filed by the coordinator as GH #2298, 2026-12-22, from this draft as corrected in §12.]

[Annotation, follow-up branch `sweep/crop-disposition-followup-20261223` (PR #2287 round 2
review, F5): the parenthesis "W5's reading is from the variable label; its questionnaire was
not read" below is superseded.  The W5 post-harvest form and manual were read: section 9
asks Q12 "Why was the area harvested less than the area planted?" (up to two reasons, code 7
"NOT READY/NOT FINISHED") only after a Yes at Q10 (manual PDF page 100, printed 99), and
`s9q12g` is answered on exactly the 1,370 lines with `s9q10` = 1.  Evidence: the follow-up
ledger, `.coder/ledger/sweep-crop-disposition-followup-20261223.md` §7.  #2298 carries the
confirmation (coordinator, 2026-12-23); this copy is left as drafted.]

**Title:** Ethiopia crop_disposition: design a partial gross-output check (Q8-5 reopened)

**Body:**

> PR #2287 (GH #2015) adds `crop_valuation.gross_output_check`, which adds up a
> household-crop's valued uses and compares the total with `crop_production`'s harvest.  It
> covers Mali and Burkina Faso 2021-22, where EHCVM section 16C asks per household and crop
> whether the harvest is finished (`s16cq11`).  For Ethiopia it returns no rows and a
> "not yet built" record.  The maintainer reopened ruling Q8-5 on 2026-12-22 to design a
> partial check here.
>
> **What each wave records that could support a check** (counts from review `889c06b8`;
> re-read in step `cdb-s7-chk` and pinned in
> `tests/test_gh2015_crop_valuation.py::test_the_evidence_ethiopias_reasons_cite`):
>
> | wave | consumption | unfinished harvest | uses |
> |---|---|---|---|
> | W1 2011-12 | a share only: section 11 Q22, `ph_s11q22_a`, 8,598 answers on 9,226 lines, 7,806 positive; no quantity | no code in section 9 | as recorded |
> | W2 2013-14 | a quantity | section 9 "why less harvested than planted": "not ready / not finished", 517 lines first reason, 49 second | **planned**: "was (or will be)" used |
> | W3 2015-16 | a quantity | the same reason, 467 and 27 lines | **planned**, as W2 |
> | W4 2018-19 | a quantity | the same reason, 357 lines | as recorded |
> | W5 2021-22 | a quantity | a yes / no item on the same reason, `s9q12g` ("Not ready/finished to say harvested [CROP] is less than planted area?"), 460 yes of 1,370 answers on 13,772 lines | as recorded |
>
> **What is missing in every wave:** a household-crop yes/no on whether the harvest is
> finished.  Section 9's answers are per FIELD, and in every wave they are asked only where
> less was harvested than planted.  So a crop with no such answer on any field is not known
> to be finished.  (W5's reading is from the variable label; its questionnaire was not
> read.)
>
> **The planned-uses problem (W2, W3).**  The uses are asked as what "was (or will be)"
> used, so their sum can include intended uses of crop not yet harvested or not yet
> disposed of.  A gross-output total over them is not an accounting of the harvest
> recorded.  Ruling Q8-3 values these uses as recorded, with the assumption saying so.  A
> gross-output check needs its own rule for them.
>
> **A proposed check, for the maintainer to rule on:**
> 1. *Population.*
>    - W2-W5: household-crops with no field giving "not ready / not finished" as a reason
>      (W5: no field answering `s9q12g` yes), flagged as *not known unfinished* rather than
>      *finished*.
>    - W1: no population (no unfinished-harvest record), unless (2b) is ruled.
> 2. *Comparison.*
>    - (a) W4, W5: sum the valued uses in kilograms and compare with the section 9 harvest
>      in kilograms, reporting full / partial / none as for EHCVM.
>    - (b) W1: compare shares, not totals.  Q22's consumption share against the section 11
>      quantities' implied share.  A consistency check, not a gross output.
>    - (c) W2, W3: report the check separately, labelled "includes planned uses", or exclude
>      those waves.  The maintainer's choice.
> 3. *Delivery.*  Report-only, in `attrs`, beside the existing Mali / Burkina summary.  No
>    served value changes and no build fingerprint moves (`crop_valuation.py` is read-path).
>
> **Questions for a ruling:** (i) is "not known unfinished" an acceptable population for
> W2-W5, or is no wave's population good enough? (ii) W1: shares, or no check? (iii) W2 / W3: separate and labelled, or
> excluded?
>
> Residual of GH #2015 (split: #2287 resolves #2015; this carries Ethiopia).  Ledger:
> `.coder/ledger/sweep-crop-disposition-value-20261222.md` §11.

**Tier:** C (enhancement; design, then a human decision; not auto-fixed).  Labels as the
coordinator uses for #2015 residuals.

### PR body changes queued for the next session (not made at this pause)

[Done in §12's draft PR body, at `75fc67d74`+.]

- Q8-5 line: reopened; Ethiopia "not yet built"; residual issue.
- Gross-output section: Ethiopia's bullet rewritten with the true per-wave reasons.
- Donors bullet and the Ethiopia section: section 12 donors selected by the
  `sect12-sale-period` key; the corrected W1-W3 counts; coverage after B1.
- Cross-check: W3 now all 55 cells agree (after B1's re-measure); the "W3's 3 cells were not
  examined" sentence goes.
- Tests: the new attached-sale test, the two geography tests, the empty-frame test, the
  renamed Q8-5 test.
- Non-blocking items 5 and 6: the state-rule wording and the shipped-factor-of-0 line.

## §12 Review `889c06b8`'s build, and the `ff07199b9` merge (2026-12-22, night)

Instruction (coordinator, after its restart): build §11's B1, B2 and the seven non-blocking
items; merge GitHub development `ff07199b9` first; keep the Ethiopia residual issue as a
draft here; draft the CLAUDE.md Site Q row for the maintainer, without editing CLAUDE.md.
Compute on n0228 (43595150) and n0092 (43636818); n0168 was ending and n0226's `/local` was
97% full.  One private root, `cdb-s7-root`, 4.2 GB at its largest, deleted at step end.

### The merge (`34c6d7e3b`)

GitHub development `ff07199b9` (#2283 and #2271), merged without conflict.  It touches the
Uganda, Nigeria and Niger country files, the canonical `data_info.yml` and tests, and
nothing on the crop_disposition path.

### Data check before building (step `cdb-s7-chk`, `scripts-cdb/s7_check.py`, at `34c6d7e3b`)

- Priced section 12 sales by key (`Derivation` carries
  `Ethiopia::crop_production::sect12-sale-period`):

  | wave | on a section 9 row (`reported:crop_code:`) | on their own row (`reported:s12:`) | all |
  |---|---|---|---|
  | 2011-12 | 160 | 1,780 | 1,940 |
  | 2013-14 | 1,547 | 1,047 | 2,594 |
  | 2015-16 | 1,403 | 1,205 | 2,608 |

  The prefix rule read the second column, 4,032 of 7,142, as the reviewer found.
- No keyed row carries a section 11 sale key (`hh-crop-sale-single-row`) or a
  `reported:s11:` observation: 0 in each wave.  The household-crops of the 3,110 attached
  keyed sales share none with `crop_disposition`'s own sold rows.
- W1 holds 21 unkeyed `reported:s12:` rows, none priced: the section 12 lines with a Q3
  harvest and no sale.  W1's 795 priced `sect12-q3-harvest` rows are all keyed and on
  `reported:s12:` rows, so the prefix rule already read them.
- B2's evidence (the reviewer's counts, re-read with `get_dataframe(...,
  convert_categoricals=False, missing_codes=False)`), now pinned by
  `test_the_evidence_ethiopias_reasons_cite`:

  | wave | variable | code | lines | answered | hits |
  |---|---|---|---|---|---|
  | 2011-12 | `sect11_ph_w1.ph_s11q22_a` | > 0 | 9,226 | 8,598 | 7,806 |
  | 2013-14 | `sect9_ph_w2.ph_s9q10_a` / `_b` | 7 | 30,180 | 2,532 / 707 | 517 / 49 |
  | 2015-16 | `sect9_ph_w3.ph_s9q10_a` / `_b` | 7 | 30,322 | 4,014 / 1,680 | 467 / 27 |
  | 2018-19 | `sect9_ph_w4.s9q12` | 7 | 16,205 | 1,903 | 357 |
  | 2021-22 | `sect9_ph_w5.s9q12g` | 1 (yes) | 13,772 | 1,370 | 460 |

  W1's section 9 has no finish / ready code.  **Correction to §11:** `s9q12g`'s label is "Not
  ready/finished to say harvested [CROP] is less than planted area?", answered on 1,370 of
  13,772 lines: a yes / no item on the same conditional reason, not a question put to every
  field.  §11's B2 notes and the residual issue draft are corrected in place (marked).  The
  reading was from the label; the W5 form and manual have since confirmed it (Q10 -> Q12,
  manual PDF page 100, printed 99; follow-up ledger
  `sweep-crop-disposition-followup-20261223.md` §7, PR #2287 round 2 review F5).
- Geography: Ethiopia's `_valuation_geo` serves `District` as Region+zone (`'0101'`, GH
  #2156); Districts per wave 69 / 84 / 84 / 105 / 94, none in more than one Region, no
  cluster missing Region or District.  Burkina 45 / 45 / 44 Districts, none in two Regions.
  Mali serves Region only.  **For the coordinator:** CLAUDE.md's purchase-gap paragraph
  says "Ethiopia's `District` is a bare code repeated across Regions" (PR #2154 review); that
  is stale since GH #2156.  The qualified key stays harmless.  Not edited here.

### Built (`81ce39e55`, published)

- **B1.**  `EXTRA_SALE_DONORS['Ethiopia']` now names `derivation_key`
  (`sect12-sale-period`), `own_sale_keys` (`hh-crop-sale-single-row`) and
  `own_sale_prefixes` (`reported:s11:`).  `_extra_sale_donors` splits `Derivation` on
  `derivations.MULTI_SEP` and selects rows whose key set holds the key.  A selected row that
  also carries an own-sale key or prefix raises `DonorOverlapError(Exception)`.  The record's
  source names the key.
- **B2.**  `GROSS_OUTPUT_NOT_BUILT` (`'crop_gross_output_not_built'`,
  `GrossOutputNotBuiltWarning`, `_not_built_record`): `built` False, `status` "not yet
  built", `ruling` "Q8-5, reopened (@ligon 2026-12-22)", `issue` "GH #2298 (a residual issue
  of GH #2015)" (at `81ce39e55`, before #2298 was filed: "residual issue of GH #2015, to be
  filed"), reasons `consumption_share_only` (W1), `planned_uses` (W2, W3),
  `no_household_crop_finished_question` (all).  Same behaviour as before.  Text fixed in the
  module and function docstrings, `data_info.yml`'s `harvest_finished` note, and the three
  CONTENTS.org files.
- Not blocking:
  1. Two synthetic geography tests: one District code in two Regions is two cells; clusters
     missing their geography (`None`, or absent from the geography frame) pool with nothing.
  2. The `_GEO_RUNGS` comment says what the data say (above); the pair is still the key.
  3. CLAUDE.md Site Q row: drafted below.
  4. Ethiopia CONTENTS figures rewritten after the re-measure (below).
  5. State wording: "any of the sales the reference reads (the wave's donors of the crop,
     less F4 sacks)", in `_stated_kilograms`, `_record`'s rule, `derivations.yml` and the
     three CONTENTS.org files.
  6. "A factor of 0 or below is no offer; one the plausibility screen refuses blocks the
     price-implied kilograms": the generated method docstring, `gen_data_method_docs.py`'s
     table and `docs/guide/data-methods.md`, and `_stated_kilograms`.
  7. Empty frame: `country.py` values an empty result too, and `value_disposition` gives it
     `Quantity_kg` / `Value` (typed like `Quantity`) and the four string columns, a record
     with no waves, and reads nothing.  Tests: synthetic (no donor table, no geography read;
     same columns and dtypes as a full frame; JSON-serialisable record; `gross_output_check`
     on it warns and reports Ethiopia) and delivered (Mali `waves=['2018-19']`: 0 rows,
     the columns, a record with no waves).

- After review of this build (advisor, 2026-12-22): a donor table with rows and no
  `Derivation` column raises `DonorDerivationMissingError(Exception)` instead of reading as
  no donors (the prefix rule could not fail this way; a renamed key could, silently).  A
  config-tier test pins both keys to Ethiopia's `derivations.yml` and to the constants
  `ethiopia.py` stamps (`SECT12_SALE_DERIVATION`, `HH_CROP_SALE_SINGLE_ROW`, read as text).

### Measured (warm root `cdb-s7-root`; steps `cdb-s7-meas`, `cdb-s7-off` at `81ce39e55`)

Base `34c6d7e3b` and head on the same root (`scripts-cdb/s5_measure.py`, `s5_cmp.py`,
`s7_moves.py`):

| Ethiopia | newly valued | values changed (both valued) | rung changed | lost |
|---|---|---|---|---|
| 2011-12 | 0 | 0 | 0 | 0 |
| 2013-14 | 0 | 105 | 31 (thin per unit -> 10-sale 26, thin per kg -> 10-sale 5) | 0 |
| 2015-16 | 20 (Berbere 15, Garlic 4, Godere 1; all thin per unit) | 53 | 27 | 0 |
| 2018-19, 2021-22 | 0 | 0 | 0 | 0 |

- W2's changed values total 41,780 -> 36,069 Birr (median ratio 0.86); W3's 72,359 -> 43,368
  (median 0.97).  W2 thin 268 -> 237; W3 2,718 -> 2,725.
- W3 kilograms: 9 uses gain price-implied kilograms, 2 lose them (both still valued at a
  median per unit): price-implied served 5,969 -> 5,976, no offer 4,470 -> 4,463.  The two
  are household 04111200402148's Coffee, consumed and stored, 2 medium Madaberia each
  (`scripts-cdb/s7_lost.py`); the rung no longer offers a factor for that cell once the
  added Coffee sales are read.  Why (a gate of #2261's rung, presumably) was not examined.
- Coverage: W3 17,769 -> 17,789 (91.0%).  Withheld W3: `no_sale_of_crop` 65 -> 63, `sale in
  state, other unit, no kg` 1,290 -> 1,272.
- Donor records (W1 / W2 / W3): priced 1,940 / 2,594 / 2,608; Site Q 0 / 3 / 1; catch-all unit
  0 / 0 / 73 (was 36); per kg 1,940 / 2,591 / 988; per unit 1,940 / 2,591 / 2,534.
- Mali and Burkina frame-equal; Ethiopia W1, W4, W5 frame-equal.
- Cross-check against `crop_production`'s rung (`s5_xc.py`, `s5_xc2.py`, `s7_cells.py`):
  Ethiopia 114 cells (W3 55, W4 30, W5 29), 98 equal (8,368 rows), 9 differ (ratio
  0.816-1.284, 283 rows), 7 with no `crop_production` offer (261 rows).  All 16 are W5 and
  are §10's grain difference; every W3 and W4 cell agrees.  Burkina: 16 of 16 offered cells
  equal, 3 with no `crop_production` harvest row, as before.
- Donors switched off (`cdb-s7-off`, the same code with `EXTRA_SALE_DONORS` empty), against
  head: W2 16 newly valued (of 17 never-sold uses; the 17th sold in another unit), 100
  values changed (85 thin -> 10-sale), thin 320 -> 237, coverage 23,210 -> 23,226.  W3 75
  newly valued (35 median per unit, 30 thin per unit, 9 median per kg, 1 thin per kg), 14
  changed, 12 gain price-implied
  kilograms, never-sold 121 -> 63, coverage 17,714 -> 17,789.  W1, W4, W5 frame-equal.
- W1 donors inert, re-checked (`cdb-s7-w1`): none of the crops of the 160 section-9-row
  donors or the 1,780 own-row donors has a positive W1 use.
- Price-implied units are unchanged at the top (Madaberia Medium 4,501 rows, 54.4 kg; Small
  1,205, 42.5; Large 868, 85.6; Tasa Medium 778, 0.93; Large 462, 2.67).
- Cost, warm, one call each in a fresh process (node shared): Mali 3.9 s, Burkina 1.7 s,
  Ethiopia 9.4 s, the base's on the same root 12.5 / 18.9 / 12.8 s (its first read rebuilt
  stale caches: a `CacheRebuildWarning`).  Not a like-for-like timing.

### Tests (`cdb-s7-meas`, `cdb-s7-unit` at `81ce39e55`)

- Delivered and listed tests at `81ce39e55` on the warm root (step `cdb-s7-meas`: the four
  crop_disposition test files, `test_feature_attrs_carriers`, `test_gh1136_roster_derived_attrs`,
  `test_gh1911_feature_gated_kwargs`, `test_api_discoverability`, `test_derivations`,
  `test_gh1559_price_implied_rung`, `test_purchase_gap_valuation`): 496 passed, 2 skipped
  (purchase-gap, `basis=total`), 1 failed: the Ethiopia coverage pin, which `0acd40bef`
  re-pins (W3 valued 17,769 -> 17,789, price-implied 5,969 -> 5,976, no offer 4,470 ->
  4,463; `no_sale_of_crop` 65 -> 63, other unit 1,290 -> 1,272).
- At `0acd40bef`, same root (step `cdb-s7-rerun`): the four crop_disposition files and
  `test_feature_attrs_carriers` with `-rs`: 230 passed, 0 skipped.
- Config tier (`-m 'not requires_s3'`, `-n 10 --dist=loadfile`, threads pinned) at
  `81ce39e55` (step `cdb-s7-unit`, n0092): 22,094 passed, 43 skipped, 4 xfailed.
  `0acd40bef` changes only the delivered pin and one synthetic test, which the unit
  mutants' baseline re-ran (39 passed).
- `api_surface_audit --kwargs --strict` rc 0; `gen_data_method_docs.py --check` rc 0.
- Mutants (`scripts-cdb/mutants_s7.sh`, at `0acd40bef`): 12 of 12 killed.
  - Unit (10): the prefix rule; `Derivation` compared as one string, not split on `+`; the
    overlap guard removed; the guard reading keys only (not the `reported:s11:` prefix);
    `District` keyed without its `Region`; missing geography pooling (one shared token); the
    empty frame's record dropped; the empty branch removed (killed once the test refuses a
    geography read; at `81ce39e55` it survived, because the full path also serves an empty
    frame the same columns); a reason code renamed; the status "not applicable".
  - Data (2): the prefix rule (Ethiopia pin); `country.py` skipping an empty result (Mali
    `waves=['2018-19']`).  Data baseline 4 passed.

### Hashes (`scripts-ugr/hashprobe.py`, step `cdb-s7-unit`)

- `81ce39e55` against `34c6d7e3b`: 0 of 572 tables, 0 of 2,398 waves, 0 of 47 btf, 0 of 38
  fwimp.
- `81ce39e55` against GitHub development `ff07199b9`: 53 of 572 tables and 53 of 2,398 waves
  (Mali 26, Burkina 27), 0 of 47, 0 of 38: the two 2021-22 `mapping.py` harvest columns, as
  before.

### After the build review: the refusal, the final head, and the `6b872f074` merge

- Fixes after the advisor's review of `75fc67d74`:
  - `847383710`: `DonorDerivationMissingError` and the key-registry test (above).  The
    shipped-factor, catch-all and rung-opening W2/W3 figures (CONTENTS, PR body) are tagged
    as measured before the keyed donors; the two W3 uses losing price-implied kilograms are
    named; the W3 newly-valued split is given in full; §11's queued list is marked done.
  - `1ffd0b95e`: the registry test imported `lsms_library.derivations`, which as an attribute
    is the public `ll.derivations()` function, not the module (`AttributeError`); it now
    imports `derivation_records` from the module.  Found by the unit mutants' baseline at
    `847383710` (step `cdb-s7-fin`), whose config tier was cancelled for it.
  - Cold delivered `test_gh2015_crop_valuation.py` (`-m requires_s3`) at `847383710` (step
    `cdb-s7-fdel`, n0175, root 135 MB, removed): 22 passed, 0 skipped.
- **Merge `a775d0b1a`** of GitHub development `6b872f074` (#2267 farm_participation, #2270
  Tanzania NPS crop_production).  Three conflicts, both sides kept:
  - `lsms_library/feature.py`: the two crop imports and #2267's `farm_participation`
    import; the carrier tuple auto-merged to 16 carriers (`crop_disposition_valuation` 12,
    `crop_disposition_uses` 13, `consumption_harmonised` 14, `farm_participation` 15).
  - `tests/test_feature_attrs_carriers.py`: the name lists joined in that order; #2267's
    `_ATTRS_CARRIERS[13]` assertions on `farm_participation` moved to `[15]`.
  - `Mali/2021-22/_/mapping.py`: this branch's `crop_disposition` with `_harvest_flags` /
    `_attach_harvest_flags`, then #2267's `farm_participation` block.
  - Auto-merged and checked: `country.py`, `data_info.yml` (this branch's 80 lines on
    development's file), Mali's and Burkina's `data_scheme.yml` and CONTENTS.org.
  - The merge commit also cites GH #2298 (filed by the coordinator from §11's corrected
    draft) in the not-built record's `issue`, the module docstring, the three CONTENTS.org
    files, the test and this ledger.  Not a separate commit; said so in its message.
- At the merged head `a775d0b1a`:
  - Hashes against GitHub development `6b872f074`: 55 of 575 tables and 55 of 2,411 waves
    (Burkina 28, Mali 27: every table of each, `farm_participation` now among them), 0 of 48
    btf, 0 of 38 fwimp.  The same two 2021-22 `mapping.py` edits as at every earlier merge.
  - Focused delivered tests on a cold private root (step `cdb-s7-md`, n0175, 1.0 GB,
    removed): the four crop_disposition files, `test_feature_attrs_carriers`,
    `test_gh1136_roster_derived_attrs` and `test_farm_participation`, `-rs`: 317 passed, 0
    skipped.
  - Mutants (`mutants_s7.sh`): unit 12 of 12 killed (baseline 41 passed; the ten of above
    plus `D1` the missing-`Derivation` refusal removed and `K1` the key renamed), data 2 of 2
    (baseline 4 passed).
  - `api_surface_audit --kwargs --strict` rc 0; `gen_data_method_docs.py --check` rc 0.
  - Config tier (`-m 'not requires_s3'`, `-n 10 --dist=loadfile`, threads pinned, step
    `cdb-s7-mu`, n0092 at load about 44): 22,183 passed, 43 skipped, 4 xfailed, 1 failed.
    The failure was `test_gh1288_zero_exit_freshness.py::test_literal_other_native_selected_
    script_yields_exact_15_25_and_preserves_live_other[Beta]`, a synthetic fake-country
    test: its `make` subprocess died with "terminate called without an active exception
    ... Aborted (core dumped)", a native abort, not an assertion.  Rerun alone at
    `a775d0b1a` (step `cdb-s7-1288`): the whole file 132 passed, and that test alone passes.
    Nothing on the crop_disposition path is involved; read as a node-load crash.

### Draft CLAUDE.md row for the maintainer (not applied; CLAUDE.md is not this lane's)

[Superseded 2026-12-23: the maintainer approved a shorter row and the purchase-gap
wording, applied to AGENTS.md (CLAUDE.md links to it) on the follow-up branch; see
`sweep-crop-disposition-followup-20261223.md` §7.]

In the Site Q table, a row after `plot_labor.PersonDays (GH #1960)`:

> | `crop_disposition` (GH #2263, ruling Q8, 2026-12-22) | The upper screen on `Quantity`, `Quantity_kg` and `Value`, the lower on `Quantity` and `Quantity_kg`; never `Percent`. A cell keeps wave and use, then unit and crop: `(t, use, u, j)` -> `(t, use, u)` -> `(t, use)`, so uses never pool. Default reads name: Mali 2021-22 `Quantity` 2 high / 1 low, `Quantity_kg` 3 / 1; Burkina Faso 2021-22 1 / 1 and 1 / 3; Ethiopia `Quantity` 0/39, 0/9, 6/0, 6/0, 2/0 by wave, `Quantity_kg` 1 / 0 in 2013-14; `Value` 0 everywhere. Every `crop_disposition` wave (Mali and Burkina 2021-22, Ethiopia x5) raises under `LSMS_QUANTITY_STRICT=1`. Every served frame is unchanged; a valued call (`valuation='sale_price'`, GH #2015) leaves a flagged use unvalued, counted, and a flagged sale never donates (ruling Q6). Cost 25-36 ms per Mali or Burkina read, about 0.33 s on Ethiopia (310,184 rows). 0 hashes |

And in the `scope` row, append to the upper tail "; `crop_disposition.Quantity`,
`.Quantity_kg` and `.Value` (#2263)" and to the lower tail "`crop_disposition.Quantity` and
`.Quantity_kg`".

### Still open, not this lane's

- The residual issue (Ethiopia's partial check): filed by the coordinator as GH #2298.  Read
  (read-only, `gh issue view 2298`): its body is §11's corrected draft, with W5's `s9q12g` as
  a yes / no item on the conditional reason and the proposed population W2-W5.  The record,
  the docstrings and the CONTENTS files cite it.
- CLAUDE.md: the Site Q row above, and the stale Ethiopia District sentence (above).

### Draft PR body (unposted; revised after review `889c06b8`, at `81ce39e55`+)

Title: crop_disposition: value every use at its own sale prices, check gross output, screen it with Site Q, record the uses asked

Resolves #2015, #2263, #2264.

Stage 1 (#2237, the uses exposed) merged as `e697fc21f`.  This branch carries GitHub
development `6b872f074` (through #2267 and #2270; `dec18ef52` brought #2261, #2268, #2248,
#2262 and #2269).  It reads #2261's price-implied rung and catch-all units by name.  The
#2262 merge kept both sides: the table method takes `shipped_factors=` and `harmonised=`.
The #2267 merge kept both sides too: `_ATTRS_CARRIERS` holds all 16 carriers
(`farm_participation` after this PR's two), and Mali 2021-22's `mapping.py` holds both the
harvest flags and `farm_participation`.  Ledger:
`.coder/ledger/sweep-crop-disposition-value-20261222.md`: §6 design, §7 first build, §8
rulings Q3 / Q5 / Q8-1 to Q8-4 and the second build, §9 Q8-5 and price-implied kilograms,
§10 the `dec18ef52` merge and Ethiopia W5's sales, §11 review `889c06b8`, §12 its build and
the `ff07199b9` and `6b872f074` merges.

**Rulings** (@ligon, 2026-12-22):
- Q1 (a): opt-in `crop_disposition(valuation='sale_price')`, at read time, on `Country` and
  `Feature`.
- Q2 (a): #2261's price-implied kilograms for uses in a unit that states no mass.
- Q3 (a): no state-conversion rung.
- Q4 (a): `v` -> `District` -> `Region` -> national at 10 sales.  A national median of fewer
  than 10 serves under its own key.
- Q5: no food-purchase rung.
- Q6 (a)+(b): a use Site Q flags is not valued, and is counted.  A sale flagged on
  `Quantity`, `Quantity_kg` or `Value` never donates.  An F4 sack sale donates no price per
  kilogram.
- Q7 (a)+(i): record-level harvest flags.  The gross-output gap is the unvalued remainder.
- Q8: Ethiopia is valued too.  Site Q screens `Quantity`, `Quantity_kg` and `Value` (upper
  tail) and `Quantity`, `Quantity_kg` (lower tail), never `Percent`.
  - Q8-1: the caller passes shipped factors.
  - Q8-2: W5's Q12 Birr over the quantity sold is the sale price.
  - Q8-3: W2/W3 planned uses are valued as recorded.
  - Q8-4: section 12 sales donate in W1-W3.
  - Q8-5: `gross_output_check` covers Mali and Burkina.  Reopened the same day: Ethiopia's
    check is not yet built, and #2298, a residual issue of #2015, carries the design.
- Accepted as built:
  - the thin national rungs rank below every 10-sale cell, per-kilogram ones included;
  - a `contradicts-gate` use is neither valued nor a donor;
  - a `blank` or `contradicts-gate` use leaves the gross totals NA;
  - price-implied kilograms open the per-kilogram rungs (3,157 rows change rung, 1,951
    change value; below).

**Valuation (#2015), opt-in.**  `Country(c).crop_disposition(valuation='sale_price')`, and
`Feature('crop_disposition')(valuation='sale_price')`, serve a kilogram and a value on
every use row the survey's own crop sales can price.  The default call is unchanged, frame
for frame.  The new module `lsms_library/crop_valuation.py` runs after `_finalize_result`,
so it is in no build fingerprint.

- Kilograms, in order:
  - the instrument's own (`survey_kg`);
  - with `shipped_factors=`, a factor table the caller passes (`shipped`,
    `::crop_disposition::kg-shipped-factor`; never by default);
  - the mass the unit states, or the country's `u_kg`, through `harvest_kg_factors`'
    `metric` layer (`::crop_disposition::kg-stated-mass`);
  - on a use only, the price-implied mass from #2261's rung (`price_implied`,
    `::crop_disposition::kg-price-implied`; below);
  - `0` beside a recorded 0;
  - else none.
- Value, in order:
  - the served value, where there is one;
  - the household's own sales of the crop in the same state, per unit, then per kilogram;
  - the median price of sales of the crop in the same state, per unit and then per
    kilogram, at the finest of `v` -> `District` -> `Region` -> national holding 10 sales
    (through `median_price_valuation`);
  - a national median of fewer than 10 sales, under its own key.
  States are never pooled.
- Six value keys and three kilogram keys are registered as framework derivations.  They are
  listed in `attrs['derivations']` on valued calls only.  Per row: `KgSource`,
  `ValuationSource`, `valuation_level` and `valuation_withheld` (the reason a row stays NA).
  Per call: `attrs['crop_disposition_valuation']`, carried through `Feature()`.
- Donors:
  - A sale Site Q flags on `Quantity`, `Quantity_kg` or `Value` never donates, and a use
    Site Q flags is not valued (counted).
  - A sale with the F4 sack signature donates no price per kilogram (Mali: 41 sales; 15
    record one sack's weight, 30 the count as kilograms, 4 both).
  - In Ethiopia W1-W3, the section 12 sales donate too: the `crop_production` rows whose
    `Derivation` carries `Ethiopia::crop_production::sect12-sale-period`, on the crop's one
    section 9 row or on a row of their own.  Priced: 1,940 / 2,594 / 2,608 (160 / 1,547 /
    1,403 on section 9 rows).  They add no use rows, and a sale `crop_production`'s Site Q
    flags donates nothing (0 / 3 / 1).  No such row holds a section 11 sale (0 in each wave);
    one that did would raise `DonorOverlapError` rather than count the sale twice.
- Coverage, positive consumed / given / stored uses valued (pinned in
  `test_coverage_price_implied_kilograms_and_the_gap_are_pinned`):

  | | valued | own sale | thin national | largest unvalued classes |
  |---|---|---|---|---|
  | Mali 2021-22 | 7,663 of 9,317 (82.2%) | 1,335 | 478 | other unit, no kg 879; never sold in the state 705; catch-all 55 |
  | Burkina Faso 2021-22 | 10,321 of 12,212 (84.5%) | 2,095 | 1,612 | catch-all 883; other unit, no kg 766; never sold in the state 203 |
  | Ethiopia 2011-12 | 14,652 of 14,709 (99.6%) | 3,487 | 208 | Site Q low 39 |
  | Ethiopia 2013-14 | 23,226 of 23,312 (99.6%) | 6,640 | 237 | unusable unit 63 |
  | Ethiopia 2015-16 | 17,789 of 19,540 (91.0%) | 3,882 | 2,725 | other unit, no kg 1,272; catch-all 375 |
  | Ethiopia 2018-19 | 12,579 of 15,117 (83.2%) | 2,992 | 2,983 | other unit, no kg 1,886; catch-all 554 |
  | Ethiopia 2021-22 | 9,775 of 11,342 (86.2%) | 3,658 | 1,629 | other unit, no kg 1,165; catch-all 352 |

  The thin national rung has the lowest hold-out accuracy (Mali 31%, Burkina 42%, Ethiopia
  40% within x1.25; Ethiopia's measured before review `889c06b8`'s donor fix, which moves W2 and W3 only), which is why it has its own keys.  Per-wave and per-use counts are in
  each country's CONTENTS.org.
- Cost, warm, process CPU time over three repeats in one process (node shared; compare
  within a row):

  | | valued | default |
  |---|---|---|
  | Mali | 0.74-0.89 s | 0.26 s |
  | Burkina Faso | 0.93-1.04 s | 0.31 s |
  | Ethiopia | 7.95-8.09 s | 2.60-2.78 s |

  Price-implied kilograms are about 0.1 s of that in Mali and Burkina and 0.45 s in
  Ethiopia.  Ethiopia's W1-W3 `crop_production` read for the section 12 donors is about
  1.2-1.5 s of a first call.

**Price-implied kilograms (Q2 (a), #2261).**  A use in a unit that states no mass, with no
kilograms from the instrument, a stated mass or a caller's table, may take kilograms from
`harvest_kg_factors(price_implied=True)`.  The kilograms are then valued like any others.
- One call to #2261's rung, with its ruled guards: catch-all units, the 250 kg cap, carts to
  682 kg, granaries uncapped, and a refused weight never replaced.  Nothing is copied.
- Rank: below `shipped` and `metric`, as in `harvest_kg`.  The rung serves only rows every
  layer above left without kilograms, and a shipped offer the screen rejected refuses it
  (`refused_evidence`).  No reason was found to rank it otherwise.
- The reference sales are the valuation's donors, less the F4 sales.  A sale never takes
  the rung, so it never donates a price per kilogram computed from its own price per unit.
- States: the first cell is crop, state and unit (`t,j,state,u`).  The second, `t,j,u`,
  pools states.  It is accepted only where neither the use nor any of the sales the
  reference reads (the wave's donors of the crop, less F4 sacks) records a state, which
  means Ethiopia.  Elsewhere it is refused and counted (`state_pooled`).
- Per wave, `attrs[...]['price_implied_kg']`: `asked` = `served` (by cell) + `refused` (by
  reason) + `no_offer`.  `valuation_inputs` gains the rung's numbers on the rows it served.

| | asked | served | refused | no offer |
|---|---|---|---|---|
| Mali 2021-22 | 1,697 | 0 | `state_pooled` 63 | 1,634 |
| Burkina Faso 2021-22 | 11,225 | 6,211 (`t,j,state,u`) | `state_pooled` 753 | 4,261 |
| Ethiopia 2013-14 | 79 | 0 | | 79 |
| Ethiopia 2015-16 | 10,518 | 5,976 (`t,j,u`) | `catch_all` 79 | 4,463 |
| Ethiopia 2018-19 | 8,184 | 1,614 (`t,j,u`) | `catch_all` 92 | 6,478 |
| Ethiopia 2021-22 | 4,885 | 1,322 (`t,j,u`) | `catch_all` 65 | 3,498 |

- Burkina's factors equal `crop_production`'s own rung in all 16 cells where it offers one
  (5,987 rows).  In the other 3 cells (224 rows) `crop_production` has no harvest row.
- Ethiopia: 98 of 114 cells are equal (8,368 of 8,912 rows).  9 differ (ratio 0.82-1.28,
  283 rows) and 7 have no `crop_production` offer (261 rows).  All 16 are W5: every W3 (55)
  and W4 (30) cell agrees.  The two tables count different sales in those cells.  In W5, `crop_disposition` has 2,742 priced
  sale rows on 2,596 household-crops and `crop_production` 2,587 on 2,570, all shared.  In
  the W5 cells, both tables are right at their own grain.  W5 section 11 has one line per
  harvest line (`harvestedcrop_id`), each with its own unit, quantity and Birr.
  `crop_disposition` keeps every line.  `crop_production` keeps one sale per (holder,
  crop): it sums the lines' Birr, and their quantity only within one unit; across units it
  serves the value with no quantity (`hh-crop-sale-two-units`, Nigeria's ruling B on
  GH #843).  All 26 household-crops priced here and not there are that case (measured,
  `scripts-cdb/s6_w5.py`, step `cdb-s6-w5`): `crop_production` serves each one's value,
  and its quantity is withheld by ruling.  For example, household 040310088800903005's
  Coffee is three lines, 2 Quintal for 10,000 Birr, 55 Kg for 5,500 and 9 Kunna for 2,500.
  `crop_production` serves 18,000 Birr with no quantity.  So `crop_production` drops no
  sale, this table reads nothing it should not, and no issue or fix follows.  W3's 3 cells
  that differed before review `889c06b8` agree now that the section 12 sales on section 9
  rows donate here, as `crop_production`'s rung already reads them.
- No use is newly valued, and none loses a value.

**Section 12 donors, read by key (review `889c06b8`).**  The first build read the section 12
sales by the `reported:s12:` prefix, and so missed those `crop_production` serves on the
crop's section 9 row: 3,110 of 7,142 priced sales (W1 160, W2 1,547, W3 1,403).  Selected by
the `sect12-sale-period` key, measured warm on one root (`scripts-cdb/s5_cmp.py`, base
`34c6d7e3b`):
- W2: 105 values change (31 move from a thin cell to a 10-sale one; thin 268 -> 237).
- W3: 20 uses newly valued (Berbere 15, Garlic 4, Godere 1, at a thin national median), 53
  values change, and 7 more uses take price-implied kilograms (9 gain them; 2, one
  household's Coffee, lose them, as the rung offers no factor for their cell once the added
  sales are read, and stay valued per unit).  Coverage 17,769 -> 17,789.
- W1, W4, W5 and Mali and Burkina: frame-equal.  No use loses a value.
Against the donors switched off: W2 +16 uses valued (23,210 -> 23,226) and 85 thin values
lifted to a 10-sale cell; W3 +75 (17,714 -> 17,789), never-sold uses 121 -> 63.  W1's
donors still meet no W1 use of their crops.

**The catch-all units are in effect.**  Uses in `Autre` (Mali), `Autre` / `Autres (à
préciser)` (Burkina) and `Other (Specify)` (Ethiopia) are no longer priced per unit.
- Mali: 10 uses valued before are now unvalued (7 own sale, 3 thin; 35,073 FCFA).
- Ethiopia: 1,034 (W3 294, W4 469, W5 271; 629 on the thin rung; 1.60M Birr; measured
  before review `889c06b8`'s donor fix).
- Burkina: 0.
- No other value or kilogram moves.  The withheld class of rows already unvalued moves from
  "other unit" to `unit_catch_all_no_kg`: Mali 45, Burkina 883, Ethiopia 248.
- Ethiopia W2's 239 catch-all uses carry kilograms and are still priced per kilogram.

**Price-implied kilograms open the per-kilogram rungs, by ruling (@ligon, 2026-12-22).**
3,157 already-valued rows move to another rung, and the value changes on 1,951 of them
(measured before review `889c06b8`'s donor fix, whose own movement is given below).  A
use with kilograms becomes eligible for the per-kilogram rungs.  The ruled order (Q4) puts
the household's own price per kilogram before a median per unit, and a 10-sale median per
kilogram before a thin median per unit.

| | rows that change rung | values changed | their total, before -> after |
|---|---|---|---|
| Burkina Faso | 523 | 514 | 17.13M -> 25.29M FCFA (wave total +1.0%) |
| Ethiopia 2015-16 | 1,832 | 1,030 | 693,222 -> 683,729 Birr |
| Ethiopia 2018-19 | 541 | 194 | 162,867 -> 152,472 Birr |
| Ethiopia 2021-22 | 261 | 213 | 1,116,978 -> 946,620 Birr |

- Burkina, thin per unit -> 10-sale median per kilogram (106 rows): every value rises,
  1.07-1.57x, median 1.33.
- Burkina, median per unit -> own sale per kilogram (393): median 1.04, but 56 more than
  double, so the total rises 64%.
- In Ethiopia the median ratio is 1.00 in W3 and W4 and 0.88 in W5.

The maintainer kept this as built against the alternative, kilograms only (never opening a
per-kilogram rung, which would have left these rows on their per-unit values).

**Shipped factors (Q8-1).**  `crop_disposition(valuation='sale_price',
shipped_factors=table)` takes a table as `harvest_kg(shipped_factors=)` does.  The gate
refuses it:
- on any other table (`TypeError`);
- without `valuation=` (`TypeError`);
- without `KgFactor` (`CropValuationError`).
A factor of 0 or below is no offer, so a lower layer (price-implied kilograms included) may
serve that row; one the plausibility screen refuses blocks the price-implied kilograms.
The table joins on the keys it names among `t`, `j` / `crop`, `u` and `condition`.  A table
keyed on `country` serves only the countries it lists, so through `Feature` one table can be
passed for all.  A table with no `country` key is joined to every country, and a country it
matches nothing in is warned (`ShippedFactorWarning`).  A sale read only for its price
joins no table.

With Ethiopia's WB tables, `ethiopia.crop_conversion_factors(by_code=False)`:
- 57,424 rows take `shipped` kilograms (W2-W5).
- 35,495 of them had a stated mass, whose kilograms are unchanged (116 `Gram` rows move by
  5e-8).  21,929 had none.
- `price_implied` serves 535 rows the table leaves without kilograms.
- Per-kg hold-out accuracy falls (Region 59.2% -> 50.8%), because sales whose kilograms come
  from the table become donors.  This is why the factors are the caller's choice and not a
  default.  (The `price_implied` count and the hold-out figures were measured before review `889c06b8`'s donor fix, which moves W2 and W3 only; the
  shipped-kilogram counts do not depend on the donors.)

**Gross-output check (#2015, Q7, Q8-5).**  `crop_valuation.gross_output_check(valued,
crop_production=None)` adds up the valued uses per household-crop.  It classes each crop as
fully, partly or not valued, in kilograms and in value.  It reads #2015's population from
two new record-level columns, `harvest_finished` and `harvest_recorded` (from `s16c`).  A
gate-no use gives 0.  A coded, gate-yes-blank, `blank` or `contradicts-gate` use leaves the
totals NA.

| 2021-22 | one-unit crops | equal to crop_production's derived harvest | multi-unit crops | value full / partial / none | uses unvalued |
|---|---|---|---|---|---|
| Mali | 3,360 | 3,360 | 1,168 | 852 / 261 / 55 | 456 of 3,103 |
| Burkina Faso | 3,952 | 3,952 | 2,257 | 1,508 / 630 / 119 | 1,031 of 5,854 |

- The kilograms on unvalued uses are 0.77% of the multi-unit crops' kilograms in Mali and
  8.98% in Burkina.  In Burkina, 105,208 of the 105,258 kg are one stock Site Q names (1,500
  `Sac gros` of groundnut).
- Burkina's multi-unit uses with kilograms go 853 -> 3,347 with price-implied kilograms.
- Mali's 10 catch-all uses move 2 crops from full to partial.
- **Ethiopia's check is not yet built (Q8-5, reopened 2026-12-22).**  The check returns no
  Ethiopia rows, warns `GrossOutputNotBuiltWarning` and records in
  `attrs['crop_gross_output_not_built']` `built: False`, the ruling, the residual issue
  (#2298) and what each wave records:
  - `consumption_share_only` (W1): consumption is asked only as a share of the crop
    (section 11 Q22, `ph_s11q22_a`, 8,598 answers on 9,226 lines), not a quantity;
  - `planned_uses` (W2, W3): the uses are what "was (or will be)" used;
  - `no_household_crop_finished_question` (all waves): no wave asks, per household and
    crop, whether the harvest was finished, as EHCVM's `s16cq11` does.  Section 9 records an
    unfinished harvest only per field, where less was harvested than planted (the reason
    "not ready / not finished" in W2-W4; in W5 a yes / no item on that reason, `s9q12g`,
    460 yes of 1,370 answers); W1 has no such code.
  It does not raise.  A delivered test re-reads the source files and pins these counts.  A
  `Feature` frame checks Mali and Burkina and reports Ethiopia.

**Site Q (#2263).**  `crop_disposition` joins `quantity_audit`'s screen:
- upper tail: `Quantity`, `Quantity_kg` and `Value`;
- lower tail: `Quantity` and `Quantity_kg`;
- never `Percent`.
Its ladder is `(t, use, u, j)` -> `(t, use, u)` -> `(t, use)`, so uses are never pooled.  It
is report-only; on default reads it names:

| | Quantity high / low | Quantity_kg high / low | Value |
|---|---|---|---|
| Mali 2021-22 | 2 / 1 | 3 / 1 | 0 |
| Burkina Faso 2021-22 | 1 / 1 | 1 / 3 | 0 |
| Ethiopia 2011-12, 13-14, 15-16, 18-19, 21-22 | 0/39, 0/9, 6/0, 6/0, 2/0 | 13-14: 1 / 0 | 0 |

**Under `LSMS_QUANTITY_STRICT=1`, every `crop_disposition` wave now raises
`QuantityImplausibleError`** (Mali 2021-22, Burkina Faso 2021-22, Ethiopia x5).  No test,
Makefile or bench script sets the lever on this table.

A valued call reads other tables, and their strict levers apply to it:
- Under `LSMS_DATE_STRICT=1`, a valued Ethiopia call serving 2013-14 raises
  `DatetimeParseError`.  The error comes from the section 12 donors' `crop_production` read
  (a planting month with 2 out-of-range values).
- Under `LSMS_GRAIN_STRICT=1`, the same call raises `GrainCollapseError` from the geography
  ladder's `cluster_features` read.
- Default calls, and a valued 2018-19 call, do not raise under either lever.
- A failed donor read fails the call; it is never read as "no donors".
Site Q costs 25-36 ms per Mali or Burkina read and about 0.33 s per Ethiopia read (310,184
rows).

**The uses each wave asks (#2264).**  `countries/{Mali,Burkina_Faso,Ethiopia}/_/
crop_disposition_uses.yml` record each use's question and gate per wave, from the
questionnaire (pages not recorded).  `attrs['crop_disposition_uses']` serves the record for
the waves served, and `Feature()` carries it (`feature._ATTRS_CARRIERS`).  Tests hold the
records equal to the build specs (`ethiopia_crop_disposition.WAVES`,
`crop_disposition.EHCVM2_USES`) and to the served `(t, use)`.

**Cache.**
- At the merged head `a775d0b1a` against GitHub development `6b872f074`: 55 of 575
  `_table_cache_hash` and 55 of 2,411 `Wave._input_hash` move (Burkina 28, Mali 27: every
  table of each); 0 of 48 `build_transforms_fingerprint` and 0 of 38
  `framework_imports_fingerprint`.  Only the two 2021-22 `mapping.py` harvest columns.
- At `81ce39e55` (review `889c06b8`'s build) against this branch's merge `34c6d7e3b` of
  GitHub development `ff07199b9`: 0 of 572 tables, 0 of 2,398 waves, 0 of 47 btf, 0 of 38
  fwimp.  Against `ff07199b9` itself: 53 of 572 tables and 53 of 2,398 waves (Mali 26,
  Burkina 27), 0 of 47, 0 of 38: the same two `mapping.py` edits as below.
- Against GitHub development `dec18ef52`, at `69e4d0475`: 53 of 571 `_table_cache_hash`
  move, Mali 26 and Burkina 27, every table of each (#2262 added `consumption` to both).
  53 of 2,390 `Wave._input_hash` move.  0 of 47 `build_transforms_fingerprint` and 0 of 38
  `framework_imports_fingerprint`.  This is the two harvest columns in Mali's and Burkina's
  2021-22 `mapping.py`, which Q7 (a) accepted.  Nothing else moves.
- Everything else (Site Q, the uses record, the valuation, `shipped_factors=`, the section
  12 donors, Q8-5 and price-implied kilograms) moves nothing: 0 / 0 / 0 / 0 at `2ad14d193`
  against this branch's merge of `b2b59c8f1`.
- Cold, every other Mali, Burkina and Ethiopia table is frame-equal to base.

**Tests.**  `tests/test_gh2015_crop_valuation.py`, `tests/test_gh2263_crop_disposition_site_q.py`
and `tests/test_gh2264_crop_disposition_uses.py` each have a synthetic tier and delivered tests
(`requires_s3`) on the three countries.  A delivered test pins coverage, the price-implied
record and the gross-output gap.
- At the merged head `a775d0b1a` (GitHub development `6b872f074`):
  - on a cold private root, the four crop_disposition test files,
    `test_feature_attrs_carriers`, `test_gh1136_roster_derived_attrs` and
    `test_farm_participation`: 317 passed, 0 skipped;
  - config tier: 22,183 passed, 43 skipped, 4 xfailed and 1 failed, a native abort
    ("terminate called without an active exception") in a `make` subprocess of a
    synthetic `test_gh1288_zero_exit_freshness` case on a loaded node; that file rerun
    alone at the same head: 132 passed;
  - `api_surface_audit --kwargs --strict` and `gen_data_method_docs.py --check` pass;
  - mutants for review `889c06b8`: 14 of 14 killed (12 unit, 2 data).
- At review `889c06b8`'s build (`81ce39e55`, re-pinned in `0acd40bef`):
  - the four crop_disposition test files and `test_feature_attrs_carriers` on a warm root:
    230 passed, 0 skipped.  With the listed files added (`test_gh1136_roster_derived_attrs`,
    `test_gh1911`, `test_api_discoverability`, `test_derivations`,
    `test_gh1559_price_implied_rung`, `test_purchase_gap_valuation`), at `81ce39e55`: 496
    passed, 2 skipped, and 1 failed, the Ethiopia pin that `0acd40bef` moves;
  - config tier: 22,094 passed, 43 skipped, 4 xfailed;
  - `api_surface_audit --kwargs --strict` and `gen_data_method_docs.py --check` pass;
  - new tests: a section 12 sale on its section 9 row donates by its key, and a row with a
    section 11 sale raises `DonorOverlapError`; a donor table without `Derivation` raises
    `DonorDerivationMissingError`; the donor keys are registered and stamped (config
    tier); one District in two Regions is two cells;
    clusters missing their geography pool with nothing; an empty frame gets the valued
    columns and reads nothing; Ethiopia "not yet built", with the evidence its reasons cite
    re-read from the source files; a valued call on a wave without the table.
- At the `dec18ef52` merge, `69e4d0475`:
  - the four crop_disposition test files, `test_feature_attrs_carriers` and
    `test_gh1136_roster_derived_attrs` on a warm root: 229 passed, 0 skipped;
  - config tier: 21,916 passed, 43 skipped, 4 xfailed;
  - `api_surface_audit --kwargs --strict` and `gen_data_method_docs.py --check` pass.
- Before that merge: unit tier of `test_gh2015_crop_valuation.py` at `a92c079e2`, 35 passed.
- Delivered and listed tests on a warm root at `a6eeb264e` (the three test files above,
  `test_crop_disposition`, `test_gh1911_feature_gated_kwargs`, `test_api_discoverability`,
  `test_gh1136*`, `test_derivations`, `test_feature_attrs_carriers`,
  `test_gh1559_price_implied_rung`, `test_purchase_gap_valuation`): 499 passed, 2 skipped.
  The four crop_disposition files alone at `48965d190`: 179 passed, 0 skipped.
- Config tier at `a6eeb264e`: 21,823 passed, 43 skipped, 4 xfailed.
  `api_surface_audit --kwargs --strict` and `gen_data_method_docs.py --check` pass.
- Mutants: 33 in the first round, 15 for `shipped_factors=` and the section 12 donors, 16
  for price-implied kilograms (14 unit, 2 data), and 14 for review `889c06b8` (12 unit, 2
  data), all killed.
- `valuation=` works under `assume_cache_fresh`, `market=` and the make backend, and it
  prices before `labels=` renames `j`.

**Refused by ruling, not gaps** (no residual issues):
- the state-conversion rung (Q3 (a)): no estimator both reaches a crop never sold in the
  use's state and beats raw cross-state pricing, and all fall below the same-state median;
- the food-purchase rung (Q5): purchase prices run 1.3-2.3x farm gate, and it would value
  about 15 rows.
Their rows stay unvalued, counted: `no_sale_in_state`, `sale_in_state_other_unit_no_kg`,
`no_sale_of_crop`.

**Choices made here, for review.**
- A `shipped_factors` table keyed on `country` serves only the countries it lists.  A table
  with no `country` key is offered to every country in a `Feature` call, and a country it
  matches nothing in is warned.
- The section 12 donors are screened by `crop_production`'s own Site Q columns:
  `Quantity_sold` and `Sale_price` upper, and `Quantity_sold_kg` both tails where it is
  served.  The nested read's warnings are counted in the record by class and not re-issued;
  they are about rows this call does not serve.  A strict lever still raises, and a failed
  read fails the valued call (it is not read as "no donors").
- Section 12 sales are read by `crop_production`'s derivation key, as one member of a
  `+`-joined key, not by row position.  A row carrying the key and a section 11 sale (by its
  key or a `reported:s11:` observation) raises `DonorOverlapError`, an `Exception`, rather
  than donate the sale twice; none does today.
- The geography ladder keys `District` with its `Region`, and a row with no geography at a
  rung pools with no other there.  No served District repeats across Regions today (step
  `cdb-s7-chk`: Ethiopia since GH #2156, Burkina; Mali serves none), so neither changes a
  value; both are pinned by synthetic tests.
- A valued call whose frame has no rows serves the four columns, typed as on a full frame,
  and a record with no waves; it reads no donor table and no geography.
- A donor table with rows but no `Derivation` column raises `DonorDerivationMissingError`
  (an `Exception`): its donors cannot be told, and reading it as none would value without
  them.  A config-tier test pins that both keys are registered in Ethiopia's
  `derivations.yml` and are the constants `ethiopia.py` stamps, so a renamed key fails
  without data.
- A household's own section 12 sale is a sale like any other.  It can serve that
  household's own-sale rung for the crop.  The rung keys on household, crop, state and unit,
  not on the section the sale came from.
- Price-implied kilograms:
  - The state-pooling `t,j,u` cell is accepted only where no state is recorded (my reading
    of Q3 (a)); Mali and Burkina refuse it (63 and 753 uses).
  - The reference sales are the valuation's donors less the F4 sales.
  - A sale never takes price-implied kilograms.
  - That they open the per-kilogram rungs was the fourth; it is now ruled (above).

🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Residual drafts (unposted)

1. **Ethiopia's per-wave build diagnostics** (`records`, `records_answering`,
   `stray_units_behind_gate_no`, `repeated_lines`) are still lost when the waves are
   concatenated.  Carrying them means writing them where the build runs, which moves every
   Ethiopia hash.  Not filed; a comment on #2264 if the coordinator wants one.
2. **Mali `cluster_features` has no `District`**, so every Mali valuation ladder skips a
   rung (`ValuationLadderWarning`).  The EHCVM cover page carries a commune; whether it
   belongs in `cluster_features` is a Mali question, not this lane's.
3. **Site Q's cost on Ethiopia** (0.33 s, 10-14% of a warm read).  Acceptable by the Uganda
   `crop_production` precedent (7%); noted in case it matters.
4. **Done (§9): #2261 merged and wired.**  Price-implied kilograms serve uses (Burkina 6,211,
   Ethiopia 8,905, Mali 0); the catch-all names took effect (Mali 10, Ethiopia 1,034 rows
   unvalued; Burkina 0); coverage and the gap are re-measured and pinned; the rung ranks
   below `shipped` and `metric`.  Open for review: the 3,157 already-valued rows that change rung (1,951 change value)
   because price-implied kilograms open the per-kilogram rungs.
5. **Ruled (Q8-5), built (§9), reopened (§11, §12):** Ethiopia's check is reported "not yet
   built"; the residual issue, drafted in §11, is filed as #2298 (the coordinator took it to the
   maintainer).
6. **Ruled (accepted as built, 2026-12-22):** the thin rungs' order, `contradicts-gate`
   neither valued nor a donor, and `blank` / `contradicts-gate` leaving gross totals NA.
7. **`crop_code` is not served on `crop_disposition`,** so Ethiopia's by-code WB table
   (`crop_conversion_factors()`'s default) cannot join it.  The caller passes
   `by_code=False`, and the error says so.  Serving `crop_code` would be a build change to
   Ethiopia's `crop_disposition`, which moves every Ethiopia hash.  Not proposed.
8. **For the coordinator, not this PR:** CLAUDE.md's Site Q scope row does not list
   `crop_disposition`'s three screened columns.  It is a hand-written row; this lane does
   not edit CLAUDE.md.
