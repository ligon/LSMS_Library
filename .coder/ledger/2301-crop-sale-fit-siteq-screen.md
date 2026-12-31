# Prior-Art Ledger — GH #2301 Crop Sale Fit Site Q Screen

> Per-task ledger for GH #2301 (*Crop sale fit: should Site Q's sale screen
> keep a sale out of the fit, as for purchases?*). Inherits the repo §0 baseline
> in `STANDING.md` and cites `lsms_library/data_info.yml`,
> `lsms_library/countries/Tanzania/_/CONTENTS.org`, and the five EHCVM
> `_/CONTENTS.org` files rather than re-copying them.

**Search tier used:** ripgrep + git (floor). GitNexus was not invoked.

---

## §1 Task, restated

Pre-ruling prototype and empirical re-measurement for GH #2301 on whether
`Metrology.capeau_dercon_sales` (`lsms_library/metrology/_fit_sales.py`) should
apply Site Q's crop-sale screen (`Quantity_sold` and/or `Sale_price`, upper
and/or lower tail) alongside the existing `Derivation` donor rule, mirroring
the two-half purchase donor rule (`Metrology.capeau_dercon` / `_fit_food.py`).
No production `lsms_library/metrology/*`, `lsms_library/quantity_audit.py`, or
country builder/config file is edited (zero cache hashes moved). Instead, an
unimported read-only prototype module
(`lsms_library/_crop_sale_siteq_fit_audit.py`) provides a per-row boolean sale
screen (`implausible_crop_sales`) aligned to a native `crop_production` frame,
re-measures all three unmeasured post-#2270 `Tanzania` questions in #2301, and
evaluates `Metrology.capeau_dercon_sales` fit sensitivity across `Tanzania` and
five held EHCVM countries (`Benin`, `CotedIvoire`, `Guinea-Bissau`, `Senegal`,
`Togo`) under all candidate column/tail policies.

---

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `Metrology.capeau_dercon` / `_fit_food._provenance` / `_implausible_quantity` | `lsms_library/metrology/__init__.py:447`, `metrology/_fit_food.py:165–240` | Purchase donor rule (GH #2016 / #2147 R11): excludes `PURCHASE_GAP_NON_DONOR_CLASSES` keys AND `quantity_audit.implausible_quantities(frame, "Quantity", table="food_acquired", tail=tail)` in both `high` and `low` tails per country | `tests/test_capeau_dercon.py` | cite as precedent |
| `Metrology.capeau_dercon_sales` / `_fit_sales._provenance`, `_sale_rows`, `_sale_units` | `lsms_library/metrology/__init__.py:497`, `metrology/_fit_sales.py:78–280` | Crop sale CD fit (GH #2210, ruling Q-S2-1): applies `Derivation` donor rule (`PURCHASE_GAP_NON_DONOR_CLASSES` + `SALE_DONOR_CLASSES`), borrows harvest `u` when `Unit_sold` missing (Q2210-2); Site Q half not applied (`eligible` replaces donor rule for training) | `tests/test_gh2210_metrology_sales.py`, `tests/test_metrology_sales.py` | reuse `_sale_rows` & `capeau_dercon_sales` |
| `quantity_audit._audit_crop_sales` | `lsms_library/quantity_audit.py:1045–1128` | Site Q crop-sale diagnostic (GH #1569) for `Quantity_sold` and virtual `Sale_price = Value_sold / Quantity_sold`; cells `(country, t, season, Unit_sold, Condition_sold, j)` -> `(country, t, season, Unit_sold, Condition_sold)`; strict `Unit_sold`, upper tail by default | `tests/test_quantity_screen.py` | reuse primitives (`_axis`, `_numeric`, `_cell_references`, `_TAILS`, `QUANTITY_OUTLIER_K`) and verify parity |
| `quantity_audit.implausible_quantities` | `lsms_library/quantity_audit.py:1403–1437` | Per-row boolean Site Q predicate for generic tables; explicitly refuses `crop_production.Quantity_sold` and `Sale_price` | `tests/test_quantity_screen.py` | mirror contract in prototype `implausible_crop_sales` |
| `transformations._unit_sentinel_mask`, `_is_currency_denominated` | `lsms_library/transformations.py` | Identifies absent/sentinel unit labels and currency-denominated labels | unit/transformation tests | reuse unchanged for Q2210-2 harvest-`u` eligibility |
| `_build_registry._BUILD_TRANSFORMS`, `_closure_parts` | `lsms_library/_build_registry.py` | Cache-hash build transform registry and closure scanner | cache tests | verify zero coupling |

---

## §3 Definitions & conventions in force

- **`STANDING.md` §3–§4**: sanctioned IO (`Country`, `Feature`, `get_dataframe`),
  canonical schema in `lsms_library/data_info.yml`, pandas 3.0 discipline.
- **Sale role (`Metrology.capeau_dercon_sales`, `metrology/_fit_sales.py:1–70`)**:
  a sale is a row with positive `Quantity_sold` or positive `Value_sold` on a
  complete native key. `Quantity_sold` and `Value_sold` enter equation (8) as
  `log(Value_sold / Quantity_sold)` in effective unit (`Unit_sold`, falling back
  to valid non-sentinel/non-currency harvest `u` per Q2210-2, marked in
  `u_source`). `Condition_sold` is `form` (`'unknown_condition'` when absent).
- **Site Q crop-sale rule (`quantity_audit.py:450–675, 1045–1128`, ledger `1569`)**:
  `QUANTITY_OUTLIER_K = 100.0`, `QUANTITY_MIN_CELL = 30` strictly positive values
  (GH #1259), upper tail `(q=0.90, floor=1.0)`, lower tail `(q=0.10, floor=0.0)`,
  fine-to-coarse ladder `(country, t, season, Unit_sold, Condition_sold, j)` ->
  `(country, t, season, Unit_sold, Condition_sold)`. Never pools across country,
  wave, season, sold unit, or sold condition.
- **Country `_/CONTENTS.org` idiosyncrasies verified**:
  - `Tanzania/_/CONTENTS.org`:
    - L4858–4860: `Unit_sold` is constant `kg` on rows with a sold quantity.
    - L4920–4937 & L7102–7141 (GH #2097, #2201, ruling S2-Q7(a)): 76 round-1
      short-rains (`5B`) sales have `Quantity_sold` divided by 100, keyed
      `Tanzania::crop_production::r1-short-sale-kg-hundredfold` (listed in
      `REVIEWED_OWN_SALE_KEYS` so they train the fit); 11 further round-1 5B
      sales above/outside harvest are served as recorded (3 of which—150,000 kg
      Vegetables, 28,000 kg Cassava Fresh, 75,000 kg Sweet Potatoes—surface in
      Site Q's `Quantity_sold` upper or `Sale_price` lower tail).
    - L6975–6990 (#2270 review F2): all-waves `crop_production` (89,177 rows,
      6 waves `2008-09`..`2020-21`) has `v = NA` on 363 rows of 50 Extended
      households (including 58 incomplete-key sales excluded from
      `capeau_dercon_sales` reports).
    - L7169–7171: round 2's 6,000,000 kg harvest and two `9999` quantities
      (including one 7B sale) are served as recorded; Site Q names what it names.
  - EHCVM 2018/2018-19 recorded sale units (Q2210-11, 2026-12-27):
    - `Benin/_/CONTENTS.org:2132–2142`: 4,881 2018-19 `Unit_sold` answers read
      from `s16cq16b` across two code lists; 1 sale with value and no unit keeps
      `Unit_sold` blank.
    - `CotedIvoire/_/CONTENTS.org:2770–2780`: all 9,379 2018-19 `Unit_sold`
      answers read from `s16cq16b` (differing from harvest `u` on 624 rows).
    - `Guinea-Bissau/_/CONTENTS.org:1617–1626`: all 5,101 2018-19 `Unit_sold`
      answers read from `s16cq16b` (differing from harvest `u` on 282 rows).
    - `Senegal/_/CONTENTS.org:2291–2307`: all 3,479 2018-19 `s16cq16b` answers
      read on its own code list (including 414 `Autre (à préciser)` catch-alls).
    - `Togo/_/CONTENTS.org:2231–2241`: 6,279 2018 `Unit_sold` answers read from
      `s16cq16b`; 5 remaining sales with blank `Unit_sold` still borrow harvest
      `u` in Metrology under Q2210-2.

---

## §4 Invariants & assumptions

- `STANDING.md` §4 (sanctioned IO, no in-tree parquets, pandas 3.0).
- **Zero production mutation**: no edits to `lsms_library/metrology/*`,
  `lsms_library/quantity_audit.py`, `lsms_library/countries/*`, `dvc.lock`, or
  `tests/fixtures/`. Zero `Country._table_cache_hash` / `Wave._input_hash` /
  `_BUILD_TRANSFORMS` hashes move.
- **No household IDs in tracked files or outputs**: all summaries, ledgers, and
  tests emit aggregate counts, wave/crop/unit distributions, and scalar fit
  metrics only.
- **Subtlety on `eligible=` vs `Derivation` donor rule**: in
  `Metrology.capeau_dercon_sales`, supplying `eligible` replaces the `Derivation`
  donor rule for training (`_fit_sales.py:310–315`). Across all six held
  countries `nondonor == 0` under `Derivation`, so `eligible=~siteq_mask` is
  exact here; if Site Q is integrated into `_fit_sales._provenance` after a
  #2301 ruling, it must combine with `Derivation` non-donors (as `_fit_food._provenance`
  does via `by_class | siteq_tails`) and govern validation symmetrically with
  `validate_non_donors`.

---

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| Cell quantile ladder, `K=100`, `min_cell=30`, `_TAILS`, `_axis`, `_numeric` | reuse from `quantity_audit` | Single source of truth for Site Q arithmetic; guarantees exact parity with `_audit_crop_sales` |
| Unit sentinel & currency check for Q2210-2 fallback | reuse `_unit_sentinel_mask`, `_is_currency_denominated` from `transformations` | Exact predicate used in `_fit_sales._sale_units` |
| Sale fit estimation & report alignment | reuse `Metrology.capeau_dercon_sales` and `_fit_sales._sale_rows` | Avoids duplicating sale admission or CD solver logic |
| Per-row crop-sale boolean predicate `implausible_crop_sales` | new (prototype in `_crop_sale_siteq_fit_audit.py`) | `quantity_audit.implausible_quantities` currently refuses `crop_production.{Quantity_sold, Sale_price}` pending #2301 ruling |

---

## §6 Open questions for the human (GH #2301)

1. **Apply Site Q to `capeau_dercon_sales` at all?** Empirical re-measurement
   across all 6 held countries shows every flagged sale in Tanzania (42/42) and
   the 5 EHCVM countries (195/195) currently enters the default fit, and
   excluding them monotonically improves clean held-out log-RMSE and MAE.
2. **Which column(s): `Quantity_sold`, `Sale_price`, or both?** In the upper
   tail alone, `Quantity_sold` and `Sale_price` are 100% disjoint (`0` overlap
   across all 6 countries); across opposite tails they overlap heavily
   (`13/17` of Tanzania `QS_hi` are in `SP_lo`, `1/1` of `QS_lo` is in `SP_hi`;
   `4/5` and `10/11` in Benin). Because equation (8) regresses `log(Sale_price)`,
   `Sale_price` screens both quantity slips and value-only slips (shifting local
   prices up to 115x in Tanzania and unit `price_equivalent` factors up to 51x
   in Togo) while sparing normal-priced large commercial sales.
3. **Lower tail: no, or new screening?** Adding the lower tail—especially
   `Sale_price` lower tail—accounts for the largest share of clean held-out
   RMSE reduction across Benin (-10.3%), Togo (-5.7%), CotedIvoire (-5.1%),
   Guinea-Bissau (-5.1%), and Tanzania (-1.2%), while removing only 0.03%–0.71%
   of observations.
4. **Harvest-`u` fallback (Q2210-2) in Site Q?** On all 6 held countries post
   Q2210-11, `fallback_to_harvest_u=True` and `False` yield identical verdicts
   (0 row differences), but enabling Q2210-2 fallback ensures future/un-migrated
   borrowed-unit sales are screened in the same unit that enters the fit.

---

### Phase 3 — verification

- `implausible_crop_sales` — OK (§§2–5): reuses `quantity_audit._axis`,
  `_numeric`, `_cell_references`, `_TAILS`, `QUANTITY_OUTLIER_K` and
  `transformations._unit_sentinel_mask`, `_is_currency_denominated`; verified
  0-row parity with `quantity_audit._audit_crop_sales` across all 6 held
  countries and both tails when `fallback_to_harvest_u=False`, plus Q2210-2
  harvest-`u` fallback when `True`.
- `crop_sale_siteq_breakdown`, `summarize_siteq_sales`,
  `compare_sale_fit_policies` — OK (§§2–5): reuse `Metrology.capeau_dercon_sales`
  and `_fit_sales._sale_rows`; emit aggregate counts and scalar fit metrics only
  (zero household IDs).
- `audit_country_sales`, `audit_all_held_countries` — OK (§§3–4): sanctioned
  `Country(c).crop_production()` IO only; zero production/builder imports, zero
  `_BUILD_TRANSFORMS` registration, zero cache-hash movement.
