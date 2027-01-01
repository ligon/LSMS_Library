# Prior-Art Ledger — GH #1729 (`Guinea-Bissau` `'Tonelada'` & `'Litro'` Mass Routes)

> Per-task ledger (read-only pre-ruling diagnostic audit). Inherits the repo §0
> baseline in [STANDING.md](STANDING.md) — cites it, `CLAUDE.md`,
> `lsms_library/data_info.yml`, and `Guinea-Bissau/_/CONTENTS.org` rather than
> re-copying.

**Search tier used:** ripgrep + git + AST + sanctioned local L1 reads (`get_dataframe`, `Country`).

## §1 Task, restated
Pre-ruling diagnostic audit for GH `#1729` on `Guinea-Bissau` (`2018-19` and
`2021-22`, EHCVM-1 and EHCVM-2), strictly read-only with no change to
`lsms_library/countries/Guinea-Bissau/` or a runtime builder:

1. **Part A (`plot_inputs`, `s16b_me_gnb2018.dta` & `s16b_me_gnb2021.dta`)**:
   reconcile `development` state (`2018-19` wired with `u_kg = {Quilograma: 1,
   Grama: 0.001}` from `#1107`, `Value_purchased` from `#2214`, and two reviewed
   `Tonelada` line corrections in `lsms_library/_s16b_decisions.py`; `2021-22`
   `s16b` held in L1 but unwired); tabulate every `input x unit` across all three
   unit columns (`u` / `s16bq03b`, `Unit_purchased` / `s16bq09b`,
   `Unit_received_as_gift` / `s16bq07b`); label every `'Tonelada'` row
   (`#1482` tonne-dominance check) via same-wave purchase unit values and `s16a`
   cultivated plot areas; characterize `'Litro'` across input classes; and
   quantify exact `transformations.nitrogen_kg` counterfactuals under
   `Tonelada = 1000 kg` vs `excluded` vs `1 kg` and `Litro = 1 kg`.
2. **Part B (`food_acquired` / `food_quantities`, `s07b_me_gnb2018.dta` &
   `s07b_me_gnb2021.dta`)**: re-measure how `development` converts `u == 'Litro'`
   across both wired waves (`2018-19` and `2021-22`, including `2021-22`
   even-integer rounding `#1697`/`#1728` and `KEY_ZERO_WITHHELD`), tabulate every
   food item `j` served in `'Litro'` with its `kg_per_unit` and `KgFactorSource`,
   check `volume_as_mass=False` and whether the `units='iu'` parser reads `'Litro'`, and quantify exact row/kg/price
   deltas under direct `1.0 kg/L` vs an assumed density per item, rounded from FAO/INFOODS.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `KNOWN_METRIC`, `_FLUID_UNITS`, `_EXPLICIT_METRIC_PATTERNS` | `lsms_library/transformations.py:1738-1834` | Universal metric mass & fluid spellings (`Litre`/`Tonne`, no Portuguese `Litro`/`Tonelada`/`Quilograma`/`Grama`) | `tests/test_volume_as_mass_kwarg.py` | reuse (inspect only) |
| `_seeded_kg_factors`, `food_kg_factors`, `food_quantities_from_acquired`, `food_prices_from_acquired` | `lsms_library/transformations.py:1993,2827,5407` | Price-ratio kg ladder (`survey_kg` -> `metric` -> `item_unit*` -> `unit*` -> `none`); `unit_kg` overrides bypass `volume_as_mass=False` | yes | reuse |
| `nitrogen_kg`, `_NITROGEN_CONTENT` | `lsms_library/transformations.py:9065,9597` | Converts `plot_inputs` fertilizer rows to `Nitrogen_kg` via `KNOWN_METRIC` + `unit_kg` | yes | reuse |
| `_food_iu.explicit_unit` | `lsms_library/_food_iu.py:113` | Parses explicit mass (`kg`) / volume (`L`) units for `units='iu'`; delegates to `KNOWN_METRIC` + `_FLUID_UNITS` | yes | reuse (inspect only) |
| `correct_s16b`, `stamp_s16b`, `REVIEWED[('Guinea-Bissau', '2018-19')]` | `lsms_library/s16b_corrections.py:345`, `lsms_library/_s16b_decisions.py:177` | Applies the two GH `#2214` reviewed 2018-19 `Tonelada` line corrections (rec 889 Pesticidas -> `Litro`; rec 1746 Phosphate -> `Quilograma`) | yes | reuse (reconcile) |
| `Country._unit_kg_factors`, `Country._categorical_key_column` | `lsms_library/country.py:4516` | Composes `u` + `u_kg` from `categorical_mapping.org` (`{'quilograma': 1.0, 'grama': 0.001, 'quintal': 100.0}`) | yes | reuse |
| `Guinea-Bissau/2018-19/_/plot_inputs.py` | `lsms_library/countries/Guinea-Bissau/2018-19/_/plot_inputs.py` | Builds 2018-19 `plot_inputs`; calls `correct_s16b`/`stamp_s16b`; maps `harmonize_input` (Urea/Phosphate/NPK) | yes | inspect only |
| `Guinea-Bissau/_/categorical_mapping.org` (`u`, `u_kg`, `harmonize_input`) | `lsms_library/countries/Guinea-Bissau/_/categorical_mapping.org:1,297,327` | Declares `Quilograma=1`, `Grama=0.001`; leaves `Tonelada` and `Litro` undeclared | yes | inspect only |
| `_guinea_bissau_litro_tonelada_audit` | `lsms_library/_guinea_bissau_litro_tonelada_audit.py` | Unimported read-only diagnostic module for GH `#1729` | `tests/test_gh1729_guinea_bissau_litro_tonelada.py` | new (audit-only) |

## §3 Definitions & conventions in force
- **Sanctioned IO & schema** per `STANDING.md §2–§4` and `lsms_library/data_info.yml`.
- **Portuguese `u_kg` declaration (`#1107`)**: `Guinea-Bissau/_/CONTENTS.org` ("2018-19 label bundle", lines 1054–1069) and `Guinea-Bissau/_/categorical_mapping.org:312-331` declare only `Quilograma: 1` and `Grama: 0.001`; `Tonelada` and `Litro` were left out because `#1107` named only those two.
- **Reviewed 2018-19 `s16b` `Tonelada` exceptions (`#2214`)**: `Guinea-Bissau/_/CONTENTS.org` ("Reviewed household units in `plot_inputs`", lines 1581–1592) and `.coder/ledger/sweep-ehcvm-sack-units-20261224.md` record that record 1746 (`Phosphate`, 50.0) is read as `Quilograma` (`::plot_inputs::use-unit-read-as-kilogram`) and record 889 (`Pesticidas`, 1.5) is read as `Litro` (`::plot_inputs::use-tonne-read-as-litre`), leaving 14 served `u == 'Tonelada'` rows in 2018-19 (0 inorganic fertilizer).
- **`2021-22` `plot_inputs` unwired (`#2214`)**: `Guinea-Bissau/_/CONTENTS.org` (lines 1560–1565) notes `2021-22/Data/s16b_me_gnb2021.dta` is fetchable (5,487 applied lines, 2,606 households, 5-code unit card without `Outras`) but unwired.
- **`2021-22` `food_acquired` even-integer rounding & withheld zeros (`#1697`/`#1728`)**: `Guinea-Bissau/_/CONTENTS.org` (lines 1252–1342) and `Guinea-Bissau/_/derivations.yml` record that every positive `2021-22` `s07bq03a`/`s07bq07a` is an even integer (`s07b-quantities-rounded-to-even`) and 3,945 consumed-zero rows (including 1,682 `'Litro'` rows) are served `Quantity=NA`, `Expenditure=NA` (`s07bq03a-rounded-to-zero-withheld`).
- **`2021-22` NSU weights un-wired (`#1727`)**: `Guinea-Bissau/_/CONTENTS.org` (lines 1606–1615) records `ehcvm_nsu_gnb2021.dta` is un-wired; food kg factors come from the pooled price-ratio ladder.
- **`s16a` GPS area unit caveat (`#1531`)**: `Guinea-Bissau/_/CONTENTS.org` (lines 914–960) records `s16aq47` carries mixed/unverified magnitudes alongside `s16aq47a` (m²); farmer-estimated area `s16aq09a`/`s16aq09b` (`1 = Ha`, `2 = m²`) is kept separate in area diagnostics.

## §4 Invariants & assumptions
- **Static isolation** (no before/after hash comparison was made): `lsms_library/_guinea_bissau_litro_tonelada_audit.py` is never imported by any runtime module, country module, wave script, or `_build_registry._BUILD_TRANSFORMS` closure.
- **`unit_kg` vs `KNOWN_METRIC + _FLUID_UNITS` asymmetry** (`lsms_library/transformations.py:2010-2026`): placing `'Litro': 1.0` in country `u_kg` bypasses `volume_as_mass=False` and leaves `_food_iu.explicit_unit('Litro') is None`, whereas entries in `KNOWN_METRIC` + `_FLUID_UNITS` are read by both, on reading the code. This audit runs only the first, with `volume_as_mass=True` for food. It ran neither the vocabulary change, nor the plural `litros`, nor `units='iu'` on the food table.
- Rows are named by 1-based source file position (`record_pos`).
- **Thresholds are assumed**: the price band (0.2 to 5 times the kilogram median, which has no minimum count and includes the row itself when it was bought in kilograms), 500 kg/ha and 10 tonnes for seed, 25,000 kg/ha for manure. Household area covers every crop and only plots with an estimate.
- **Sanctioned IO only**: `get_dataframe`, `Country`, `countries_root`, `Country._categorical_key_column`; never touch `ehcvm_nsu_gnb2021.dta` (not in L1).

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `plot_inputs` / `food_acquired` served reads | reuse `Country('Guinea-Bissau')` | §0 standing baseline |
| Raw `s16b` / `s16a` reads | reuse `local_tools.get_dataframe` | §0 standing baseline |
| `nitrogen_kg` counterfactuals | reuse `transformations.nitrogen_kg` | §2 exact production formula |
| `food_kg_factors` / `food_quantities` / `food_prices` counterfactuals | reuse `transformations.*` | §2 exact production formula |
| `u_kg` table read | reuse `local_tools.df_from_orgfile` + `Country._categorical_key_column` | §2 avoids positional key pick |
| `#1729` diagnostic report builders | new (`lsms_library/_guinea_bissau_litro_tonelada_audit.py`) | Pre-ruling audit; no builder imports it |

## §6 Open questions for the human (ruling recommendations)
1. **`'Tonelada'`: declare a mass, or leave it without one?**
   - It would not move `nitrogen_kg`: `#2214` already reads the one 2018-19 fertilizer row (`rec=1746`, Phosphate) as `Quilograma`, and 2021-22, which is not wired, has none.
   - All 4 `Unit_purchased == 'Tonelada'` rows in 2018-19 are seed, used in the same quantity of `Quilograma`, at 150 to 333 XOF a unit, which is 0.3 to 1.3 times the median price of a kilogram of the same input. That is consistent with a slip for kilograms.
   - The 7 seed rows used in `Tonelada` in 2018-19 and 9 in 2021-22 are labelled implausible (5 and 4) or unverified (2 and 5). The labels rest on the assumed thresholds and on household area, not on the crop's own. Manure rows are left ambiguous unless above the assumed ceiling, and `#867` keeps them out of `nitrogen_kg`.
2. **`'Litro'` in food: keep the price inference, or give it a mass?**
   - 11,929 rows (5,397 and 6,532, of which 1,682 are withheld NA) are converted by price, all on the pooled `unit` rung at 1.25 kg. That is a price equivalent. It does not say what a litre weighs.
   - Under a local `unit_kg={'litro': 1.0}` with `volume_as_mass=True`, the `Litro` rows weigh 3,577.13 kg less in 2018-19 and 4,188.00 kg less in 2021-22 (7,765.13 kg of 38,825.63), and no other row's factor changes. Against the assumed densities the present total is 7,210.96 kg higher (38,825.63 against 31,614.66).
   - These figures were measured on `development` at `fcd94435c`, after GH #1725 (PR #2799). That change keeps the rounded 2021-22 reports out of the price evidence: all 80,647 priced 2021-22 purchases, 2,308 of them in `Litro`. The factor is now the one 2018-19's 2,716 priced `Litro` purchases give. 2021-22 alone gives none (6,532 rows on `none`).
   - Before #1725 the same audit gave 11,847 rows on `unit` at `4/3` kg, 65 on `item_unit` (`Leite condensado`, 1.00 kg) and 17 on `item_unit_tight` (`Lait concentré non-sucré`, 1.67 kg), 41,395.33 kg in all, 10,334.83 kg above one kilogram a litre and 9,780.67 kg above the assumed densities. Switching the #1725 filter off on `fcd94435c` returns those figures.
   - The question is unchanged. The factor is still a price ratio, one number for oil (assumed 0.92 kg a litre), honey (1.42) and dairy (1.03 to 1.30) alike, and it is still above each of them except honey and sweetened condensed milk.
   - `volume_as_mass=False` changes nothing today, because `Litro` has no volume seed to remove.
   - **Not measured**: `litro` and `litros` in `KNOWN_METRIC` + `_FLUID_UNITS`. That is the route to consider if `volume_as_mass=False` and `units='iu'` are to see litres. It would act on every country, so it needs its own run.
3. **`'Litro'` in `plot_inputs`**: mostly seed (512 of the 600 released rows in 2018-19, 464 of 585 in 2021-22) and plant-protection products (74 and 97). Under the local factor nitrogen rises by 13.80 kg in 2018-19 and 4.14 kg in 2021-22. The urea rows behind it (`rec=891, 1745, 2407, 5228` in 2018-19) were not reviewed one by one: `rec=891` was used in litres and bought in the same number of kilograms.

`CONTENTS.org` says no 2018-19 `crop_production` or `food_acquired` unit "carries either label". Read with the comment above `u_kg`, "either" is `Quilograma` or `Grama`. Food carries `Litro` in both waves.

---
### Phase 3 — verification (fill at task end)
- `lsms_library/_guinea_bissau_litro_tonelada_audit.py` — `OK (anchored on §2, §4, §5)`: unimported read-only diagnostic module reusing `transformations` / `local_tools` / `Country` .
- `tests/test_gh1729_guinea_bissau_litro_tonelada.py` — `OK (anchored on §4)`: invented frames, static reachability checks, and `requires_s3` counts.
