# Prior-Art Ledger — GH #1729 (`Guinea-Bissau` `'Tonelada'` & `'Litro'` Mass Routes)

> Per-task ledger (read-only pre-ruling diagnostic audit). Inherits the repo §0
> baseline in [STANDING.md](STANDING.md) — cites it, `CLAUDE.md`,
> `lsms_library/data_info.yml`, and `Guinea-Bissau/_/CONTENTS.org` rather than
> re-copying.

**Search tier used:** ripgrep + git + AST + sanctioned local L1 reads (`get_dataframe`, `Country`).

## §1 Task, restated
Pre-ruling diagnostic audit for GH `#1729` on `Guinea-Bissau` (`2018-19` and
`2021-22`, EHCVM-1 and EHCVM-2), strictly read-only with zero changes to
`lsms_library/countries/Guinea-Bissau/` or runtime builders (`0` cache hashes moved):

1. **Part A (`plot_inputs`, `s16b_me_gnb2018.dta` & `s16b_me_gnb2021.dta`)**:
   reconcile `development` state (`2018-19` wired with `u_kg = {Quilograma: 1,
   Grama: 0.001}` from `#1107`, `Value_purchased` from `#2214`, and two reviewed
   `Tonelada` line corrections in `lsms_library/_s16b_decisions.py`; `2021-22`
   `s16b` held in L1 but unwired); tabulate every `input x unit` across all three
   unit columns (`u` / `s16bq03b`, `Unit_purchased` / `s16bq09b`,
   `Unit_received_as_gift` / `s16bq07b`); adjudicate every `'Tonelada'` row
   (`#1482` tonne-dominance check) via same-wave purchase unit values and `s16a`
   cultivated plot areas; characterize `'Litro'` across input classes; and
   quantify exact `transformations.nitrogen_kg` counterfactuals under
   `Tonelada = 1000 kg` vs `excluded` vs `1 kg` and `Litro = 1 kg`.
2. **Part B (`food_acquired` / `food_quantities`, `s07b_me_gnb2018.dta` &
   `s07b_me_gnb2021.dta`)**: re-measure how `development` converts `u == 'Litro'`
   across both wired waves (`2018-19` and `2021-22`, including `2021-22`
   even-integer rounding `#1697`/`#1728` and `KEY_ZERO_WITHHELD`), tabulate every
   food item `j` served in `'Litro'` with its `kg_per_unit` and `KgFactorSource`,
   check `volume_as_mass=False` and `units='iu'`, and quantify exact row/kg/price
   deltas under direct `1.0 kg/L` vs item-specific FAO/INFOODS physical density.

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
- **Zero cache-hash movement & read-only isolation**: `lsms_library/_guinea_bissau_litro_tonelada_audit.py` is never imported by any runtime module, country module, wave script, or `_build_registry._BUILD_TRANSFORMS` closure.
- **`unit_kg` vs `KNOWN_METRIC + _FLUID_UNITS` asymmetry** (`lsms_library/transformations.py:2010-2026`): placing `'Litro': 1.0` in country `u_kg` bypasses `volume_as_mass=False` and leaves `_food_iu.explicit_unit('Litro') is None`, whereas adding `'litro'`/`'litros'` to `KNOWN_METRIC` + `_FLUID_UNITS` honors `volume_as_mass=False` and fixes `units='iu'` (`('L', 1.0)`).
- **No household IDs in tracked artifacts**: all row-level diagnostics identify records strictly by 1-based source file position (`record_pos`), never `grappe`, `menage`, or `i`.
- **Sanctioned IO only**: `get_dataframe`, `Country`, `countries_root`, `Country._categorical_key_column`; never touch `ehcvm_nsu_gnb2021.dta` (not in L1).

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `plot_inputs` / `food_acquired` served reads | reuse `Country('Guinea-Bissau')` | §0 standing baseline |
| Raw `s16b` / `s16a` reads | reuse `local_tools.get_dataframe` | §0 standing baseline |
| `nitrogen_kg` counterfactuals | reuse `transformations.nitrogen_kg` | §2 exact production formula |
| `food_kg_factors` / `food_quantities` / `food_prices` counterfactuals | reuse `transformations.*` | §2 exact production formula |
| `u_kg` table read | reuse `local_tools.df_from_orgfile` + `Country._categorical_key_column` | §2 avoids positional key pick |
| `#1729` diagnostic report builders | new (`lsms_library/_guinea_bissau_litro_tonelada_audit.py`) | Pre-ruling audit; kept unimported so 0 hashes move |

## §6 Open questions for the human (ruling recommendations)
1. **Do NOT declare `'Tonelada': 1000` in `Guinea-Bissau` `u_kg` or `KNOWN_METRIC`**:
   - Zero impact on `nitrogen_kg` in both `2018-19` (served: 189 HH, 1,012.51406 kg N) and `2021-22` (raw: 218 HH, 2,256.51552 kg N) because `#2214` already corrected the single 2018-19 inorganic `Tonelada` row (`rec=1746` Phosphate -> `Quilograma`) and 2021-22 has 0 inorganic `Tonelada` rows.
   - All 4 `2018-19` `Unit_purchased == 'Tonelada'` rows are proven mis-coded `Quilograma` seed purchases (`150–333 XOF/unit` matching kg medians, with identical `u == 'Quilograma'` quantities on the same rows).
   - Seed `u == 'Tonelada'` rows (7 in 2018-19; 9 in 2021-22, including `50.0 Tonelada` paddy rice seed on 4.0 ha) are agronomically impossible at 1,000 kg/tonne; organic manure `Tonelada` rows (7 in 2018-19; 6 in 2021-22) are mixed/ambiguous and excluded from `nitrogen_kg` by `#867`.
2. **Route `'Litro'` via `KNOWN_METRIC` + `_FLUID_UNITS` (not country `u_kg`), if ruled**:
   - In `food_acquired`, all 11,929 `'Litro'` rows (`5,397` in 2018-19; `6,532` in 2021-22, of which `1,682` are withheld NA) currently miss `metric` and hit price-ratio inference: 11,847 (99.31%) take the pooled `unit` rung at **`4/3 = 1.3333 kg/L`** (`1.25` in 2018-19 alone; `10/7 = 1.4286` in 2021-22 alone), overstating total `Litro` mass by **+10,334.83 kg (+33.27% vs 1:1; +9,780.67 kg vs FAO/INFOODS physical densities)** and leaving `volume_as_mass=False` a no-op and `units='iu'` with 0 `'L'` rows.
   - Placing `'litro'`/`'litros'` in `KNOWN_METRIC` + `_FLUID_UNITS` (not `u_kg`) fixes both `food_quantities(units='kgs')` (`-4,782.17 kg` / `-2.03%` in 2018-19; `-5,552.67 kg` / `-2.23%` in 2021-22; 0 non-Litro spillover) and `units='iu'` (`('L', 1.0)`), while respecting `volume_as_mass=False`!
   - In `plot_inputs`, `'Litro'` is overwhelmingly seeds (`520/601` in 2018-19, `464/585` in 2021-22) and liquid phytosanitary (`75/601`, `97/585`). Only 4 `Urea` use rows in 2018-19 (`+13.80 kg N`, `+1.36%`) and 4 in 2021-22 (`+4.14 kg N`, `+0.18%`) use `'Litro'`; 3 of the 4 in 2018-19 (`rec=1745, 2407, 5228`) trade at `2,500–10,000 XOF/unit` (5x–21x the kg median) while `rec=891` (`25.0 Litro` use vs `25.0 Quilograma` purchase @ `400 XOF/kg`) is a kg slip — so any `Litro` ruling on `plot_inputs` should decide whether to review those 4 `Urea` rows or accept `volume_as_mass` parity with `Litre` (`#2122 U5(ii)`).

---
### Phase 3 — verification (fill at task end)
- `lsms_library/_guinea_bissau_litro_tonelada_audit.py` — `OK (anchored on §2, §4, §5)`: unimported read-only diagnostic module reusing `transformations` / `local_tools` / `Country` with zero runtime/hash coupling.
- `tests/test_gh1729_guinea_bissau_litro_tonelada.py` — `OK (anchored on §4)`: offline synthetic tests, AST & `_BUILD_TRANSFORMS` closure isolation proof, deterministic 64-hex hash stability check (no hardcoded hashes), and `@pytest.mark.requires_s3` held-data empirical pins with zero household IDs.
