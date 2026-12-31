# Prior-Art Ledger — GH #1436 (Guinea-Bissau `crop_production` Portuguese Condition Code 5, Duplicate-Row & `harvest_kg` Audit)

> Per-task ledger (pre-ruling diagnostic audit). Inherits the repo §0 baseline in
> `STANDING.md` — cites `STANDING.md`, `CLAUDE.md`, `lsms_library/data_info.yml`,
> and per-country `_/CONTENTS.org` rather than re-copying them.

**Search tier used:** ripgrep + git (floor) + sanctioned `get_dataframe` / `Country` / `openpyxl` inspection of held Guinea-Bissau `2018-19` & `2021-22` sources and `2018-19` documentation.

## §1 Task, restated
Pre-ruling empirical and documentary audit for GH `#1436` on `Country('Guinea-Bissau')`
`crop_production` across both held EHCVM waves (`2018-19` `s16c_me_gnb2018.dta`, wired;
`2021-22` `s16c_me_gnb2021.dta`, held and unregistered for `crop_production`).
PR `#1553` (2026-11-04) wired `condition` + `condition_native` on `crop_production`
for six French-language EHCVM countries (`Benin`, `Burkina_Faso`, `CotedIvoire`,
`Mali`, `Senegal`, `Togo`) under the 2026-11-04 option D ruling, and explicitly held
out `Guinea-Bissau` for two questions:
1. **Portuguese Code 5 (`Completo/inteiro`)**: in `2018-19`, `s16cq12c` (harvest state)
   and `s16cq16c` (sold state) label code 5 `Completo/inteiro` ("complete/whole") rather
   than French EHCVM's `Non concerné`, whereas `2021-22` `s16cq16d` labels code 5
   `Não aplicável`.
2. **Duplicate-row question**: whether adding `condition` to the `(t, i, plot_id, crop, u)`
   index separates colliding `(i, plot_id, crop)` lines or leaves residual duplicates.
3. **Simulated `harvest_kg`**: `transformations.harvest_kg` totals by wave
   and fallback factor shifts (`#1968` `survey_median` and `#1559` `price_implied`)
   under Options A (`Completo/inteiro -> unknown_condition`), B (`shell_not_applicable`),
   and C (`unshelled` on shell-bearing crops vs `shell_not_applicable` on non-shell crops).

No served file or `lsms_library/countries/` file is edited.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `crop_condition_codes` / `crop_condition_labels` | `lsms_library/ehcvm.py:247` / `:258` | Shared EHCVM condition code decoder and literal-label cleaner (`condition_native`) | `tests/test_ehcvm_condition_helpers.py` | reuse (contract reference) |
| `harvest_kg_factors` / `harvest_kg` | `lsms_library/transformations.py:7337` / `:8055` | Multi-layer crop kg conversion (`survey_kg`, `reported`, `shipped`, `survey_median`, `metric`, `inferred`, opt-in `price_implied`) | `tests/test_transformations.py`, `tests/test_gh1436_mali_eaci17_condition.py` | reuse directly |
| `_survey_median_factors` | `lsms_library/transformations.py:6476` | `(u, condition)` median with GH `#1968` rule (`unknown_condition` masked from fine donors, falls back to pooled `u` median) | yes | reuse via `harvest_kg_factors` |
| `_sale_price_reference` | `lsms_library/quantity_audit.py:1847` | GH `#1559` sale-price-implied kg/unit reference (`t,j,state,u` using `condition` + `Condition_sold`, fallback `t,j,u`) | yes | reuse via `harvest_kg(price_implied=True)` |
| `Guinea-Bissau/2018-19/_/crop_production.py` | `lsms_library/countries/Guinea-Bissau/2018-19/_/crop_production.py:1` | Current `2018-19` builder: index `(t, i, plot_id, crop, u)`, no `condition` or `condition_native`, `Unit_sold` from `s16cq16b` | `tests/test_crop_production.py` | inspect only (unmodified) |
| `Benin` / `Senegal` `crop_production.py` | `lsms_library/countries/Benin/2018-19/_/crop_production.py:1`, `Senegal/2018-19/_/crop_production.py:1` | PR `#1553` reference `(t, i, plot_id, crop, u, condition)` + `condition_native` builders | `tests/test_ehcvm_crop_production_condition.py` | static reference only |
| `_senegal_2021_sac_gros_audit.py` | `lsms_library/_senegal_2021_sac_gros_audit.py:1` | Precedent pattern for an unimported read-only pre-ruling diagnostic module | `tests/test_gh2485_senegal_2021_sac_gros.py` | pattern template |
| `_guinea_bissau_crop_condition_audit.py` | `lsms_library/_guinea_bissau_crop_condition_audit.py:1` | Unimported read-only GH `#1436` diagnostic & counterfactual simulation module for Guinea-Bissau | `tests/test_gh1436_guinea_bissau_crop_condition.py` | new (diagnostic only) |

## §3 Definitions & conventions in force
- **Canonical `condition` vocabulary** (`lsms_library/data_info.yml:2799-2872`): bare form tokens `shelled`, `unshelled`, `shell_not_applicable`, `other_condition`, and missing/unfolded sentinel `unknown_condition` (never NA in the index because `groupby` drops NaN keys).
- **`condition_native`** (`lsms_library/data_info.yml:2873-2885`; ruling `@ligon 2026-11-04`, option D): optional string column keeping the survey's literal recorded state answer; blank stays `pd.NA` (never a sentinel).
- **Mali R39 a precedent** (`lsms_library/countries/Mali/_/CONTENTS.org:7165-7206`; `lsms_library/data_info.yml:2837-2843`): a labelled state code that cannot safely be folded onto `shell_not_applicable`/`shelled`/`unshelled` (`Egrener`, code 4) folds to `unknown_condition` while keeping its literal label in `condition_native`.
- **GH `#1968` `survey_median` rule** (`lsms_library/transformations.py:6547-6550`): `unknown_condition` does not form its own `(u, condition)` donor/recipient cell; it falls back to the wave's pooled `u` median across all conditions.
- **GH `#1539` Guinea-Bissau `Djagatu`/`Beringela` fix** (`lsms_library/countries/Guinea-Bissau/_/CONTENTS.org:1255-1259`; `categorical_mapping.org:388-395`): resolved the pre-2026-11-13 `Aubergine,` collision (`12,173 -> 12,188` rows, `GrainCollapseWarning` gone).
- **GH `#2210` Q2210-11** (`lsms_library/countries/Guinea-Bissau/_/CONTENTS.org:1619-1626`): `2018-19` `crop_production` serves `Unit_sold` from `s16cq16b` (`5,101` sale units; `282` differ from `s16cq12b`).
- **GH `#2161` tier-B missing code** (`lsms_library/countries/Guinea-Bissau/_/CONTENTS.org:1525-1535`): `s16cq17 == 9,999` (`3` cells in `2018-19`) is decoded to `NA` at read time by `get_dataframe`.
- **GH `#1531` workbook identity** (`lsms_library/countries/Guinea-Bissau/_/CONTENTS.org:1015-1020`): `gnb_ehcvm1_qnr_household_excel_vague1.xlsx` and `_vague2.xlsx` are byte-identical (`673,399` bytes, MD5 `0f3d80b68800a577659f5ead1032cdf9`).

## §4 Invariants & assumptions
- All Repo §0 invariants in `STANDING.md §4` (sanctioned IO only via `get_dataframe` / `Country` / `_try_get_data_file`; never `pyreadstat` or `pd.read_stata`; no in-tree parquets).
- **No build path reaches the module**: `_guinea_bissau_crop_condition_audit.py` MUST NOT be imported by any country/wave builder, `ehcvm.py`, `transformations.py`, or any callable in `_build_registry._BUILD_TRANSFORMS`.
- **Wave 2021-22 keyspace, `s16cq04` `>= 56` renumbering & unit spelling**: `2021-22` uses `E2_<grappe>0<menage:02d>` IDs (`Guinea-Bissau/_/CONTENTS.org:1278-1282`), `1,775` null-crop placeholder rows in `s16c_me_gnb2021.dta` (`12,743` total = `10,968` crop rows + `1,775` empty rows), renumbers `s16cq04 >= 56` relative to `2018-19` (`56 Arroz Mpampam -> 69 Arroz de Mpampam`, `58 Ananas -> 56 Abacaxi/Ananás`, `64 Tifa -> 66 Tifa`, while `2018-19` `57 Papaeira` / unlabelled `66` and `2021-22` `57 Banana Plantain` / `58 Banana doce` / `64 Soja` / `67 Limoeiro` / `68 Couve` have no cross-wave counterpart), `s16cq16b` labels `Kilograma` (not in `transformations.KNOWN_METRIC`, while country `u_kg` declares `Quilograma`), and `s16cq16c` (`Quantity_kg`) contains `2,000,000` kg on two rice lines, which the `survey_kg` rung would serve; wired as a factor instead, `160` rows are refused (`95 above_max`, `63 kg_unit_not_one`, `2 year_like`).
- **EHCVM-2 Vague 1 blank harvest block** (counted jointly over the four fields, `harvest_block_missingness`; why it is blank is not established): in `2021-22` `s16c_me_gnb2021.dta`, `4,824` of `5,379` Vague 1 crop rows have blank `s16cq16a/b/c/d` (matching the Benin/Mali/Burkina GH `#1437` pattern), whereas all four are blank on `44` of `5,589` Vague 2 crop rows.
- **Privacy & synthetic-ID hygiene**: no real household IDs anywhere in tracked files; all synthetic test IDs prefixed `'syn_hh_*'` / `'syn_ea_*'` and verified disjoint from `Country('Guinea-Bissau').sample()`.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Raw `.dta` reads (`s16c` 2018-19 & 2021-22) | reuse `get_dataframe` | Sanctioned IO (§0/§4), handles DVC L1 & tier-B missing codes (`s16cq17=9999`) |
| `harvest_kg` & `harvest_kg_factors` counterfactuals | reuse `transformations.harvest_kg*` | Exercises exact live `_survey_median_factors` (#1968) and `_sale_price_reference` (#1559) |
| Held `.xlsx` resolution | reuse `local_tools._try_get_data_file` | Sanctioned L1 cache resolution without touching DVC CLI |
| Diagnostic & counterfactual orchestration | new `_guinea_bissau_crop_condition_audit.py` | Pre-ruling read-only audit, unimported |

## §6 Open questions for the human
1. **Ruling on `2018-19` Code 5 (`Completo/inteiro`)**, open; nothing below settles it:
   - **Option A**: `unknown_condition`, literal kept in `condition_native` (as Mali R39 a). **Option B**: `shell_not_applicable`. **Option C**: `unshelled` on shell-bearing crops, `shell_not_applicable` on the others; rests on this module's own crop list.
   - Code 5 by crop. `2021-22` prints `Não aplicável` at code 5. That is another instrument, not an erratum for `2018-19`, and households, response and units also differ between the waves, so the shares below describe and do not explain. Joined through a hand-written `s16cq04` crosswalk, `2,505` of `4,504` (`55.6%`) `2018-19` Code 5 rows are on crops this module lists as shell/husk/pod/cob-bearing (`1,737` cashew `56.8% -> 18.3%`, `224` groundnut `16.8% -> 0.8%`, `202` paddy rice `9.0% -> 3.1%`, `104` maize `25.7% -> 3.1%`, `76` sorghum `22.5% -> 5.6%`, `73` millet `25.4% -> 4.1%`, `48` beans `19.0% -> 1.7%`, `17` `Arroz Mpampam` `56 -> 69`: `4.4% -> 1.2%`; non-shell `Tifa` `64 -> 66` also drops `87.5% -> 25.0%`, while `2018-19` `58 Ananas` `100.0%` has `0` observed `2021-22` `56 Abacaxi/Ananás` rows and is not conflated with `2021-22` `58 Banana doce`).
   - Sale unit-value evidence on `Mancarra` (`Saco grande`: `Completo/inteiro` median `5,000` FCFA == `Não descascado` `5,000` FCFA vs `Descascado` `10,500` FCFA) and `Cajueiro` (`Saco grande`: `25,000` vs `25,000`; `Kg`: `500` vs `500`) is an association in the SOLD state, with neither quality nor package size held fixed. It agrees with reading code 5 as in-shell on those two crops; `Arroz paddy` (`Saco grande` `17,750`, n=6) and `Feijão` (`25,000`, n=9) do not separate.
2. **2021-22 `crop_production` wiring & `Kilograma` / `s16cq16c` outliers**:
   - Separate follow-up ruling needed before wiring `2021-22` `crop_production`: `s16cq16d` code 5 is labelled `Não aplicável` (`shell_not_applicable`), but Vague 1 is largely blank (`4,824 / 5,379`, GH `#1437` pattern), `s16cq16b` spells `Kilograma` (not in `KNOWN_METRIC`), and `s16cq16c` holds `2,000,000` kg outliers (`9.55M` kg with `s16cq16c` wired as a total, `3.21M` kg wired as a factor; the two treatments differ in more than the 250 kg ceiling).
3. **Sold condition (`Condition_sold` from `s16cq16c`, GH `#1528`)**:
   - Under `harvest_kg(price_implied=True)`, `2018-19` `condition` only activates the state-matched `t,j,state,u` rung when `Condition_sold` is also present (`1,446`–`3,172` rows state-matched vs `0` without it). The option is applied to both states together there, so their effects are not separated.

---
### Phase 3 — verification (filled after test suite & API audit)
- `lsms_library/_guinea_bissau_crop_condition_audit.py` — `OK (anchored on §2, §3, §4)`: standalone read-only diagnostic module using only sanctioned IO (`get_dataframe`, `get_categorical_mapping`, `_try_get_data_file`, `transformations.harvest_kg*`); no `_BUILD_TRANSFORMS` closure and no Guinea-Bissau script named in the test reaches it. Cache hashes were not compared. It memoizes nothing.
- `tests/test_gh1436_guinea_bissau_crop_condition.py` — `OK (anchored on §3, §4)`: offline synthetic unit tests (`syn_hh_*` / `syn_ea_*` IDs verified disjoint from real `sample()`) + an import/closure check + `@pytest.mark.requires_s3` held-data verification on `2018-19` & `2021-22` `s16c` and Designer `.xlsx` workbooks.
