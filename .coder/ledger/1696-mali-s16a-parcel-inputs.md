# Prior-Art Ledger — GH #1696 item 2: Mali 2018-19 s16a parcel fertilizer rows

**Search tier used:** ripgrep + git floor (no GitNexus index exposed).
Base `development` at `44a92158d`. Inherits `STANDING.md` §§2–5.

## §1 Task, restated

Ruling (@ligon, 2026-12-01, item 2): serve Mali 2018-19's parcel fertilizer
amounts from `s16a_me_mli2018.dta` as plot rows of the EXISTING registered
`plot_inputs` table (script path, `materialize: make`), keyed
`(t, i, plot_id, input, crop)` with `plot_id = "{field}_{parcel}"`, beside the
`plot_id='Farm-level'` s16b household rows already served for that wave
(#1483). The two grains are documented as never summed: 989 households report
the `DAP et autres engrais inorganiques` catch-all at both. No household
amount is allocated to a parcel. Only Mali 2018-19; Mali 2021-22 and the other
EHCVM countries are later work. Item 1 (nitrogen basis, `_NITROGEN_CONTENT`,
`nitrogen_kg`) belongs to another agent and is not touched.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `plot_features_for_wave` | `Mali/_/mali.py:169` | s16a parcel rows; `plot_id = format_id(s16aq02) + '_' + format_id(s16aq03)`; drops keyless placeholder rows | per-wave build; `test_gh1460*` yield route | reuse the plot-id spelling exactly (same file, same columns) |
| `ehcvm_household_ids` | `Mali/_/mali.py:1020` | raw EHCVM `i` (2018 bare `mali.i`) | `test_gh1494_*` | reuse |
| `ehcvm_unit_labels` / `_unit_labels` | `Mali/_/mali.py:969`, `:373` | decoded unit label -> `u` table Preferred Label, refusing a gap | `test_gh824_*` | reuse (the "existing `u` route") |
| `u` table | `Mali/_/categorical_mapping.org:74` | already maps `Kilogramme`->`Kg`, `Tonne`, `Sac`, `Autre` (2014-15 rows) | as above | reuse, no new row |
| `_input_labels` + `harmonize_input` | `Mali/_/mali.py:1600`; `categorical_mapping.org:625` | `inorganic_fertilizer` -> `Inorganic Fertilizer?` | `test_mali_input_use_flags.py` | reuse for the parcel use-answer label |
| `CROP_NA`, `FARM_LEVEL`, `U_UNKNOWN` | `mali.py:1597`, `:921`; `transformations.py:4769` | sentinels in force | yes | reuse |
| `plot_inputs_finalize` | `Mali/_/mali.py:1608` | EAC-I finalizer: EAC-I 99/999/9999 sentinels, sums duplicates | yes | do NOT call: `1483-input-source-contract.md` "not an EHCVM adapter"; EAC-I missing codes are not applied to EHCVM |
| EAC-I plot rows | `Mali/2017-18/_/plot_inputs.py:97-170` | type rows (`Urea`/`DAP`/`NPK`/`Other inorganic`, zeros kept, `Applied` NA) + group use answer `Inorganic Fertilizer?` (`Applied` True/False, no Quantity, `u` Unknown) | `test_mali_input_use_flags.py` | mirror this row shape for s16a (#1118 ruling 2026-10-22) |
| EAC-I HH purchase join | `Mali/2017-18/_/plot_inputs.py:213-226` | replicates household s7b purchases onto plot rows | — | do NOT mirror: ruling forbids allocating household totals to plots |
| `s16b_plot_inputs_for_wave` / `PUBLIC_LABELS` | `Mali/_/s16b_header_adapter.py:68`, `:212` | Farm-level s16b rows; public labels `Urea`, `Engrais inorganiques - Phosphates`, `NPK`, `DAP et autres engrais inorganiques` | `test_mali_1483_header_adapter_20261110.py` | reuse unchanged; parcel type rows use the same four public labels |
| wave script / concatenator | `Mali/2018-19/_/plot_inputs.py`; `Mali/_/plot_inputs.py` | writes the wave parquet; country concat asserts unique index | `test_mali_plot_inputs_script_route.py` | extend the wave script only |
| `nitrogen_kg` | `transformations.py:7059` | groups by `(country, t, i, plot_id)`; skips `?` labels | `test_867_*`, `test_use_answer_convention.py` | unchanged; Farm-level and parcel rows land on different `plot_id` groups |
| `fertilizer_rate` | `transformations.py:8513` | numerator per land key, inner-joined to `plot_features.Area` | `test_gh1110_*`, `test_gh1160_*` | unchanged; Farm-level has no area row so it never joins |

## §3 Definitions & conventions in force

- `plot_id` sentinels and CONSUMER RULE: `lsms_library/data_info.yml:6-40`;
  `plot_inputs` `plot_id: Farm-level` = household grain, "Filter `plot_id !=
  'Farm-level'` for plot-resolved records only" (`data_info.yml:347-350`,
  #569); GhanaLSS `CONTENTS.org` "The Farm-level convention" (grain table).
- USE ANSWERS convention (`data_info.yml:183-200`,
  `transformations.is_use_answer_label`): `?` label, `Applied` True/False,
  no Quantity, `u = Unknown`; rows carry the NO answers too.
- Missing unit on a retained record = `Unknown` (#1041/#1118; Mali
  `CONTENTS.org:483`).
- Non-crop-specific `crop` = `(not crop-specific)` (#1119; `mali.CROP_NA`).
- DAP catch-all stays literal, never pure DAP (Mali `data_scheme.yml`
  plot_inputs comment; #1483/#1445).
- s16a questionnaire (`mli_ehcvm1_qnr_household_excel_vague1.xls`, read
  privately): 16A.27 "Avez-vous utilisé de l'engrais inorganique/chimique sur
  cette parcelle ...? 1=Oui 2=Non"; 16A.28 number of applications; 16A.29
  quantity of urée / phosphates / NPK-Formule unique / "DAP ou d'autres engrais
  chimiques", each "Mettre zéro si ... n'est pas utilisé", unit card
  "1=Kilogramme 2=Tonne 3=Sac 4=Autre". The own value labels of
  `s16aq29{a,b,c,d}2` in the released file match this card.

## §4 Invariants & assumptions

- STANDING.md §4 (sanctioned IO; no `v` baked; pre-finalize parquet).
- s16a 2018: 7,323 rows, unique on (grappe, menage, s16aq02, s16aq03), 3,215
  households, no keyless rows (Mali `CONTENTS.org:658-661`).
- The `Farm-level` rows (s16b q02=Oui; s16b has 12,507 household x input rows) must be
  frame-equal to base; parcel plot ids can never equal `Farm-level`.
- No household amount, purchase or gift is joined to a parcel row; parcel
  rows carry `Purchased`/`Quantity_purchased`/gift/`Improved`/`Input_native`/
  `input_code_native` = NA (as EAC-I rows do for the optional carriers).
- Generic `Sac` (1,173 catch-all rows) keeps `u = 'Sac'`; no kg factor is
  invented, so it converts to nothing (as EAC-I `Sac`).
- `ehcvm_units` (`categorical_mapping/ehcvm_units.org`) is the s07b FOOD unit
  codebook; its codes are not the s16a input card and are not used here.
- Build fingerprints: every `Mali/_/*.py`, wave `_/*.py` and the country
  `data_scheme.yml` are hash inputs (`country.py` `_input_hash`,
  `_table_cache_hash`), so Mali tables re-key; nothing outside Mali moves
  (no edit to library code; global `data_info.yml` is not hashed).

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| parcel key `plot_id` | reuse `plot_features_for_wave` spelling | same file and columns; joins `plot_features` / `crop_production` |
| household id | reuse `ehcvm_household_ids` | in force for 2018 EHCVM |
| unit label | reuse `ehcvm_unit_labels` (`u` table) | all four own labels already mapped |
| use-answer row | reuse `harmonize_input` `inorganic_fertilizer` | the EAC-I convention for the same group question |
| type labels | reuse s16b `PUBLIC_LABELS` targets | one `input` vocabulary per wave; catch-all stays literal |
| row builder | NEW `mali.ehcvm_parcel_inorganic_inputs` | `plot_inputs_finalize` applies EAC-I sentinels and a summing reducer that are not EHCVM rules; the new function is a mechanical projection with no reducer |
| combine | NEW `mali.ehcvm_plot_inputs_with_parcels` | aligns columns/dtypes to the s16b frame and refuses a plot-id or key collision |
| provenance | `plot_id` alone | EAC-I plot rows carry no provenance column; within 2018-19 `Farm-level` <=> s16b and `{field}_{parcel}` <=> s16a, so no new column is needed |
| transforms | unchanged | `nitrogen_kg` groups by plot_id; `fertilizer_rate` needs an area row, which `Farm-level` never has |

## §6 Open questions for the human

- Scope read as the inorganic block (Q27/Q29) the decision packet measured.
  The s16a manure amount (Q22-Q24, own unit card incl. carts), household
  refuse use (Q25-Q26, no amount) and phytosanitary amounts (Q30-Q31) remain
  unserved: residual.
- Zero amounts are served as recorded, following the EAC-I #1118 decision;
  three slots with a unit and no amount are not rows (EAC-I content rule).
- `fertilizer_rate(on='parcel')` (the default) cuts the `plot_features` key at
  its first `_` for Mali (not in its literal-key list), so Mali parcel rows
  join only under `on='plot'`. Pre-existing; not changed here.

---
### Phase 3 — verification (fill at task end)

Measured in private roots (base = `git archive 44a92158d`), cold then warm.

- `ehcvm_parcel_inorganic_inputs` — OK (§§2, 5): plot id, household id, unit
  and use-answer label all come from the reused helpers; the oracle (reads
  s16a itself, imports nothing from `Mali/_`) matches all 20,182 parcel rows
  on key, Quantity, u and Applied (0 left-only, 0 right-only). Parcel keys =
  plot_features 2018-19 keys exactly (7,323 in 3,215 households).
- `ehcvm_plot_inputs_with_parcels` — OK (§4): 2018-19 Farm-level rows
  frame-equal to base (12,507); every parcel row has the optional s16b
  carriers NA; no s16b amount reaches a parcel.
- Other waves — OK (§4): 2014-15, 2017-18, 2021-22 frame-equal to base.
- `nitrogen_kg` / `fertilizer_rate` — OK (§5): all 5,826 base nitrogen rows
  unchanged; 848 new 2018-19 parcel groups beside the unchanged 1,565
  Farm-level groups. `fertilizer_rate(on='plot')` 0 -> 836 rates, all on
  parcels; Farm-level never joins area. `on='parcel'` stays empty for Mali
  (pre-existing key cut, §6).
- Not a CONTRADICTION of `plot_inputs_finalize` (§2): it is not called, and
  the EAC-I rows it builds are unchanged.
- Fingerprints: all 80 Mali L2-wave/L2-country hashes move; 0 of 303 control
  hashes (Niger, Burkina_Faso, Senegal, GhanaLSS) move.
- Tests: `tests/test_gh1696_mali_s16a_parcel_inputs.py` 16 source-only cases
  pass on the candidate and all fail on base (12 failed + 4 errors; no
  helpers there); its 4 `requires_s3` cases pass on the candidate and 3 fail
  on base (the raw catch-all overlap 989/262/2 is a source fact and passes on
  both). Two existing driver pins now expect the s16a read on 2018-19 only:
  `test_mali_plot_inputs_script_route.py` (2018-19 case fails on base by
  design) and `test_mali_1483_header_adapter_20261110.py` (53 pass, with
  `--noconftest` as its docstring asks). The 17-file area selection: 958
  passed, 30 deselected (`requires_s3`).
- Warnings: no new category. Counts move inside existing ones:
  QuantityImplausible 2018-19 denominator 12,507 -> 32,689 (still the one
  Farm-level DAP 2,720 Tonne row); NutrientCoverage unmatched catch-all
  1,282 -> 4,498 rows and phosphates 999 -> 4,214; `fertilizer_rate(on=
  'plot')` goes from an all-empty PlotGrainMismatchWarning to a non-empty
  result whose per-cell warning names ('Mali', '2021-22') (Farm-level only).
- Review round (`639cd926d`): the transform test no longer depends on the
  catch-all N share (urea-only household row; expected values from
  `_NITROGEN_CONTENT['urea']`). In a private export with the sibling
  branch's `transformations.py`, adapter test and CONTENTS merged 3-way
  (all clean), the old test reads 47.8 against 46.0 and the new one passes
  (77 passed with the sibling's test, use-answer and 867 tests; adapter test
  53 passed). Docstring warnings added to `nitrogen_kg` / `fertilizer_rate`;
  summing both grains raises Mali 2018-19 household N 1,053,172 -> 1,100,177
  kg (1.61x on 538 households). Fingerprints: Mali 80 move, controls 0.
