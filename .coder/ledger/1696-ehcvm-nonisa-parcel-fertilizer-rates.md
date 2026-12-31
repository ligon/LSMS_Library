# Prior-Art Ledger — 1696 non-ISA EHCVM parcel `fertilizer_rate`, `s16a` rollout readiness & Portuguese DAP audit

> Per-task ledger. Inherits the repo §0 baseline in `STANDING.md`, `CLAUDE.md`,
> and `lsms_library/data_info.yml`. Anchored at `a7a1d18e5`.

**Search tier used:** ripgrep + git floor (gitnexus not used).

## §1 Task, restated
Read-only diagnostic and test audit for GH `#1696` Remaining Item 4 (non-ISA EHCVM
rollout) and Item 2 (partial-mass numerator disclosure) across the five non-ISA
EHCVM countries (`Senegal`, `CotedIvoire`, `Benin`, `Togo`, `Guinea-Bissau`),
with zero edits to existing framework, country config, or `CONTENTS.org` files
(`0` cache hashes moved):

1. **Part A (`Senegal`, `CotedIvoire` — `#1696` Item 4 Step 1 & Item 2):**
   Verify currently served `plot_inputs` vs `plot_features` schemas (including
   `CotedIvoire` CILSS `1985-86`–`1988-89` non-interaction), verify that every
   `s16a` parcel key `{s16aq02}_{s16aq03}` matches `plot_features` whole across
   `2018-19` and `2021-22`, measure `fertilizer_rate(on='parcel')` before vs
   `on='plot'` vs simulated inclusion in `_FERTILIZER_LITERAL_LAND_COUNTRIES`
   (both `nutrient='N'` and `nutrient='product'`, `Country` and `Feature`), and
   measure `#1696` Item 2 partial-mass disclosure (100% mass-convertible vs
   mixed partial-mass vs 0% unconvertible inorganic-positive parcels).
2. **Part B (`Benin`, `Togo`, `Guinea-Bissau` — `#1696` Item 4 Step 2 & Portuguese DAP):**
   Audit served `plot_inputs`/`plot_features` and raw `2018-19`/`2018` & `2021-22`
   `s16a`/`s16b` across `Benin`, `Togo`, and `Guinea-Bissau` (variable/unit cards,
   sentinels `98`/`9999`, unlabelled codes, stated sack weights, `{s16aq02}_{s16aq03}`
   key-join coverage against `plot_features`, and `Benin 2021-22` `s16aq29d1`
   binary corruption), audit `Guinea-Bissau`'s exact Portuguese DAP catch-all
   labels across `2018-19` & `2021-22` `s16a`/`s16b` and the held `2018-19` Excel
   questionnaires (`vague1`/`vague2`), and prove zero cache-hash / `_BUILD_TRANSFORMS`
   closure movement if `'Senegal'` and `'CotedIvoire'` are added to
   `_FERTILIZER_LITERAL_LAND_COUNTRIES`.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_FERTILIZER_LITERAL_LAND_COUNTRIES` | `lsms_library/transformations.py:11310` | `frozenset({'Ethiopia', 'Malawi', 'Burkina_Faso', 'Mali', 'Niger'})`; controls literal vs first-`_` land-key join in `fertilizer_rate(on='parcel')` | `tests/test_gh1696_fertilizer_literal_ehcvm.py` | reuse (inspect & simulate via mock; no edit here) |
| `_YIELD_LITERAL_LAND_COUNTRIES` / `_YIELD_LAND_ROUTE_HELD` | `lsms_library/transformations.py:8330-8343` | yield literal-key set (includes `Senegal`, `CotedIvoire`; holds `Benin`, `Guinea-Bissau`, `Togo` for `#1531` `s16aq47` m²/ha mixing) | `tests/test_gh1110_fertilizer_land_keys.py` and yield tests | reuse (reference comparison) |
| `fertilizer_rate` | `lsms_library/transformations.py:11315` | divides `nitrogen_kg` (or product kg) by `plot_features.Area`; warns `PlotGrainMismatchWarning` when keys fail to join | `tests/test_gh1696_fertilizer_literal_ehcvm.py`, `tests/test_gh1160_pooled_fertilizer_rate.py` | reuse directly |
| `nitrogen_kg` / `_NITROGEN_CONTENT` / `_ASSUMED_NITROGEN_SHARES` | `lsms_library/transformations.py:9065`, `:9105`, `:9597` | computes per-plot N kg, `attrs['nitrogen_input_match']`, `attrs['nitrogen_assumed_share']`, and `attrs['nitrogen_partial_plots']` (ruling G11) | `tests/test_1696_dap_catchall_nitrogen.py`, `tests/test_gnb_2018_input_labels.py` | reuse directly |
| `_partial_plot_record` / `PARTIAL_INPUT_REASONS` | `lsms_library/transformations.py:9407`, `:9434` | classifies omitted fertilizer lines per plot/household (`refused_organic`, `no_share`, `missing_quantity`, `missing_unit`, `currency_unit`, `no_unit_factor`) | `tests/test_gh1696_nutrient_coverage_warning.py` | reuse directly |
| `_kg_factor_series_with_declared` | `lsms_library/transformations.py` | converts native `u` to kg using metric names + country `u_kg` declarations | `tests/test_gnb_2018_input_labels.py` | reuse directly |
| `ehcvm.served_unit_labels` | `lsms_library/ehcvm.py` | normalises native EHCVM unit labels to served `u` vocabulary | `tests/test_gh1696_burkina_s16a.py` | reuse directly |
| `Burkina_Faso/_/burkina_faso.py:ehcvm_s16a_plot_inputs` & `Niger/_/niger.py:ehcvm_parcel_plot_inputs` | `burkina_faso.py:466`, `niger.py:2404` | reference ISA EHCVM `s16a` parcel projection (`s16aq22/24`, `s16aq27/29a-d`, `s16aq30/31a-d`) on `{s16aq02}_{s16aq03}` | `tests/test_gh1696_burkina_s16a.py`, `tests/test_gh1696_niger_parcel_inputs.py` | mirror contract in read-only audit projector |
| `_build_registry._BUILD_TRANSFORMS` / `_closure_parts` / `framework_imports_fingerprint` | `lsms_library/_build_registry.py:70`, `:782`, `:851` | content-hash closure verification for build transforms and country scripts | cache fingerprint tests | reuse directly |
| `get_dataframe` / `get_data_file` / `countries_root` / `Country._unit_kg_factors` | `lsms_library/local_tools.py`, `data_access.py`, `paths.py`, `country.py` | sanctioned read-only IO and config resolution | core suite | reuse exclusively |
| `_senegal_2021_sac_gros_audit.py` | `lsms_library/_senegal_2021_sac_gros_audit.py:1` | precedent for standalone unimported read-only audit module (`0` cache hashes moved) | `tests/test_gh2485_senegal_2021_sac_gros_audit.py` | follow pattern for new `_ehcvm_nonisa_parcel_fertilizer_audit.py` |

## §3 Definitions & conventions in force
- **Canonical schema & sanctioned IO**: per `STANDING.md §3–§4` and `lsms_library/data_info.yml`.
- **EHCVM parcel key**: `plot_id = "{s16aq02}_{s16aq03}"` (field _ parcel), formatted via `local_tools.format_id` (`Senegal/_/CONTENTS.org:537`, `CotedIvoire/_/data_scheme.yml:192`, `Benin/_/CONTENTS.org:655`, `Togo/_/CONTENTS.org:725`, `Guinea-Bissau/_/CONTENTS.org:517`).
- **EHCVM household ID conventions (measured from country modules)**:
  - `Senegal`: `format_id(grappe) + '0' + format_id(menage, zeropadding=2)` in both waves (`Senegal/_/senegal.py:12`, `Senegal/2021-22/_/mapping.py:216`), plus `updated_ids.json` panel walk (`Country._finalize_result`).
  - `CotedIvoire`: `format_id(grappe) + format_id(menage, zeropadding=3)` in `2018-19`; `'E2_' + ...` in `2021-22` (unlinked; `CotedIvoire/_/cotedivoire.py:7`, `CotedIvoire/2021-22/_/mapping.py:34`).
  - `Benin`: `format_id(grappe) + format_id(menage, zeropadding=3)` in `2018-19`; `'E2_' + ...` in `2021-22` walked via `updated_ids.json` (`Benin/_/benin.py:6`, `Benin/2021-22/_/mapping.py:68`).
  - `Togo`: `format_id(grappe) + '0' + format_id(menage, zeropadding=2)` in `2018` (`Data1/`); `'E2_' + ...` in `2021-22` (unlinked; `Togo/_/togo.py:7`, `Togo/2021-22/_/mapping.py:42`).
  - `Guinea-Bissau`: `format_id(grappe) + '0' + format_id(menage, zeropadding=2)` in `2018-19`; `'E2_' + ...` in `2021-22` (`Guinea-Bissau/_/guinea_bissau.py:20`, `Guinea-Bissau/2021-22/_/mapping.py:34`).
- **DAP catch-all ruling (`#1696`, @ligon 2026-12-01)**: `DAP et autres engrais inorganiques` carries pure DAP's 0.18 N share as a recorded read-time modelling choice (`attrs['nitrogen_assumed_share']`); Guinea-Bissau's Portuguese twin was explicitly left outside that ruling (`.coder/ledger/1696-dap-catchall-derivation.md §4`).
- **Generic sack / stated sack weight ruling (`#1696`, @ligon 2026-12-02)**: generic `'Sac'` / `'Saco'` carries no mass factor; only explicitly weighted unit labels (e.g. `'Sac de 100 kg'`, `'Sac de 50 kg'`, `'Sac de 25 kg'`) convert.
- **Parcel `s16aq24a == 98` corralling code (`#2343`, 2026-12-23)**: printed on EHCVM-2 forms at 16A.24 (`98` = unknown quantity under direct/indirect corralling; `Benin/_/CONTENTS.org:1952`, `Niger/_/niger.py:2397`).

## §4 Invariants & assumptions
- Per `STANDING.md §4`: sanctioned IO only (`Country`, `Feature`, `get_dataframe`, `get_data_file`, `countries_root`); never `pyreadstat` or `pd.read_stata`.
- **Zero served-value and zero cache-hash movement**: this task is strictly read-only diagnostic + tests; no existing `lsms_library/` file, country config, or `CONTENTS.org` is modified. The new audit module `lsms_library/_ehcvm_nonisa_parcel_fertilizer_audit.py` MUST NOT be imported by any framework or country builder.
- **All five non-ISA EHCVM countries currently serve household-grain `plot_inputs` ONLY** (`index = ['i', 't', 'v', 'input', 'crop', 'u']`, no `plot_id` level), so `fertilizer_rate` raises `ValueError` today until `s16a` parcel rows are wired. Adding `'Senegal'` and `'CotedIvoire'` to `_FERTILIZER_LITERAL_LAND_COUNTRIES` without wiring `s16a` parcel rows into `plot_inputs` changes 0 served rates today.
- **`CotedIvoire` CILSS `1985-86`–`1988-89`** declare neither `plot_inputs` nor `plot_features`, so they cannot interact with `fertilizer_rate`.
- **`Benin 2021-22` `s16aq29d1` corruption**: `s16aq29d1` is `int8` `{0, 1}` with `1` on 3,541 `s16aq27 == 2` ("Non") parcels and `0` on 11 of 13 parcels that carry a `s16aq29d2` unit; unguarded projection would emit bogus `1` rows on non-fertilizer parcels.
- **`Guinea-Bissau` Portuguese DAP lexical split**: `2018-19` `s16b` and Excel `S16b_Agri` use `'DAP e outros adubos inorgânicos'`; `2018-19` Excel `S16a_Agri` asks `'DAP ou outros adubos químicos'`; `2021-22` `s16b` shifts all codes 1–6 to `'Fertilizantes'`, using `'DAP e outros fertilizantes inorgânicos'`.
- **Synthetic test hygiene**: all synthetic IDs use `'syn_hh_*'` / `'syn_ea_*'` prefixes, zero real household IDs, no hardcoded 64-char hex cache hashes, no undeclared `pytest.skip` / `pytest.importorskip`, and `encoding='utf-8'` on all text reads.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `fertilizer_rate` / `nitrogen_kg` / `_partial_plot_record` | reuse | existing tested transforms and partial-plot accounting in `transformations.py` |
| `served_unit_labels` & `Country._unit_kg_factors` | reuse | existing EHCVM unit normalisation and country `u_kg` resolution |
| `_BUILD_TRANSFORMS` closure & `framework_imports_fingerprint` | reuse | authoritative cache-invalidation proof in `_build_registry.py` |
| `lsms_library/_ehcvm_nonisa_parcel_fertilizer_audit.py` | new (standalone, unimported) | mirrors `_senegal_2021_sac_gros_audit.py` so audit logic is testable, repeatable, and moves zero cache hashes |

## §6 Open questions for the human
- **Senegal & CotedIvoire `#1696` sequencing**: Both countries lack `plot_id` in `plot_inputs` today; adding them to `_FERTILIZER_LITERAL_LAND_COUNTRIES` is safe (0 cache movement, 100% `{s16aq02}_{s16aq03}` key join), but yields parcel rates only once `s16a` parcel rows are wired into `plot_inputs` (also note `CotedIvoire` `s16aq47` m²/ha mixing leaves 1,917 of 15,220 `2021-22` parcels with `Area` NA and ~130 between 100 and 1,000 ha un-clamped).
- **Benin `2021-22` `s16aq29d1` & unlabelled `s16aq29*2` codes 5–10**: Ruling needed before wiring Benin `2021-22` `s16a` parcel inputs (withhold corrupted binary `s16aq29d1`? decode `Benin 2018-19` `s16aq29d1 == 9999` on 26 rows? how to treat codes 5–10 on `s16aq29a2`/`c2`/`d2`?).
- **Guinea-Bissau Portuguese DAP & `u_kg`**: Ruling needed on (a) keying both `2018-19` `'DAP e outros adubos inorgânicos'` and `2021-22` `'DAP e outros fertilizantes inorgânicos'` at 0.18 N in `_NITROGEN_CONTENT` / `_ASSUMED_NITROGEN_SHARES`, (b) declaring `'Tonelada': 1000.0` (and `'Litro'`/`'Litros'`) in `Guinea-Bissau` `u_kg` or `KNOWN_METRIC`, and (c) resolving `#1531` `s16aq47` m²/ha mixing (`2,489` of `7,574` served `2018-19` parcels > 100 ha; `5,990` of `6,246` `2021-22` GPS areas > 100) before enabling default parcel rates for `Benin`, `Togo`, and `Guinea-Bissau`.

---
### Phase 3 — verification
- `lsms_library/_ehcvm_nonisa_parcel_fertilizer_audit.py` — `OK` (§2, §4, §5): standalone read-only diagnostic module using only sanctioned IO (`Country`, `get_dataframe`, `get_data_file`, `countries_root`, `served_unit_labels`, `transformations`); not imported by any framework module, build transform, or country/wave script (`0` of 18 `_BUILD_TRANSFORMS` closures hit, `0` of 39 countries' `framework_imports_fingerprint` moved).
- `tests/test_gh1696_ehcvm_nonisa_parcel_fertilizer.py` — `OK` (§2, §4): 13 offline tests (prefixed synthetic IDs `syn_hh_01`/`syn_hh_02`, verified disjoint from all real `sample()` IDs; zero hardcoded 64-char hex hashes; zero runtime skips) + 23 `@pytest.mark.requires_s3` held-data tests across `Senegal`, `CotedIvoire`, `Benin`, `Togo`, and `Guinea-Bissau`, all passing (`36 passed` under held-data run; `67 passed, 26 skipped` in credential-free unit-test mode alongside the three existing `#1696`/GNB suites).
- Discovery added to §4/§6 verification: `_FERTILIZER_LABEL_HINTS` (`lsms_library/transformations.py:9162`) includes `'adubo'` but omits `'fertilizante'`, so `Guinea-Bissau 2021-22`'s `'DAP e outros fertilizantes inorgânicos'` (and raw `'Fertilizantes inorgânicos - ...'`) is silently omitted from `NutrientCoverageWarning` and `nitrogen_partial_plots['lines_omitted']['no_share']` until `'fertilizante'` or explicit keys are added.
- Zero existing `lsms_library/` or `CONTENTS.org` files edited; `scripts/api_surface_audit.py --strict` exited 0; `0` in-tree `.parquet` files.
