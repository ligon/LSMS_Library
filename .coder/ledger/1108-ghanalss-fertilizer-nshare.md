# Prior-Art Ledger — GH #1108 (`GhanaLSS` `plot_inputs` `'Fertilizer'` N-share Pre-Ruling Audit)

> Per-task ledger for GH #1108. Inherits the repo §0 baseline in
> `.coder/ledger/STANDING.md` — cites `STANDING.md`, `CLAUDE.md`,
> `lsms_library/data_info.yml`, `lsms_library/countries/GhanaLSS/_/CONTENTS.org`,
> and `lsms_library/transformations.py` rather than re-copying them.

**Search tier used:** ripgrep + git floor (no gitnexus index modification).

## §1 Task, restated
Pre-ruling diagnostic audit for GH #1108: `Country('GhanaLSS').plot_inputs()`
(waves `1987-88` / GLSS1 and `1988-89` / GLSS2, `11,282` rows total) serves
`1,091` rows of `input='Fertilizer'` (`529` in `1987-88`, `562` in `1988-89`)
from Section 9 Part D Q7–13 (`Y09D1B.DAT`) beside `443` rows of
`input='Manure'` (`178` in `1987-88`, `265` in `1988-89`) from Q14–19
(`Y09D1C.DAT`). Because `transformations._NITROGEN_CONTENT` has no key for bare
`'fertilizer'`, `transformations.nitrogen_kg(Country('GhanaLSS').plot_inputs())`
returns an empty `(0, 1)` frame and emits `NutrientCoverageWarning` naming
`'Fertilizer'` (`1,091` rows) as an unkeyed gap and `'Manure'` (`443` rows) as
a policy-refused organic input (GH #867). This task verifies from the raw
source files (`Y09D1B.DAT`, `Y09D1C.DAT`) and held GLSS1/GLSS2 documentation
what `Fertilizer` measures (kind, source agencies, units, unit values, and mass
conversion bottlenecks) and quantifies both `#1108` ruling options (Option A:
documented loud class refusal; Option B: cited/assumed nominal inorganic class
share, with and without bag mass conversion) in an unimported read-only audit
module and test suite, with zero edits to builders, configs, or
`transformations.py` (`0` cache hashes moved).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `nitrogen_kg` | `lsms_library/transformations.py:9597` | Computes per-plot `Nitrogen_kg`, attaches `nitrogen_input_match`, optional `nitrogen_assumed_share`, and `nitrogen_partial_plots`, and emits `NutrientCoverageWarning` | `tests/test_867_nitrogen_content.py`, `tests/test_partial_input_plots.py`, `tests/test_gh2449_farm_level_purchase_partial_plots.py` | reuse |
| `_NITROGEN_CONTENT` / `_ASSUMED_NITROGEN_SHARES` | `lsms_library/transformations.py:9065` / `9103` | Product and class N-share map (includes Uganda `'inorganic fertilizer': 0.20` and EHCVM assumed share for `'dap et autres engrais inorganiques'`) | `tests/test_867_nitrogen_content.py` | reuse (read-only) |
| `_ORGANIC_INPUT_PATTERN` / `_FERTILIZER_LABEL_HINTS` / `_normalise_input_label` / `_nitrogen_shares` | `lsms_library/transformations.py:9127` / `9165` / `9169` / `9208` | Exact normalized label matching, organic refusal classification (GH #867), and fertilizer-shaped gap detection | `tests/test_867_nitrogen_content.py` | reuse (read-only) |
| `_partial_plot_record` / `PARTIAL_INPUT_REASONS` | `lsms_library/transformations.py:9433` / `9397` | Classifies every in-scope plot-input line into used, nil (`zero_quantity`, etc.), or omitted (`refused_organic`, `no_share`, `no_unit_factor`, ...) | `tests/test_partial_input_plots.py` | reuse |
| `KNOWN_METRIC` / `_kg_factor_series_with_declared` | `lsms_library/transformations.py:1738` / `6956` | Universal metric/volume mass factors overlaid with `u_kg` declarations; maps `Kg`/`Kilogram`/`Litre` (when `volume_as_mass=True`), omits `Mini Bag`, `Maxi Bag`, `Pounds` (plural), `Ton` | `tests/test_volume_as_mass_kwarg.py`, `tests/test_gh2090_volume_unit_kg_fallback.py` | reuse |
| `GhanaLSS/{1987-88,1988-89}/_/plot_inputs.py` | `lsms_library/countries/GhanaLSS/1987-88/_/plot_inputs.py:1` | Builds `plot_inputs` from `Y09D1A.DAT`–`Y09D3B.DAT` using `agric_crop` and `agric_unit` from `GhanaLSS/_/categorical_mapping.org`, with `plot_id='Farm-level'` and `j='(not crop-specific)'` on Q43–44 | `tests/test_gh1008_ghanalss_null_keys.py`, GH #1119 tests | reuse (read-only, untouched) |
| `u` / `u_kg` global tables | `lsms_library/categorical_mapping/u.org:30` / `48` | Maps `Kilogram -> Kg` on Country API read and seeds global `u_kg = {'Quintal': 100.0}` (GhanaLSS declares no country-level `u_kg` table) | unit conversion tests | reuse (read-only) |
| `_BUILD_TRANSFORMS` / `_closure_parts` / `framework_imports_fingerprint` | `lsms_library/_build_registry.py` | Build-closure dependency tracking for cache hash stability | `tests/test_gh2118_tanzania_refresh_inputs.py` | reuse for zero-coupling proof |
| `_ghanalss_fertilizer_nshare_audit.py` | `lsms_library/_ghanalss_fertilizer_nshare_audit.py` | Unimported read-only diagnostic module for GH #1108 pre-ruling evidence (raw `Y09D1B`/`Y09D1C` inspection, unit/unit-value/mass-route audit, Option A & Option B simulations) | `tests/test_gh1108_ghanalss_fertilizer_nshare.py` | new (read-only, unimported at runtime) |

## §3 Definitions & conventions in force
- **Sanctioned IO & paths:** per `STANDING.md §4` (`Country`, `get_dataframe`, `df_from_orgfile`, `countries_root`; never `pyreadstat`, `pd.read_stata`, or raw `dvc` CLI).
- **`GhanaLSS` `plot_inputs` category labels:** `lsms_library/countries/GhanaLSS/_/CONTENTS.org:5525-5561` and `1987-88/_/plot_inputs.py:39-44` — `input` labels are categories, not chemical products; `Fertilizer` is a superset of corpus product labels; `plot_id='Farm-level'` on every row (GH #1119, `CONTENTS.org:5736-5756`).
- **GLSS1/GLSS2 Section 9 unit codes (`agric_unit`):** `lsms_library/countries/GhanaLSS/_/categorical_mapping.org:1800-1883` — distinct from GLSS3+ `unit_9b`; starred codes (`*1` Pounds, `*2` Kilogram, `*3` Ton, `*4` Mini Bag, `*5` Maxi Bag, `*9` American Tin, `*14` Litre, `*15` Gallon, `*16` Beer Bottle) are standardized units (`GHA_1987_GLSS_Interviewer_EN.pdf` printed p. 57–58 / PDF p. 63–64, which explicitly references a `"mini-bag of 50 kilogram"`).
- **Organic refusal (GH #867) & unproducted inorganic precedents:** `lsms_library/transformations.py:8988-9015` (organic inputs refused a share, counted on `refused_organic_*`, loud in `NutrientCoverageWarning`); `lsms_library/countries/Nigeria/_/CONTENTS.org:3345-3370` & `tests/test_867_nitrogen_content.py:251-287` (`Other Inorganic Fertilizer` and `Other inorganic` refused a share by `@ligon` 2026-10-14 ruling); `lsms_library/transformations.py:8889-8895, 9065-9071` (Uganda `'Inorganic Fertilizer': 0.20` nominal class share); `lsms_library/transformations.py:8974-8987, 9103-9115` (GH #1696 `_ASSUMED_NITROGEN_SHARES` / `attrs['nitrogen_assumed_share']` for EHCVM `'DAP et autres engrais inorganiques'`).

## §4 Invariants & assumptions
- Repo-wide invariants per `STANDING.md §4` (pandas 3.0 safe, sanctioned IO, no `v` baked into parquets).
- **Zero cache-hash movement:** `_ghanalss_fertilizer_nshare_audit.py` MUST NOT be imported by `lsms_library/__init__.py`, `country.py`, `transformations.py`, `_build_registry.py`, or any `GhanaLSS` wave/country script. Zero modifications to any existing `lsms_library/` or country config file.
- **Wave vs Country `u` spelling:** `GhanaLSS/{1987-88,1988-89}/_/plot_inputs.py` writes `agric_unit` code 2 as `'Kilogram'`; `Country('GhanaLSS').plot_inputs()` applies global `u.org` on read and serves `'Kg'`. Both map to `1.0` in `KNOWN_METRIC`.
- **No naive country-wide `u_kg` bag factors:** `u_kg` in `categorical_mapping.org` applies across all tables (`food_acquired`, `crop_production`, `plot_inputs`). For `Fertilizer`, `Maxi Bag` prices identically to `Mini Bag` (~50 kg, not 100 kg), while for crops `Maxi Bag` is ~100 kg.
- **`Ton` and `Pounds` metric-spelling gaps:** `KNOWN_METRIC` carries `'tonne'` and `'pound'` (singular), not `'ton'` or `'pounds'` (plural). On `GhanaLSS` `Fertilizer`, the single `Ton` row (`1987-88`, `Quantity=20`, `Cost=1,000` cedis = `50 cedis/unit`) is priced like 20 kg miscoded as code 3 (`Ton`) instead of code 2 (`Kilogram`); mapping `Ton -> 1,000 kg` blindly would fabricate `20,000 kg` of fertilizer (`4,000 kg N` at `0.20`).
- **Missing-crop drop & zero-quantity nil lines:** `Y09D1B.DAT` (`1987-88`) has `530` raw rows (`1` dropped for missing `FERTCR`: `6 Mini Bag`, `9,600` cedis) -> `529` served; `1988-89` has `562` raw rows (`0` dropped) -> `562` served (`1,091` total), including `2` rows with `Quantity == 0` (`Cost == 400` cedis each, belonging to `1` household with no other fertilizer or manure rows), which `_partial_plot_record` counts under `lines_nil['zero_quantity'] = 2`.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `GhanaLSS` `plot_inputs` frame | reuse `Country('GhanaLSS').plot_inputs()` / wave builders | Canonical served table (`STANDING.md §2`) |
| Raw `Y09D1B.DAT` / `Y09D1C.DAT` reads | reuse `get_dataframe` + `df_from_orgfile` + `countries_root` | Sanctioned IO (`STANDING.md §4`) |
| Nitrogen share resolution, unit conversion & partial-plot record | reuse `transformations.nitrogen_kg` and `_kg_factor_series_with_declared` | Single source of truth for `Nitrogen_kg`, `NutrientCoverageWarning`, and `nitrogen_partial_plots` |
| Pre-ruling unit-value, source-agency, Option A / Option B simulation audit | new (`lsms_library/_ghanalss_fertilizer_nshare_audit.py`) | Diagnostic-only module required by GH #1108; must stay unimported at runtime to keep `0` cache hashes moved |

## §6 Open questions for the human
1. **GH #1108 N-share ruling (Option A vs Option B):** Should `GhanaLSS` `'Fertilizer'` (`1,091` rows, confirmed chemical/inorganic via separate Q14–19 `Manure` module and `56.5%` MoA/FASCOM/VORADEP/GAFA public-agency supply, but with zero chemical grade/product split) receive:
   - **Option A (recommended if no `plot_inputs`-scoped bag mass route is ruled alongside it):** an explicit documented loud class refusal (separating unproducted inorganic class `'Fertilizer'` from both organic `'Manure'` and unmapped typos in `NutrientCoverageWarning` / `attrs`), keeping `nitrogen_kg` empty (`0` rows) rather than serving a `4.4%`-of-spend selected `Kg`-only subset; OR
   - **Option B (nominal inorganic share, e.g. `0.20` recorded on `_ASSUMED_NITROGEN_SHARES` / `attrs['nitrogen_assumed_share']` per GH #1696, or a cited 1987–89 Ghana MoFA import-weighted N share):** paired with a ruling on bag mass conversion below?
2. **Bag mass conversion ruling (blocking Option B utility):** Under current `KNOWN_METRIC` + `u_kg`, only `202/1,091` rows (`18.5%`, `103/706` fertilizer HH-waves, `4.42%` of expenditure) convert to kg, while `Mini Bag` (`728` rows, `88.81%` of spend; documented as `"mini-bag of 50 kilogram"` in the GLSS1 Interviewer's Instruction Manual p. 58 and verified at `48.6` / `42.9 kg` implied by unit values) and `Maxi Bag` (`61` rows, `5.76%` of spend; unit-value-verified at `46.9` / `53.6 kg` — i.e., ~50 kg, NOT 100 kg) account for `94.57%` of fertilizer expenditure. Should `plot_inputs` get a table-scoped `Mini Bag = 50 kg` (and `Maxi Bag = 50 kg`?) declaration, and should `Pounds` (`13` rows) map to `0.453592 kg` while explicitly NOT mapping `Ton` (`1` miscoded `20`-unit / `1,000`-cedi row) to `1,000 kg`?

---
### Phase 3 — verification (fill at task end)
- `lsms_library/_ghanalss_fertilizer_nshare_audit.py` — `OK (anchored on §2, §4, §5)`: unimported read-only diagnostic module reusing `Country`, `get_dataframe`, `df_from_orgfile`, `countries_root`, `transformations.nitrogen_kg`, and `transformations._kg_factor_series_with_declared`; zero builder/config/framework edits and zero build-closure coupling.
- `tests/test_gh1108_ghanalss_fertilizer_nshare.py` — `OK (anchored on §2, §3, §4)`: offline synthetic unit tests for Option A refusal partitioning, Option B nominal-share + partial-plot mass-route disclosure, `Ton` anomaly detection, AST + subprocess + `_BUILD_TRANSFORMS` closure + deterministic 64-hex zero-hash-coupling checks, and `@pytest.mark.requires_s3` held-data assertions on `Country('GhanaLSS').plot_inputs()` and raw `Y09D1B.DAT`/`Y09D1C.DAT`.
