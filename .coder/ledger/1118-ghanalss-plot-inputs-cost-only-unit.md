# Prior-Art Ledger -- GH #1118 GhanaLSS `plot_inputs` Cost-Only & Missing-Unit `u` Audit

**Search tier used:** ripgrep + git floor (no GitNexus index refresh).
**Baseline commit:** `a7a1d18e50acb7244a581c735870822e5d8ee580` (inherits `.coder/ledger/STANDING.md`).

## §1 Task, restated

Produce a pre-ruling contract and empirical audit for the `GhanaLSS` slice of
GH #1118 (*GhanaLSS plot_inputs: settle the unit on cost-only records*) across
the two wired GLSS1/GLSS2 waves (`1987-88` and `1988-89`) and all three API
layers (`Wave` parquet, `Country('GhanaLSS').plot_inputs()`, and
`Feature('plot_inputs')(['GhanaLSS'])`).

This task is strictly diagnostic and read-only: it delivers an unimported
diagnostic module (`lsms_library/_ghanalss_plot_inputs_unit_audit.py`),
synthetic + held-data regression tests, and a policy comparison of Options A,
B, and C for maintainer ruling. It edits zero existing `lsms_library/`
framework or country files, and leaves
`tests/test_1119_ghanalss_plot_inputs.py:70` untouched.

## §2 Existing machinery

| symbol | path | purpose | decision |
|--------|------|---------|----------|
| `plot_inputs.py` (2 waves) | `lsms_library/countries/GhanaLSS/{1987-88,1988-89}/_/plot_inputs.py` | builds `plot_inputs.parquet` from `Y09D1A..Y09D3B.DAT` at `(t, i, plot_id, input, j)` with `u` as a column | read-only; do not edit pre-ruling |
| `agric_crop`, `agric_unit` | `lsms_library/countries/GhanaLSS/_/categorical_mapping.org:1814,1856` | GLSS1/2 32-crop and 22-unit code legends (`1=Pounds .. 22=All`) | reuse via `df_from_orgfile` |
| `Country._finalize_result` | `lsms_library/country.py:6385` | normalizes `u` via `map_index` only when `'u' in df.index.names` (GH #1234); applies `categorical_mapping['u']` (`Kilogram -> Kg`) to columns too | reuse unchanged; audit behavior |
| `local_tools.map_index` | `lsms_library/local_tools.py:5520` | maps `<NA>`, `'nan'`, `pd.NA` -> `U_UNKNOWN` on index level `u` | reuse unchanged |
| `feature._align_to_canonical_levels` | `lsms_library/feature.py:599` | promotes column `u` into the canonical `plot_inputs` index and fills nulls with `data_info.yml`'s `missing_level_sentinels.plot_inputs.u = 'Unknown'` | reuse unchanged; measure alignment |
| `U_UNKNOWN`, `_U_SENTINELS` | `lsms_library/transformations.py` | canonical missing-unit sentinel `'Unknown'` and refusal mask | reuse |
| `seed_kg`, `nitrogen_kg` | `lsms_library/transformations.py:9598,9851` | plot-level seed and nitrogen conversions + G11 partial-plot tallies | reuse unchanged; verify invariance |
| `audit_quantities`, `check_quantities` | `lsms_library/quantity_audit.py` | Site Q plausibility screen on `plot_inputs.Quantity` | reuse unchanged; verify invariance |
| `crop_expenditures.supports` | `lsms_library/crop_expenditures.py` | checks country rule file (`False` for `GhanaLSS`) | reuse unchanged |
| `get_dataframe`, `df_from_orgfile`, `format_id` | `lsms_library/local_tools.py` | sanctioned IO (`STANDING.md` §2/§4) | reuse |
| `Wave._input_hash`, `Country._table_cache_hash`, `_build_registry._BUILD_TRANSFORMS` | `lsms_library/country.py`, `lsms_library/_build_registry.py` | cache invalidation and closure fingerprinting | reuse; test that no build closure reaches the module |

## §3 Definitions & conventions in force

- Inherit `STANDING.md` §§3–4, `CLAUDE.md`, and `lsms_library/data_info.yml`.
- `lsms_library/data_info.yml:76–101` (`u:`): `Unknown` (`U_UNKNOWN`) is the
  canonical missing-unit sentinel when a survey records an amount with no unit;
  consumer rule: `u == 'Unknown'` is not a unit.
- `lsms_library/data_info.yml:295–312,373–462` (`plot_inputs` canonical index
  and `missing_level_sentinels`): canonical index is
  `(t, v, i, plot_id, input, j, u, season, input_obs)` with sentinels
  `plot_id: Farm-level`, `u: Unknown`, `season: unknown_season`,
  `input_obs: unresolved_observation`.
- `lsms_library/countries/GhanaLSS/_/data_scheme.yml:429–461`: declares
  `index: (t, i, plot_id, input, j)` with `u` as an optional `str` column
  (specifically because four crop blocks and six household expenses record
  only spending) and `Cost: float`.
- `lsms_library/countries/GhanaLSS/_/CONTENTS.org` (read first, full Part D
  and GH #1008/#1041/#1119 sections):
  - `lines 5523–5556`: `Transport`, `Containers`, `Storage` are marketing
    costs (~25% of per-crop spend); `Fertilizer` and `Pesticide or Herbicide`
    are categories, not product names; `Cost` is the corpus's first
    input-spend column.
  - `lines 5736–5759` (GH #1119): `plot_id='Farm-level'` throughout; only the
    six household expense categories in `Y09D3B.DAT` (`CRLABOT1..6`) use
    `j='(not crop-specific)'`; 8 raw crop-block lines (4 per wave) have a
    literal dot in the crop field and are omitted by the existing crop filter.
  - `lines 5788–5791`: `Farm-level` is **structural**, not epistemic,
    contrasted with epistemic `u='Unknown'` (GH #842).
  - `lines 5940–5942` (GH #1008 / #1041 food note): `#1041` rule writes
    `U_UNKNOWN` only for a blank code, never laundering decode failures.
  - `tests/test_1119_ghanalss_plot_inputs.py:70`: explicitly pins
    `assert expenses[["Quantity", "u"]].isna().all(axis=None)` on the Q43–44
    `Y09D3B.DAT` household-expense rows.
- Sibling `#1118` ledgers (`.coder/ledger/1118-{ethiopia,malawi,mali,nigeria,tanzania}-*.md`):
  in those countries, retained rows with missing `u` were normalized to
  `U_UNKNOWN` post-collapse under `#1041` (or verified already normalized in
  Malawi via `#1251`/`map_index` because Malawi keys `u` in the index).
  `GhanaLSS` is structurally distinct because `u` is a column, `99.91%` of its
  null `u` rows (`8,755 / 8,763`) are spend-only questions where no quantity
  or unit was ever asked, `0` rows with a decoded crop have a blank or unmapped
  unit code in the three quantity+unit blocks, and `8` rows (`0.09%`) are 1988-89 mixed-unit
  duplicate collapses.

## §4 Empirical findings & invariants

Measured on held `GhanaLSS` L1 sources (`Y09D1A..Y09D3B.DAT`, `1987-88` and
`1988-89`) via sanctioned IO (zero household IDs reported):

- **Total served rows:** `11,282` (`5,196` in `1987-88`, `6,086` in `1988-89`;
  `6,103` pre-collapse in `1988-89` minus `17` extra lines across `16`
  duplicate groups).
- **3-way decomposition of the `8,763` missing-`u` rows (`3,997` + `4,766`):**
  1. **Category 1 (`not_asked_cost_only`) = `8,755` rows** (`3,997` in
     `1987-88`, `4,758` in `1988-89`):
     - `Seed` (`Y09D1A`): `2,018` + `2,353` = `4,371`
     - `Containers` (`Y09D2C`): `1,044` + `1,349` = `2,393`
     - `Transport` (`Y09D2B`): `422` + `450` = `872`
     - `Storage` (`Y09D3A`): `191` + `169` = `360`
     - `Y09D3B` household expenses (6 categories): `322` + `437` = `759`
       (`Equipment rental` `462`, `Animal rental` `167`, `Other production
       expense` `96`, `Fuel and electricity` `21`, `Maintenance and repair`
       `7`, `Irrigation` `6`).
  2. **Category 2 (`unmapped_or_blank_unit_code`) = `0` rows** (`0` in
     `1987-88`, `0` in `1988-89`): among rows with a decoded crop in `Y09D1B`
     (`Fertilizer`: `529` + `562`), `Y09D1C` (`Manure`: `178` + `265`), and
     `Y09D2A` (`Pesticide or Herbicide`: `492` + `513` pre-collapse), every unit
     decodes through `agric_unit`. Over ALL raw rows of the three files, before
     formatting, `0` codes are blank, fractional, non-numeric or absent from the
     table. The defensive mask at `plot_inputs.py:113` fires on `0` rows.
  3. **Category 3 (`mixed_unit_duplicate_collapse`) = `8` rows** (`0` in
     `1987-88`, `8` in `1988-89`, all `Pesticide or Herbicide` in `Y09D2A`):
     two lines for the same `(t, i, plot_id, input, j)` with disagreeing
     non-null units (`Litre`/`Gallon` x2, `American Tin`/`Litre` x3,
     `Gallon`/`Litre` x1, `Gallon`/`Kilogram` x1, `Sheet`/`Litre` x1),
     collapsed with `Cost` summed and `Quantity = NaN`, `u = pd.NA`.
  - **Present non-null `u`:** `2,519` rows (`1,199` + `1,320`), including
    `16` rows carrying `agric_unit` code `22 = 'All'` (`10` in `1987-88`, `6`
    in `1988-89`), a recorded non-container whole-lot code.
- **The served rows are the raw ones, key by key.** The raw rows, collapsed as
  the script does and passed through `id_walk`, match `Country` and `Feature` on
  all `11,282` keys with `0` differences in `u` (after `Kilogram -> Kg` and
  Feature's null -> `Unknown`), `Quantity` and `Cost`. No duplicate group joins a
  labelled line to an unlabelled one, a case the script's `first()` would hide.
- **Lineage is needed.** From the served frame alone a blank code and a
  mixed-unit collapse look the same, so the classifier returns
  `cause_indeterminate` without it and Option A refuses.
- **3-layer `u` divergence (`Wave` vs `Country` vs `Feature`):**
  - `Wave` parquet (`1987-88`, `1988-89`): `u` is a column (`StringDtype`);
    carries `8,763` `<NA>`, `0` `'Unknown'`, and `316` `'Kilogram'` (`152` + `164`).
  - `Country('GhanaLSS').plot_inputs()`: `_finalize_result` runs `map_index`
    only when `'u' in df.index.names`, so column `u` keeps all `8,763` `<NA>`
    and `0` `'Unknown'`; `_apply_categorical_mappings` remaps `316`
    `'Kilogram'` -> `'Kg'`.
  - `Feature('plot_inputs')(['GhanaLSS'])`: `_align_to_canonical_levels`
    promotes column `u` into the index and fills all `8,763` `<NA>` with
    `'Unknown'` (`canonical_alignment['promoted']['GhanaLSS']['u'] == 8763`),
    serving `0` `<NA>`, `8,763` `'Unknown'`, and `316` `'Kg'`.
- **Downstream consumers across Baseline, Option A, Option B, and Feature**
  (`.equals` on frames plus the partial-plot tallies; other `attrs` are not
  compared. `seed_kg` and the default `nitrogen_kg` serve `0` rows here, so
  their equality is no evidence that an option preserves a served value; the
  explicit-content `nitrogen_kg` compares `103` rows):
  - `seed_kg`: identical (`0` rows served; `4,371` seed lines across `2,403`
    `(t, i, plot_id)` farm-level plots omitted under `missing_quantity`,
    `0` under `missing_unit`, because `Quantity` is `NaN` on every `Seed` row).
  - `nitrogen_kg` (default): identical (`0` rows served; `1,091` `Fertilizer`
    unmatched by default + `443` `Manure` refused organic; `896` plots in
    `none`). Even with explicit `nitrogen_content={'fertilizer': 0.20}`:
    identical (`103` plots, `885.900000 kg N`, `202` lines used), because
    `Fertilizer` and `Manure` have `0` missing-`u` rows.
  - Site Q `quantity_audit.audit_quantities(..., column='Quantity')`:
    identical (`0` reports under all options).
  - `crop_expenditures.supports('GhanaLSS')`: `False` (no country rules file).
- **Cache-hash blast radius** (a probe made when this was drafted, not a test):
  - Diagnostic audit module: no build path imports it (tested).
  - Producer-script edit (`1987-88/_/plot_inputs.py` + `1988-89/_/plot_inputs.py`):
    moves `22/22` wave hashes in `1987-88`, `22/22` in `1988-89`, `0/22` in
    each of the five later waves (`44/154` total), `22/22` `GhanaLSS` country
    hashes, and `0` hashes in any other country (verified `0/37` on `Uganda`).
  - Read-time `_finalize_result` edit (Option C read-time path): moves `0`
    hashes corpus-wide (`_finalize_result` is in `_EXCLUDED_CALLABLES`), at
    the cost of keeping wave parquets out of sync with served `Country`/`Feature`
    unless producer scripts are also updated.

## §5 Reuse decision

| component | decision | reason |
|-----------|----------|--------|
| raw DAT & org reading | reuse `get_dataframe`, `df_from_orgfile`, `format_id` | sanctioned IO (`STANDING.md` §2/§4) |
| missing-unit sentinel | reuse `transformations.U_UNKNOWN` | canonical `#1041` spelling |
| Feature promotion simulation | reuse `feature._align_to_canonical_levels` + `country._canonical_index_levels` | exact production assembly logic |
| downstream checks | reuse `transformations.seed_kg`, `transformations.nitrogen_kg`, `quantity_audit.audit_quantities`, `crop_expenditures.supports` | exact consumer contract |
| diagnostic module | new unimported `lsms_library/_ghanalss_plot_inputs_unit_audit.py` | read-only pre-ruling audit |

## §6 Open questions for maintainer ruling

1. **Option A vs Option B on Category 1 (`8,755` spend-only rows where no unit
   was ever asked) and Category 3 (`8` mixed-unit collapsed duplicate rows in
   `1988-89` `Pesticide or Herbicide`):**
   - **Option A** keeps `u = <NA>` on Category 1 (preserving the structural
     distinction between "unit never asked on a spend-only block" and "unit
     missing on a quantity block", and keeping `test_1119_ghanalss_plot_inputs.py:70`
     intact), while serving `u = 'Unknown'` on Category 2 (`0` observed rows,
     defensive) and deciding Category 3 (`8` rows: either `'Unknown'` or `<NA>`).
     Note that under Option A, `Country` and `Feature` still diverge on `8,755`
     Category 1 rows because `Feature` promotes column `u` into the index and
     fills nulls with `'Unknown'` (`missing_level_sentinels`).
   - **Option B** writes `u = 'Unknown'` uniformly across all `8,763` null-`u`
     rows in both wave scripts (aligning `Wave`, `Country`, and `Feature` with
     `promoted['GhanaLSS']['u'] == 0` and matching Ethiopia/Mali/Nigeria/Tanzania
     `#1118`), requiring a targeted update to `test_1119_ghanalss_plot_inputs.py:70`
     (and accepting that `u = 'Unknown'` covers spend-only rows).
   - **Option C** chooses the enforcement layer: read-time `_finalize_result`
     (`0` hashes moved, wave parquets keep `<NA>`) vs producer-script update
     (`44/154` `GhanaLSS` wave hashes + `22/22` `GhanaLSS` country hashes, `0`
     other countries moved).
2. **Ancillary note (out of `#1118` scope):** `16` rows carry `u = 'All'`
   (code `22` in `agric_unit`, a whole-lot non-container marker); `8` raw
   crop-block lines (`4` per wave) with missing crop code remain omitted as
   documented in `GhanaLSS/_/CONTENTS.org:5747–5752`.
