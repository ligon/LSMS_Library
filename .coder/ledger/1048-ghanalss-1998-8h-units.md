# Prior-Art Ledger — GH #1048 (`GhanaLSS` `1998-99` Section 8H Conflicting Unit-Code Lists)

> Per-task ledger inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`.
> Strictly read-only diagnostic audit and pre-ruling evidence package; zero
> modifications to `lsms_library/countries/GhanaLSS/` or any build-closure file.

**Search tier used:** ripgrep + git (floor). Line anchors verified against HEAD (`ae1792a24`).

---

## §1 Task, restated

Audit the two conflicting printed unit-code lists in the `GhanaLSS` `1998-99`
(GLSS4) Household Questionnaire Section 8H (home production consumed,
`1998-99/Data/SEC8H.DTA`, variable `s8hq9`) — printed p. 8.15 (PDF p. 72,
referenced by crop pages 8.11–8.14, `homagrcd` `1..48`) vs printed p. 8.17
(PDF p. 74, referenced by meat/poultry/fish/eggs/milk/drinks pages 8.16–8.17,
`homagrcd` `60..91`) — against:

1. embedded Stata binary headers/value labels (`SEC8H.DTA` and sibling 8C–8G /
   price / community files),
2. the GLSS4 Data User's Guide (`FILE SEC8H.SSD`, `S8HQ9`), Interviewer's
   Instruction Manual (Part H), and GLSS3 (`1991-92`) / GLSS5 (`2005-06`)
   Section 8H authorities,
3. the currently served `1998-99/_/categorical_mapping.org::s8hq9` →
   `GhanaLSS/_/unit_labels.org::unit_label` → global `categorical_mapping/u.org`
   decode pipeline,
4. item-by-unit counts and farmgate unit values (`s8hq10`) in the raw
   `1998-99/Data/SEC8H.DTA` (not in served `food_acquired`), and
5. in-memory proxies for the effect of remapping conflicting
   codes (`10`, `11`, `17`) across all seven `GhanaLSS` waves on `food_acquired`,
   `food_quantities(units='kgs')`, `food_prices(...)`, and `nutrition` (including
   `GhanaLSS/_/no_kg_factor.yml` interaction).

Deliverables:
- Unimported read-only diagnostic module
  `lsms_library/_ghanalss_1998_8h_units_audit.py`.
- Offline synthetic + `@pytest.mark.requires_s3` held-data test suite
  `tests/test_gh1048_ghanalss_1998_8h_units.py`.
- Proposed `GhanaLSS/_/CONTENTS.org` addition written out-of-tree (zero edits to
  `lsms_library/countries/GhanaLSS/`).

---

## §2 Existing machinery (this task's area)

Inherits `.coder/ledger/STANDING.md §2` (`get_dataframe`, `to_parquet`,
`Country._FOOD_DERIVED`, `Wave._input_hash`, `Country._table_cache_hash`).

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `1998-99/_/food_acquired.py` | `lsms_library/countries/GhanaLSS/1998-99/_/food_acquired.py:48-238` | Decodes `SEC8H.DTA:s8hq9` via wave `categorical_mapping.org::s8hq9`, canonicalises `u` via `GhanaLSS/_/unit_labels.org::unit_label`, derives `8h-farmgate` `Expenditure = Quantity * Price`, maps `j` via `to_country_food_labels` | `tests/test_ghanalss_*.py`, `tests/test_gh1042_missing_unit_spellings.py` | reuse (read-only reference; do NOT edit) |
| `food_kg_factors` | `lsms_library/transformations.py:2827` | Country-wide cross-wave price-ratio kg-factor inference ladder (`survey_kg` → `metric` → `item_unit_tight` → `item_unit` → `unit` → `none`) with `no_kg=` refusal | `tests/test_gh1042_missing_unit_spellings.py`, `tests/test_transformations.py` | reuse in counterfactual simulation |
| `food_quantities_from_acquired` | `lsms_library/transformations.py:5407` | Runtime derivation of `food_quantities(units='kgs')` from `food_acquired`, respecting `no_kg` and emitting `kg_factor_sources` / `kg_factor_declared_none` | `tests/test_gh1042_missing_unit_spellings.py` | not called; its kilograms are approximated |
| `food_prices_from_acquired` | `lsms_library/transformations.py:5560` | Runtime derivation of `food_prices(units='kgvalue'|'kgprice'|'unitvalue'|'unitprice')` | `tests/test_gh1042_missing_unit_spellings.py` | reuse in counterfactual simulation |
| `Country._no_kg_factor_cells` | `lsms_library/country.py:4581` | Loads `GhanaLSS/_/no_kg_factor.yml` (`Egg` count units: `Single, Piece, Ball, Pair, Dozen, Crate`) | `tests/test_gh1042_missing_unit_spellings.py` | reuse in counterfactual simulation |
| `nutrition._quantities` / `nutrition._load_fct` / `nutrition._load_food_codes` | `lsms_library/countries/GhanaLSS/_/nutrition.py:114-215` | Computes household nutrient intake from `food_acquired` dropping `NON_PHYSICAL_UNITS = {'value', 'all', 'none'}` and passing `no_kg` since GH #1072 | `tests/test_ghanalss_nutrition.py` | approximated: the proxy fits the factors before dropping non-physical units, the builder after |
| `local_tools._ensure_dvc_pulled` / `_dvc_cache_path` | `lsms_library/local_tools.py:679`, `891` | Sanctioned L1 DVC blob warming and cache-path resolution for pure-Python binary Stata header inspection | `tests/test_dvc_*.py` | reuse for binary Stata 105 header check |
| `_build_registry._BUILD_TRANSFORMS` / `_closure_parts` / `framework_imports_fingerprint` | `lsms_library/_build_registry.py:70`, `782`, `851` | Build-closure fingerprinting for cache hashes | cache hash tests | reuse for zero-hash-coupling verification |
| `_ghanalss_1998_8h_units_audit.py` | `lsms_library/_ghanalss_1998_8h_units_audit.py` | Read-only GH #1048 diagnostic crosswalk, unit-value discrimination, and cross-wave scenario proxies | `tests/test_gh1048_ghanalss_1998_8h_units.py` | **new** (unimported standalone diagnostic module; parallels `_erhs_1995_sugar_unit_audit.py`, `_senegal_2021_sac_gros_audit.py`) |

---

## §3 Definitions & conventions in force

- **Canonical `u` axis for `GhanaLSS`**: wave `categorical_mapping.org::s8hq9`
  (numeric code → survey unit spelling) → country `GhanaLSS/_/unit_labels.org::unit_label`
  (spelling → `Preferred Label`, including `None` → `Unknown` = `transformations.U_UNKNOWN`
  per GH #1042) → global `categorical_mapping/u.org` (`Kilogram` → `Kg` at API time).
  See `GhanaLSS/_/CONTENTS.org` §"Unit handling" (lines 2116–2205).
- **Section 8H farmgate derivation (`8h-farmgate`)**: `Expenditure = Quantity * Price`
  for `s='produced'` rows carrying both positive `Quantity` and positive `Price`
  (`GhanaLSS/_/CONTENTS.org` lines 1432–1484; `1998-99/_/food_acquired.py` lines 206–226).
- **Item-level `no_kg_factor.yml`**: `GhanaLSS/_/no_kg_factor.yml` declares
  `Egg` on `[Single, Piece, Ball, Pair, Dozen, Crate]` so inferred kg factors are
  refused (`KgFactorSource == 'none'`). `nutrition.py:_quantities()` passes them
  since GH #1072; the audit's `nut_*` figures do not, its `nut_nk_*` figures do.
- **Trap 9 (unique index on `food_acquired`)**: `(t, i, j, u, s, visit)` must remain
  unique after any unit relabel; collisions trigger core additive summation and blank
  `Price` (`CONTENTS.org` lines 2140, 3973).
- **Sanctioned IO & zero household IDs**: per `STANDING.md §4`; no `pyreadstat`,
  no `pd.read_stata`, no `dvc` CLI, no real household IDs in tracked files.

---

## §4 Invariants & assumptions

- All repo-wide invariants in `.coder/ledger/STANDING.md §4`.
- **Zero cache-hash movement**: `lsms_library/_ghanalss_1998_8h_units_audit.py`
  must NEVER be imported by any `lsms_library` production module, `_BUILD_TRANSFORMS`
  transform, or `lsms_library/countries/GhanaLSS/` builder. Verified via AST walk,
  `_build_registry._closure_parts` over all `_BUILD_TRANSFORMS`.
- **Zero mutation of served data or disk caches**: all counterfactual simulations
  copy in-memory `food_acquired` frames and never write parquets or modify
  `lsms_library/countries/GhanaLSS/`.
- **Against `GhanaLSS/_/CONTENTS.org` §"Questionnaire (C4), wave by wave"**, which
  says *"chicken and eggs (page 8.16) were coded on the list that has
  `Single/Whole 11`"*. The page 8.16 header does refer to p. 8.17, but raw
  `SEC8H.DTA` has **0 records** on code `10` or `11` for any p. 8.16–8.17 item, and
  2 on code `17` (Chicken, no positive visit). Those items use, among others, `25`
  (`All`: 2,053 raw records, 2,752 positive visits; Interviewer's Manual p. 48),
  `24` (`Fingers`) and `21` (`Box`, on Fish & Shellfish), which are absent from
  p. 8.17 and in the Data User's Guide list. (`2`, `Kilogram`, is on both.) The
  note already says that neither printed list has `All` and that the data use it.
- **What that does and does not show.** Codes outside p. 8.17's list were used for
  its items. Since codes 10, 11 and 17 have no positive visit there, the file
  cannot show how an enumerator would have meant them.
- **Raw counts are not served counts.** The builder drops missing units and merges
  items that share a label. `rows_moved` (233 `Stick`, 6,839 `Bunch`) is counted
  on served `food_acquired`; per-item visit counts and prices are raw.
- **The scenario kilograms, `kgvalue`/`kgprice` counts and nutrition are proxies**,
  not reconciled with `food_quantities`, `food_prices` or `nutrition`. They cover
  five waves; 1987-88 and 1988-89 have no positive kilograms in them. "No change
  in another wave" is a property of this input: the synthetic test shows a remap
  can move another wave through the pooled factors.

---

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Raw `.dta` reads | reuse (`local_tools.get_dataframe`) | `STANDING.md §5` |
| Binary Stata header/label check | new pure-Python `struct` helper over `_dvc_cache_path` | `get_dataframe` does not expose raw `lbllist` / binary tail byte count; `pyreadstat` / `pd.io.stata` are forbidden |
| Code-list crosswalk (`0..25`) | new | Task-specific documentary + data crosswalk across p. 8.15, p. 8.17, Data User Guide, Sections 8C–8G, `.dta`, and `unit_labels.org` |
| Empirical unit-value discrimination | new | Task-specific per-(code, item, page_group) price & peer comparison on `SEC8H.DTA` |
| Counterfactual `food_quantities` / `food_prices` / `nutrition` impact | reuse `transformations.food_kg_factors` and `Country._no_kg_factor_cells`; `food_prices_from_acquired` for `unitvalue`/`unitprice` only; the rest approximated in the scenario harness | sizes a remap; not the library's derivations |

---

## §6 Open questions for the human

- **Keep the current decode of `s8hq9`?** The Data User's Guide, Sections
  8C1/8C2/8D and GLSS3 all give `10=Tree`, `11=Stick`, `17=Bunch`, `21=Box`,
  `25=All`, as the wave table does. Applying p. 8.17 to its own items moves no
  served row; applying it to all of Section 8H would relabel 6,839 `Bunch` rows
  as `Box` and 233 `Stick` rows as `Single`. Options: (A) keep the decode and
  correct the page 8.16 sentence in `GhanaLSS/_/CONTENTS.org`; (B) first
  reconcile the kilograms by wave, source, item and original code on the served
  tables. What `All` weighs is a separate open question there.

---
### Phase 3 — verification (fill at task end)

- `lsms_library/_ghanalss_1998_8h_units_audit.py` — `OK (anchored on §1, §2, §3, §4, §5)`: unimported standalone read-only diagnostic module using only sanctioned IO (`local_tools.get_dataframe`, `local_tools.df_from_orgfile`, `local_tools._ensure_dvc_pulled`, `local_tools._dvc_cache_path`, `country._categorical_key_column`, `transformations.food_kg_factors`, `transformations.food_prices_from_acquired`, `Country._no_kg_factor_cells`).
- `tests/test_gh1048_ghanalss_1998_8h_units.py` — `OK (anchored on §1, §4)`: offline synthetic unit tests + `@pytest.mark.requires_s3` held-data verification tests pinning Stata 105 headers, raw page-by-unit counts, raw unit-value ratios, scenario proxies and AST/closure isolation.
- `lsms_library/countries/GhanaLSS/*` — `OK (anchored on §4)`: untouched (proposed `CONTENTS.org` addition written out-of-tree).
