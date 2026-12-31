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
4. empirical item-by-unit counts and farmgate unit values (`s8hq10`) on held
   `1998-99/Data/SEC8H.DTA` and served `food_acquired` (`s='produced'`), and
5. in-memory counterfactual before/after simulations of remapping conflicting
   codes (`10`, `11`, `17`) across all seven `GhanaLSS` waves on `food_acquired`,
   `food_quantities(units='kgs')`, `food_prices(...)`, and `nutrition` (including
   `GhanaLSS/_/no_kg_factor.yml` interaction), with zero disk/cache mutation and
   zero `_BUILD_TRANSFORMS` closure coupling.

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
| `food_quantities_from_acquired` | `lsms_library/transformations.py:5407` | Runtime derivation of `food_quantities(units='kgs')` from `food_acquired`, respecting `no_kg` and emitting `kg_factor_sources` / `kg_factor_declared_none` | `tests/test_gh1042_missing_unit_spellings.py` | reuse in counterfactual simulation |
| `food_prices_from_acquired` | `lsms_library/transformations.py:5560` | Runtime derivation of `food_prices(units='kgvalue'|'kgprice'|'unitvalue'|'unitprice')` | `tests/test_gh1042_missing_unit_spellings.py` | reuse in counterfactual simulation |
| `Country._no_kg_factor_cells` | `lsms_library/country.py:4581` | Loads `GhanaLSS/_/no_kg_factor.yml` (`Egg` count units: `Single, Piece, Ball, Pair, Dozen, Crate`) | `tests/test_gh1042_missing_unit_spellings.py` | reuse in counterfactual simulation |
| `nutrition._quantities` / `nutrition._load_fct` / `nutrition._load_food_codes` | `lsms_library/countries/GhanaLSS/_/nutrition.py:114-215` | Computes household nutrient intake from `food_acquired` dropping `NON_PHYSICAL_UNITS = {'value', 'all', 'none'}` (note: currently calls `food_quantities_from_acquired` without `no_kg`) | `tests/test_ghanalss_nutrition.py` | reuse logic in-memory (no parquet writes) |
| `local_tools._ensure_dvc_pulled` / `_dvc_cache_path` | `lsms_library/local_tools.py:679`, `891` | Sanctioned L1 DVC blob warming and cache-path resolution for pure-Python binary Stata header inspection | `tests/test_dvc_*.py` | reuse for binary Stata 105 header check |
| `_build_registry._BUILD_TRANSFORMS` / `_closure_parts` / `framework_imports_fingerprint` | `lsms_library/_build_registry.py:70`, `782`, `851` | Build-closure fingerprinting for cache hashes | cache hash tests | reuse for zero-hash-coupling verification |
| `_ghanalss_1998_8h_units_audit.py` | `lsms_library/_ghanalss_1998_8h_units_audit.py` | Read-only GH #1048 diagnostic crosswalk, unit-value discrimination, and cross-wave counterfactual simulator | `tests/test_gh1048_ghanalss_1998_8h_units.py` | **new** (unimported standalone diagnostic module; parallels `_erhs_1995_sugar_unit_audit.py`, `_senegal_2021_sac_gros_audit.py`) |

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
  refused (`KgFactorSource == 'none'`). `nutrition.py:_quantities()` currently omits
  `no_kg` (`CONTENTS.org` lines 2445–2492).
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
  `_build_registry._closure_parts` over all `_BUILD_TRANSFORMS`, and
  `Country._table_cache_hash` / `Wave._input_hash` determinism checks.
- **Zero mutation of served data or disk caches**: all counterfactual simulations
  copy in-memory `food_acquired` frames and never write parquets or modify
  `lsms_library/countries/GhanaLSS/`.
- **Empirical contradiction with `CONTENTS.org` line 2232**: `CONTENTS.org` states
  *"chicken and eggs (page 8.16) were coded on the list that has `Single/Whole 11`"*.
  While p. 8.16's Q9 header literally references p. 8.17 (`Crate 10, Single/Whole 11,
  Box 17`), held `1998-99/Data/SEC8H.DTA` has **0 raw records** on code `10` or
  code `11` for any p. 8.16–8.17 item (`homagrcd >= 60`), and **0 served rows**
  on code `17` for `homagrcd >= 60` (only 2 zero-visit Chicken records). Instead,
  p. 8.16–8.17 items use codes `25` (`All`: 2,053 raw / 2,752 served rows, per
  Interviewer's Manual p. 48), `2` (`Kilogram`), `24` (`Fingers`), and `21` (`Box`
  on Fish & Shellfish) — codes absent from p. 8.17 and drawn from the 00..25 Data
  User's Guide / GLSS3 list.

---

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Raw `.dta` reads | reuse (`local_tools.get_dataframe`) | `STANDING.md §5` |
| Binary Stata header/label check | new pure-Python `struct` helper over `_dvc_cache_path` | `get_dataframe` does not expose raw `lbllist` / binary tail byte count; `pyreadstat` / `pd.io.stata` are forbidden |
| Code-list crosswalk (`0..25`) | new | Task-specific documentary + data crosswalk across p. 8.15, p. 8.17, Data User Guide, Sections 8C–8G, `.dta`, and `unit_labels.org` |
| Empirical unit-value discrimination | new | Task-specific per-(code, item, page_group) price & peer comparison on `SEC8H.DTA` |
| Counterfactual `food_quantities` / `food_prices` / `nutrition` impact | reuse (`transformations.food_kg_factors`, `food_quantities_from_acquired`, `food_prices_from_acquired`, `Country._no_kg_factor_cells`) + thin in-memory scenario harness | `STANDING.md §5`; exact library derivations without disk writes |

---

## §6 Open questions for the human

- **Ruling needed on GH #1048**: Empirical `.dta` + documentary evidence
  overwhelmingly supports the currently served Data User's Guide / GLSS3 00..25
  unit list (`10=Tree, 11=Stick, 17=Bunch, 21=Box, 25=All`), and applying p. 8.17
  only to p. 8.16–8.17 items moves **0 served rows** (whereas applying p. 8.17 to
  all of Section 8H corrupts 6,839 `Bunch` rows into `Box` and 233 `Stick` rows
  into `Single`). Confirm closure/no-code-change ruling for `1998-99/_/categorical_mapping.org::s8hq9`
  and approve updating `GhanaLSS/_/CONTENTS.org` (correcting the line 2232
  p. 8.16 statement and recording the Interviewer Manual p. 48 `ALL` instruction
  and Data User Guide 00..25 reconciliation).

---
### Phase 3 — verification (fill at task end)

- `lsms_library/_ghanalss_1998_8h_units_audit.py` — `OK (anchored on §1, §2, §3, §4, §5)`: unimported standalone read-only diagnostic module using only sanctioned IO (`local_tools.get_dataframe`, `local_tools.df_from_orgfile`, `local_tools._ensure_dvc_pulled`, `local_tools._dvc_cache_path`, `country._categorical_key_column`, `transformations.food_kg_factors`, `transformations.food_prices_from_acquired`, `Country._no_kg_factor_cells`); zero mutations, zero household identifiers, zero `_BUILD_TRANSFORMS` closure coupling.
- `tests/test_gh1048_ghanalss_1998_8h_units.py` — `OK (anchored on §1, §4)`: offline synthetic unit tests + `@pytest.mark.requires_s3` held-data verification tests pinning Stata 105 headers, page-by-unit counts, unit-value ratios, cross-wave counterfactual deltas, AST/closure isolation, and deterministic 64-hex cache-hash stability (no hardcoded 64-hex literals, no undeclared skips).
- `lsms_library/countries/GhanaLSS/*` — `OK (anchored on §4)`: untouched (`0` cache hashes moved; proposed `CONTENTS.org` addition written out-of-tree for conflict-free merge).
