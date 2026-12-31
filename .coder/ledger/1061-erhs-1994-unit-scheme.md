# Prior-Art Ledger — GH #1061 (`EthiopiaRHS` 1994a Round-1 Unit Codes & 1994b/1995 High Unit Codes)

> Per-task ledger (copy of `TEMPLATE.md`). Living, git-tracked snapshot of the
> machinery, definitions, and conventions that bear on THIS task. Inherits the
> repo §0 baseline in `STANDING.md` — cites `STANDING.md`, `CLAUDE.md`, and
> `EthiopiaRHS/_/CONTENTS.org` rather than re-copying.

**Search tier used:** ripgrep + git floor (no gitnexus index rebuild needed).

## §1 Task, restated
Read-only audit and sensitivity exercise for GH `#1061` on
`EthiopiaRHS` `food_acquired` (`1994a`, `1994b`, `1995`, `1997`):
1. Reconcile every unit code in `1994a/Data/food1.dta` (`q36_2b`, `q36_3b`,
   `q36_4b`) against `food1.dta`'s own embedded Stata value labels, IFPRI's
   `Codeunit1unit1234.SPS` crosswalk, `1997/Data/food4.dta`'s value labels,
   printed questionnaire unit cards (`ERHS_hhquestionnaire_{1994a,1995,1997}.pdf`),
   and `EthiopiaRHS/_/categorical_mapping.org` (`harmonize_unit`).
2. Compare codes to see how far `1994b` (`food2.dta`) and `1995`
   (`food3.dta`) codes `40+` agree with the `1997` (`unit1234`) scheme or
   Round-1's, and supply a reusable row-by-row raw-vs-processed checker
   for when `_dataverse_archive` raw Part-3 modules (`r1p3*`/`r2p3*`/`r3p3*`)
   are available.
3. Overlay other labels on the 1994a codes (without mutating any config, country
   hook, or cache hash in git) and measure how far they move `food_acquired`, `food_kg_factors`,
   `food_quantities(units='kgs')`, and `food_prices(units='kgvalue')`,
   including cross-wave factor spillovers onto `1994b`/`1995`/`1997`.

Zero-mutation contract: `EthiopiaRHS/_/categorical_mapping.org` and
`EthiopiaRHS/_/ethiopiarhs.py` are not edited (`0` cache hashes moved).
`EthiopiaRHS/_/CONTENTS.org` carries a dated note.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `ethiopiarhs.food_acquired` | `lsms_library/countries/EthiopiaRHS/_/ethiopiarhs.py:165` | Melts `q36_2a/b/c`, `3a/b`, `4a/b` triplets to `(i, j, u, s)`, applies `format_id` on `u`, maps missing `u` to `U_UNKNOWN`, drops double-punches via `_drop_double_punched` | `tests/test_ethiopiarhs_units_1044.py`, `tests/test_ethiopiarhs_double_punch.py` | reuse |
| `ethiopiarhs.i` | `lsms_library/countries/EthiopiaRHS/_/ethiopiarhs.py:72` | Composite `(q1c, hh)` household-id formatter | `tests/test_ethiopiarhs_units_1044.py` | reuse |
| `missing_codes.read_value_labels` | `lsms_library/missing_codes.py:252` | Reads Stata/SPSS `{variable: {code: label}}` dictionaries metadata-only, supporting `fmt='.dta'` for content-addressed L1 blobs | `tests/test_missing_codes.py` | reuse |
| `local_tools.get_dataframe` | `lsms_library/local_tools.py:805` | Sanctioned data reader (per `STANDING.md §4`) | yes | reuse |
| `local_tools.df_from_orgfile` | `lsms_library/local_tools.py` | Parses `#+NAME:` org tables (`harmonize_unit`, `harmonize_food`) | `tests/test_ethiopiarhs_units_1044.py` | reuse |
| `local_tools._dvc_cache_path` | `lsms_library/local_tools.py` | Resolves DVC sidecars (`.SPS`, `.dta`) to L1 cache blobs without invoking DVC CLI | `tests/test_gh1032_readonly_dvc_runtime.py` | reuse |
| `transformations.food_kg_factors` | `lsms_library/transformations.py` | Infers per-row `kg_per_unit` and `KgFactorSource` ladder (`metric`, `item_unit_tight`, `item_unit`, `unit`, `none`), applying GH `#2457` catch-all unit exclusions (`31`, `95` in ERHS) | `tests/test_ethiopiarhs_units_1044.py` | reuse |
| `transformations.food_quantities_from_acquired` | `lsms_library/transformations.py` | Derives `food_quantities(units='kgs')` from `food_acquired` (`Country._FOOD_DERIVED`) | yes | reuse |
| `transformations.food_prices_from_acquired` | `lsms_library/transformations.py` | Derives `food_prices(units='kgvalue')` from `food_acquired` (`Country._FOOD_DERIVED`) | yes | reuse |
| `_erhs_1994_unit_scheme_audit` | `lsms_library/_erhs_1994_unit_scheme_audit.py` | Standalone read-only audit module (unimported by runtime builders) | `tests/test_gh1061_erhs_1994_unit_scheme.py` | new |

## §3 Definitions & conventions in force
- **Canonical `food_acquired` grain & additive collapse**: `(i, t, v, j, u, s)`
  with `Quantity` and `Expenditure` summed across repeat measurements after
  `_drop_double_punched` removes byte-identical duplicates (`EthiopiaRHS/_/CONTENTS.org`
  "food_acquired grain: repeat lines, double-punches (GH #323)"; `ethiopiarhs.py:100-140`).
- **Unit axis `u` & missing/catch-all rules**:
  - `harmonize_unit` (`EthiopiaRHS/_/categorical_mapping.org:391-505`) uses a
    single `Code` column shared across `1994a`/`1994b`/`1995`/`1997`, with codes
    `40-103` following `1997`'s `food4.dta` value labels.
  - Code `30` maps to `Value` (GH `#770`), missing units map to `U_UNKNOWN`
    (`'Unknown'`, GH `#1041`/`#1044`), unlisted codes (`31, 37, 83, 95`) pass
    through as integer strings via `format_id` (GH `#1044`).
  - Codes `31` (`1994a`/`1994b`/`1995`) and `95` (`1994b`/`1995`/`1997`) are
    excluded from kg-factor inference and median-price valuation under GH
    `#2457` (`transformations._food_unit_catch_all_mask`).
  - `1989` uses its own unlabelled quintal-first scheme and does NOT pass
    through `harmonize_unit` (`CONTENTS.org` GH `#1044`).
- **Known GH `#1061` residual in `CONTENTS.org`** (`lsms_library/countries/EthiopiaRHS/_/CONTENTS.org:1694-1710`):
  records the 7 labelled `1994a` collisions (`40, 76, 80, 81, 82, 85, 86` ->
  `238` measured rows) and previously stated that for `1994b`/`1995`, "which
  scheme they follow is not stated anywhere held". `ERHS_hhquestionnaire_1995.pdf`
  (pp. 62, 64, 66, 68) prints 1997's codes 40-64 and 95, so for 1995 those codes
  are documented; it names no code from 65 to 94 or above 95. For 1994b the form
  was not read (not in the local cache), and the evidence is the comparison with
  1997 on selected codes.

## §4 Invariants & assumptions
- **All `STANDING.md §4` invariants apply**: sanctioned IO (`get_dataframe`,
  `df_from_orgfile`, `read_value_labels`), `countries_root()` path resolution,
  no DVC CLI calls, no `to_parquet` writes, pandas 3.0 safe.
- **Zero-mutation / zero-hash-coupling invariant**: `_erhs_1994_unit_scheme_audit.py`
  must NEVER be imported by `lsms_library/__init__.py`, `country.py`,
  `transformations.py`, `ethiopiarhs.py`, or any wave `mapping.py`, so
  `Country('EthiopiaRHS')._table_cache_hash(...)`, `Wave._input_hash(...)`, and
  `build_transforms_fingerprint(...)` move by zero digests.
- **Code `28` vs code `86` (`Gembo`) separation**: in current `harmonize_unit`,
  both code `28` (`Gembo`, 13 rows in `1994a`) and code `86` (`TCHIBIT`, 7 rows
  in `1994a`) map to `'Gembo'`. Counterfactual simulation MUST rebuild `1994a`
  from raw `food1.dta` rather than relabelling built `food_acquired`, or code
  `28` rows would be wrongly moved to `'Tchibit'`.
- **Two `1994a` code `82` repeat-line collapses**: `food1.dta` has `149`
  measured (post-dedup) rows with code `82` (`WEKET`, giving `238` total across
  the 7 codes), of which 2 repeat-line pairs share `(i, j, u, s)` with
  different measurements and sum during `Country.food_acquired` collapse to
  `147` served rows (`236` total post-collapse).
- **Offline L1 wave scope**: the five food waves (`1989`, `1994a`, `1994b`,
  `1995`, `1997`) are assembled from per-wave `c[w].food_acquired()` +
  `c[w].sample()` so `1999`/`2004`/`2009` (no food module; not needed) are
  never touched.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| Raw `food1..4.dta` reads | reuse `get_dataframe` | `STANDING.md §4` sanctioned reader |
| Embedded `.dta` value labels | reuse `missing_codes.read_value_labels` | Already handles Stata releases + L1 blobs (`fmt='.dta'`) |
| `harmonize_unit` / `harmonize_food` parsing | reuse `local_tools.df_from_orgfile` | Canonical org-table parser |
| `1994a` melt & double-punch drop | reuse `ethiopiarhs.food_acquired` & `ethiopiarhs.i` | Guarantees byte-for-byte parity with built `1994a` wave |
| Downstream kg factors, quantities, prices | reuse `transformations.food_kg_factors`, `food_quantities_from_acquired`, `food_prices_from_acquired` | Exact runtime derivation pipeline (`STANDING.md §2`) |
| `.SPS` RECODE parser, collision sweep, raw-vs-processed verifier, cross-wave code comparison | new (`_erhs_1994_unit_scheme_audit.py`) | Task-specific; not present elsewhere |

## §6 Open questions for the human
0. **How a decode would be wired.** A `1994a` column in `harmonize_unit` has no effect
   alone: the three unit selectors in `1994a/_/data_info.yml` (`q36_2b`, `q36_3b`,
   `q36_4b`) name `Code`. They would have to name the new column, which would have
   to carry every code, `0` and `30` included. The exercise here overlays the
   changed codes on the full map, so it is not a test of that wiring.
1. **Canonical pooling vs literal `food1.dta` spellings for the 7 labelled `1994a` codes**:
   - Mapping `82 -> Woket`, `40 -> Minilik`, `81 -> Kettle/Jebena/Pot`, `85 -> Sale`
     (plus new labels `76 -> Sifet`, `86 -> Tchibit`, `80 -> Folle`) pools `1994a`
     with `1994b`/`1995`/`1997`'s units of the same name and moves `+32` rows
     from `unit`-fallback to `item_unit` relative to keeping separate spellings
     (`Weket`, `Menelik`, `Jebena`). Recommend canonical pooling.
2. **Additional `54` unlabelled SPS-recoded colliding rows in `1994a`**:
   - Beyond the 7 labelled collisions (`238` rows), `Codeunit1unit1234.SPS` also
     recodes 7 unlabelled `1994a` codes that currently collide with 1997 names:
     most notably code `73` (`33` rows, 33/33 in PA14, 31 Tea at 0.10 ETB ->
     SPS `80` `Gebete/Buchu`, currently served as `Baldi`!) and code `75` (`5`
     rows, 4 Tella -> SPS `67` `Bere'lei`, currently served as `Kelemeshash`),
     plus `74` (7 Kocho in PA14 -> SPS `107`, currently `Jerry can`), `67` (3
     grains -> SPS `105`, currently `Bere'lei`), `69` (3 veg -> SPS `101`,
     currently `Bilkat`), `72` (2 Tea -> SPS `106`, currently `Sifir`), and
     `41` (1 Coffee -> SPS `100`, currently `Small ma`). Maintainer call on
     whether to fix only the 7 labelled codes or also `73`/`75` and unmap
     `41/67/69/72/74` when editing `harmonize_unit`.
3. **Printed questionnaire vs `food4.dta` value-label swap on `42`/`43` (`Dirib`/`Sahin`)**:
   - Both `ERHS_hhquestionnaire_1995.pdf` (pp. 62, 64, 66, 68) and
     `ERHS_hhquestionnaire_1997.pdf` (pp. 79, 82, 86) print `42 = DIRIB` and
     `43 = SAHIN/LOTERY`, and `Codeunit1unit1234.SPS` sends Round-1 `39`
     (`SAHEN`, PA5) to `43` (PA5 in `1994b`/`1995`/`1997`), whereas `food4.dta`
     and `harmonize_unit` label `42 = Sahin` and `43 = Dirib`. Separate
     follow-up decision; flagged here, not changed.

---
### Phase 3 — verification
- `lsms_library/_erhs_1994_unit_scheme_audit.py` — `OK (anchored on §2, §4, §5)`:
  reuses `get_dataframe`, `df_from_orgfile`, `read_value_labels`,
  `ethiopiarhs.food_acquired`, `ethiopiarhs.i`, `food_kg_factors`,
  `food_quantities_from_acquired`, and `food_prices_from_acquired`; no
  runtime imports it (AST scan). `parse_sps_recode` refuses anything but a single
  integer RECODE; `compare_raw_vs_processed_units` has never been run on the raw
  archive, which is not held, and returns `indeterminate` when nothing is
  comparable. The parity check compares two frames put through the same assembly;
  it does not test `Country.food_acquired()`.
- `tests/test_gh1061_erhs_1994_unit_scheme.py` — `OK (anchored on §3, §4)`:
  offline synthetic unit tests + `@pytest.mark.requires_s3` held-data checks
  pinning `238` raw/deduped (`236` collapsed) rows, the `1994b`/`1995` comparison
  and the sensitivity figures.
