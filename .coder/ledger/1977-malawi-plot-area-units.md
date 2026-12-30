# Prior-Art Ledger — GH #1977 Malawi `plot_features` Area Units Audit (`Hectare` & `Square Meters`)

> Per-task ledger (git-tracked). Inherits the repo §0 baseline in
> `.coder/ledger/STANDING.md` — cites it, `CLAUDE.md`, `lsms_library/data_info.yml`,
> and `lsms_library/countries/Malawi/_/CONTENTS.org` rather than re-copying them.

**Search tier used:** ripgrep + git (floor). Line anchors as of `7742cbcd4`.

## §1 Task, restated
Pre-ruling measurement and documentation audit (GH #1977, Tier C) of Malawi
`plot_features` self-reported plot areas coded `ag_c04b == 2` (`Hectare`) and
`ag_c04b == 3` (`Square Meters`) against GPS-measured `ag_c04c` (acres) across
all five built IHS/IHPS waves (`2010-11`, `2013-14`, `2016-17`, `2019-20`,
`2024-25` — eight Module C files covering cross-sectional and panel halves).
No served `Country('Malawi').plot_features()` values, derivations, or cache
hashes are modified. Deliverables: an unimported read-only audit module
`lsms_library/_malawi_plot_area_unit_audit.py`, updated documentation in
`lsms_library/countries/Malawi/_/CONTENTS.org`, offline + held-data tests in
`tests/test_gh1977_malawi_plot_area_units.py`, and a narrowed Tier-C maintainer
ruling draft.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `ACRES_TO_HECTARES` | `lsms_library/countries/Malawi/_/malawi.py:1001` | canonical conversion constant (`0.404686`) | `tests/test_gh1967_malawi.py` | reuse |
| `derive_blank_area_unit_acres` / `_plot_area_estimate` | `lsms_library/countries/Malawi/_/malawi.py:1050` / `:1057` | converts `ag_c04a` + `ag_c04b` (1=acres, 2=ha, 3=m²/10000, blank=acres under GH #1967 B) with `<= 1000` ha clamp | `tests/test_gh1967_malawi.py` | reuse (unchanged) |
| `plot_features_for_wave` | `lsms_library/countries/Malawi/_/malawi.py:1073` | builds `(t, i, plot_id)` `plot_features` frame; prefers GPS `ag_c04c` (`<= 2500` ac, including `0`) for `Area` and keeps estimate in `AreaSelfReported` | `tests/test_gh1967_malawi.py`, `tests/test_gh637_malawi_first_sites.py` | reuse (unchanged) |
| `_crop_2024_covers` / `_crop_2024_select` | `lsms_library/countries/Malawi/_/malawi.py` | enforces 2024-25 IHS6 ownership over the 815 shared refreshment interviews (`1,306` Module C panel copy rows omitted) | `tests/test_gh1967_malawi.py`, `tests/test_gh1275_*` | reuse |
| `_plot_hours_sources` / `inputs_blank_area_unit_acres` | `lsms_library/countries/Malawi/_/malawi.py:7501` / `:7539` | re-reads all 8 Module C files at native keys for `derivation_inputs` | `tests/test_gh1967_malawi.py` | reuse pattern (read-only) |
| `get_dataframe` / `format_id` | `lsms_library/local_tools.py` (STANDING.md §2) | sanctioned DVC/local reader and ID formatter | yes | reuse |
| `countries_root` | `lsms_library/paths.py` (STANDING.md §4) | resolves `LSMS_COUNTRIES_ROOT` config tree | yes | reuse |
| `_malawi_ihs5_price_review.py` | `lsms_library/_malawi_ihs5_price_review.py` | precedent for unimported opt-in Malawi diagnostic module (0 cache-hash movement) | `tests/test_gh2634_2635_malawi_ihs5_prices.py` | follow pattern (`new`: `_malawi_plot_area_unit_audit.py`) |

## §3 Definitions & conventions in force
- **Canonical `plot_features` schema**: `Area` (ha, GPS-preferred), `AreaUnit`
  (source unit of `Area`: `'acres'`, `'hectares'`, `'square meters'`),
  `AreaSelfReported` (ha, never GPS-overridden), per `lsms_library/data_info.yml`
  and `lsms_library/countries/Malawi/_/CONTENTS.org:4745-4775` & `:10030-10063`.
- **Blank-unit acre derivation (GH #1967 B & E)**:
  `Malawi::plot_features::blank-area-unit-acres` in
  `lsms_library/countries/Malawi/_/derivations.yml:102-128` and
  `CONTENTS.org:10030-10063`. Recorded codes 2 and 3 keep their labelled
  conversions (`est` ha and `est / 10000` ha) pending GH #1977; a recorded GPS
  zero (`ag_c04c == 0`) is a measurement (`Area = 0.0`, `AreaUnit = 'acres'`),
  not missing.
- **2024-25 refreshment ownership (GH #1275, R24 a)**: IHS6 (`Cross_Sectional`)
  owns the 815 shared refreshment households (`1,306` Module C rows omitted from
  the retained IHPS `Panel` half), per `CONTENTS.org:9647-9695` and
  `lsms_library/countries/Malawi/2024-25/_/plot_features.py:1-12`.
- **Empty Module C stubs (GH #637)**: `468` rows across 2010-11..2019-20 have
  null `plot_id` and no non-null `ag_c04a`/`ag_c04b`/`ag_c04c`; dropped by
  `plot_features_for_wave`, `malawi.py:1272-1290`.
- **Zero-mutation / zero-hash-drift scope (GH #1977)**: Tier-C pre-ruling
  measurement only. Do not alter `malawi.py`, wave `plot_features.py`, or any
  cached/served Malawi table.

## §4 Invariants & assumptions
- All invariants in `STANDING.md §4` apply (sanctioned IO via `get_dataframe`,
  `countries_root()`, pandas 3.0 compliance, no in-tree `.parquet` writes).
- **Zero build-closure impact**: `lsms_library/_malawi_plot_area_unit_audit.py`
  must NOT be imported by `lsms_library/__init__.py`, `country.py`,
  `transformations.py`, `malawi.py`, or any wave script, so `0` Malawi
  `_table_cache_hash`, `Wave._input_hash`, `build_transforms_fingerprint`, or
  `framework_imports_fingerprint` digests move.
- **Raw 8-file vs served 5-wave reconciliation**: always distinguish raw 8-file
  counts (`91,302` non-null `plot_id` rows; `1,179` code 3, `666` code 2) from
  served-owned counts excluding 2024-25 Panel refreshment copies (`89,996` rows;
  `1,163` code 3, `646` code 2), and distinguish `gps == 0` (`6` code-3 rows)
  from blank GPS (`34` served / `35` raw code-3 rows; `109` served / `125` raw
  code-2 rows).
- **Privacy in tests and prose**: never print or assert individual household IDs
  or enumerator IDs in committed tests or `CONTENTS.org`; emit aggregate counts,
  medians, shares, and ranked anonymized summaries only.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| Module C + cover loading | reuse `get_dataframe`, `format_id`, `countries_root`, `_crop_2024_covers` | §0/§2 sanctioned readers and 2024-25 ownership rule |
| Acre-to-hectare conversion & estimate formula | reuse `malawi.ACRES_TO_HECTARES` and `_plot_area_estimate` | §2 exact parity with served `plot_features` |
| Read-only Module C unit/hypothesis/clustering/exposure audit | new (`lsms_library/_malawi_plot_area_unit_audit.py`) | No existing audit tests competing Code 3 physical hypotheses, Code 2 mixture structure, or enumerator/district clustering; kept unimported to preserve 0 cache-hash drift |

## §6 Open questions for the human
- **GH #1977 Tier-C Ruling**: Given the held IHS6 manual (pp. 6–7), the 8-file
  empirical distributions, and enumerator/district clustering:
  1. For **Code 3 (`Square Meters`)** (`1,163` served rows; `34` no-GPS affecting
     `Area`, `max(ag_c04a) = 250`, only `4.6%` within 2× as literal `m²`, only
     `28.5%` within 2× as `est²`, `r = 0.23` log-log): choose between withholding
     to `NA` (recommended) vs serving as labelled vs a derivation.
  2. For **Code 2 (`Hectare`)** (`646` served rows; `109` no-GPS affecting `Area`,
     size-stratified mixture where `68.2%` of `gps >= 2.5 ac` plots are accurate
     true hectares while `< 2.5 ac` plots skew toward miskeyed acres): choose
     between serving as labelled with documentation/flag (recommended) vs
     withholding to `NA` vs a size/enumerator-conditioned rule.

---
### Phase 3 — verification (filled at task end)
- `lsms_library/_malawi_plot_area_unit_audit.py:classify_module_c_units` — OK (anchored on §2/§3): reuses `malawi._plot_area_estimate`, `ACRES_TO_HECTARES`, `2500` ac GPS clamp, and `gps == 0` measurement semantics; exact parity with served 5-wave `plot_features` (`89,996` rows, `89,836` `Area`, `89,781` `AreaSelfReported`, sums `35,201.7301` ha and `32,524.7545` ha).
- `lsms_library/_malawi_plot_area_unit_audit.py:load_malawi_module_c` — OK (anchored on §2/§4): reuses `get_dataframe`, `format_id`, `countries_root`, and `malawi._crop_2024_covers` (`1,306` 2024-25 refresh copies flagged).
- `lsms_library/_malawi_plot_area_unit_audit.py` (module isolation) — OK (anchored on §4): AST-verified zero imports anywhere under `lsms_library/`; `0` Malawi `_table_cache_hash` / `Wave._input_hash` / `build_transforms_fingerprint` / `framework_imports_fingerprint` digests moved.
- `lsms_library/countries/Malawi/_/CONTENTS.org` — OK (anchored on §3/§4): documents held PDF citations (exact pages & MD5s), raw 8-file vs served 5-wave counts, Code 3 hypothesis tests, Code 2 size-stratified mixture, anonymized enumerator/district clustering, and downstream `AreaSelfReported`/`Area`/`yield_kg` exposure; no household or enumerator IDs emitted.
- `tests/test_gh1977_malawi_plot_area_units.py` — OK (anchored on §4): offline synthetic suite + zero-hash-drift test + `@pytest.mark.requires_s3` held-data verification; zero undeclared `pytest.skip(...)`.
