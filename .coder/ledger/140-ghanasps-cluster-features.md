# Prior-Art Ledger — GH #140 (`GhanaSPS` `cluster_features` & source-backed `Region`/`District`)

> Per-task ledger inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`.
> Captures the machinery, schema definitions, empirical measurements, and reuse
> decisions for GH `#140` Item 1 (`GhanaSPS` source-backed regional geography).

**Search tier used:** ripgrep + git floor (plus direct sanctioned `get_dataframe` /
`Country` / `Feature` inspection of held `GhanaSPS` microdata).

## §1 Task, restated
Wire source-backed geographic attributes for `GhanaSPS` across its three survey
waves (`2009-10`, `2013-14`, `2017-18`) per GH `#140` Item 1 so that
`cluster_features` is declared at canonical `(t, v)` grain and `market='Region'`
on `food_expenditures`, `food_prices(units='unitvalue')`, and
`household_characteristics` resolves the 10 source-backed Ghanaian regions in
`2009-10` and `2017-18` instead of falling back to one national `'GhanaSPS'`
market with `MarketFallbackWarning`, while honestly preserving `2013-14`'s
documented geography absence without fabricating a national market or inferring
`Region` from `strata`.

## §2 Existing machinery (this task's area)
Beyond `STANDING.md §2`:

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `Wave.cluster_features` / `_collapse_to_cluster_grain` | `lsms_library/country.py:3880`, `16191` | Extracts YAML `cluster_features` and audits/projects household-grain rows onto `(t, v)` via Site 2 (`most_complete_row`) | yes | reuse |
| `Wave.column_mapping` | `lsms_library/country.py:2713` | Maps YAML `idxvars`/`myvars` to `df_data_grabber`; skips `formatting_functions[k]` on single-column string `idxvars`, passes a 1-element Series for list `idxvars` | yes | reuse |
| `Country._add_market_index` | `lsms_library/country.py:5346` | Joins market `m` on household tables preferring HH-level `sample()[column]` on `(i, t)` before falling back to `cluster_features()` on `(t, v)`; degrades missing `cluster_features[column]` to `lookup = None` when `sample()` declares `column`, keeping unlabelled rows as `m = NA` with `NullIndexKeyWarning` | yes | extend |
| `Country._market_lookup` | `lsms_library/country.py:4992` | Builds cached `(t, v) -> m` lookup from `cluster_features` across waves | yes | reuse |
| `Country._valuation_geo` | `lsms_library/country.py:5240` | Reads `(t, v)` `cluster_features` for geographic valuation rungs | yes | reuse |
| `absent_columns` / `site_b_absent_columns` | `lsms_library/absent_columns.py:114`, `122` | Disarms Site B `NullReadWarning`/`NullReadError` for evidenced wave-absent required columns (`status` + `evidence`) without moving cache hashes (GH `#2281` / PR `#2501`) | `tests/test_required_column_absent.py`, `tests/test_gh2281_wave_absent_columns_site_b.py` | reuse |
| `GhanaSPS/2009-10/_/mapping.py` (`v`, `Rural`) | `lsms_library/countries/GhanaSPS/2009-10/_/mapping.py:6`, `23` | Zero-pads `id3` to 3-digit zero-padded EA codes on `sample.v`; normalizes `urbrur` to canonical `'Urban'`/`'Rural'` | `tests/test_sample.py`, `tests/test_sampling.py` | reuse |
| `GhanaSPS/2017-18/_/mapping.py` (`v`) | `lsms_library/countries/GhanaSPS/2017-18/_/mapping.py:5` | Right-slices `FPrimary[-6:-3]` into 3-digit zero-padded baseline EA codes (334 EAs) | `tests/test_sample.py`, `tests/test_sampling.py` | reuse |
| `Malawi` / `Niger` / `Kazakhstan` `sample.Region`/`District` | `lsms_library/countries/{Malawi,Niger,Kazakhstan}/_/data_scheme.yml` | Precedent for declaring household-grain `Region`/`District` directly on `(i, t)` `sample` when panel movers split baseline EAs | yes | reuse pattern |

## §3 Definitions & conventions in force
- **`cluster_features` canonical index & columns**: `lsms_library/data_info.yml:115` (`index: (t, v)`) and `lsms_library/data_info.yml:986-1042`:
  - `Region`: `type: str`, `required: true`.
  - `Rural`: `type: str`, `required: true`, closed spelling vocabulary `{'Rural', 'Urban', 'Informal'}` (NOT boolean; enforced by `diagnostics._check_declared_spellings` at `lsms_library/diagnostics.py:489` and followed by all 35 countries declaring `cluster_features`).
  - `District`: `type: str` (optional at schema level).
- **`sample` canonical grain & optional household geography**: `index: (i, t)`; `lsms_library/data_info.yml:940-985`; `Country._add_market_index` (`lsms_library/country.py:5358-5364`) explicitly prefers household-level `sample()[column]` on `(i, t)` over cluster-level `cluster_features()` on `(t, v)` so tracked panel movers keep their own current region instead of inheriting their origin EA's region.
- **`GhanaSPS` cluster & geography facts** (verified against `GhanaSPS/_/CONTENTS.org` & `GhanaSPS/_/sampling.yml` & held microdata):
  - `2009-10` (`key_hhld_info.dta`, 5,009 HHs, 334 EAs): `id1` (10 region names) and `urbrur` (`'Rural'`/`'Urban'`) are 100% populated and 100% single-valued per `id3` (`max_per_id3 == 1`, `0` split EAs). `id2` carries 115 numeric district codes without names and splits one wave-1 EA (`CONTENTS.org:420-430`).
  - `2013-14` (`01a_consent.dta`, 4,774 HHs, 334 EAs): ships no geography (`CONTENTS.org:45-51, 545-549`; `2013-14/_/data_info.yml:12-16`; `w2_hh_geodata_w3preloads` absent from `Data/`).
  - `2017-18` (`00_hh_info.dta`, 5,669 HHs, 334 baseline EAs `v = FPrimary[-6:-3]`): `region` (10 names, spelling-identical 1:1 with `2009-10` `id1`) and `district` (207 names) are 100% populated **household-level current residence** attributes. Because households moved and split off from baseline EAs, **215 of 334 EAs span 2–6 regions** (`443` of `5,669` HHs live in a different region from their 2009-10 EA; `CONTENTS.org:552-555`, `sampling.yml:37-39`, pinned by `tests/test_sampling.py:2618`) and **301 of 334 EAs span 2–11 districts** (even among `moved=='No' & round=='Main' & FPrimary[-8:-6]==r_code`, 89/334 EAs still span 2–4 districts). `rural-urban.dta` (`00_comm_info.dta`) covers only ~70.5% with `-666` sentinels and is deliberately omitted (`2017-18/_/data_info.yml:9-12`).

## §4 Invariants & assumptions
In addition to `STANDING.md §4`:
- **Never key `cluster_features` on household ID `v = FPrimary` in `2017-18`**: `sample().v` is the 3-digit EA (`FPrimary[-6:-3]`, 334 values), so household-keyed `v = FPrimary` (5,669 values) violates `(t, v)` cluster grain and produces **0 of 117,347** matches in `food_expenditures(market='Region')` on `2017-18`.
- **Never naively collapse `2017-18/Data/00_hh_info.dta` onto 334 EAs via YAML**: without a residency-filtering hook, `_normalize_dataframe_index` (`most_complete_row`) picks the first row per EA in file order, assigning a mover's destination region to **77 of 334 EAs (23.1%)** and mislabelling **1,530 of 5,669 households (27.0%)**, while failing `LSMS_GRAIN_STRICT=1`.
- **Align `2009-10` `cluster_features.v` zero-padding 1:1 with `sample.v`**: `Wave.column_mapping` (`country.py:2790-2798`) skips `mapping.v` on single-column string `idxvars` and passes a 1-element Series for list `idxvars`; an inline `1..99` zero-padding dict in `2009-10/_/data_info.yml` delivers 3-digit zero-padded EA codes matching `sample().v` byte-for-byte without editing `mapping.py`.
- **Preserve the documented 29-HH wave-1 food/key discrepancy**: `S11A.dta` carries 29 households absent from `key_hhld_info.dta` (`CONTENTS.org:557-564`); their `m` in `food_expenditures(market='Region')` stays `NA` (505 expenditure rows), reported via `NullIndexKeyWarning`, never silently filled.
- **No fabricated national market for `2013-14`**: all `2013-14` rows stay `m = NA` under `market='Region'` rather than fabricating `'Ghana'` or `'GhanaSPS'`.
- **Site B hygiene via `absent_columns.yml`**: `sample.Region` in `2013-14` is recorded as `status: asked-not-distributed` with documentary evidence (`w2_hh_geodata_w3preloads`) so `GhanaSPS/sample` incurs zero new `NullReadWarning`s; `sample.District` is `optional: true` (matching `Niger`) because `2009-10` carries numeric `id2` codes rather than unasked data.

## §5 Reuse decision
| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `2009-10` cluster geography (`Region`, `Rural`) | extend (`cluster_features` YAML in `2009-10/_/data_info.yml`) | 100% single-valued within all 334 EAs (`key_hhld_info.dta`); lossless `(t, v)` grain, 0 `GrainCollapseWarning`; reuses `mapping.Rural` |
| `2009-10` & `2017-18` household geography (`Region`, `District`) | extend (`sample` YAML in `2009-10/_/data_info.yml`, `2017-18/_/data_info.yml`) | Preserves exact `(i, t)` household grain for 2017-18 panel movers (215/334 split EAs); reuses `Country._add_market_index` HH-first lookup (Malawi/Niger precedent) |
| `2013-14` absent `sample.Region` suppression | reuse (`GhanaSPS/_/absent_columns.yml`) | Reuses GH `#2281` / PR `#2501` evidenced-absence mechanism without modifying cache hashes |
| `food_expenditures(market='Region')` / `market='District'` / `food_prices(market='Region', units='unitvalue')` | extend (`Country._add_market_index`) | Resolves 10 regions in `2009-10` and `2017-18` and 207 districts in `2017-18`; degrades missing `cluster_features['District']` to `lookup = None` when `sample()` declares `District` (keeping `2009-10`/`2013-14` honestly `m = NA` while still raising `KeyError` on undeclared market columns) |

## §6 Open questions for the human
- If geographic `Region` rungs are also desired for `2017-18` inside `Country._valuation_geo()` (`food_expenditures(valuation='median_price')`), a follow-up PR touching `lsms_library/countries/GhanaSPS/2017-18/_/mapping.py` (outside this task's owned files) can add a Tanzania-style residency-filtering `df_edit` hook (`FPrimary[-8:-6] == r_code`, covering all 334/334 EAs with 0 multi-region EAs and 100% agreement with `2009-10` EA regions) to serve baseline-EA `Region` in `2017-18` `cluster_features` (still omitting `District`, which varies within 89–244 EAs even among non-movers).

---
### Phase 3 — verification (fill at task end)
- `GhanaSPS/_/data_scheme.yml` (`cluster_features`, `sample.Region`, `sample.District`) — OK (anchored on §3, §4, §5): `(t, v)` cluster grain (`Region: str`, `Rural: str`) plus `(i, t)` household geography (`Region: str`, `District: optional str`) match `data_info.yml` and Malawi/Niger precedents.
- `GhanaSPS/_/absent_columns.yml` (`sample`, `2013-14`, `Region`) — OK (anchored on §2, §4): suppresses Site B `NullReadWarning` for evidenced `asked-not-distributed` wave-2 `Region` without moving cache hashes.
- `GhanaSPS/2009-10/_/data_info.yml` (`cluster_features`, `sample.Region`) — OK (anchored on §3, §4): 334 zero-padded EAs matching `sample.v` 1:1, 0 `GrainCollapseWarning`, `Rural` canonical `str`.
- `GhanaSPS/2017-18/_/data_info.yml` (`sample.Region`, `sample.District`) — OK (anchored on §3, §4): serves exact household-level `Region` (10 names, 1:1 with `2009-10`) and `District` (207 names) for all 5,669 households without mislabelling 443 panel movers or breaking `(t, v)` cluster grain.
- `lsms_library/country.py` (`Country._add_market_index`) — OK (anchored on §2, §5): catches `KeyError` from `_market_lookup(column)` when `sample_labels is not None` so all-wave `market='District'` preserves `2017-18` labels and keeps earlier waves `m = NA`, while undeclared `market='NonExistentCol'` still raises `KeyError`; read-path only (no build fingerprint drift).
- `GhanaSPS/_/CONTENTS.org` — OK (anchored on §3, §4): supersedes the 2026-10-14 missing-region audit note and records the `2009-10` `['v', 'Region', 'national']` `median_price` ladder update (`4,968,512.02 -> 4,963,685.83` GHS).
- `tests/test_gh140_ghanasps_cluster_features.py` — OK (anchored on §2–§5): pins schema/config invariants, synthetic `market='Region'` / `market='District'` / `market='NonExistentCol'` behavior (prefixed `'syn_hh_*'`/`'syn_ea_*'` IDs), and held-data `GhanaSPS` verification.
