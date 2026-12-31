# Prior-Art Ledger — 792-sample-weight-absence-docs

> Per-task ledger for GH #792 (Part 2: documenting producer-side sample weight
> absence in `GhanaSPS` `2013-14`/`2017-18` and `Tajikistan` `1999`). Inherits
> the repo §0 baseline in `.coder/ledger/STANDING.md`.

**Search tier used:** ripgrep + git floor.

## §1 Task, restated
Part 1 of GH #792 (`e6c87feba`) closed the leaked source file handle in
`lsms_library/_build_registry.py`. Part 2 records the producer-side absence of
household sampling weights in `GhanaSPS` (`2013-14` and `2017-18`) and
`Tajikistan` (`1999`) across `sampling.yml`, `Tajikistan/_/absent_columns.yml`,
`Tajikistan/_/data_scheme.yml`, and `Tajikistan/1999/_/data_info.yml`, and
pins the metadata and served `sample()` NA-weight invariants in
`tests/test_gh792_sample_weight_absence.py`. Unweighted waves must keep
`weight` as `NA` and must never be backfilled with synthetic unit weights
(`1.0`).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `SamplingRecord.from_config` / `sampling_records` / `attach` / `merge_attrs` | `lsms_library/sampling.py:678, 1280, 1419, 1455` | Validates frozen `sampling.yml` schema (`_SELF_VOUCHING` blocks including `served_strata`), loads cached records, attaches to `df.attrs['sampling']` on `Country` and `Feature` | `tests/test_sampling.py` | reuse |
| `absent_columns` / `site_b_absent_columns` / `check_against_scheme` / `report_arrivals` | `lsms_library/absent_columns.py:119, 127, 139, 155` | Loads `_/absent_columns.yml`, validates waves and required (non-optional) columns against `data_scheme.yml`, warns if values arrive, optionally suppresses Site B when `status`/`evidence` supplied | `tests/test_required_column_absent.py`, `tests/test_gh2281_wave_absent_columns_site_b.py` | reuse |
| `Country._serve_absent_required` | `lsms_library/country.py:6915` | Serves required columns missing from a requested wave empty and typed, running `check_against_scheme` and `report_arrivals` | `tests/test_required_column_absent.py` | reuse |
| `Wave._input_hash` / `Country._table_cache_hash` / `cached_file_hash` | `lsms_library/country.py:2531, 7026`, `lsms_library/local_tools.py:4090` | Hashes raw bytes of `data_info.yml` and `data_scheme.yml`; excludes `sampling.yml` and `absent_columns.yml` | `tests/test_sampling.py`, `tests/test_build_transform_hash.py` | reuse |
| `_build_registry._BUILD_TRANSFORMS` / `_closure_parts` | `lsms_library/_build_registry.py` | Tracks build-time callables; `sampling` and `absent_columns` are excluded read-path helpers | `tests/test_null_read_guard.py`, `tests/test_sampling.py` | reuse |

## §3 Definitions & conventions in force
- `sample` schema (`STANDING.md §3`, `lsms_library/data_info.yml`): `weight` is
  the cross-sectional household sampling weight; `panel_weight` is longitudinal
  (`optional: true` in `Tajikistan/_/data_scheme.yml`; required in
  `GhanaSPS/_/data_scheme.yml` where `2009-10` repeats `weight`). Never invent
  unit weights (`1.0`) for waves without distributed weights.
- `GhanaSPS/_/CONTENTS.org` ("Cluster identity IS available > 3. Weights exist
  for wave 1 ONLY, and that is producer-side", lines 369-388): `hhweight3` in
  `2009-10/Data/key_hhld_info.dta` (5,009 HHs; sums to 7.11M raw households;
  normalized to sum 5,009 in `sample()`); waves 2 (`4,774` HHs, `01a_consent.dta`,
  89 `.dta` files; `key_hhinfo_panel.xlsx` rows 17-18 assign weights to Wave 1
  only) and 3 (`5,669` HHs, `00_hh_info.dta`, 100 `.dta` files) have no
  sampling weights.
- `Tajikistan/_/CONTENTS.org` ("TLSS 1999 > Universe vs. what the weights
  represent", lines 151-163; "What `sample().strata` supplies", lines 551-568):
  TLSS 1999 BID (WB catalog 279, section "Weights") states `"Since the sample
  is nationally representative there are no weighting variables."` `SHLDDTA.DTA`
  carries `2,000` households across `125` `pop_pt` PSUs (matching `SPOP_PT.DTA`
  and `CONTENTS.org:88, 571`, excluding the 15-PSU / 400-HH Dangara/Varzob
  oversample), with zero weight or stratum variables across all 16 released
  `.DTA` files. Later waves carry weights: `2003` (`wgt_nat`, 4,160 HHs),
  `2007` (`weight`, 4,860 HHs), `2009` (`Weight`, 1,503 HHs).

## §4 Invariants & assumptions
- `lsms_library/sampling.py:725-755` & `tests/test_sampling.py:2591-2612`:
  `GhanaSPS` (all 3 waves) and `Tajikistan` (all 4 waves) are column-metadata
  records pinned to `design_tag is None`, `not documented`, `panel` absent, and
  `served_strata.source_type == 'derived-from-data'`. Adding any top-level key
  outside `_SELF_VOUCHING` triggers design-triple validation and breaks
  `test_column_metadata_leaves_design_and_panel_distinct`. Weight availability
  prose in `sampling.yml` therefore belongs inside `served_strata.note` and
  header comments.
- `lsms_library/absent_columns.py:139-147` & `tests/test_required_column_absent.py:265`:
  `check_against_scheme` rejects any column not in `_required_scheme_columns`.
  Because `Tajikistan/_/data_scheme.yml` marks `panel_weight` `optional: true`,
  `Tajikistan/_/absent_columns.yml` lists `[weight, strata]` (the two absent
  required columns for `'1999'`) and documents `panel_weight`'s optional status
  in a header comment.
- `lsms_library/local_tools.py:4090` & `lsms_library/country.py:2562, 7113`:
  `cached_file_hash` hashes raw file bytes. Editing `sampling.yml` and
  `absent_columns.yml` moves 0 cache hashes; adding YAML comments to
  `Tajikistan/_/data_scheme.yml` and `Tajikistan/1999/_/data_info.yml` leaves
  parsed YAML dicts and served frames identical while moving Tajikistan's
  raw-byte file hashes (same re-warm rider as commit `9fffefef5`).
- Zero overlap with sibling workers: no edits to `GhanaSPS/_/data_scheme.yml`,
  `GhanaSPS/_/absent_columns.yml`, `GhanaSPS/{2009-10,2017-18}/_/data_info.yml`,
  `Tajikistan/2007/_/*`, or any `CONTENTS.org` in git.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `GhanaSPS` & `Tajikistan` sampling metadata | extend (`served_strata.note` in `sampling.yml`) | Keeps frozen `sampling.py` schema and `test_sampling.py:2607` invariant intact with 0 cache invalidation |
| `Tajikistan` `1999` absent-column declaration | new config (`Tajikistan/_/absent_columns.yml`) reusing `lsms_library.absent_columns` | Declares required `[weight, strata]` absent in `'1999'` following `Albania/_/absent_columns.yml` (Site B stays loud; `panel_weight` is optional) |
| `Tajikistan` `sample:` YAML config comments | extend (`_/data_scheme.yml`, `1999/_/data_info.yml`) | Mirrors `GhanaSPS` config comments without changing parsed YAML dicts or built data |
| Regression suite | new (`tests/test_gh792_sample_weight_absence.py`) | Pins metadata schema, hash invariance of read-path metadata files, and held-data NA-weight contracts |

## §6 Open questions for the human
- None.

---
### Phase 3 — verification (fill at task end)
- `GhanaSPS/_/sampling.yml` — `OK (anchored on §3, §4)`: records `2009-10` weight source (`hhweight3`, 5,009 HHs) and `2013-14`/`2017-18` producer-side weight absence (4,774 / 5,669 HHs, no `1.0` fill) inside `served_strata.note`; passes `test_sampling.py` with 0 GhanaSPS cache hashes moved.
- `Tajikistan/_/absent_columns.yml` — `OK (anchored on §2, §4)`: declares required `[weight, strata]` absent in `'1999'` (125 PSUs, 2,000 HHs, 16 `.DTA` files), excludes optional `panel_weight` per `check_against_scheme`, keeps Site B active, moves 0 cache hashes.
- `Tajikistan/_/sampling.yml` — `OK (anchored on §3, §4)`: records `1999` weight absence (125 PSUs, BID section "Weights", no `1.0` fill) in `'1999'.served_strata.note`; passes `test_sampling.py` and `test_gh2619_eight_surveys.py`.
- `Tajikistan/_/data_scheme.yml` & `Tajikistan/1999/_/data_info.yml` — `OK (anchored on §3, §4)`: comment-only documentation of `1999` weight absence; parsed YAML dicts and served `sample()` values unchanged (raw-byte re-warm rider documented per `9fffefef5`).
- `tests/test_gh792_sample_weight_absence.py` — `OK (anchored on §2, §4, §5)`: pins source-free metadata/schema/hash-invariance checks and module-cached `@pytest.mark.requires_s3` held-data checks on `GhanaSPS`, `Tajikistan`, and `Feature('sample')`.
