# Prior-Art Ledger — #837 follow-through: disclose order dependence, recount after #1497

> Per-task ledger. Inherits `STANDING.md` (§0 baseline) and
> `.coder/ledger/837-landing-review.md` (the 2026-10-14 landing review of this
> issue); cites them rather than re-copying.

**Search tier used:** ripgrep + git floor (no gitnexus in this session).
Line anchors as of development `d72af44fc`.

## §1 Task, restated
The 2026-12-01 ruling on #837 keeps both observed-row selections as served and
audited: Ethiopia waves 2/3/5 keep the GH #871 most-complete observed-row pick
of `cluster_features` where an EA's households carry different GPS fixes, and
Tanzania keeps household-grain `sample.Rural` with the observed-row
`cluster_features` projection onto `(t, v)`. Two follow-throughs remain: (a)
disclose that the pick is input-order dependent where the rows tie on
completeness (16 of 36 mixed-Rural 2019-20 clusters flip on reversed order, per
the 2026-11-25 measurement), and (b) recount the Tanzania figures on
development after #1497 (landed via #1905, `3364ad412`), which re-keys 8
2019-20 household links in `updated_ids`. Docs only; no served value, cache
hash or test expectation may change.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `most_complete_row` | `lsms_library/country.py:11024` | core's one row selector: most non-NA cells, ties on ORIGINAL ORDER | `tests/test_gh871_most_complete_row.py:151` (`test_complementary_rows_tie_and_the_first_one_wins`), `:258` | reuse for the forward/reversed replay; docstring gains the disclosure |
| `_collapse_to_cluster_grain` | `lsms_library/country.py:10955` | Site 2: audit, then `most_complete_row` onto `(t, v)` | `tests/test_grain_collapse_cluster_features.py` | reuse (measured, not edited) |
| `Wave.cluster_features` | `lsms_library/country.py:2739` | drops `i` by projecting through Site 2 | as above | reuse |
| `_audit_index_collapse` | `lsms_library/country.py:10165` | "destroyed" rows = rows dropped from disagreeing groups (NA counts as a value) | `tests/test_gh323_grain_contract.py` | reuse for the rows-lost count |
| `grain_reports` | `lsms_library/country.py:10384` | filed Site-2 reports | as above | not needed (audit called directly) |
| Tanzania 2019-20 `cluster_features` hook | `lsms_library/countries/Tanzania/2019-20/_/mapping.py:94` | frame + found-at-original-location restriction | `tests/test_gh323_tanzania_cluster_key.py` | measured, not edited |
| `keep_cluster_residents` | `lsms_library/countries/Tanzania/_/tanzania.py:290` | geocode residency tiers per `(t, v)` | same | measured; `tanzania.py` is digest-pinned (GH #905), not edited |
| `original_household_fallback` | `lsms_library/countries/Tanzania/_/panel_ids.py:44` | GH #1497: canonical id to the ORIGINAL household | `tests/test_gh1497_tanzania_original_fallback.py` | measured effect only |
| `id_walk` via `_finalize_result` | `lsms_library/country.py:4562`, `:7239` | re-keys `i` after wave aggregation | `tests/test_id_walk.py` | establishes that Site 2 runs on raw `sdd_hhid`, before any `updated_ids` re-key |
| #837 replay drivers | `slurm_logs/release_landing_2026-10-14/cluster837/{probe.py,raw_source.py}` | household-frame conflict counts; Ethiopia raw cover/geovariable 1:1 join | evidence of record | reuse their definitions (same `nunique>1`, `0<count<size`) in the recount |

## §3 Definitions & conventions in force
- GH #871 selection rule (signed @ligon 2026-09-12): `CLAUDE.md:501`;
  `most_complete_row` docstring ("ties break on ORIGINAL ORDER").
- Contested cell = a `(t, v)` whose households carry more than one distinct
  non-missing value of a column (`cluster837/probe.py` `real_conflicts`);
  mixed missing/recorded = `0 < count < size` (`missing_and_value_groups`).
- Rows lost = `_audit_index_collapse(...)["destroyed"]` on the frame with `i`
  dropped (`country.py:10237`), as in Tanzania CONTENTS "Measured effect".
- Tanzania counts of record: `Tanzania/_/CONTENTS.org` "Measured effect" and
  "The residue, honestly" (Rural 264; 2019-20 Region 1 / District 35 / Rural 36,
  197 rows lost); 2026-11-25 issue body (679 inputs, 147 clusters, 36 mixed,
  197 lost, 16 of 36 flip on reversal, minority served in 6 unequal groups).
- Ethiopia counts of record: `Ethiopia/_/CONTENTS.org` "2011-12 cluster
  conflicts are missing GPS versus recorded GPS (#837)" (0/38/72/0/72 distinct;
  34/5/0/0/49 mixed), `cluster837/ethiopia-raw-source.json`.
- `.coder/ledger/323-tanzania-key.md` §6.1: the config does not collapse to
  `(t, v)` itself; household grain must reach the core audit.

## §4 Invariants & assumptions
- Docs only. `_build_registry._norm` strips docstrings and comments
  (`lsms_library/_build_registry.py:451`), so a `country.py` docstring edit
  moves no `build_transforms_fingerprint`. `CONTENTS.org` is in
  `_ORG_HASH_SKIP` (`lsms_library/country.py:1303`) and no build code reads it
  (`tests/test_no_build_input_in_contents_org.py`). `docs/guide/*.md` is not a
  build input. Verified by a before/after fingerprint probe, not assumed.
- `Tanzania/_/tanzania.py` is digest-pinned (`tests/test_gh905_tanzania_signed_sums.py`);
  not touched.
- Survey data: private roots only; aggregate counts may be quoted, no frames
  or parquets committed.
- Expected #1497 effect on Site 2: none. `cluster_features` is collapsed in
  `Wave.cluster_features` on the wave's own `sdd_hhid`, before
  `_finalize_result` applies `id_walk`; `v` and `Rural` come from each
  household's own cover row. To be measured, base `44a92158d` vs `d72af44fc`.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| contested cells, mixed missing | reuse probe.py definitions | same instrument as the counts of record |
| rows lost | reuse `_audit_index_collapse` | it is the served audit |
| forward / reversed pick | reuse `most_complete_row` on `frame` and `frame.iloc[::-1]` | the served selector itself; no reimplementation |
| Ethiopia raw-source counts | reuse `cluster837/raw_source.py` logic | independent of the library path; same as record |
| disclosure | extend existing docs (CONTENTS.org x2, `most_complete_row` docstring, Country guide) | no new mechanism; ruling forbids behaviour change |

## §6 Open questions for the human
- None blocking. The ruling's own figure (16 of 36) is reproduced or corrected
  by measurement below; any change is reported, not adjudicated.

---
### Phase 3 — verification (fill at task end)
- §4 expectation that #1497 cannot reach Site 2: **OK**, measured. Tanzania
  household frames and served `cluster_features` are identical (including row
  order) on `44a92158d` and `d72af44fc` in all six rounds. Every count of
  record reproduces: Rural 78/113/24/36/13 = 264, District 118, Region 3, loss
  2,687; 2019-20 679 / 147 / 36 / 197, 35 resident + 1 fallback, 16 of 36 flip
  on reversal, minority served in 6 unequal groups. `sample()` differs only by
  16 relabelled 2019-20 households.
- Ethiopia counts of record (§3): **OK** on the raw replay (`raw_source.py`
  output equals the 2026-10-14 JSON). The served-path frame differs only in
  GH #1120's added EAs (W5 73 distinct / 50 mixed, loss 1,257/4,988 in 113).
  This is recorded as a recount change, not a contradiction.
- `most_complete_row` docstring (§4): **OK**. Docstring-only;
  `build_transforms_fingerprint` 0 of 28 moved. A no-op logic statement, the
  positive control, moves 28 of 28.
- `Tanzania/_/CONTENTS.org`, `Ethiopia/_/CONTENTS.org`, `docs/guide/country.md`
  (§4): **OK**. Not build inputs: 0 of 50 `Country._table_cache_hash` and 0
  of 275 `Wave._input_hash` values moved.
- Measurement drivers (§5): **OK**, no REINVENTION. They call
  `most_complete_row` and `_audit_index_collapse` themselves and reuse the
  `probe.py` / `raw_source.py` count definitions.
