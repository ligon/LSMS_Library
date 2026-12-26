# Prior-Art Ledger — sweep/agw-small-20261222 (GH #2277, #2238, #2284, #2241)

**Search tier used:** ripgrep + git floor (GitNexus not available here).

## §1 Task, restated
Four documentation-grade items from AgWelfare.  No served value may change.
#2277: `transformations.farm_size` docstring on units.  #2238: the source of
two label warnings on Uganda.  #2284: calendar year of the long and short
rains in Tanzania, by round and sample.  #2241: the Ethiopia mapping notes on
how the cluster fix is chosen, and where large cross-wave changes come from.

## §2 Existing machinery (this task's area)

| symbol | path | what it does | tested? | reuse / extend / new |
|--------|------|--------------|---------|----------------------|
| `farm_size` | `lsms_library/transformations.py` | sums a numeric area column by `(t, i)` | `tests/test_863_transforms.py` | docstring only; units test added |
| `most_complete_row`, `_collapse_to_cluster_grain` | `lsms_library/country.py` | serve one observed household row per `(t, v)` | `tests/test_grain_collapse.py` | used unchanged by the diagnostic |
| `id_walk(state='raw')` | `lsms_library/local_tools.py` | canonical ids, to link households across waves | `tests/test_id_walk.py` | reuse |
| round table | `examples/tanzania_nps/fields.md` | season years, R1-R4 | no | agrees; CONTENTS table extends it |

## §3 Definitions & conventions in force
- `Area` is hectares, `AreaUnit` the original unit: `lsms_library/data_info.yml`.
- Core selects an observed row and never averages: CLAUDE.md, "Grain Collapse" (GH #871).
- Season comes from the questionnaire section, never label text: Tanzania `CONTENTS.org`, GH #2097 / #2107.
- The served Ethiopia fix is one household's coordinate, kept as ruled: Ethiopia `CONTENTS.org`, GH #837.

## §4 Invariants & assumptions
- A comment in a wave `data_info.yml` is a build input (`Wave._input_hash`); `CONTENTS.org` is not.
- `transformations.py` is folded into Ethiopia, GhanaLSS and Uganda through `framework_imports_fingerprint`, with docstrings and comments normalised out.
- No coordinate and no household id is recorded here; counts only.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| farm size total | reuse | the code was right, the docstring was not |
| season year | document | the year is a household answer in the source; serving it is a new column (§6) |
| within-cluster agreement | document | a new served field is a maintainer decision (§6) |

## §6 Open questions for the human

**Q1 (#2284). Serve the short-rains year?**  A household's answer decides it,
so a table in CONTENTS cannot date a row.
- (a) Leave it documented; users join the raw filter member themselves.  No cost.
- (b) An optional column on the seasonal tables (`crop_production`, `plot_features`), e.g. `SeasonYear`: the form's year for long rains, the recorded code for short rains, NA where the household's own answers conflict or are missing, NA for `annual` rows.  A second column would name the source.  Cost: Tanzania build scripts and scheme change, so Tanzania rebuilds; the new column names need a ruling.  The size of the rebuild was not measured.
- (c) One household-level table `(t, i)` with the year and its source.  Joins once, but adds a table.
- Recommendation (revised after review F2): (b), but not for every round.  The long-rains year can be served in all seven samples.  The short-rains year:

| sample | recorded code | evidence | proposal |
|--------|---------------|----------|----------|
| 2012-13, 2014-15 Refresh | meaning undisputed | filter and 3A agree on over 99% of households; 11% and 8% of code-2 sales predate the season | serve |
| 2008-09 | meaning undisputed | no sale year and no filter answer to test it; households naming 2008 almost never give a harvest month after the interview month (7 of 207) | serve |
| 2010-11 | meaning undisputed | filter and 3A differ for 23 of 2,627; 7 of 431 code-1 and 3 of 13 code-2 sales predate the season; 72% of households interviewed from May 2011 give 2009, and their sales (155 of 179 before October 2010) and harvest months (25 of 233 after the interview month, against 0 to 5% of households naming the later year in four other samples) support it | serve (changed after review round 2; was NA until ruled) |
| 2014-15 Extended | meaning undisputed | 5 of 23 code-2 sales early, too few to judge; 91 of 227 late interviews give the earlier year | serve, the weakest of the five |
| 2020-21 | meaning undisputed | 27% of code-2 sales predate the season; 12 of 20 code-2 households interviewed January to March 2021 give a last harvest month still to come | NA until ruled |
| 2019-20 | meaning itself contested (form Q11 against labels, 3B and 3A) | 55% of code-2 sales predate the season | NA; recorded code stays in the raw file |

- "Serve" means the year the household RECORDED, and the column text should say so.  It is not a verified date in any round.
- 2010-11, no doubt marker.  The late 2009 answers were the only reason for doubt, and the households' own sale dates and harvest months agree with them.  A marker set by interview date would be the date rule the note argues against, and would flag households whose sales confirm the year.  The two row-level doubts are handled without one: conflicting answers are NA (the sub-question below), and the column text says "recorded, not verified" for every round.
- Not verified for 2010-11: why so many named 2009; the year of the 143 of 267 late households with a 4B crop record that have neither witness; code 2, with only 13 dated sales; and the sale dates and harvest months themselves, which are recorded answers.
- With 2010-11 served, the requester's panel (rounds 1-3) has a year for every household with one consistent answer.  2020-21 could be served beside a status column that marks it doubtful instead of NA; 2019-20 should stay NA either way.
- Sub-question: take the filter answer when it conflicts with 3A / 3B, or NA.  Recommendation: NA.

**Q2 (#2241). A within-cluster agreement indicator?**
- (a) A read-only helper that takes the household-grain wave frame (`Country(c)[w].grab_data('cluster_features')`) and returns, per `(t, v)`, households, households with a complete pair, and distinct pairs.  No coordinate leaves it.  Expected to move no hash (a new function no build calls); not measured.
- (b) The same counts as columns on `cluster_features`.  It must be computed before the projection, inside `Wave.cluster_features`, so `cluster_features` rebuilds in every country, and the schema gains fields.
- Recommendation: (a) first.  It answers the request without a schema change.

**Q3 (#2241). When to correct the five Ethiopia YAML comments?**  The text is
below.  Recommendation: with the next change that rebuilds Ethiopia anyway.
No open GitHub PR is known to be one.  `sweep/missing-code-followup-20261222`
edits `Ethiopia/_/missing_codes.yml`, a hashed input, so it would rebuild
Ethiopia; it is on the shared mirror only (2026-12-22), not on GitHub.

**Q4 (#2238). Name the file in the label warning?**
- (a) Leave as is, now that Uganda `CONTENTS.org` says where it comes from.
- (b) Improve the message upstream in ligonlibrary's `from_dta` (file and label-set name).  The library hashes are not touched by the message itself; it takes a release and an environment update.
- (c) Wrap it in `local_tools.get_dataframe`.  Every edit there rebuilds the whole corpus.
- Recommendation: (b), or (c) only as a rider on a corpus-wide rebuild.

## Replacement comment for the five Ethiopia `data_info.yml` files (not applied)

In 2011-12, 2013-14, 2015-16, 2018-19 and 2021-22, replace

    GH #161 collapse -- mean() for Latitude/Longitude (the cluster
    centroid), first() for Region/District/Rural.

with

    GH #161 collapse, which serves ONE observed household row per EA, the
    most complete one (country.most_complete_row, GH #871): no mean, no
    centroid.

Measured in a scratch clone at `69e5fc2c6`: it moves 26 of 572
`_table_cache_hash` values and 130 of 2,398 `Wave._input_hash` values, all
Ethiopia (every table and every wave-table), and no
`build_transforms_fingerprint`.

---
### Phase 3 — verification

- `farm_size` docstring — OK (anchored on §3).  Test:
  `tests/test_gh2277_farm_size_units.py`.  The change is text only, so the test
  also passes at the base; it fails when `farm_size` is made to convert by
  `AreaUnit`.
- `tests/test_863_transforms.py`, `tests/test_build_transform_hash.py` and the
  new test: 112 passed, 8 skipped.  `tests/test_no_build_input_in_contents_org.py`: 3 passed.
- Hash probe, base `48660b937` against `69e5fc2c6`: 0 of 572 table, 0 of 2,398
  wave, 0 of 47 `btf`, 0 of 38 framework-import hashes.  Positive control, one
  no-op statement in `food_kg_factors`: 78 / 524 / 0 / 3 (Ethiopia, GhanaLSS,
  Uganda).
- The #2241 diagnostic replayed `most_complete_row` on the household frames of
  a cold build and matched the served fix in 2,179 of 2,179 Ethiopia and 7,128
  of 7,128 Nigeria cluster-waves.
- Review of PR #2304 at `6b5cef7a5` (F1-F5, M1, M2, M4, M5): each finding was
  checked against its source and all hold.  The sale-date counts, the 20 of 22
  and the tie ranges were recomputed with separate code and agree.  The first
  version of the pooled Nigeria split (10 / 11) came from ties broken by
  rounding noise.  Ethiopia has no tied pairs, so 13 / 2 stands.
- Review of PR #2304 at `f37a858ba` (R1, R2 and two wording points): all hold.
  Round 2 does have a first-customer sale year (`ag5b_07_2`, 444 sales); the
  first note said it had none because the label search missed it.  The 7 of
  431, 3 of 13, 155 of 179 and 110 of 131 were recomputed with separate code.
- Every other Tanzania statement that something is not recorded, released or
  held was then checked against the released variable lists (names, labels and
  year-like values) and the text of the 32 Tanzania PDFs held.  Two were loose: round 1's screening questions are in `SEC_A_T`, and
  the Swahili round 4 manual limits the short season's months to areas with
  two rainy seasons.  The rest stand.
