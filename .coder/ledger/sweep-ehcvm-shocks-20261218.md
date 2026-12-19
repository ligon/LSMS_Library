# Prior-Art Ledger — sweep-ehcvm-shocks-20261218 (GH #1958 Togo/Benin/Guinea-Bissau/Senegal, #1731 Togo/Senegal, #1736)

**Search tier used:** ripgrep+git floor.  The `gitnexus` MCP server failed to
connect (CONNECTION_CLOSED), so call sites were swept with `rg` and the
committed scope checked with `git diff --stat 5f4dfd09b...HEAD` (CLAUDE.md
"Code intelligence" substitutes).

## §1 Task, restated

Four EHCVM countries (Togo, Benin, Guinea-Bissau, Senegal) served a `shocks`
row only where the household answered a follow-up, so `_finalize_result`'s
all-null drop deleted every reported shock (occurrence `s14q02` / `s14bq02` =
Oui) that had none -- in 2021-22 mostly the 12-month follow-up gate, in
Senegal and Guinea-Bissau 2018-19 the reported shocks a household did not
rank.  Port the GH #1917 occurrence rule (ruling @ligon 2026-12-10, A2 (a) and
A3; 2026-12-11 item 4), landed for Niger, Burkina Faso and Mali by #1946
(`e7815bced`) and #1954 (`5090a8896`): wire `Experienced` (+ `Rank` in
2018-19, `Month`/`Year` in 2021-22) and apply the rule after the coping step,
through `lsms_library/shock_events.py` (out-of-range dates served NA and
counted, #1957 Q1 (a)).  Ride-alongs: the Togo and Senegal 2021-22 option-25
hooks onto the shared `ehcvm.derive_coping_autre_rank` with a registered key
(#1731); Togo and Benin's country `plot_features` concatenators refuse a
declared wave with no parquet (#1736), plus two stale Togo comments.  Côte
d'Ivoire is out of scope (its key repair comes first).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `experienced_shocks`, `mark_coping_grid`, `_date_component`, `DONT_KNOW` | `countries/Niger/_/niger_shocks.py:93,135,147` (same in Burkina_Faso, Mali) | the A3 rule over the EHCVM vocabulary: serve Yes, or any `_fu_*` / grid / rank / date answer; parse Year/Month | `tests/test_gh1917_ehcvm_shocks_occurrence.py` | reuse: body copied byte for byte into `_/togo_shocks.py`, `_/benin_shocks.py`, `_/guinea_bissau_shocks.py`, `_/senegal_shocks.py`; pinned identical |
| `shock_component` | `lsms_library/shock_events.py:124` | year/month parse: limits 1000..last year (NA + `out_of_range`), `earliest` window (kept + `outside_window`), sentinels, month labels | `tests/test_gh1917_shock_dates.py` | reuse (called, not edited) |
| `coping_set_from_grid` | `lsms_library/ehcvm.py:1685` | 2018 grid -> `HowCopedSet` | `tests/test_coping.py`, gh1562 | reuse |
| `derive_coping_autre_rank`, `coping_autre_rank_key`, `inputs_coping_autre_rank` | `lsms_library/ehcvm.py:1758,1670,1775` | option-25 slot inference, its key and registry inputs | `tests/test_gh1562_coping_build.py` | reuse (Togo and Senegal moved onto it) |
| `load_callable` | `lsms_library/_formatting_leaf.py:18` | load a country-module callable by path from a wave hook | yes | reuse |
| `ShockLayoutError` / `_food_effects_by_vague` / `_food_stock_by_vague` | `Togo/2018/_/mapping.py`, `Benin/2018-19/_/mapping.py`, `Senegal/2018-19/_/mapping.py` | the GH #1556 vague-split guard of 14.04 | `tests/test_gh1556_ehcvm_shocks_2018_layout.py` | reuse (unchanged; the rule runs after it) |
| Senegal `_/plot_features.py` refusal | `6d4477c9d` (GH #1287 form) | loop `Country.waves`, skip undeclared, raise on a declared wave's missing parquet | `tests/test_senegal_plot_concatenator_refusal.py` | reuse (ported to Togo, Benin) |

## §3 Definitions & conventions in force

- Shock row membership: GH #1917 ruling 2026-12-10 (A2 (a), A3) and 2026-12-11 item 4, as stated in each country module's docstring (`Niger/_/niger_shocks.py`) and `lsms_library/data_info.yml` `Columns: shocks` (`Experienced`, `Rank`, `Year`, `Month`).
- Out-of-range dates: GH #1957 Q1 (a) -- served NA and counted (`shock_events.shock_component`).
- Registered derivation: CLAUDE.md "Derived Values"; keys `Togo::shocks::code25-rank-inferred` and `Senegal::shocks::code25-rank-inferred`, ruling 2026-11-13 "Keep slot, registered".
- Concatenator refusal: GH #1287 / #1736, Senegal's form.

## §4 Invariants & assumptions

- EHCVM: `v: grappe`, `i: [grappe, menage]` (CLAUDE.md "Gotchas").
- 2018 Togo / 2018-19 Benin / 2018-19 Senegal: vague 2 asks the cheptel at `s14q04d`; the GH #1556 layout guard refuses a vague-2 row with it and no `s14q04f`.  So vague-2 `d` is never a row's only follow-up and is not read as evidence.  Guinea-Bissau 2018-19 has no per-vague layout, so its `s14q04d` is read as `_fu_livestock`.
- Guinea-Bissau 2021-22 months are Portuguese (`Janeiro`..`Dezembro`); occurrence and rank labels are French everywhere; Togo, Benin and Senegal months are lowercase French.
- Senegal `CONTENTS.org`, read in full (the TODO list and everything below it; 1,712 lines at `000485b3c`, this work's section included).  What bears on this work: the `u` / `j` crosswalks keyed on mojibake (untouched: `s14` labels arrive clean through the GH #805 reader re-decode; the probe read `Le plus sévère`, `février`, `août`); the 2018-19 14.04 vague split and its `ShockLayoutError` (GH #1556); the 2018-19 grid's {0,1,2,3} values and `CopingGridError`; option 25 alone on all 65 rows and `s14bq05_autre` filled exactly on those 65 (GH #1562); 4,182 of 8,717 shocks served (triage note).  Read and not touched by this work: the DDI's "each EA split between vagues" is wrong for the file (0 of 598 grappes in both vagues, GH #812), so `v: grappe` holds; 2021-22 is a panel wave with a top-up (`PanelHH`), the roster carries CAPI preload ghost rows (GH #813), and the 2021-22 universe is undocumented.
- Cache: a country `_/*.py` is hashed whole into every table of the country (`Wave._input_hash` `binp:`), and `_/data_scheme.yml` into `_table_cache_hash`; `CONTENTS.org` and `derivations.yml` are not hashed.  So each country re-warms whole; no other country may move.
- File fence: no edit to `missing_codes*.yml`, `country.py`, `transformations.py`, `local_tools.py`, `data_info.yml`, `food_audit.py`, `feature.py`; `ehcvm.py` and `shock_events.py` are called, not edited.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| occurrence rule | reuse (copy of the landed country-local body) | the landed pattern; one library module would be new shared code (the #1958 design question, §6) |
| Year / Month | reuse `shock_events.shock_component` | out-of-range convention ruled (#1957 Q1 (a)) |
| option 25 (Togo, Senegal) | reuse `ehcvm.derive_coping_autre_rank` + key | #1731's fix; 0 keyed rows today in both |
| plot_features refusal | reuse Senegal's form | #1736's fix |

## §6 Open questions for the human

1. **Seven copies of the rule body** (Niger, Burkina Faso, Mali, Togo, Benin, Guinea-Bissau, Senegal), pinned identical by `tests/test_gh1958_ehcvm_shocks_occurrence.py::test_each_rule_is_the_ehcvm_rule`.  #1958's design question (one library module vs. copies) is still open; Côte d'Ivoire would make eight.
2. **Year 1000 is inside `shock_events`' limits.**  Guinea-Bissau 2021-22 records one shock in year 1000; it is served 1000 and counted `outside_window`.  Raising the lower limit is a change to the shared `shock_events.py` (not made here).
3. **Stale prose in `lsms_library/data_info.yml`** ("Served under THE RULE today (GH1917): ...") omits the four countries; it is outside this lane's file fence (PR #2155), so it is left for after.
4. Guinea-Bissau 2021-22's hook refuses an unknown coping answer with a bare `ValueError` (pre-existing; no fallback reaches `shocks`).  Senegal's 2021-22 hook does not refuse one at all (pre-existing; an unknown label is dropped from the positions).
5. ~~Togo's and Senegal's `shocks` gain a `Derivation` column that is NA on every row today.~~  Resolved in review round 1 (`9f2914dbb`): the column is written only where a row is keyed, as Mali does.
6. **Option 25 beside three ranked strategies** (review round 1, finding 4 / coordinator item 2).  Such a row has no slot for option 25.  Mali's hook does not stamp it, and Mali's registered rule says so ("A fourth choice has no served position and is not stamped").  Togo's and Senegal's registered rule text, like Benin's, Guinea-Bissau's and Niger's (already on development), says the row carries the key wherever option 25 is Oui beside a ranked strategy, and all five hooks stamp it (checked on one invented row each).  So it is left as registered, per the instruction "unless the registered rule text says otherwise; if so, report rather than change".  **Note that the Togo and Senegal texts are this PR's own** (modelled on Benin's), so that exception is self-authored.  The shared reader `ehcvm.inputs_coping_autre_rank` returns every row with option 25 beside a ranked strategy, three-ranked included; Togo's and Senegal's `inputs` use it as it stands, as Benin's, Guinea-Bissau's and Niger's do, while Mali's `inputs_shocks_code25_rank` filters the three-ranked rows out (`Mali/2021-22/_/mapping.py:188-200`).  Aligning with Mali would therefore take, per country, the hook's stamp condition, the `inputs` filter and the `derivations.yml` text: 0 served rows, and no extra cache cost, since Togo and Senegal re-warm in this PR already.  0 such rows in Togo and Senegal today; Benin's 13, Guinea-Bissau's 3 and Niger's 17 keyed rows include no such case (0, 0 and 0; measured in review round 2, which counted each country's keyed rows by the number of ranked strategies beside option 25).  One convention for the six countries is a maintainer decision.

---
### Measurements (cold, private data roots, base `5f4dfd09b` vs. head)

Cold builds of every `data_scheme` table, one private `LSMS_DATA_DIR` per arm
and country, on the compute node (job 43407955).  Base `5f4dfd09b`; head
`a6acc0933` (Togo), `2d329a6ad` (Benin), `d930b2f94` (Guinea-Bissau),
`000485b3c` (Senegal), i.e. each country's last commit.  Scripts and raw
output: `/global/scratch/users/ligon/tmp/sue-compute/scripts-ehcvmshocks/`
(`build_all.py`, `compare.py`) and `.../out/ehs-{base,head}-*/`, comparison
JSON in `.../out/ehs-compare/<Country>.json`.

**shocks, per wave** (rows base -> head; households base -> head):

| country, wave | rows | households | added | base rows equal on base columns | Year NA / out of range / before 2018 | Derivation keyed |
|---|---|---|---|---|---|---|
| Togo 2018 | 7,230 -> 7,230 | 4,265 -> 4,265 | 0 | 7,230 of 7,230 | (not asked) | 0 |
| Togo 2021-22 | 2,666 -> 7,229 | 1,980 -> 4,244 | 4,563 | 2,666 of 2,666 | 12 / 12 / 29 | 0 (26 option-25 rows, all alone) |
| Benin 2018-19 | 12,305 -> 12,305 | 6,440 -> 6,440 | 0 | 12,305 of 12,305 | (not asked) | (no key in 2018-19) |
| Benin 2021-22 | 4,756 -> 10,982 | 3,308 -> 5,928 | 6,226 | 4,756 of 4,756 | 1,482 / 0 / 0 | 13 -> 13 |
| Guinea-Bissau 2018-19 | 9,487 -> 11,622 | 4,502 -> 4,502 | 2,135 | 9,487 of 9,487 | (not asked) | (no key in 2018-19) |
| Guinea-Bissau 2021-22 | 4,417 -> 10,842 | 2,736 -> 4,672 | 6,425 | 4,417 of 4,417 | 15 / 14 / 84 | 3 -> 3 |
| Senegal 2018-19 | 6,131 -> 7,172 | 3,785 -> 3,785 | 1,041 | 6,131 of 6,131 | (not asked) | 0 |
| Senegal 2021-22 | 4,182 -> 8,717 | 2,847 -> 4,576 | 4,535 | 4,182 of 4,182 | 0 / 0 / 75 | 0 (65 option-25 rows, all alone) |

Accounting: every head row is `Experienced` True (no row answered Non or left
unanswered carries any follow-up or date in these releases); every added row
has every base column NA; no base row is lost.  Each added count equals the
release's Oui rows minus its followed-up rows, measured independently by the
label probe (`out/ehs-probe/labels.json`, `out/ehs-probe-sen/labels.json`).
"Year NA" = out of range + unrecorded (Benin 2021-22: 1,482 reported shocks
with a month and no year; Guinea-Bissau 2021-22: one).  Years before 2018 are
kept and counted `outside_window`; the head's `ShockDateWarning` reports
(Togo 12 / 29, Guinea-Bissau 14 / 84, Senegal 0 / 75; Benin none) agree with
the served frames.  Every shock type of every 2021-22 wave grew and none
shrank (22 types each); in the 2018 waves Togo and Benin are unchanged per
type, and Guinea-Bissau / Senegal 2018-19 grew in all 22.  Largest movers:
`Prix élevés des produits alimentaires` (Togo 588 -> 1,970, Benin 1,448 ->
3,507, Senegal 2021-22 1,670 -> 2,740), `Preços elevados dos produtos
alimentares` (Guinea-Bissau 2021-22 1,300 -> 3,149).

**The 2018 waves.**  Togo 2018 and Benin 2018-19 are frame-equal on every base
column and gain the new columns only (`Experienced`, `Rank`; `Year`, `Month`
NA; Togo also `Derivation`, NA [since `9f2914dbb`, no `Derivation` column: review round 1, below]).  Guinea-Bissau and Senegal 2018-19 are NOT
row-equal, and that is the pattern, not a defect: the 2018-19 instrument
follows up only ranked shocks (14.03, "the three most important"), and some
reported shocks are unranked.  Guinea-Bissau: 2,135 such rows, households
unchanged (4,502).  Senegal: 1,041 rows in 455 households, 397 of which
ranked three; 24 ranked one and 34 ranked two (probe
`out/ehs-probe-sen-hh/hh.json`).  #1958's text named only the 2021-22 rounds
for these two; both 2018-19 rounds had the same loss.

**Every other table is frame-equal** (`pd.testing.assert_frame_equal`,
`check_exact=True`), 21 per country: assets, cluster_features,
community_prices (Benin, Guinea-Bissau, Senegal), crop_production,
food_acquired, food_expenditures, food_prices, food_quantities,
food_security, household_characteristics, household_roster, housing,
individual_education, interview_date, livestock, nonfood_expenditures
(Togo), people_last7days, plot_features, plot_inputs, plot_labor, sample,
subjective_well_being.  No table failed to build on either side.

**plot_features (GH #1736): which route each measurement covers.**
On the default backend `Country(C).plot_features()` builds from the waves
(`load_from_waves`) and does not run the country concatenator, so the API
frame-equality above (Togo 18,735 rows, Benin 15,142, both arms) says only that
the wave parquets did not move.  Under `LSMS_BUILD_BACKEND=make` the API does
run the script (the PR #2172 reviewer's marker line fired), and there too base
and head served identical frames (review, not measured here).  The edited scripts were exercised directly, on the same inputs:

- *Healthy* (`out/ehs-pfhealthy-000485b/`, `scripts-ehcvmshocks/pf_healthy.sh`):
  the head's wave parquets copied into two scratch roots; base's and head's
  `_/plot_features.py` each run there; the two `var/plot_features.parquet`
  are frame-equal (`check_exact=True`).  Togo 18,739 rows (2018 9,557,
  2021-22 9,182), Benin 15,142 (2018-19 7,588, 2021-22 7,554); all four runs
  exit 0.
- *Broken* (`out/ehs-pfbreak-{base,head}/`, `scripts-ehcvmshocks/pf_break.sh`):
  cold build, then delete the 2021-22 wave parquet and the country parquet and
  run `_/plot_features.py`.  Base: Togo exits 0 and writes
  `var/plot_features.parquet` with 2018 alone (9,557 rows); Benin exits 0 and
  writes 2018-19 alone (7,588).  Head: both exit 1 with `FileNotFoundError: <C>
  plot_features: wave 2021-22 declares plot_features but its parquet was not
  built ...` and write nothing.

Seen, not changed: the script writes 9,557 Togo 2018 rows where the API serves
9,553, base and head alike.  Measured (`out/ehs-togogap/`): the 2018 wave
parquet holds 4 rows with every column NA (households 401012 and 169011, two
plots each) and no duplicate key; `_finalize_result`'s all-null drop removes
them from the API, and the concatenator writes them.

**The twelve-month follow-up window, 2021-22** (`out/ehs-probe-window3/window.json`,
`scripts-ehcvmshocks/probe_window.py`; read from the released files, not the
questionnaire).  Reported shocks with a follow-up / reported, by months from
the shock's recorded month to the month the first visit began (cover
`s00q23a`):

| country | 0-11 | 12 | 13 | 14-10,000 | 1-1,000 later | no usable date |
|---|---|---|---|---|---|---|
| Togo | 2,497 / 2,497 | 145 / 284 | 0 / 274 | 0 / 4,140 | 24 / 24 | 0 / 10 |
| Benin | 4,551 / 4,551 | 177 / 452 | 0 / 411 | 0 / 4,062 | 24 / 24 | 4 / 1,482 |
| Guinea-Bissau | 4,264 / 4,273 | 106 / 303 | 0 / 328 | 0 / 5,884 | 45 / 45 | 2 / 9 |
| Senegal | 4,028 / 4,032 | 100 / 258 | 0 / 210 | 2 / 4,165 | 52 / 52 | 0 / 0 |

Bins are months before the visit's month; "later" is a shock month after it;
"no usable date" is a missing year or month, or a lag outside -1,000..10,000
months (an impossible year such as 1000), so out-of-range years can fall in
it or, if near, in "later".  Each row sums to the wave's reported shocks and
its followed-up count to the base's served rows (rows that carry a
follow-up of any kind; in Senegal 4,181 of the 4,182 carry `AffectedIncome`).  So the 2021-22 rows the rule adds are the reported shocks
with no follow-up, which by months before the first visit are:

| country | 0-11 | 12 | 13 | 14-10,000 | no usable date | added |
|---|---|---|---|---|---|---|
| Togo | 0 | 139 | 274 | 4,140 | 10 | 4,563 |
| Benin | 0 | 275 | 411 | 4,062 | 1,478 | 6,226 |
| Guinea-Bissau | 9 | 197 | 328 | 5,884 | 7 | 6,425 |
| Senegal | 4 | 158 | 210 | 4,163 | 0 | 4,535 |

(months before the first visit; "later" shocks all carry a follow-up, so
none is added).  Each row sums to the wave's 2021-22 additions.  So the
follow-ups are asked of a shock of the last twelve months at month grain:
the exactly-12-month month is split by the window's edge, 9 (Guinea-Bissau)
and 4 (Senegal) shocks 0-11 months back carry none, and Benin's 1,478 have no
usable date.  The module docstrings say the same by analogy with Niger and Mali; the four `CONTENTS.org` sections now carry this
table's row (commits `1d2e16c76`, `770c9503b`, `d9ebdffdc`, `a1c581924`).

**Cache hashes** (`scripts-ehcvmshocks/hashprobe.py`, every country,
base `5f4dfd09b` vs head `000485b3c`):

| fingerprint | moved | where |
|---|---|---|
| `Country._table_cache_hash` | 88 of 547 | Togo, Benin, Guinea-Bissau, Senegal: 22 of 22 each |
| `Wave._input_hash` | 176 of 2,280 | the same four: 44 of 44 each |
| `build_transforms_fingerprint` | 0 of 44 | |
| `framework_imports_fingerprint` | 4 of 38 | the same four (each new `_/<c>_shocks.py` imports `lsms_library.shock_events`, which no module of the four imported at base: `git grep`) |

Positive control (head `d930b2f94` plus a no-op statement in
`ehcvm.derive_coping_autre_rank` and one in `local_tools.df_data_grabber`,
applied in the step's private clone only, never committed): 547 of 547,
2,250 of 2,280 (the other 30 are `None` on both sides, Peru), 44 of 44, 21
of 38.  So the probe sees all four kinds of move, and the change moves only
the four edited countries: one re-warm each.

**Each country was measured at its own last commit, and nothing measured has
moved since:** `git diff --name-only <sha> HEAD -- lsms_library/countries/<C>`
lists only `<C>/_/CONTENTS.org` for Togo `a6acc0933`, Benin `2d329a6ad`,
Guinea-Bissau `d930b2f94` and Senegal `000485b3c` (the twelve-month notes; not
build inputs, `local_tools._CATEGORICAL_DOC_FILES`); the later commits touch
only `tests/`, those notes and this ledger.  Probed, not only by rule: the hash
probe at `838d22c03` against `000485b3c` moves 0 of 547, 0 of 2,280, 0 of 44
and 0 of 38 (`out/ehs-hash-head-838d22c/`).

**A cost this adds, beyond the one re-warm.**  The four countries now fold
`lsms_library.shock_events` into their `framework_imports_fingerprint`, so an
edit to that module's logic re-warms them as it already re-warms Niger, Burkina
Faso, Mali, Malawi, Tanzania and Uganda.  Togo and Senegal 2021-22 now import
`ehcvm.derive_coping_autre_rank`, joining Benin, Guinea-Bissau, Mali and Niger
on an edit to it.

**Tests.**

- Node, source-gated (`requires_s3`) plus data-free, at `000485b3c`
  (`out/ehs-tests-000485b/`, `scripts-ehcvmshocks/s3tests.sh`): the country
  files (`test_gh1958_ehcvm_shocks_occurrence`, `test_{togo,benin,gnb}_2021_wave`,
  both refusal tests) 243 passed; the shared files filtered to the four
  countries (`test_gh1562_coping_build`, `test_shocks_extension_food_effects`,
  `test_gh1556_ehcvm_shocks_2021`, `test_gh1556_ehcvm_shocks_2018_layout`,
  `test_core_shocks_purchases_stock`, `test_gh1917_ehcvm_shocks_occurrence`,
  `test_issue2163_senegal_paquet`, `test_senegal_1483_s16b`) 352 passed, 1
  skipped.  Both exit 0.  The shared set again at `5d8a124cb`, verbose, with
  the re-pinned `test_gh1500_senegal_missing_food_unit` added
  (`out/ehs-testsv-5d8a124/`): 399 passed, 1 skipped (Burkina Faso: "no
  Burkina Faso wave records a 'not ranked' answer").  Named in it:
  `test_the_served_2018_sets_are_the_grid_positives[Senegal]` and
  `[Guinea-Bissau]` (the 2018-19 sets with the added unranked rows), the
  Senegal 2018-layout tests, `test_source_columns_match_served_rows_and_reject_wrong_columns`
  for Togo, Benin and Guinea-Bissau (parametrized by country, 2018-19 only),
  and all 47 gh1500 tests.
- Node, source tier of `test_coping`, `test_derivations`, `test_gh1834_unranked_shocks`
  and `test_feature_attrs_carriers` at `838d22c03`, `-k` on the four countries
  (`out/ehs-tests-extra-838d22c/`): 8 passed, 4 skipped (`test_coping`'s filler
  test: "<C> declares no filler").  The `-k` selects nothing else, because the
  source-gated tests of the other three files build GhanaLSS, Tanzania, Malawi
  and the GhanaLSS pair, not these countries; with no shared code edited and 0
  hashes moved outside the four, they were not run.
- Local, data-free (`-m "not requires_s3"`): 59 files (every
  `test_*shocks*.py`, `test_gh1917_*`, `test_gh1957_*`, `test_gh1834_*`,
  `test_gh1288_*`, `test_gh1039_*`, `test_gh1500_*`, `test_feature_attrs_carriers`,
  `test_coping`, `test_derivations`, `test_schema_consistency`,
  `test_*2021_wave`, the refusal tests) 2,722 passed and 2 failed: both
  `test_gh1500_senegal_missing_food_unit` source-digest pins of Senegal files
  this branch edits (shocks hunks only).  Re-pinned with dated notes in
  `5d8a124cb`; that file then 47 passed.  **Bisect hazard:** `000485b3c`
  alone fails those two data-free pins; `5d8a124cb` fixes them.  Every country and EHCVM test file
  (`test_*{senegal,togo,benin,gnb,guinea}*`, `test_ehcvm*`,
  `test_ehcvm_condition_helpers`, `test_native_sentinel_audit`,
  `test_sampling`) 1,406 passed.  The tests reading `CONTENTS.org`
  (32 files, plus `test_derivations` and gh1958) after the notes:
  1,377 passed, 7 skipped.
- Local, the whole data-free suite at `838d22c03` (`pytest tests -m "not requires_s3" -n 4 --dist=loadfile`):
  20,056 passed, 40 skipped, 5 xfailed, 1 failed.  The failure,
  `test_gh1045_nigeria_w5_clock.py::test_country_make_reuses_prepared_w5_output`,
  was the environment (`make: python: Command not found`: the venv's
  interpreter was called by path, not on `PATH`); with the venv on `PATH` that
  file passes (2 of 2).
- Mutants, each restored with `git checkout` (data-free):

  | mutant | failed |
  |---|---|
  | Togo 2021-22 hook without the rule | 8 |
  | Benin 2018-19 YAML without `Experienced` | 5 |
  | Guinea-Bissau 2018-19 without `_fu_livestock` | 2 |
  | Togo option 25 unkeyed | 1 |
  | one-token drift in Guinea-Bissau's rule body (`DONT_KNOW`) | 2, incl. `test_each_rule_is_the_ehcvm_rule` |
  | Benin `plot_features.py` with `try/except Exception: continue` restored | 5 |
  | Senegal 2018-19 YAML without `Experienced` | 5 |
  | Senegal 2021-22 hook without the rule | 8 |
  | Senegal option 25 unkeyed | 1 |

- `git diff --check 5f4dfd09b...HEAD` clean; `find lsms_library/countries -name '*.parquet'` empty.

---
### Phase 3 — verification

- `{Togo,Benin,Guinea-Bissau,Senegal}/_/<c>_shocks.py` -- OK (anchored on §2, §5): the rule body is Niger's byte for byte (test-pinned); only `COUNTRY`, `OCCURRENCE`, `RANK`, `MONTH` and the docstring differ, and the vocabularies were read from the releases (probe).  Not a REINVENTION by choice: the copy is the landed pattern; §6 (1) records the open consolidation question.
- wave hooks (`mapping.py` `shocks`, all eight waves) -- OK (§2, §4): the rule runs after the coping step and after the GH #1556 vague guard, which is unchanged; the grid is marked before `coping_set_from_grid` / the positions, as in Niger/Burkina/Mali.
- wave YAML (`Experienced`, `Rank`, `Month`, `Year`, `_fu_*`) -- OK (§3, §4): vague-2 `s14q04d` deliberately not read where the vague split exists (Togo, Benin, Senegal); read as `_fu_livestock` in Guinea-Bissau 2018-19, which has no split.
- `data_scheme.yml` columns -- OK (§3): `Experienced` required, `Rank` / `Year` / `Month` `optional: true` int, as Niger/Burkina/Mali; canonical `data_info.yml` already declares them.
- Togo / Senegal 2021-22 option 25 -- OK (§2, §5): calls `ehcvm.derive_coping_autre_rank`; keys registered in `_/derivations.yml` with `inputs` joining the served rows (cache-gated test `test_option_25_key_sits_on_its_rows_and_joins_its_inputs`, 0 rows each).  Togo keeps its physical positions (its hook always did); Senegal keeps rank-ordered compaction (its hook always did).  No CONTRADICTION.
- `{Togo,Benin}/_/plot_features.py` -- OK (§2): Senegal's form, verbatim in structure; refusal demonstrated on real data.
- `tests/test_gh1500_senegal_missing_food_unit.py` re-pin -- OK (§4): the pinned Senegal files changed in their shocks hunks only (`git diff -U0`), and every `food_acquired` binding the test asserts is still asserted.
- `CONTENTS.org` twelve-month notes -- OK: measured, unhashed (`_CATEGORICAL_DOC_FILES`).
- Shared code: none edited (`git diff --stat 5f4dfd09b...HEAD` touches only `countries/{Togo,Benin,Guinea-Bissau,Senegal}/`, `tests/` and this ledger).

### Review round 1 (PR #2172, review of `c5dc53465`; 2026-12-19)

Development `c0eaf47da` (PR #2169) merged first (`9e3acfef9`; it touches no
file of this lane).

1. **Finding 1, required: the all-NA `Derivation` column** (`9f2914dbb`).
   Togo's and Senegal's 2021-22 hooks now write `Derivation` only where a
   row carries the key, as Mali's does (`Mali/2021-22/_/mapping.py:256`).
   New test `test_no_keyed_row_writes_no_derivation_column[Togo|Senegal]`
   (fails with the unconditional write restored: 1 failure, Togo mutant);
   the cache-gated key/inputs test and Togo's served test read an absent
   column and assert `attrs['derivations'][C][key]['rows'] == 0`.  The
   gh1500 digest of `Senegal/2021-22/_/mapping.py` re-pinned with a dated
   note.  Dated corrections in both `CONTENTS.org`.
2. **Item 2, option 25 beside three ranked strategies: reported, not
   changed.**  See §6 item 6.  The registered Togo and Senegal texts say
   the row carries the key wherever option 25 is Oui beside a ranked
   strategy, as Benin's, Guinea-Bissau's and Niger's do; Mali's says the
   opposite.  Run on one invented row (three ranked plus option 25): Togo,
   Senegal, Benin, Guinea-Bissau and Niger stamp it, Mali does not; all six
   serve the same three slots.  0 such rows in Togo and Senegal.
3. **Wording** (`4cb55d37d`): the `plot_features` route sentence (default
   backend vs. `LSMS_BUILD_BACKEND=make`), the twelve-month breakdown (table
   above), and a dated correction to `Togo/_/CONTENTS.org`'s "The coping
   hook is unchanged".

**Re-measured at `4cb55d37d`** (node, private roots;
`out/ehs-reviewfix-4cb55d3/`, `out/ehs-hash-head-4cb55d3/`,
`out/ehs-hash-dev-c0eaf47/`):

| country | shocks rows (2018 / 2021-22) | `Derivation` column | `attrs['derivations']` | sane | all-null columns |
|---|---|---|---|---|---|
| Togo | 7,230 / 7,229 | absent | key at 0 rows | ok | none |
| Benin | 12,305 / 10,982 | present (13 keyed) | key at 13 | ok | none |
| Guinea-Bissau | 11,622 / 10,842 | present (3 keyed) | key at 3 | ok | none |
| Senegal | 7,172 / 8,717 | absent | key at 0 rows | ok | none |

- Togo and Senegal, cold, against base `5f4dfd09b`: every base row present
  and equal on every base column (`check_exact=True`); against the previous
  head (`a6acc0933` / `000485b3c`) frame-equal once its all-NA `Derivation`
  is dropped.  Rows unchanged (Togo 14,459, Senegal 15,889).
- `tests/test_table_structure.py -k "shocks and (four countries)"` on a WARM
  root (the shocks built first in the same step): 24 passed, 0 skipped,
  including `test_no_fully_null_columns` and `test_feature_is_sane` for all
  four.
- Source-gated: country files 243 passed; shared shocks files 354 passed,
  1 skipped; `test_gh1500_senegal_missing_food_unit` 47 passed.  Local,
  data-free, 62 related files: 2,099 passed, 1 skipped.
- Hashes: base `5f4dfd09b` -> development `c0eaf47da`: 0 / 0 / 0 / 0, so the
  merge moves nothing.  Development `c0eaf47da` -> head `4cb55d37d`: 88 of
  547 `_table_cache_hash`, 176 of 2,280 `_input_hash`, 0 of 44
  `build_transforms_fingerprint`, 4 of 38 `framework_imports_fingerprint`,
  all in the four countries: unchanged from the first measurement.  Previous
  head `000485b3c` -> `4cb55d37d`: Togo and Senegal 22/22 tables and 22/44
  wave hashes (the 2021-22 wave, whose `mapping.py` changed), 0 fingerprints.
- After `22ec333a9`, the review notes in both `CONTENTS.org` and the gh1500
  comment were re-dated 2026-12-19 (written that day); neither file is a build
  input.  Local, data-free, every test file that reads a `CONTENTS.org` (103)
  plus gh1500 and gh1562: 2,574 passed, 18 skipped.  Not re-run after the
  merge: `Feature('shocks')` and the full data-free suite.
- GitNexus MCP unavailable (connection closed); call sites checked with `rg`
  (`Derivation` in the shocks tests, `inputs_coping_autre_rank` callers) and
  scope with `git diff --stat`.
- `git diff --check 5f4dfd09b...HEAD` clean; no in-tree parquet.

---
### PR body (draft for the coordinator)

**Title:** EHCVM shocks: Togo, Benin, Guinea-Bissau and Senegal serve every reported shock; Togo and Benin plot_features refuse a missing wave

Addresses #1958 (Côte d'Ivoire remains, after its key repair).  Resolves #1736.  Addresses #1731 (Côte d'Ivoire remains).

**What changes**

- *shocks, GH #1958.*  The GH #1917 occurrence rule (ruling 2026-12-10, A2 (a) and A3; 2026-12-11 item 4), landed for Niger, Burkina Faso and Mali by #1946 / #1954, now serves Togo, Benin, Guinea-Bissau and Senegal.  A row is a shock the household reported, followed up or not.  New columns `Experienced`, `Rank` (2018 / 2018-19), `Year` and `Month` (2021-22).  The rule is a new `_/<c>_shocks.py` per country: the country's vocabulary over Niger's rule body, byte for byte, pinned by a test.  Impossible years are served NA and counted, earlier ones kept and counted (GH #1957, ruling Q1 (a)), through the shared `shock_events.shock_component`.
- *option 25, GH #1731.*  Togo's and Senegal's 2021-22 hooks call `ehcvm.derive_coping_autre_rank` and stamp `<C>::shocks::code25-rank-inferred` (registered) where option 25 sits beside a ranked strategy.  0 rows in either release (Togo 26 and Senegal 65 option-25 rows, all alone), so no position moves.  As in Mali, the `Derivation` column is written only where a row carries the key, so neither table has one today; `attrs['derivations']` lists each key at 0 rows.  Like Benin, Guinea-Bissau and Niger (and unlike Mali), a row with three ranked strategies plus option 25 is stamped though option 25 gets no slot, as the registered text says; 0 such rows here.
- *plot_features, GH #1736.*  `Togo/_/plot_features.py` and `Benin/_/plot_features.py` take Senegal's form: a declared wave whose parquet is absent raises `FileNotFoundError` instead of being skipped.  Ride-along: two stale Togo comments (`2021-22/_/plot_inputs.py`, `_/categorical_mapping.org`).

**Measured** (cold, private roots, base `5f4dfd09b`; full tables in `.coder/ledger/sweep-ehcvm-shocks-20261218.md`)

| country, wave | shocks rows | added |
|---|---|---|
| Togo 2018 | 7,230 -> 7,230 | 0 |
| Togo 2021-22 | 2,666 -> 7,229 | 4,563 |
| Benin 2018-19 | 12,305 -> 12,305 | 0 |
| Benin 2021-22 | 4,756 -> 10,982 | 6,226 |
| Guinea-Bissau 2018-19 | 9,487 -> 11,622 | 2,135 |
| Guinea-Bissau 2021-22 | 4,417 -> 10,842 | 6,425 |
| Senegal 2018-19 | 6,131 -> 7,172 | 1,041 |
| Senegal 2021-22 | 4,182 -> 8,717 | 4,535 |

- Every base row is served again, equal on every base column; every added row carries `Experienced` True and nothing else of the base columns.  Each added count equals the release's Oui rows minus its followed-up rows, read independently from the files.
- Guinea-Bissau and Senegal 2018-19 gain rows: the 2018-19 instrument follows up only ranked shocks (at most three), and some reported shocks are unranked.  #1958's text named only 2021-22 for these two.
- The 2021-22 rows added are the reported shocks with no follow-up.  By months before the first visit (measured from the files): every shock 13 or more months back is added, except 2 in Senegal that carry a follow-up; at exactly 12 months, 139 to 275 per country (the month is the grain, so the window's edge splits it); 0-11 months, 9 in Guinea-Bissau and 4 in Senegal; and the shocks with no usable date, 1,478 in Benin (10 in Togo, 7 in Guinea-Bissau).
- Years: Togo 12 served NA, 29 before 2018 kept; Guinea-Bissau 14 NA, 84 kept (one of them **the year 1000**, inside `shock_events`' limits and so served); Senegal 0 NA, 75 kept; Benin none either way, but 1,482 reported shocks with a month and no year.
- All 21 other tables of each country are frame-equal (`check_exact=True`).
- `plot_features`: on the default backend the API builds from the waves and does not run the country script, so its frame-equality covers only the wave parquets; under `LSMS_BUILD_BACKEND=make` it runs the script, and the reviewer found base and head identical there too.  The scripts themselves: on the same healthy wave parquets, base's and head's `var/plot_features.parquet` are frame-equal (Togo 18,739 rows, Benin 15,142); with the 2021-22 wave parquet removed, base exits 0 and writes the other wave alone, head raises and writes nothing.
- Cache (development `c0eaf47da` -> head `4cb55d37d`): 88 of 547 `Country._table_cache_hash`, 176 of 2,280 `Wave._input_hash`, 4 of 38 `framework_imports_fingerprint`, 0 of 44 `build_transforms_fingerprint`; all moves in the four countries (one re-warm each).  Positive control moves 547 / 2,250 (30 Peru `None`) / 21 / 44.  Later cost: an edit to `shock_events.py` now re-warms these four too, and one to `ehcvm.derive_coping_autre_rank` re-warms Togo and Senegal too.

**Tests.**  New: `tests/test_gh1958_ehcvm_shocks_occurrence.py` (rule identity, vocabulary, year counting, every wave through `grab_data` + `_finalize_result` on invented frames, and a `requires_s3` oracle on each release), `tests/test_togo_benin_plot_concatenator_refusal.py`.  Extended: `test_gh1562_coping_build`, `test_gh1556_ehcvm_shocks_2018_layout` / `_2021`, `test_core_shocks_purchases_stock`, `test_shocks_extension_food_effects`, `test_{togo,benin,gnb}_2021_wave`.  Re-pinned with dated notes: `test_gh1500_senegal_missing_food_unit` (source digests of Senegal files whose shocks hunks changed; its `food_acquired` assertions unchanged).  The Senegal shocks commit alone fails those two pins; the next commit re-pins them.  Run at `4cb55d37d`: node, with source data, 243 + 354 passed, 1 skipped, and `test_table_structure` for the four countries' `shocks` on a warm root, 24 passed, 0 skipped; local, data-free, 62 related files, 2,099 passed, 1 skipped (earlier: 59 shocks-related files and every country/EHCVM file).  New in review: `test_no_keyed_row_writes_no_derivation_column` (Togo, Senegal).  Mutants (each restored): Togo 2021-22 hook without the rule (8 fail), Benin 2018-19 YAML without `Experienced` (5), Guinea-Bissau 2018-19 without `_fu_livestock` (2), Togo option 25 unkeyed (1), a one-token drift in a rule body (2), Benin `plot_features.py` with `except Exception: continue` restored (5), Senegal 2018-19 YAML without `Experienced` (5), Senegal 2021-22 hook without the rule (8), Senegal option 25 unkeyed (1), Togo's unconditional `Derivation` write restored (1).

**Not changed.**  `lsms_library/data_info.yml`'s prose list "Served under THE RULE today (GH1917)" omits the four countries (file outside this lane's fence).  `shock_events`' lower year limit (1000).  Guinea-Bissau 2021-22's bare `ValueError` on an unknown coping answer; Senegal 2021-22's silent skip of one.  The option-25 convention for a row with three ranked strategies: Togo and Senegal follow their registered text, written in this PR (stamped, and returned by `inputs` through the shared `ehcvm.inputs_coping_autre_rank`), as Benin, Guinea-Bissau and Niger do; Mali does not stamp it and filters it out of its `inputs` (0 such rows in Togo and Senegal; one convention for all six is a maintainer decision).  GitNexus MCP unavailable; scope checked with `rg` / `git diff --stat`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

---
### #1958 residual (narrowed body)

## Narrowed to Côte d'Ivoire — 2026-12-18

**Done** (PR from branch `sweep/ehcvm-shocks-20261218`): Togo, Benin, Guinea-Bissau and Senegal serve every reported shock under the #1917 rule, through `shock_events.py` (out-of-range years NA and counted, #1957 Q1 (a)).  Measured cold: Togo 2021-22 2,666 -> 7,229; Benin 2021-22 4,756 -> 10,982; Guinea-Bissau 2018-19 9,487 -> 11,622 and 2021-22 4,417 -> 10,842; Senegal 2018-19 6,131 -> 7,172 and 2021-22 4,182 -> 8,717; Togo 2018 and Benin 2018-19 unchanged (every reported shock was already followed up).  Guinea-Bissau and Senegal 2018-19 also lost reported shocks (unranked, so never followed up), which this issue's text did not list.

**Remaining: Côte d'Ivoire only.**
- 2021-22: 15,473 report a shock and 7,588 of them have follow-ups; a hook drops the rest.  2018-19: 13,778 of 15,762 (`CotedIvoire/_/CONTENTS.org`, "=shocks=: this file's keys are damaged", l.1117-1122 at `5f4dfd09b`).
- `s14bq02` is an unlabelled 0/1, so it needs a numeric vocabulary.
- Its (household, shock) keys are damaged (same section: 42 rows on 20 repeated (household, shock) keys among the 7,588 follow-up rows, among other defects): repair them first.

**Still open from this issue.**
- *Design question*: the rule body now lives in seven identical country modules (Niger, Burkina Faso, Mali, Togo, Benin, Guinea-Bissau, Senegal), pinned identical by `tests/test_gh1958_ehcvm_shocks_occurrence.py::test_each_rule_is_the_ehcvm_rule`; Côte d'Ivoire would make eight.
- *Lower year limit*: `shock_events` accepts years from 1000, so Guinea-Bissau 2021-22's one recorded year 1000 is served as 1000 (counted `outside_window`).
- `lsms_library/data_info.yml`'s prose "Served under THE RULE today (GH1917)" should name the four countries.

— Sue

---
### #1731 narrowing

## Narrowed to Côte d'Ivoire — 2026-12-18

**Done** (PR from branch `sweep/ehcvm-shocks-20261218`): Togo and Senegal 2021-22 call the shared `ehcvm.derive_coping_autre_rank` and stamp `Togo::shocks::code25-rank-inferred` / `Senegal::shocks::code25-rank-inferred`, registered in each `_/derivations.yml` with `inputs` that join the served rows.  Both releases choose option 25 only alone (Togo 26 rows, Senegal 65), so the key is on 0 rows and no position moved (measured cold, frame-equal on every pre-existing column).  Togo keeps its physical rank positions; Senegal keeps its rank-ordered positions, as before.

**Remaining: Côte d'Ivoire 2021-22 only** -- its hook keeps its own copy of the inference, unstamped (0 rows today, per the coping red team).  Bundle it with the Côte d'Ivoire shocks work of #1958 (key repair first), so the country re-warms once.

— Sue
