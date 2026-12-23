# GH #2316: EthiopiaRHS 1994a `plot_features.Irrigated` read the intercrop question

Branch `sweep/ethiopiarhs-irrigated-20261223`, from GitHub development
`23ac02291`. Ruling B of 2026-12-23: map the right question if 1994a asks about
irrigation anywhere, otherwise serve no `Irrigated` for 1994a; do not add an
`Intercropped` column.

## 1. What the source says

- `EthiopiaRHS/_/CONTENTS.org`, read first. Its relevant idiosyncrasy: rounds
  1-3 come from pooled files sliced by round suffix, and `plot_features` is
  wired for 1994a (R1) only, from `land1all.tab`. 1989, 1994b, 1995 and 1997
  are deferred (no plot roster, or multi-file plot sections), and 1999, 2004
  and 2009 ship only household-by-crop aggregates.
- The 1994a household questionnaire (`1994a/Documentation/
  ERHS_hhquestionnaire_1994a.pdf`; text layer read for Part II, pages 14-15),
  Part II Section 1 "Land and its use":
  - column 3 asks whether the household owns or leases the land (`q21_3`,
    served as `Tenure`);
  - column 5 asks whether it is Lem, Lem-teuf or Teuf (`q21_5`, `SoilType`);
  - column 7 asks "Do you intercrop any crops on this plot? YES...1 NO....2"
    (`q21_7`, the column that was served as `Irrigated`).
- No question in the round asks about a plot's irrigation. The text layer of
  all ten Part II sections reads cleanly. The sections cover land, inputs (for
  owner-cultivators and for sharetenants), Meher and Belg output, harvest
  recall, land rented out, and livestock. Inputs are labour, rent, manure,
  fertiliser and other expenses. The questionnaire's only water questions are
  Part III's sources of drinking water.
- Other rounds, for the record:
  - 1994b asks whether the household used any modern input in five years, with
    irrigation as code 9. That is a household question, not a plot attribute.
  - 1997 mentions irrigation only in public-works activity codes.
  - 1995 and 1997 carry the land roster's area instruction for intercropped
    land ("IF THE LAND IS INTERCROPPED, THEN THE TOTAL AREA SHOULD ...");
    whether they also ask the question was not checked.

## 2. Change

- `1994a/_/data_info.yml`: the `Irrigated` mapping is removed, and the header
  comment says why. `q21_7` is still read, as `_intercrop_q21_7`, for the
  hook's placeholder test only (`65be3a0be`; section 3).
- `_/ethiopiarhs.py`, `plot_features` (the GH #513 hook): counts
  `_intercrop_q21_7` among the attributes that keep a zero-area row, then
  drops it, so it is never served.
- `_/data_scheme.yml`: `Irrigated: bool` is removed from `plot_features`.
  1994a is the only wired wave, so a required `Irrigated` with no source would
  fail the build guard. An `optional: true` column would describe nothing the
  country serves, and `optional:` is country-grain (CLAUDE.md).
- No other EthiopiaRHS wave or table reads `q21_7` or serves `Irrigated`
  (searched with `rg`; GitNexus unavailable).

## 3. Uses of the 1994a values

- Library and tests: nothing reads EthiopiaRHS `Irrigated` (searched with
  `rg` for `Irrigated` across `lsms_library/*.py` and `tests/`).
- The wave's own hook, `ethiopiarhs.plot_features` (GH #513), took
  `Irrigated` as one of three attributes in its test for a zero-area
  "land TOTAL" placeholder row. The first version of this change
  (`871050399`) removed the column outright, so a zero-area row with no
  tenure and no soil class became a placeholder even if it answered the
  intercrop question: 17 rows went, and household `6_301` swapped two plot
  ids (section 4). That goes beyond "serve no Irrigated", so `65be3a0be`
  keeps the answer for the test under a private name and drops it in the
  hook. Whether those 17 rows are placeholders is a separate question.
- `Feature('plot_features')`: expected to carry NA in `Irrigated` for
  EthiopiaRHS rows beside countries that declare it, as for any country
  without the column. Not measured.

## 4. Measured

**The final head, `65be3a0be`, against `23ac02291`** (cold, private roots;
steps `erhs53-base`, `erhs54-head`, `fws-cmp56`, `scripts-fws/erhseq2.py`):
`plot_features()` is the base frame with `Irrigated` dropped, 5,299 rows and
4 columns, `assert_frame_equal` including row order. No row goes and no
plot id moves.

**The first version, `871050399`**, measured the same way, is what moved
the hook to the private column:

Cold, private data roots, base `23ac02291` against `871050399`
(`scripts-fws/erhs2316.py`, `erhscmp.py`; steps `erhs53-base`, `erhs53-head`,
`erhs53-cmp3`):

- `plot_features()`: 5,299 rows, 5 columns before; 5,282 rows, 4 columns
  after (`Irrigated` gone). Base `Irrigated`: False 4,440, True 800, NA 59.
- The 17 rows that go are all in village 13, each with `plot_id` NaN,
  `Area` 0, and `AreaUnit`, `Tenure` and `SoilType` all NA. Base served
  `Irrigated` True on 14 and False on 3. They are the hook's zero-area
  placeholders and survived only through `q21_7`. Rows with a NaN
  `plot_id` (Site I's warning) go from 18 to 1.
- The 5,282 common rows are equal in every column except household `6_301`
  (`erhseq.py`: `assert_frame_equal` on the 5,274 rows with a `plot_id`
  outside it, and on the one NaN-`plot_id` row kept).
  It has two plots numbered 2 of 0.5 timad each, and the hook's unstable
  sort (`sort_values` by `Area`, default quicksort) swaps which one gets
  `_2`. Before, `2` was sharecropped_in/Lem-teuf and `2_2` owned/Lem; after,
  the reverse. Making that sort stable is a separate change to the hook and
  is not made here.
- No repeated keys before or after.
- `.coder/coverage/latest.csv` records 5,299 rows for this cell. It is
  regenerated by `make matrix`, not edited by hand.
- My raw-file count of `q21_7` (`erhs2316.py`) read every value as NaN, so
  the raw placeholder counts in that script are not usable. The served
  comparison above does not depend on them.

## 5. What an `Intercropped` column would take (not added; for the maintainer)

- **Spelling.** Ten countries already declare `intercropped: bool` (lower
  case) on `crop_production`: Ethiopia, Benin, Burkina Faso, CotedIvoire,
  GhanaLSS, Guinea-Bissau, Mali, Niger, Senegal and Togo. The canonical
  `data_info.yml` declares it nowhere.
- **Table.** EthiopiaRHS `crop_production` is built from household-by-crop
  aggregates (`area_output_*`) with no plot level, so it cannot carry 1994a's
  per-plot answer. The 1994a answer is per plot and per season ("this
  plot", the last Meher). The ERHS plot_features design (D2,
  `slurm_logs/DESIGN_erhs_plot_features_2026-05-20.org`) keeps
  `plot_features` to lasting attributes and names a future
  `plot_cultivation` table as the home for per-season detail. So the two
  honest homes are:
  - an `intercropped` column on `plot_features`, which would make it the only
    seasonal column there; or
  - a new `plot_cultivation` table.
- **Wiring.** A `q21_7` mapping in `1994a/_/data_info.yml` (1 to True, 2 to
  False) and one declaration line in `EthiopiaRHS/_/data_scheme.yml`.
- **Evidence.** The data agree with the wording:
  - of 786 plot rows with `q21_7` = 1, 738 list two or more crops;
  - of 4,436 rows with `q21_7` = 2, 1,079 do (found in GH #1964's source
    check).
  - The second count is not small. A plot can list several crops with no
    intercropping, because the questionnaire asks for each crop's area on the
    plot. Either way, both should be checked before the column is served.
- **Cost.** Editing a wave `data_info.yml` re-warms that wave's EthiopiaRHS
  tables, and the `data_scheme.yml` line re-warms every EthiopiaRHS table.
  This PR already pays both costs.

## 6. Hashes and tests

- Hash probe (`scripts-ugr/hashprobe.py` / `hashcmp.py`), `65be3a0be`
  against development `23ac02291` (step `erhs56-hp`): 18 of 575 table
  hashes and 144 of 2,411 wave hashes, all EthiopiaRHS (30 `None` on both
  sides), 0 of 48 `btf`, 0 of 38 `fwimp`. The hook lives in the country
  module, which is in every EthiopiaRHS wave's input hash; the first
  version (`871050399`, config only) moved 18 tables and only 1994a's 18
  wave hashes. Either way an EthiopiaRHS re-warm, nothing else.
- Tests at `871050399` (step `erhs53-t`, `-n 4 --dist=loadfile`): schema
  consistency, declared spellings, canonical index, coverage matrix, the
  feature-audit harness and vocabulary, and every test file naming
  EthiopiaRHS (21 files): 1,843 passed, 95 skipped, 4 xfailed, 0 failed.
  At `65be3a0be` (step `erhs56-t`, the same files, `-rs`): 1,843 passed,
  95 skipped, 4 xfailed, 0 failed. No skip covers EthiopiaRHS
  `plot_features`: the 49 skip lines are Nepal's missing microdata (16),
  weight checks with nothing to compare, and three #866 cells that are not
  warm in a cold root (EthiopiaRHS `community_prices`, Togo
  `plot_features`, Nigeria `anthropometry`).
- `tests/test_ethiopiarhs_plot_features_intercrop.py` (new, `047cfbeec`):
  synthetic frames through the hook, with and without the private column,
  and a config check (1994a reads `q21_7` as `_intercrop_q21_7`; neither
  file declares `Irrigated`). 6 passed with `test_ethiopiarhs_double_punch.py`
  at `047cfbeec`. Two mutants, both killed (`scripts-fws/mut2316.py`): the
  hook not counting the private column, and not dropping it.
- Checked against `23ac02291`, the base this branch was cut from.
  `git merge-base --all HEAD github/development`: one line.
  `git merge-tree --write-tree`: clean against `48f00fa28`, against
  `ae2415eb1` (development as of this writing), and against PR B
  (`sweep/framework-small-20261221` at `33b7f9743`). Not merged with
  either.

## 7. Draft PR body

> **EthiopiaRHS 1994a: serve no `Irrigated`; `q21_7` is the intercrop
> question (#2316)**
>
> Resolves #2316 (ruling B of 2026-12-23, relayed by the coordinator).
>
> **Served effect: `plot_features` loses its `Irrigated` column and nothing
> else** (cold, private roots, `23ac02291` against `65be3a0be`: the base
> frame without the column, 5,299 rows, frame-equal including row order).
>
> `1994a/_/data_info.yml` served `plot_features.Irrigated` from
> `land1all.tab` `q21_7`. In the 1994a household questionnaire, Part II
> Section 1 ("Land and its use"), column 7 asks "Do you intercrop any crops
> on this plot? YES...1 NO....2"; columns 3 and 5 are the ones already
> served as `Tenure` and `SoilType`. No question in the round asks about a
> plot's irrigation. 1994b's only irrigation item is a household question
> (modern inputs in the last five years, code 9), and its plot sections are
> not wired. So the mapping is removed, and `Irrigated: bool` is removed from
> `EthiopiaRHS/_/data_scheme.yml`. 1994a is the only wave wired for
> `plot_features`, so a required column would fail the build guard, and
> `optional: true` would describe a column nothing builds. No other wave or
> table reads `q21_7`, and nothing in the library or tests reads EthiopiaRHS
> `Irrigated`.
>
> **The placeholder test keeps the answer.** The GH #513 hook in
> `ethiopiarhs.py` drops a zero-area row with no plot attribute as a "land
> TOTAL" placeholder, and counted `Irrigated` as an attribute. Removing the
> column outright (this branch's first commit) dropped 17 zero-area rows in
> village 13 with no `plot_id`, unit, tenure or soil class, and swapped
> household `6_301`'s two equal-area plots `2` and `2_2` (the hook's sort by
> area does not keep the order of equal areas). So 1994a still reads `q21_7`,
> as `_intercrop_q21_7`; the hook counts it and then drops it. Whether those
> 17 rows are placeholders is left for another change.
>
> `Feature('plot_features')` is expected to serve EthiopiaRHS's rows with
> `Irrigated` NA, as for any country without it; not measured.
>
> **Not done, for the maintainer:** an `intercropped` column from `q21_7`.
> Ten countries declare `intercropped: bool` on `crop_production`, but
> EthiopiaRHS's `crop_production` has no plot level, and `plot_features` is
> scoped to lasting attributes (ERHS design D2). The ledger says what either
> home would take.
>
> **Checks.**
> - Hashes against `23ac02291`: 18 of 575 tables and 144 of 2,411 waves,
>   all EthiopiaRHS (the hook is in the country module), 0 of 48 `btf`, 0
>   of 38 `fwimp`. That is an EthiopiaRHS re-warm only.
> - Tests at `65be3a0be`: 21 files (schema consistency, declared
>   spellings, canonical index, coverage matrix, audit harness, vocabulary,
>   every file naming EthiopiaRHS): 1,843 passed, 95 skipped, 4 xfailed; no
>   skip covers EthiopiaRHS `plot_features`. New
>   `tests/test_ethiopiarhs_plot_features_intercrop.py`: the hook keeps a
>   zero-area row that answers the intercrop question and never serves
>   the column; 6 passed with its sibling file; two mutants (not counting
>   the column, not dropping it) both killed.
> - Checked against `23ac02291`, the base it was cut from; `git merge-tree`
>   is clean against development `ae2415eb1` and against PR B.
> - GitNexus was unavailable; `rg` was used for the call-site sweep.
>
> Ledger: `.coder/ledger/2316-ethiopiarhs-irrigated.md`.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
