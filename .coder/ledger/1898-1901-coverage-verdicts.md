# Prior-Art Ledger — GH #1898 / #1901: opposite-visit `correctly-empty` verdicts and the stale snapshot regrade

> Per-task ledger. Inherits `STANDING.md` (§0 baseline); cites `CLAUDE.md`
> § "Coverage Matrix" and `docs/guide/coverage.md` rather than re-copying them.
> Line anchors are at `44a92158d` (development).

**Search tier used:** ripgrep + git floor (gitnexus not invoked; the surface is
one CSV, one loader and one CLI, read directly).

## §1 Task, restated
Both issues were split from #587 by the 2026-12-01 ruling (#587's closing
comment). **#1898:** file six `correctly-empty` rows in
`.coder/coverage/absent_verdicts.csv` for `dropped` cells whose instrument does
not support the feature at that visit: Nigeria `housing` at the visit each
wave's producer does not serve (2010Q3, 2012Q3, 2016Q1, 2019Q1, 2023Q3 — the
last for the standard roof/floor module only), and Tanzania `food_coping`
2008-09 (coverage-only). Each row carries D1/D2/C4 evidence in the form of the
Nigeria `shocks` precedent rows (`absent_verdicts.csv:43-46`), and two dated
CONTENTS.org entries record the ruling. **#1901:** regrade the committed
snapshot `.coder/coverage/latest.csv` with feature-scoped `bench/matrix.py`
runs so that Nigeria `food_coping` 2011Q1 / 2013Q1 (stale `dropped` since #1794
landed through #1880) and the six #1898 cells take their current grades, and no
other row moves. No producer, wave declaration, served table or fingerprint
changes.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `load_verdicts` | `lsms_library/coverage_matrix.py:211` | reads the verdict CSV; refuses an unknown verdict or a closing verdict with empty `evidence` | `tests/test_coverage_matrix.py` (incl. `test_the_committed_verdicts_file_loads_without_refusals`, :574) | **reuse** |
| `VERDICTS_BY_TIER` / `_VERDICT_TO_TIER` | `coverage_matrix.py:169,177` | `correctly-empty` adjudicates `dropped` cells and closes them | as above | **reuse** |
| `_dropped_tier` / `_adjudicate` | `coverage_matrix.py:300,315` | grade a declared-but-empty cell; detail = `"<verdict>: <evidence>"`; a verdict goes inert once the wave builds rows | as above | **reuse** |
| `build_matrix` | `coverage_matrix.py:1117` | grades `(country, feature, wave)` cells with cold builds | integration via `make matrix` | **reuse** |
| `save_snapshot` | `coverage_matrix.py:1250` (purely additive without `authoritative_countries`, :1304-1307) | upserts graded cells into the snapshot, sorted by key | `tests/test_coverage_matrix.py:693,726` | **reuse** |
| `bench/matrix.py` CLI | `bench/matrix.py:173-181` | `--features` makes the run non-authoritative (additive); `--snapshot` redirects the write | — | **reuse** (`--snapshot` into the private root, `--no-html`) |
| Nigeria `shocks` / `assets` precedent rows | `.coder/coverage/absent_verdicts.csv:43-50` | D1/D2/C4 form; rows 42 and 50 list the W5 PP and W4 PH sections | loader test | **reuse the form** |
| Nigeria housing producers | `Nigeria/2010-11/_/housing.py:39,48`; `2012-13/_/housing.py:32,41`; `2015-16/_/housing.py:27,36`; `2018-19/_/housing.py:42,51`; `2023-24/_/housing.py:44,53` | one visit per wave (PH, PH, PP, PP, PH) | built by the regrade | **unchanged** |
| Tanzania 2008-15 `food_coping` | `Tanzania/2008-15/_/food_coping.py:14-16,47,62` | reads `upd4_hh_h.dta`, maps round 1 to 2008-09 | built by the regrade | **unchanged** |
| W3/W4 PH Section 11 readers | `Nigeria/2015-16/_/nonfood_expenditures.py:14-31`; `2018-19/_/nonfood_expenditures.py` | read `sect11a-e_harvestw3` / `sect11a-d_harvestw4` as non-food expenditure | — | cited as corroboration only |
| Last Nigeria regrade | commit `474d13f52` | the model for the regrade commit (base, command, job named) | — | **reuse the pattern** |

## §3 Definitions & conventions in force
- `correctly-empty`, D1/D2/C4 and "C4 is mandatory": `docs/guide/coverage.md:267-298`
  and `CLAUDE.md` § "Adjudicating `dropped` cells". A cell empty only in the
  default mode is not `correctly-empty` (D2).
- Verdict CSV header and semantics: `CLAUDE.md` § "Adjudicating `absent` cells";
  one file, one loader, the tier picks the vocabulary.
- Nigeria `t` is the visit quarter (`2010Q3` PP, `2011Q1` PH, ...): STANDING.md
  §3 and `Nigeria/_/CONTENTS.org` (nonfood section, "the standard Nigeria PP/PH rule").
- Tanzania 2008-15 is one folder with four logical waves; `round` maps to `t`
  (`Tanzania/_/CONTENTS.org` "Survey design").
- Tanzania original R1 fielding is not authenticated
  (`Tanzania/_/CONTENTS.org:3156-3202`, 2026-11-09; `:3296-3324`, 2026-11-10);
  the 2026-12-01 ruling admits a coverage-only verdict without settling it (#1902).

## §4 Invariants & assumptions
- A closing verdict needs non-empty evidence or `load_verdicts` drops it with a
  warning (`coverage_matrix.py:250-256`); the committed-file test turns that
  warning into a failure.
- `--no-readiness` must never write the committed snapshot (`bench/matrix.py:153-169`);
  this task runs with readiness (cold builds) only.
- A `--features` run is additive: rows it does not grade are kept byte-for-byte
  through `save_snapshot`'s CSV round trip (dtype `str`, `keep_default_na=False`).
  Every row it does grade is rewritten, including the other waves of the
  graded features, so their unchanged reproduction must be checked, not assumed.
- The verdicts are read once at the start of `build_matrix`
  (`coverage_matrix.py:1141`) from `_repo_root()`, i.e. the worktree under
  `PYTHONPATH`; the run must start after the verdict rows are final.
- Data reads use the private root and reader credentials only for the grant:
  the sources the two features' builds read, plus `sect11_plantingw5.dta`
  (and its public DDI). Questionnaires are read from the public World Bank
  copies, each checked against the held `.dvc` md5, not fetched from the remote.
- #1898 acceptance 4: nothing outside `absent_verdicts.csv` and the two
  CONTENTS.org files changes (this ledger is the member's process record).
  #1901 acceptance 4: the regrade commit changes no source, producer or verdict.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| six verdict rows | **reuse** the CSV and loader, precedent form of rows 43-46 | the ruling names that precedent; no code needed |
| W5 PP Section 11 identity | **new evidence**, no code | data label + variables of the held file, WB DDI 6410 F26, questionnaire p113 |
| snapshot regrade | **reuse** `bench/matrix.py --countries X --features ...` with `--snapshot` in the private root | `save_snapshot`'s additive merge is the tested path; nothing hand-edited |
| tests | **reuse** `tests/test_coverage_matrix.py` | no behaviour changes; #1898 acceptance 4 bars new files |

## §6 Open questions for the human
- None blocking. If W5 PP Section 11 had asked roof or floor, the 2023Q3 row
  would have gone back to the maintainer; it does not (it is Other Household
  Income), so the row is filed.
- The Tanzania row leaves the original-fielding authority gap open (#1902).
