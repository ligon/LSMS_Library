# Prior-Art Ledger — GH #1084 non-ISA food recall questionnaires

> Per-task ledger inheriting [STANDING.md](STANDING.md) §§0–4, `CLAUDE.md`,
> `lsms_library/data_info.yml`, and [the #1950 questionnaire ledger](1950-food-recall-questionnaires.md).

**Search tier used** — ripgrep and git log, with `git diff --stat` and targeted tests for impact.

## §1 Task, restated

**Original promotion.** Review the nine remaining `not-recorded` cells in `.coder/coverage/food_recall.csv`
(`Cambodia 2019-20`, `EthiopiaRHS` `1989`/`1994a`/`1994b`/`1995`/`1997`, and
`GhanaSPS` `2009-10`/`2013-14`/`2017-18`) against held survey instruments and
`.dta` metadata, promote each verifiable `(country, wave)` cell to its exact
supported rung on `lsms_library.recall.BASIS_LADDER`, regenerate packaged
`_/recall.yml` files via `scripts/promote_recall_records.py`, update live
coverage counts in `.coder/coverage/food_recall.org` and `docs/guide/recall.md`,
and pin the promoted records and `period=` behaviour in
`tests/test_gh1084_nonisa_food_recall.py` with zero Country or Wave cache-hash
movement.

**#2761 review at `baeadb9c9`.** Repair the false positive in the hash
comparison and clarify what the recorded evidence establishes. Use invented
configuration for both hash measurements. Keep all six promotions, the three
unresolved records, the exposure rules and the coverage files unchanged.
This review checks tracked metadata only. It makes no new instrument or
holdings assessment.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `food_recall.csv` / `food_recall.org` | `.coder/coverage/food_recall.csv` | Evidence base and narrative coverage guide for all 76 food cells | `tests/test_gh1950_food_recall_questionnaires.py`, `tests/test_gh2036_food_recall_citations.py`, `tests/test_recall_record.py` | extend |
| `promote_recall_records.py` (`validate`, `basis_counts`, `generate`, `main`) | `scripts/promote_recall_records.py:1` | Validates CSV and generates all 20 packaged `lsms_library/countries/*/_/recall.yml` files | `tests/test_recall_record.py::TestPromotion` | reuse |
| `RecallRecord`, `recall_records`, `to_period`, `unavailable_reason`, `BASIS_LADDER` | `lsms_library/recall.py:187` | Packaged record loader, `attrs['recall']` attachment, and `period=` rescaling | `tests/test_recall_record.py`, `tests/test_recall_period.py` | reuse |
| `_check_forms`, `_check_references` | `tests/test_gh2036_food_recall_citations.py:50,96` | Offline verification of `.dvc`-backed form/data citations and locators | `tests/test_gh2036_food_recall_citations.py` | reuse |
| `Wave._input_hash`, `Country._table_cache_hash` | `lsms_library/country.py:2531`, `lsms_library/country.py:7026-7085` | Both include wave `data_info.yml` through the wave key. Neither includes `_/recall.yml`. | `tests/test_cache_hash_invalidation.py`, `tests/test_gh1084_nonisa_food_recall.py` | reuse |
| `countries_root`, `recall_records` | `lsms_library/paths.py:37-60`, `lsms_library/recall.py:545-566`, `tests/conftest.py:147-185` | Root and country records have separate caches. The autouse fixture clears them at test boundaries only. | `tests/test_gh1503_record_caches_do_not_cross_tests.py` | reuse |
| `docs/guide/recall.md` | `docs/guide/recall.md:25-53` | Explains conversion, evidence grades and item counts | `tests/test_recall_period.py::TestCoverage::test_the_guide_states_the_live_count`, `tests/test_gh1084_nonisa_food_recall.py` | extend |

## §3 Definitions & conventions in force

- `BASIS_LADDER` (`lsms_library/recall.py:187-194`, `.coder/coverage/food_recall.org:34-60`) ranks `questionnaire > variable-label > config-comment > filename > not-recorded`. Questionnaire grade requires the wave's own wording and locator. A variable label can establish a period at its own rung. Where no period was established, retain `not-recorded`.
- `n_visits` / `n_asks` (`lsms_library/recall.py:39-48`, `.coder/coverage/food_recall.org:33-47`): counts asks of the food module per household in the wave, not interviewer visits. Single-grid waves carry `n_visits=1` and `ask_count_basis='declared'`.
- `n_items_delivered` counts distinct delivered items per wave via `groupby('t').j.nunique()` on served `food_acquired` (`.coder/coverage/food_recall.org:92-96`).
- `period=` uses each represented wave's exposure for the requested flow column (`lsms_library/recall.py:492-503,693-702,736-768,925-974`). The six records enable opt-in daily (factor 1/7) and weekly (factor 1) conversions of expenditure and quantity. Default values, prices and acquisition rows stay unchanged.
- Citation format (`tests/test_gh2036_food_recall_citations.py:1-25`): every provider path in `evidence` must be wave-relative (or repo-relative) and resolve to an existing `.dvc` sidecar whose `outs` entry matches the filename; forms must carry a page, sheet, section, or question locator.

## §4 Invariants & assumptions

- Inherits `STANDING.md §4`.
- **Cambodia 2019-20** (`lsms_library/countries/Cambodia/_/CONTENTS.org:346-353`, `Cambodia/2019-20/_/food_acquired.py:1-36`). One weekly grid records one quantity (`s05q04`). Its allocation by the two value shares (`s05q05` and `s05q06`) leaves the ask count at one.
- **EthiopiaRHS 1989–1997** (`lsms_library/countries/EthiopiaRHS/_/CONTENTS.org:1287-1325`, `1595-1655`, `2345-2360`):
  - `1989` cites one scanned village form, `ERHS_hhquestionnaire_1989.pdf` pp. 38–40, Section E3 (“during the last seven days”). The cover is cropped. On village identity the country note says “Whose it is was inferred, not read.” (`CONTENTS.org:1596-1605`). The weekly sections in `1989 Survey Instruments by Village.pdf` pp. 1–6 across six villages and the quantity and value labels in `food89.dta` corroborate the window. The roster excludes D8 bulk purchases.
  - The promotion cites Part III Section 6 of each wave's own questionnaire for `1994a` (pp. 64, 66), `1995` (pp. 63, 65) and `1997` (pp. 81, 84). The later rosters, including `1994b`, use the weekly purchased (`q36_2*`), own stock (`q36_3*`) and in-kind (`q36_4*`) questions. They exclude prepared food and longer-window bulk purchases.
  - `1994a` is now questionnaire-grade for food. The older harvest note (`CONTENTS.org:1851-1853`) says “The 1994a =basis='not-recorded'= in =_/recall.yml= concerns food.” Its warning against applying the food window to harvests still stands.
  - `1994b` remains `variable-label`. The `food2.dta` label on `q36_2c` covers expenditure. The same round's `Overview and Acknowledgements and Data Description.pdf` p. 17 also covers “all food consumption in the last week”. The promotion worker reported no local copy of the form. Earlier code-list work cites its pp. 77, 79 (`CONTENTS.org:2231-2233`).
- **GhanaSPS 2009-10, 2013-14, 2017-18** remain `not-recorded`. No food window was established from the reviewed evidence. The searches in `GhanaSPS/_/CONTENTS.org:271-275,351-354` concerned other questions.
- **Promoter & live-count coupling**: running `scripts/promote_recall_records.py` regenerates the corpus-count header comment (`Only 62 of the corpus's 73 stated windows are questionnaire-grade.`) in all 20 `lsms_library/countries/*/_/recall.yml` files (`tests/test_recall_record.py::TestPromotion::test_the_committed_yaml_is_what_the_csv_generates`), and `tests/test_recall_period.py::TestCoverage::test_the_guide_states_the_live_count` requires `docs/guide/recall.md` to match the live convertible count (`**68 of 76**`).

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Recall evidence rows | reuse | Preserve the six promotions in `.coder/coverage/food_recall.csv` and the three GhanaSPS entries at `not-recorded`. |
| Packaged `_/recall.yml` files | reuse | Compare with `scripts/promote_recall_records.py` output in memory. |
| Coverage prose counts | extend | Separate questionnaire grade, convertible exposure and delivered item counts in `docs/guide/recall.md`. |
| Verification test suite | extend | Keep separate metadata and held-delivery checks. For the hash comparison use one invented country, wave and table, following `tests/test_gh1455_no_cache_reducer.py`. Verify paths, visible evidence, fresh non-null keys and a change to a known hashed input. |

The original test cached the initial root before switching trees, then cleared
only the record loader. With generated stand-ins it passed even when an
in-memory change included YAML in the build inputs. Clearing the root cache
at the switch exposed the failure. A recursive copy also risks including
unrelated files such as the panel linkage output documented in
`EthiopiaRHS/_/CONTENTS.org:807-810`. Generate only the three required files.

## §6 Open questions for the human

Four questionnaire checks remain under #1084. The tracked sidecars name
`ERHS_hhquestionnaire_1994b.pdf` for EthiopiaRHS 1994b. For GhanaSPS 2009-10,
2013-14 and 2017-18 they name `Household_questionnaire_Part_B.pdf`,
`ISSER_Yale_Part B_WAVE II.docx` and `HH_Questionnaire_23_10.docx`, respectively.
Each upgrade requires its own wording and locator covering the relevant food
questions. Sidecars alone establish neither the period nor current availability.

---
### Phase 3 — verification

The original promotion reported a combined 321 offline passes and a separate
20-country comparison with 0/490 Country keys, 0/2,303 Wave keys and 0/18
transform closures changed. The old two-country test could miss a change
(§5). The closure test checks only that each closure is nonempty. This
source-free review did not repeat that inventory or the held-data checks.

- **Records and citations — OK (§§2–4, 6).** Against `fc42f3ab4`, the
  promotion changed six records, five to `questionnaire` and one to
  `variable-label`. The promoter reproduced all 20 packaged files in memory.
  The #2036 citation checks passed. All four pending sidecars name the
  expected output.
- **Guide and evidence checks — OK (§§3–5).** Questionnaire coverage rose
  from 57/67 to 62/73 stated windows and conversion from 62/76 to 68/76
  records. The 68 records carrying item counts overlap the convertible set
  in 60. Controls caught changes to each count, the 1989 qualification and
  the 1994b overview's scope.
- **Hash test — OK (§§2, 5).** One invented `food_acquired` key at each tier
  stayed fixed when the visible evidence changed. Both moved on a comment
  edit to `data_info.yml`. With the two caches primed, both root orders
  passed. Including YAML in the hash, freezing the wave input or returning
  a null key at either tier failed as expected. Each exit restored the
  environment and cleared both caches. No production build inputs changed.
- **Offline verification — OK (§5).** 296 passes across #1084, #1950,
  #2036, recall record and period tests, plus six #1966 checks (302 total).
  The #1084 module contributed 14 offline cases. Its two held cases were
  deselected. The strict API audit passed.

### Failure checks in the food train

The day conversion controls must keep the same indices, relative
tolerance of 1e-12, zero absolute tolerance and paired missingness.
Reuse `tests.released_data.names_no_household` around calls that
load held frames. Keep all such frames out of pytest arguments and
check that failed comparisons on invented amounts still fail without
printing the amount. Qualify the stale 1994a harvest note where the
recall record changes. The harvest interval remains open.

### Held checks after the combined review

An unexpected price result can raise pytest's own failure type. A
reader can emit Python logs and change its warning filter. Use the
#2810 guard on the public test entry point and retain the capfd drain.
Require actual acquisition, expenditure and quantity rows for the six reviewed waves. The original and daily indices must still match.
