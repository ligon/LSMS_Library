# Prior-Art Ledger — GH #1084 non-ISA food recall questionnaires

> Per-task ledger inheriting [STANDING.md](STANDING.md) §§0–4, `CLAUDE.md`,
> `lsms_library/data_info.yml`, and [the #1950 questionnaire ledger](1950-food-recall-questionnaires.md).

**Search tier used:** ripgrep + git log (no GitNexus index modified).

## §1 Task, restated

Review the nine remaining `not-recorded` cells in `.coder/coverage/food_recall.csv`
(`Cambodia 2019-20`, `EthiopiaRHS` `1989`/`1994a`/`1994b`/`1995`/`1997`, and
`GhanaSPS` `2009-10`/`2013-14`/`2017-18`) against held survey instruments and
`.dta` metadata, promote each verifiable `(country, wave)` cell to its exact
supported rung on `lsms_library.recall.BASIS_LADDER`, regenerate packaged
`_/recall.yml` files via `scripts/promote_recall_records.py`, update live
coverage counts in `.coder/coverage/food_recall.org` and `docs/guide/recall.md`,
and pin the promoted records and `period=` behaviour in
`tests/test_gh1084_nonisa_food_recall.py` with zero Country or Wave cache-hash
movement.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `food_recall.csv` / `food_recall.org` | `.coder/coverage/food_recall.csv` | Evidence base and narrative coverage guide for all 76 food cells | `tests/test_gh1950_food_recall_questionnaires.py`, `tests/test_gh2036_food_recall_citations.py`, `tests/test_recall_record.py` | extend |
| `promote_recall_records.py` (`validate`, `basis_counts`, `generate`, `main`) | `scripts/promote_recall_records.py:1` | Validates CSV and generates all 20 packaged `lsms_library/countries/*/_/recall.yml` files | `tests/test_recall_record.py::TestPromotion` | reuse |
| `RecallRecord`, `recall_records`, `to_period`, `unavailable_reason`, `BASIS_LADDER` | `lsms_library/recall.py:187` | Packaged record loader, `attrs['recall']` attachment, and `period=` rescaling | `tests/test_recall_record.py`, `tests/test_recall_period.py` | reuse |
| `_check_references`, `_check_forms` | `tests/test_gh2036_food_recall_citations.py:45` | Offline verification of `.dvc`-backed form/data citations and locators | `tests/test_gh2036_food_recall_citations.py` | reuse |
| `Country._table_cache_hash`, `Wave._input_hash` | `lsms_library/country.py`, `lsms_library/wave.py` | Build cache hashes; `_/recall.yml` is excluded | `tests/test_gh1084_nonisa_food_recall.py` | reuse |
| `docs/guide/recall.md` | `docs/guide/recall.md:26` | Documents live `**N of 76**` convertible exposure count | `tests/test_recall_period.py::TestCoverage::test_the_guide_states_the_live_count` | extend |

## §3 Definitions & conventions in force

- `BASIS_LADDER` (`lsms_library/recall.py:187-194`): `questionnaire > variable-label > config-comment > filename > not-recorded`. Only a wave whose own held questionnaire wording and page/section locator were read directly receives `questionnaire`. A wave whose questionnaire blob is not held locally, but whose own `.dta` variable label states the window, receives `variable-label` (matching `Guinea-Bissau 2021-22` and `Guatemala 2000`). Unheld instruments/data (`GhanaSPS` ×3) stay `not-recorded`.
- `n_visits` / `n_asks` (`lsms_library/recall.py:39-48`, `.coder/coverage/food_recall.org:33-47`): counts asks of the food module per household in the wave, not interviewer visits. Single-grid waves carry `n_visits=1` and `ask_count_basis='declared'`.
- `n_items_delivered` (`.coder/coverage/food_recall.org:86-90`): `groupby('t').j.nunique()` on served `food_acquired`.
- Citation format (`tests/test_gh2036_food_recall_citations.py:1-25`): every provider path in `evidence` must be wave-relative (or repo-relative) and resolve to an existing `.dvc` sidecar whose `outs` entry matches the filename; forms must carry a page, sheet, section, or question locator.

## §4 Invariants & assumptions

- Inherits `STANDING.md §4`.
- **Cambodia 2019-20** (`lsms_library/countries/Cambodia/_/CONTENTS.org:286-312`, `Cambodia/2019-20/_/food_acquired.py:1-36`): `hh_sec_5.dta` is a single 7-day consumption grid (items 01–64; 96,768 rows = 1,512 HH × 64 items, unique on `(HHID, food_consumption_roster_1__id)`). `s05q04` records one total 7-day quantity apportioned by value share between `s='purchased'` (`s05q05`) and `s='produced'` (`s05q06`, own production + wages in kind + gifts + free collections). Both sources share the same 7-day window, so `within_wave_variation` is blank.
- **EthiopiaRHS 1989–1997** (`lsms_library/countries/EthiopiaRHS/_/CONTENTS.org:1287-1325`, `1595-1655`, `2345-2360`):
  - `1989` (`food89.dta`): single weekly food module per household; `ERHS_hhquestionnaire_1989.pdf` (image-only scan, visually read on PDF pp. 38–40) prints `E 3. Wekkly Food Consumption` (`E 3.1`–`E 3.3`: `"Did your family eat any of the following during the last seven days :"`). Only one 1989 village form (cover cropped, matching Debre Berhan's C/D/E sections) is held locally; `1989 Survey Instruments by Village.pdf` pp. 1–6 documents weekly food consumption modules (`E3`, `E1`, `A17`) across all six documented villages, corroborated by `food89.dta` variable labels (`Quantity consumed last week`, `Unit measure(local) of quantity consumed last week`, `Value(Birr) of Quantity consumed last week`). D8 bulk-purchase fields (`amount80`, `exp80`, `amount79`, `exp79`) are not read by `food_acquired`.
  - `1994a`, `1995`, `1997` (`food1.dta`, `food3.dta`, `food4.dta`): Part III Section 6 (`FOOD EXPENDITURE AND CONSUMPTION`) held and read directly in each wave's own PDF (`1994a` pp. 64, 66; `1995` pp. 63, 65; `1997` pp. 81, 84). All three ask about food bought for consumption or consumed from own stock `IN THE LAST WEEK` across purchased (`q36_2*`), own harvest/stock (`q36_3*`), and gift/loan/wage-in-kind/barter (`q36_4*`). Prepared-food and 4-month / since-last-visit bulk-purchase questions (`Q11`/`Q12–Q14` in 1994a; `Q9`/`Q10–Q12` in 1995 and 1997) are not read by `food_acquired`.
  - `1994b` (`food2.dta`): `ERHS_hhquestionnaire_1994b.pdf` blob is not held in local L1 cache; promoted only to `variable-label` off `food2.dta` `q36_2c` (`'Expenditure for food in the last week'`) and `Overview and Acknowledgements and Data Description.pdf` p. 17 (`'all food consumption in the last week'`), never inferring `questionnaire` from sibling rounds.
- **GhanaSPS 2009-10, 2013-14, 2017-18**: questionnaires are not held in local L1 cache; all three rows remain `not-recorded`.
- **Promoter & live-count coupling**: running `scripts/promote_recall_records.py` regenerates the corpus-count header comment (`Only 62 of the corpus's 73 stated windows are questionnaire-grade.`) in all 20 `lsms_library/countries/*/_/recall.yml` files (`tests/test_recall_record.py::TestPromotion::test_the_committed_yaml_is_what_the_csv_generates`), and `tests/test_recall_period.py::TestCoverage::test_the_guide_states_the_live_count` requires `docs/guide/recall.md` to match the live convertible count (`**68 of 76**`).

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Recall evidence rows | extend | Update 6 rows in `.coder/coverage/food_recall.csv`; keep GhanaSPS ×3 `not-recorded`. |
| Packaged `_/recall.yml` files | reuse | Generate strictly via `scripts/promote_recall_records.py` (never hand-edited). |
| Coverage prose counts | extend | Update `.coder/coverage/food_recall.org` and `docs/guide/recall.md` to live counts (`62 of 73` questionnaire, `68 of 76` convertible). |
| Verification test suite | new | Add `tests/test_gh1084_nonisa_food_recall.py` mirroring `tests/test_gh1950_food_recall_questionnaires.py` plus held-data `period='day'` and zero-hash-movement checks. |

## §6 Open questions for the human

- `EthiopiaRHS 1994b` can be upgraded from `variable-label` to `questionnaire` once `1994b/Documentation/ERHS_hhquestionnaire_1994b.pdf` is inspected from S3.
- `GhanaSPS` `2009-10`, `2013-14`, and `2017-18` remain the final 3 `not-recorded` cells in the corpus until their held questionnaires (`Household_questionnaire_Part_B.pdf`, `ISSER_Yale_Part B_WAVE II.docx`, `HH_Questionnaire_23_10.docx`) are read from S3.

---
### Phase 3 — verification

- `.coder/coverage/food_recall.csv` — OK (§§1–4): 6 cells promoted (`Cambodia 2019-20` and `EthiopiaRHS 1989/1994a/1995/1997` to `questionnaire`, `EthiopiaRHS 1994b` to `variable-label`), 3 `GhanaSPS` cells kept `not-recorded`, all citations pass `tests/test_gh2036_food_recall_citations.py`.
- `lsms_library/countries/*/_/recall.yml` — OK (§§2, 4): regenerated via `scripts/promote_recall_records.py`; `--check` exits 0; `tests/test_recall_record.py::TestPromotion` passes; 0 of 490 Country hashes, 0 of 2,303 Wave hashes, and 0 of 18 `_BUILD_TRANSFORMS` closures moved.
- `.coder/coverage/food_recall.org` & `docs/guide/recall.md` — OK (§§2, 5): live counts updated (`questionnaire 62 · variable-label 5 · config-comment 6 · filename 0 · not-recorded 3`; `62 of 73` stated; `68 of 76` convertible; `68 of 76` `n_items_delivered`).
- `tests/test_gh1084_nonisa_food_recall.py` — OK (§5): source-free record/locator/promoter/hash-exclusion checks plus `@pytest.mark.requires_s3` held-data `attrs['recall']` and `period='day'` scaling checks pass 100%.
