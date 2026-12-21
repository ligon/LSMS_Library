# Prior-Art Ledger — GH #2204, the Ethiopian leap year (sweep calendar lane, 2026-12-20)

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md` and the country
> `CONTENTS.org` rather than re-copying.

**Search tier used:** ripgrep+git floor. The `gitnexus` MCP server failed to
connect (`CONNECTION_CLOSED`); call sites were swept with `rg` (below).

## §1 Task, restated

`lsms_library/calendars.py` converts Ethiopian-calendar (EC) dates to
Gregorian. Its leap predicate `is_ethiopian_leap_year` returned
`year % 4 == 0`; the true rule is `year % 4 == 3` (Pagume has 6 days in 1999,
2003, 2007, ... EC; 1 Meskerem 2000 was 12 September 2007). The leap-day
count in `ethiopian_to_jdn` (`(year - 1) // 4`) was consistent with the wrong
predicate, so every date in an EC year divisible by 4 came back one day
early. Pagume 6 was refused in a true leap year and accepted in a year
divisible by 4. Fix the predicate, the count and the doctests, and correct
`tests/test_ethiopian_calendar.py`, which pinned the wrong dates. Then
measure every served value that moves: Ethiopia 2013-14 `household_roster`
`Age` (the only day-level consumer) and `household_characteristics`, and
every Ethiopia, EthiopiaRHS and other table whose cache hash the edit moves.
Maintainer ruling (2026-12-20): fixed in this release, riding the pending
corpus re-warm.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `is_ethiopian_leap_year` | `lsms_library/calendars.py:99` | leap predicate | pinned the wrong rule (`test_ethiopian_calendar.py` at base) | **fixed**: `% 4 == 3` |
| `ethiopian_to_jdn` | `calendars.py:118` | EC date to JDN; epoch 1724221 (R.D. 2796) | pinned the wrong dates | **fixed**: leap days before year Y are `Y // 4` |
| `ethiopian_to_gregorian`, `jdn_to_gregorian` | `calendars.py:166`, `:148` | EC to `date` | doctests (2 of 3 failed at base) | reuse; doctest corrected |
| `parse_ethiopian_month`, `disambiguate_two_digit_eth_year` | `calendars.py:79`, `:179` | month names; 2-digit EC year | yes | unchanged (no leap dependence) |
| W2 `Age` hook | `countries/Ethiopia/2013-14/_/mapping.py:44-90` | EC date of birth to Gregorian; an impossible day falls back to day 1 (`:84-89`) | `test_gh2204_ethiopian_leap.py` (new) | unchanged; the only served day-level consumer (`.coder/ledger/1045-calendar-inventory.org:524,594`) |
| `parse_datetime(calendar='ethiopian')` | `lsms_library/datetime_parse.py:945` (date kind), `:748` (month names) | the build-time parser's EC route | `test_gh1045_parse_datetime.py` | unchanged; no served spec uses the EC date kind (W4/W5 `interview_date` declare `calendar: gregorian`) |
| `_greg_month` / `_ETH_MONTH_TO_GREG`, `_audit_crop_month` | `countries/Ethiopia/_/ethiopia.py:1482-1530` | crop months: fixed month relabel; audit calls `parse_datetime(kind='month')` | yes | not affected: no day arithmetic |
| GH #2192 own converter (`w3cal2.py`, `w5_recal.py`) | `.coder/ledger/2192-ethiopia-w5-dates.md` §3 on `sweep/ethiopia-2192-20261220` | Calendrical Calculations, fixed day = 2795 + 365(y-1) + floor(y/4) + 30(m-1) + d | that ledger's checks | agrees with the fixed count (`y // 4`); not reused (analysis script) |

Other copies of the rule: `rg -n '% *4' lsms_library` finds none in date code.
EthiopiaRHS never imports `calendars`; its EC years appear only as variable-name
suffixes (`lvsval80`, `lsu80`; `1045-calendar-inventory.org:528,554`).

## §3 Definitions & conventions in force

- EC leap year: `year % 4 == 3`, no century exception (Coptic rule; EC = Coptic + 276). Leap years end in the September before a Gregorian leap year.
- W2 `Age` reference: nominal 1 July 2013, not a recorded interview date (`Ethiopia/_/CONTENTS.org` § "ESS2 (2013-14): roster age and the household-cover interview date (GH #1045)").
- `age_handler` returns `round(days / 365.25, 2)` (`local_tools.py:5398`); the served `Age` is Int64 via `.round()`, which rounds half to even (`country.py:12820,12885`, `_enforce_canonical_dtypes`).
- `household_characteristics` brackets: `transformations.age_intervals`, `[0,4), [4,9), [9,14), [14,19), [19,31), [31,51), [51,inf)`.
- Cache: `Wave._input_hash` folds the wave and country `framework_imports_fingerprint`; `build_transforms_fingerprint(table)` folds the tagged roots (CLAUDE.md § "Cache Behavior", § "Dates").

## §4 Invariants & assumptions

- The tests must not take expected dates from the code under test. `MESKEREM_1` in `test_ethiopian_calendar.py` is a literal table. It is checked against a Julian-calendar derivation (1 Meskerem = 29 August Julian, or 30 August in the Julian year before a Julian leap year; Gregorian year = EC + 7). That derivation shares no code with `calendars.py` and is anchored on Julian 1582-10-05 = Gregorian 1582-10-15.
- `convertdate` is not installed in the mounted venv (checked on the node), and the shared image was not changed. `test_agrees_with_convertdate_when_installed` skips there.
- The W2 hook's fallback (`mapping.py:84-89`) means a refused Pagume 6 is served as Pagume 1, not dropped. The release holds no Pagume 6 birth, so neither the base nor the fixed rule reaches it on real data.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| EC to Gregorian | fix in place (`calendars.py`) | one module, one consumer chain; a second converter would duplicate it |
| expected dates in tests | new literal table + independent Julian derivation | the old tests pinned the bug; converter output cannot be the oracle |

## §6 Open questions for the human

None blocks this item. For the coordinator, not a ruling:

- Once both branches merge, the GH #2192 text on `sweep/ethiopia-2192-20261220` speaks in the present tense of a fixed defect. `CONTENTS.org:3856` on that branch reads "`lsms_library.calendars.ethiopian_to_gregorian` returns dates one day early in Ethiopian years divisible by 4 ... (reported separately)". Its ledger has the same wording (§2 row `ethiopian_to_gregorian`, §5, and items 3 and the quoted CONTENTS draft). After merge it should read "returned ... before GH #2204". `git merge-tree` against that branch is clean, so this is wording, not a conflict.
- Observation, out of scope: the Int64 cast rounds `Age` half to even, so 69.50 is served as 70 but 68.50 as 68. That is why a 0.01-year move can change a served integer.

---
## Measurements (cold, private data roots, base `04325397a` against head `034eb5c6e`)

Steps on Slurm job 43569066 (n0168.savio4). Outputs are under
`/global/scratch/users/ligon/tmp/sue-compute/out/` (`cal-mbase`, `cal-mh034e`,
`cal-dob`, `cal-logs`), and scripts are in `scripts-calendar/`.

### Converter, every day of EC 1900-2100 (stdlib only, against the Julian derivation)

| | base | head |
|---|---|---|
| dates disagreeing | 18,615, all in EC years divisible by 4 | 0 |
| leap flag wrong | 101 years | 0 |
| Pagume 6 accepted wrongly / refused wrongly | 51 / 50 | 0 / 0 |
| doctests failing | 2 of 3 | 0 of 3 |

### Ethiopia 2013-14 `household_roster`, three layers

Layer 1 (`dob.py`): the raw `sect1_hh_w2` was run through the W2 hook with the base and head converters.

| EC birth year | rows | dates moved |
|---|---|---|
| `% 4 == 0` (1900 to 2004) | 169 | 169, each +1 day |
| `% 4 == 3` | 169 | 0 |
| `% 4 in (1, 2)` | 267 | 0 |
| no complete EC date | 25,553 | 0 |
| total | 26,158 | 169 |

Pagume births: 4 (days 1 and 5), none on Pagume 6.

Layer 2 (L2 parquets, fractional `Age`): the wave parquet and the country parquet each move 33 rows, every one by -0.01 years, all in 2013-14. The other four waves' parquets are equal. Of the 33, one crosses a half-year: individual `12010208880040111401` (household `120102088800401114`, raw id), born 23 Tahsas 1936 EC, which is 2 January 1944, not 1 January. Against the 1 July 2013 reference it was 69.50 years and is now 69.49.

Layer 3 (API):

| table | result |
|---|---|
| `household_roster` | 126,376 rows both sides; 1 `Age` cell moves, 70 to 69 (that individual) |
| `household_characteristics` | frame-equal (25,528 rows): the person stays in 51+ |
| other 22 built Ethiopia tables | frame-equal: `anthropometry`, `assets`, `cluster_features`, `community_prices`, `crop_production`, `food_acquired`, `food_coping`, `food_expenditures`, `food_prices`, `food_quantities`, `food_security`, `housing`, `individual_education`, `interview_date`, `livestock`, `nutrition`, `people_last7days`, `plot_features`, `plot_inputs`, `plot_labor`, `sample`, `shocks` |
| 17 built EthiopiaRHS tables | frame-equal: `anthropometry`, `assets`, `cluster_features`, `community_prices`, `consumption`, `crop_production`, `food_acquired`, `food_expenditures`, `food_prices`, `food_quantities`, `hhsize`, `household_characteristics`, `household_roster`, `income`, `livestock`, `plot_features`, `sample` |
| `panel_ids` (both countries; its hash moves with the rest) | not built: it reads the committed `_/panel_ids.json` / `updated_ids.json`, which `git diff 04325397a..HEAD` leaves untouched, so it cannot move |

Brackets crossed: 0. Households whose `household_characteristics` move: 0.

### Cells outside Ethiopia whose hash moves

Built with `scripts-calendar/others.py` in its own private root per arm (steps `cal-obase`, `cal-ohead`), then compared with `assert_frame_equal(check_exact=True)`. This covers 36 cells: the `interview_date` of the 28 other countries that declare it (all waves), and the 8 internal-operand cells restricted to their operand waves. The other waves of those 8 tables keep their wave hashes, so their content cannot move.

| result | cells |
|---|---|
| frame-equal | 34 cells, 1,203,463 rows: `interview_date` of Albania, Azerbaijan, Benin, Burkina Faso, Cambodia, CotedIvoire, GhanaLSS, Guinea-Bissau, Guyana, India, Iraq, Kosovo, Liberia, Malawi, Mali, Niger, Nigeria, Pakistan, Senegal, Serbia, South Africa, Tajikistan, Tanzania, Timor-Leste, Togo, Uganda; Burkina Faso, Mali and Niger `household_roster` (2018-19, 2021-22); Malawi `crop_production` (2016-17), Mali (2014-15, 2017-18), Niger (2014-15), Tanzania (2019-20, 2020-21); Uganda `shocks` (its seven operand waves) |
| raises identically in both arms | Nepal and Peru `interview_date` (`Could not materialize ... no configured wave source`; Nepal holds no microdata) |

Nothing outside Ethiopia 2013-14 `household_roster` moves.

### Hash probe (`scripts-calendar/hashprobe.py`, `hashcmp.py`), whole corpus

Prediction, written from the direct fingerprints (`fp.py`) before the corpus probe was read: every Ethiopia table (through `2013-14/_/mapping.py`'s import fingerprint), plus every country's `interview_date` (through `btf('interview_date')`), and nothing else. The probe showed one more thing, which I had not predicted: 8 internal-operand cells.

| | moved | which |
|---|---|---|
| `Country._table_cache_hash` | 61 of 559 | Ethiopia 25 of 25; `interview_date` in all 29 countries that declare it; 8 internal-operand cells: Burkina Faso, Mali and Niger `household_roster`, Malawi, Mali, Niger and Tanzania `crop_production`, Uganda `shocks`. EthiopiaRHS 0 |
| `Wave._input_hash` | 143 of 2,345 (30 `None` both sides) | Ethiopia 33 (all 25 of 2013-14, plus `interview_date` and `crop_production` in each other wave); every other country's `interview_date` waves; the operand waves of the 8 cells |
| `build_transforms_fingerprint` | 2 of 45 | `interview_date` and the unscoped `<all>` |
| `framework_imports_fingerprint`, country level | 0 of 38 | |
| `framework_imports_fingerprint`, wave level | 1 of 148 | Ethiopia 2013-14 |

Positive control (base plus a no-op statement in `local_tools.df_data_grabber`): 559 of 559, 2,315 of 2,345 (30 `None`), 45 of 45 `btf`, 11 of 38 country `fwimp`, 61 of 148 wave `fwimp`. The probe sees the edits it should.

Where `calendars.py` sits: it is not tagged, but it is in two closures. (a) `framework_imports_fingerprint` of `Ethiopia/2013-14/_/mapping.py`, which imports it, so every Ethiopia table moves. (b) The `build_transform` closure of `datetime_parse.parse_datetime`, a root tagged `tables=CALENDAR_TABLES` whose function-local `from .calendars import ...` `_import_map` resolves, so every country's `interview_date` moves. The same closure is folded by `explicit_build_dependency_fingerprint(parse_datetime)` into the internal date and month operand tokens (`datetime_parse.py:119-184`), which moves the 8 cells.

### What later commits change

The measurements, the hash probe and the 61-file suite ran at `034eb5c6e`. Later commits touch only `tests/`, `Ethiopia/_/CONTENTS.org` and this ledger. None of those is a hash input: `CONTENTS.org` is in `country._ORG_HASH_SKIP`, and `tests/` and `.coder/` are outside the config tree.

### Merge-tree (read-only, `git merge-tree --write-tree <branch> HEAD`, origin heads fetched 2026-12-20)

Every branch was clean. The four that share a file with this branch: `sweep/ethiopia-2192-20261220` `8104131fa`, `sweep/a5-sale-screen-20261220` `e43ea2f1a` and `sweep/framework-20261220` `5f00a1cf1` (each touches `Ethiopia/_/CONTENTS.org`). Also clean, with no shared file: cache `09ebe74ab`, ehcvm-a `b95f77bdb`, ehcvm-b `63440d79e`, framework-g123 `5569ab5b8`, input-partial `cff6d8509`, labor-gate `930989fb7`, malawi-ethiopia `0d47d3c40`, mwe-followup `7b32c2e3f`, nigeria-niger `191d146ee`, uganda-rulings `044fd8dfb`, uganda-u15 `25cbe727c`.

### Tests

Node step `cal-tst` (head `034eb5c6e`, `-n 3 --dist=loadfile`, BLAS pinned, `LSMS_BUILD_WORKERS=1`, private root) ran 61 files. Those were every `tests/*ethiop*` file plus `test_gh2204_ethiopian_leap.py`, `test_gh1045_parse_datetime.py` (including `TestScopedTag`), `test_age_handler.py`, `test_gh1606_finalized_datetime.py`, `test_gh798_datetime_mixed.py` and `test_build_transform_hash.py`. Result: **1,400 passed, 6 skipped**. The skips were the `convertdate` cross-check, which is not installed, and five cache-gated `interview_date` tests ("not cached here": Mali and Tanzania in `test_gh798` and `test_gh1045`, Ethiopia in `test_gh1038`).

Step `cal-t2204` at `d3d8d2c77`, which adds the served-`Age` pin, ran `test_gh2204_ethiopian_leap.py` and `test_ethiopian_calendar.py`: **141 passed, 1 skipped** (`convertdate`). The `requires_s3` test built the roster cold and passed. With the base `calendars.py` swapped in, 6 of the 7 tests in `test_gh2204_ethiopian_leap.py` fail: the doctests, the year-divisible-by-4 birth, both Pagume 6 cases, 23 Tahsas 1936, and the served `Age` (70). The remaining one, which checks that years not divisible by 4 do not move, passes by design.

Stdlib-only run on the login node, with `calendars.py` loaded by path: head 134 passed, 1 skipped; base 37 failed.

`git diff --check 04325397a...HEAD`: clean.

### Mutants

Step `cal-mut` ran in a clone of `034eb5c6e`. Each mutant was applied to the clone, the three calendar test files were run (`test_ethiopian_calendar.py`, `test_gh2204_ethiopian_leap.py`, `test_gh1045_parse_datetime.py`; `-n 2 --dist=loadfile`), and the file was restored. Log: `out/cal-mut/mutants_2204.log`. Unmutated, the three files give 225 passed and 3 skipped.

| mutant (by description) | failed |
|---|---|
| predicate reverted alone (`% 4 == 0`), count kept | 49 |
| leap-day count reverted alone (`(year - 1) // 4`), predicate kept | 37 |
| both reverted (the base bug) | 42, including every literal New Year row for a year divisible by 4 |
| Pagume maximum swapped (5 in a leap year, 6 otherwise) | 28 |
| Pagume always 6 days | 9 (the six common-year rejections, the every-day check, the parser's literal dates, and the W2 fallback) |
| predicate `% 4 == 2` | 40 |
| W2 hook: no fallback to Pagume 1 (an impossible day gives no date of birth) | 1 (`test_w2_pagume_6_of_a_common_year_falls_back_to_pagume_1`) |

Every mutant is caught, and the clone was clean after the last restore.

A stdlib-only run on the login node (calendars loaded by path) agrees on the converter mutants. There the predicate alone fails 45, the count alone 33, the Pagume swap 24, `% 4 == 2` 37, Pagume always 6 fails 7, and both reverted 37. The counts are lower because that run has no `test_gh1045` or W2 hook tests.

---
### Phase 3 — verification

- `is_ethiopian_leap_year` — OK (anchored on §3): `% 4 == 3`, checked every day of EC 1900-2100 against the Julian derivation.
- `ethiopian_to_jdn` — OK (§2, §3): `Y // 4` leap days; this agrees with the GH #2192 ledger's independent formula.
- `tests/test_ethiopian_calendar.py` — OK (§4): its expected values are literals and an independent derivation, not converter output.
- `tests/test_gh2204_ethiopian_leap.py` — OK (§2): pins the W2 hook (Pagume 6 in a leap and a common year, a birth in a year divisible by 4, 23 Tahsas 1936) and, gated on credentials, the one served `Age`.
- No REINVENTION: the 2192 converter is an analysis script, not library code.

---
## Draft PR body

```markdown
Resolves #2204

`calendars.is_ethiopian_leap_year` returned `year % 4 == 0`. The Ethiopian rule is `year % 4 == 3`: Pagume has six days in 1999, 2003, 2007 ... EC, and 1 Meskerem 2000 was 12 September 2007. The leap-day count in `ethiopian_to_jdn` matched the wrong predicate, so every date in an EC year divisible by 4 converted one day early. Pagume 6 was also refused in a real leap year and accepted in a year divisible by 4. The tests pinned the wrong dates.

**Change**
- `lsms_library/calendars.py`: the predicate is now `% 4 == 3`, and the leap days before year Y are `Y // 4`. The doctest is corrected.
- `tests/test_ethiopian_calendar.py`:
  - a literal 1 Meskerem table for 1996-2017 EC, and every day of EC 1900-2100 checked against a Julian-calendar derivation that shares no code with the module;
  - Pagume 6 accepted in 1999, 2003, 2007, 2011 and 2015, and refused in 2000, 2004, 2008, 2012, 2016 and 2006;
  - a `convertdate` cross-check when that package is installed (it is not in the venv, and was not added).
- `tests/test_gh1045_parse_datetime.py`: the parser's Ethiopian date kind, against literal dates.
- `tests/test_gh2204_ethiopian_leap.py`: the doctests, the Ethiopia 2013-14 `Age` hook (a birth in a year divisible by 4, Pagume 6 in a leap year and in a common year, 23 Tahsas 1936), and a `requires_s3` pin of the one served `Age` that moves.
- `Ethiopia/_/CONTENTS.org`: a dated entry under the ESS2 section.
- `.coder/ledger/sweep-calendar-20261220.md`: the ledger.

**What it moves.** Measured cold, development `04325397a` against this branch, each in a private root.
- The only served value that converts Ethiopian dates day by day is the ESS2 (2013-14) date of birth.
  - Of 605 roster rows with a complete EC date of birth, the 169 born in a year divisible by 4 move one day later.
  - 33 fractional ages fall by 0.01.
  - One served `Age` moves, 70 to 69: individual `12010208880040111401`, born 23 Tahsas 1936 EC (2 January 1944). Against the nominal 1 July 2013 reference that person was 69.50, which the Int64 cast rounds half to even.
- No Pagume 6 birth exists in the release.
- `household_characteristics` is frame-equal.
- Every other built Ethiopia table (22) and EthiopiaRHS table (17) is frame-equal. `panel_ids` reads committed JSON this branch does not touch.
- So are the 36 other cells whose hash moves: `interview_date` in 28 other countries, plus 8 internal date/month operand cells in Burkina Faso, Mali, Niger, Malawi, Tanzania and Uganda. 34 of them are equal (1,203,463 rows). Nepal and Peru raise identically on both sides.

**Cache.** `calendars.py` is in the import fingerprint of `Ethiopia/2013-14/_/mapping.py`, and in the closure of `parse_datetime`, which the `interview_date` build fingerprint and the internal operand tokens fold.

| hash | moved |
|---|---|
| `Country._table_cache_hash` | 61 of 559: Ethiopia 25 of 25, `interview_date` in all 29 countries, and the 8 operand cells |
| `Wave._input_hash` | 143 of 2,345 |
| `build_transforms_fingerprint` | 2 of 45 |
| country-level `framework_imports_fingerprint` | 0 of 38 |

A positive control moves 559, 2,315, 45 and 11. The fix rides the pending corpus re-warm (maintainer ruling, 2026-12-20).

**Tests.** On the compute node: 61 test files, 1,400 passed, 6 skipped (`convertdate`, plus five cache-gated `interview_date` tests). The new tests also pass at the tip: 141 passed, 1 skipped. Seven mutants of the converter and the W2 hook each fail between 1 and 49 of these tests. The base bug itself fails 42.

**Note for merge.** `sweep/ethiopia-2192-20261220` (PR #2198) describes this defect in the present tense ("returns dates one day early"). Its wording should become past tense once this lands. There is no textual conflict: `git merge-tree` is clean.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
```

## Draft close comment for #2204

```markdown
Fixed by PR #NNNN (`sweep/calendar-20261220`). The leap rule is `year % 4 == 3`, and the leap-day count is `year // 4`. The tests pin a literal 1 Meskerem table and an independent Julian derivation over every day of EC 1900-2100, including Pagume 6 in leap and common years.

Measured cold against `04325397a`, in the served data:
- One ESS2 (2013-14) `household_roster` `Age` moves, 70 to 69. That person was born 23 Tahsas 1936 EC, which is 2 January 1944, not 1 January.
- 169 W2 dates of birth move one day later, and 33 fractional ages fall by 0.01.
- `household_characteristics` and every other Ethiopia and EthiopiaRHS table are unchanged.
- So is every other country's `interview_date`.

The cache cost (Ethiopia, every `interview_date`, eight operand cells) rides the pending corpus re-warm. Details: `.coder/ledger/sweep-calendar-20261220.md` and `Ethiopia/_/CONTENTS.org` (2026-12-20).
```
