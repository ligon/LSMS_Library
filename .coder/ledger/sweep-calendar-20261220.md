# Prior-Art Ledger — GH #2204, the Ethiopian leap year, and two ESS2 month spellings (sweep calendar lane, PR #2222, 2026-12-20/21)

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

Round 2 (PR #2222 review `6f8a574d`, coordinator 2026-12-21): the month lookup
`calendars._ETH_MONTH_LOOKUP` did not know `Miaziya` and `Nehassie`, the
spellings ESS2's `hh_s1q04g_2` uses for months 8 and 12, so every ESS2 birth in
Miyazya or Nehase was undated. Add both in this PR, measure again, correct
the "605 complete dates" sentence (605 are the *convertible* ones), take the
three nits, merge GitHub development (`2772e8a67`, PR #2198 merged) and put
#2198's text about the converter in the past tense.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `is_ethiopian_leap_year` | `lsms_library/calendars.py:103` | leap predicate | pinned the wrong rule (`test_ethiopian_calendar.py` at base) | **fixed**: `% 4 == 3` |
| `ethiopian_to_jdn` | `calendars.py:124` | EC date to JDN; epoch 1724221 (R.D. 2796) | pinned the wrong dates | **fixed**: leap days before year Y are `Y // 4` |
| `ethiopian_to_gregorian`, `jdn_to_gregorian` | `calendars.py:172`, `:154` | EC to `date` | doctests (2 of 3 failed at base) | reuse; doctest corrected |
| `parse_ethiopian_month`, `disambiguate_two_digit_eth_year` | `calendars.py:83`, `:185` | month names; 2-digit EC year | yes | year helper unchanged (no leap dependence) |
| `_ETH_MONTH_LOOKUP` | `calendars.py:66` | month name to 1-13 | known names only | **extended** in round 2: `miaziya`, `nehassie`. Its two readers: the W2 hook (`mapping.py:70`) and the parser's month-name path (`datetime_parse.py:748`), which only `ethiopia.py:1506` reaches with `calendar='ethiopian'`, passing numeric codes and a `<non-numeric month code>` mask, never a month name. No other Ethiopian month parse in Ethiopia or EthiopiaRHS (`rg -i 'miaz|nehas|parse_ethiopian_month'`); the W5 community-price dates of the #2192 research were converted in analysis scripts, not library code |
| W2 `Age` hook | `countries/Ethiopia/2013-14/_/mapping.py:44-90` | EC date of birth to Gregorian; an impossible day falls back to day 1 (`:84-89`) | `test_gh2204_ethiopian_leap.py` (new) | unchanged; the only served day-level consumer (`.coder/ledger/1045-calendar-inventory.org:524,594`) |
| `parse_datetime(calendar='ethiopian')` | `lsms_library/datetime_parse.py:945` (date kind), `:748` (month names) | the build-time parser's EC route | `test_gh1045_parse_datetime.py` | unchanged; no served spec uses the EC date kind (W4/W5 `interview_date` declare `calendar: gregorian`) |
| `_greg_month` / `_ETH_MONTH_TO_GREG`, `_audit_crop_month` | `countries/Ethiopia/_/ethiopia.py:1482-1530` | crop months: fixed month relabel; audit calls `parse_datetime(kind='month')` | yes | not affected: no day arithmetic |
| GH #2192 own converter (`w3cal2.py`, `w5_recal.py`) | `.coder/ledger/2192-ethiopia-w5-dates.md` §3 on `sweep/ethiopia-2192-20261220` | Calendrical Calculations, fixed day = 2795 + 365(y-1) + floor(y/4) + 30(m-1) + d | that ledger's checks | agrees with the fixed count (`y // 4`); not reused (analysis script) |

Other copies of the rule: `rg -n '% *4' lsms_library` finds none in date code.
EthiopiaRHS never imports `calendars`; its EC years appear only as variable-name
suffixes (`lvsval80`, `lsu80`; `1045-calendar-inventory.org:528,554`).

## §3 Definitions & conventions in force

- EC leap year: `year % 4 == 3`, no century exception (Coptic rule; EC = Coptic + 276). Leap years end in the September before a Julian leap year (round-2 nit: "Gregorian" fails at 2100).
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

- *(Round 1, now resolved; see the next bullet.)* Once both branches merge, the GH #2192 text on `sweep/ethiopia-2192-20261220` speaks in the present tense of a fixed defect. `CONTENTS.org:3856` on that branch reads "`lsms_library.calendars.ethiopian_to_gregorian` returns dates one day early in Ethiopian years divisible by 4 ... (reported separately)". Its ledger has the same wording (§2 row `ethiopian_to_gregorian`, §5, and items 3 and the quoted CONTENTS draft). After merge it should read "returned ... before GH #2204". `git merge-tree` against that branch is clean, so this is wording, not a conflict.
- *Done in round 2* (commit `50687e5c0`, after merging GitHub development): #2198's text now says the converter *was* one day early before GH #2204, in `CONTENTS.org` (the ESS3 benchmark note) and in `.coder/ledger/2192-ethiopia-w5-dates.md` (§2, §5, §N item 3 and the draft correction comment). That ledger's §2 also records that the one-day error sat in the leap-day count, `(year - 1) // 4` at the then-current `calendars.py:137`; the predicate at `:111` alone moves no date.
- *Corrected in round 2* (nit 3): the 70 to 69 move is the age crossing a half-year (69.50 to 69.49). Ordinary half-up rounding gives the same result, so the half-to-even rule is not the cause, as round 1 said here.

---
## Measurements, round 1 (cold, private data roots, base `04325397a` against head `034eb5c6e`, the leap fix alone)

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
| not convertible before round 2 | 25,553 | 0 (25,471 without all three parts; 50 spelled `Miaziya` or `Nehassie`; 32 with day 99. Round 1 wrote "no complete EC date", which was wrong for the 82) |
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

Round 2: the measurements and hash probe ran at `32f54045a`. After it come the merge of GitHub development (`4d1450620`, whose own changes belong to PRs #2198 and #2199 and touch no Ethiopia or EthiopiaRHS code) and commits that touch only `tests/`, `Ethiopia/_/CONTENTS.org` (hash-skipped) and ledgers. The 61-file suite and the calendar tests ran at `9c05698de`, after the merge.

### Merge-tree (read-only, `git merge-tree --write-tree <branch> HEAD`, origin heads fetched 2026-12-20)

Every branch was clean. The four that share a file with this branch: `sweep/ethiopia-2192-20261220` `8104131fa`, `sweep/a5-sale-screen-20261220` `e43ea2f1a` and `sweep/framework-20261220` `5f00a1cf1` (each touches `Ethiopia/_/CONTENTS.org`). Also clean, with no shared file: cache `09ebe74ab`, ehcvm-a `b95f77bdb`, ehcvm-b `63440d79e`, framework-g123 `5569ab5b8`, input-partial `cff6d8509`, labor-gate `930989fb7`, malawi-ethiopia `0d47d3c40`, mwe-followup `7b32c2e3f`, nigeria-niger `191d146ee`, uganda-rulings `044fd8dfb`, uganda-u15 `25cbe727c`.

Round 2, at `e92c1bee8` (after the merge of GitHub development `2772e8a67`), against every `refs/heads/sweep/*` branch: 24 of 26 merge cleanly. Those that share a file with this branch, all on `Ethiopia/_/CONTENTS.org` and all clean:
- `a5-sale-screen-20261220` `e43ea2f1a`
- `framework-20261220` `ef6d7bbe4`

Clean, with no shared file:
- cache `63ec2458c`
- ehcvm-a `b95f77bdb`
- ehcvm-a-followup-20261221 `1ca619a01`
- ehcvm-b `e779250ac`
- ehcvm-b-main-20261221 `028757d9f`
- ehcvm-shocks-20261218 `54107d7af`
- ethiopia-2192 `8104131fa` (merged)
- ethiopia-kg-20261221 `c5c94380e`
- followups-pr-20261219 `6024393cc`
- framework-g123 `5569ab5b8`
- input-partial `40e8da54c`
- labor-gate `286a323c0`
- malawi-ethiopia `0d47d3c40`
- metrology-20261218 `81cbbfb08`
- mwe-followup `c88401677`
- nigeria-niger `ef887cb04`
- notes-20261218 `881cc6f27`
- tanzania-20261218 `13a19f0f5`
- tanzania-followups-20261219 `f4e2af1f4`
- uganda-20261218 `26a357fdb`
- uganda-rulings `25c414970`
- uganda-u15 `753004c2c`

**Two conflict, neither in a file this branch touches:** `followups-20261219` `9667ebb97` and `review-followups-20261219` `d1ee0edca`.
- Each conflicts in `AGENTS.md`, the metrology docs, `Uganda/_/CONTENTS.org` and `tests/test_metrology_reader.py`.
- The conflict list is identical against GitHub development `2772e8a67` and against base `04325397a`, so it predates this branch.
- They share `Ethiopia/_/CONTENTS.org` with this branch, and that file merges cleanly.
- Both are stale 12-19 branches: their PR #2172 follow-ups landed through `followups-pr-20261219`, which is clean here.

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

## Measurements, round 2 (cold, private roots, base `04325397a` against `32f54045a`, both fixes)

`32f54045a` is the leap fix plus the two spellings, before the merge of development. The merge brings no Ethiopia or EthiopiaRHS code: `git diff 04325397a 2772e8a67` touches only Ethiopia's `CONTENTS.org` (hash-skipped) among this lane's countries, plus Malawi's `mapping.py`, `food_audit.py` and docs and tests from PRs #2198 and #2199, measured by those lanes. Steps `cal-m32f` (cold build), `cal-dob2`, `cal-cmp2`, `cal-hp32f`, `cal-o32f`; base outputs are round 1's `cal-mbase`, `cal-obase`.

The raw month column first (`rawmonths.py`, step `cal-rawm`): `hh_s1q04g_2` holds 13 spellings. Before round 2, 11 were read, and `Miaziya` (33 rows) and `Nehassie` (25 rows) were not. Day 99 appears 57 times.

Layer 1 (`dob2.py`): the raw `sect1_hh_w2` was run through the W2 hook three times. Each run swapped `ethiopian_to_gregorian` and `parse_ethiopian_month` together: base (`04325397a`), mid (`2acbc5f4a`: leap fixed, spellings missing), and head (`32f54045a`).

| | base to mid (leap year) | mid to head (spellings) | base to head |
|---|---|---|---|
| dates of birth changed | 169 (+1 day) | 0 | 169 |
| newly dated | 0 | 50 (9 in an EC year divisible by 4) | 50 |
| fractional `Age` changed | 33 | 37 | 70 |
| served `Age` changed | 1 (down 1) | 13 (12 down 1, 1 up 1) | 14 |
| `household_characteristics` bracket changed | 0 | 2 | 2 |

Rows with a day, a month and an EC year: 687. Dated: 605 at base and mid, 655 at head. The 82 not dated at mid are 50 with a misspelled month and a valid day and year, and 32 with day 99 (7 of them also misspelled). The 32 not dated at head all have day 99.

Layer 2 (parquets): the 2013-14 wave parquet and the country parquet each move 70 fractional ages, all in 2013-14. Of those, 14 change their rounded value. The other four waves' parquets are equal.

Layer 3 (API), against round 1's base build:

| table | result |
|---|---|
| `household_roster` | 126,376 rows both sides; 14 `Age` cells move, all 2013-14 (listed in `tests/test_gh2204_ethiopian_leap.py::W2_SERVED_AGE_MOVES`) |
| `household_characteristics` | 25,528 rows both sides; 2 rows differ, both 2013-14: household `03020501907018` `M 04-08` 0 to 1 and `M 09-13` 1 to 0; household `12030100107200` `M 09-13` 1 to 2 and `M 14-18` 1 to 0 |
| other 22 built Ethiopia tables | frame-equal (the same 22 as round 1) |
| 17 built EthiopiaRHS tables | frame-equal |
| `panel_ids` | not built; committed JSON untouched |

The 14 served moves:

| pid | month, EC year | served before, now | cause |
|---|---|---|---|
| `12010208880040111401` | Tahsas 1936 | 70, 69 | leap year (the age crossed a half-year) |
| `01030308880060504008` | Nehassie 1995 | 9, 10 | spelling (the one up) |
| `03011408880081615202` | Miaziya 1966 | 40, 39 | spelling |
| `03020508880190701803` | Miaziya 1997 | 9, 8 | spelling; bracket `M 09-13` to `M 04-08` |
| `03050108880150400401` | Miaziya 1969 | 37, 36 | spelling |
| `03050108880150400404` | Miaziya 1999 | 7, 6 | spelling |
| `03052108880080814905` | Miaziya 2004 | 2, 1 | spelling |
| `03090208880250122203` | Miaziya 1993 | 13, 12 | spelling |
| `04140908880050105507` | Miaziya 2003 | 3, 2 | spelling |
| `07011108880040106205` | Miaziya 1995 | 11, 10 | spelling |
| `07061008880090201607` | Miaziya 2001 | 5, 4 | spelling |
| `12010208880040116801` | Miaziya 1959 | 47, 46 | spelling |
| `12030108880010720005` | Miaziya 1992 | 14, 13 | spelling; bracket `M 14-18` to `M 09-13` |
| `12040108880160208606` | Miaziya 1998 | 8, 7 | spelling |

Each spelling move replaces a reported age with an age measured from the date of birth to the nominal 1 July 2013. The household module was fielded in February-April 2014, seven to ten months later (`Ethiopia/_/CONTENTS.org`, ESS2 section). That is why 12 of the 13 fall.

Other cells whose hash moves (`others.py`, step `cal-o32f` against `cal-obase`): the same 36 cells as round 1. 34 are frame-equal (1,203,463 rows), and Nepal and Peru `interview_date` raise the identical error in both arms. This was expected, because the only month-name path the spellings could reach in another country is under `calendar='ethiopian'`, and no other country uses that calendar.

Hash probe at `32f54045a` against base: 61 of 559 tables, 143 of 2,345 waves, 2 of 45 `btf`, 0 of 38 country `fwimp` and 1 of 148 wave `fwimp`. These are **exactly the same sets** that the leap fix moved alone (`034eb5c6e`), so the spellings add no hash. Round 1's positive control stands.

### Round 2 tests and mutants

- Step `cal-tst2` at `32f54045a`: the same 61 files, 1,418 passed, 6 skipped. Step `cal-tst3` at `9c05698de`, the head after the merge and the pins, `-n 4`: 1,419 passed, 6 skipped. In both runs the skips are `convertdate` plus five `interview_date` tests needing a cache, as in round 1.
- Step `cal-t2204b` at `9c05698de` ran `test_gh2204_ethiopian_leap.py`, `test_ethiopian_calendar.py` and `test_gh1045_parse_datetime.py`: 244 passed, 3 skipped. Then `test_gh2204_ethiopian_leap.py` alone, with `calendars.py` swapped:
  - mid (spellings missing): 3 failed. Those are the Miaziya/Nehassie hook test, the 14 served ages and the 2 households.
  - base: 8 failed.
- Mutants (step `cal-mut2`, a clone of `32f54045a`, the three calendar test files; 243 passed unmutated):

| mutant | failed |
|---|---|
| both ESS2 spellings removed | 3 (both spelling parametrizations, the hook test) |
| `Miaziya` mapped to month 7 | 2 |
| `Nehassie` removed alone | 2 |

The clone was clean after the last restore. At that commit the served-age test still pinned only the leap mover; `cal-t2204b` shows that the 14-age pin catches the spelling revert as well.

---
### Phase 3 — verification

- `is_ethiopian_leap_year` — OK (anchored on §3): `% 4 == 3`, checked every day of EC 1900-2100 against the Julian derivation.
- `ethiopian_to_jdn` — OK (§2, §3): `Y // 4` leap days; this agrees with the GH #2192 ledger's independent formula.
- `tests/test_ethiopian_calendar.py` — OK (§4): its expected values are literals and an independent derivation, not converter output.
- `tests/test_gh2204_ethiopian_leap.py` — OK (§2): pins the W2 hook (Pagume 6 in a leap and a common year, a birth in a year divisible by 4, 23 Tahsas 1936) and, gated on credentials, the one served `Age`.
- `_ETH_MONTH_LOOKUP` (round 2) — OK (§2): two spellings the release uses, measured on the raw column; no other reader is a month-name path.
- No REINVENTION: the 2192 converter is an analysis script, not library code.

---
## Draft PR body (round 2; supersedes round 1's)

```markdown
Resolves #2204

Two defects in `lsms_library/calendars.py`'s conversion of Ethiopian-calendar dates. Both reach the served Ethiopia 2013-14 (ESS2) `household_roster`, and through it `household_characteristics`.

**1. The leap year (#2204).** `is_ethiopian_leap_year` returned `year % 4 == 0`. The Ethiopian rule is `year % 4 == 3`: Pagume has six days in 1999, 2003, 2007 ... EC, and 1 Meskerem 2000 was 12 September 2007.
- The leap-day count in `ethiopian_to_jdn` matched the wrong predicate, so every date in an EC year divisible by 4 converted one day early.
- Pagume 6 was refused in a real leap year and accepted in a year divisible by 4.
- The tests pinned the wrong dates.

**2. Two month spellings (found in review).** The month lookup did not know `Miaziya` and `Nehassie`, the spellings that ESS2's date of birth (`hh_s1q04g_2`) uses for months 8 and 12. Every ESS2 birth in Miyazya or Nehase was therefore undated, and served its reported age. Every other spelling in that column was already read. Day 99 is a missing code and stays undated.

**Change**
- `lsms_library/calendars.py`:
  - the predicate is `% 4 == 3`, and the leap days before year Y are `Y // 4`;
  - the doctest is corrected, and the docstring now says Julian leap year;
  - `miaziya` and `nehassie` are added to the month lookup.
- `tests/test_ethiopian_calendar.py`:
  - a literal 1 Meskerem table for 1996-2017 EC, and every day of EC 1900-2100 against a Julian-calendar derivation that shares no code with the module;
  - Pagume 6 accepted in leap years and refused otherwise;
  - every month spelling ESS2 uses;
  - a `convertdate` cross-check when that package is installed (it is not in the venv).
- `tests/test_gh1045_parse_datetime.py`: the parser's Ethiopian date kind, against literal dates.
- `tests/test_gh2204_ethiopian_leap.py`:
  - the doctests;
  - the 2013-14 `Age` hook (a year divisible by 4, Pagume 6 both ways, `Miaziya` and `Nehassie`, day 99);
  - `requires_s3` pins of the 14 served ages and the 2 households that move.
- `Ethiopia/_/CONTENTS.org`: a dated entry under the ESS2 section. #2198's ESS3 note now says the converter *was* one day early before GH #2204.
- `.coder/ledger/2192-ethiopia-w5-dates.md`: the same correction. It also records that the one-day error sat in the leap-day count (`calendars.py:137` at the time).
- `.coder/ledger/sweep-calendar-20261220.md`: the ledger.
- Merges GitHub development at `2772e8a67`.

**What it serves differently.** Measured cold, development `04325397a` against `32f54045a` (both fixes), each in a private root.
- 687 ESS2 roster rows record a day, a month and an EC year. 605 converted before; 655 do now.
- **Leap year:**
  - the 169 of those 605 born in a year divisible by 4 move one day later;
  - 33 fractional ages fall by 0.01;
  - **one served `Age` moves, 70 to 69**: individual `12010208880040111401`, born 23 Tahsas 1936 EC, which is 2 January 1944. Against the nominal 1 July 2013 reference the age was 69.50 and is now 69.49, so it crossed a half-year.
- **Spellings:**
  - 50 more people are dated, 9 of them in a year divisible by 4;
  - 37 fractional ages change;
  - **13 served ages move by a year, 12 down and 1 up**. Each replaces a reported age with one measured to the nominal 1 July 2013, seven to ten months before the interview.
  - Two of the 13 cross a **`household_characteristics`** bracket, both boys: 9 to 8 in household `03020501907018`, and 14 to 13 in `12030100107200`.
- Every other table is frame-equal:
  - the other 22 built Ethiopia tables and all 17 EthiopiaRHS tables (`panel_ids` reads committed JSON);
  - the 36 other cells whose hash moves, at both commits: 34 equal, and Nepal and Peru raise identically.

**Cache.** `calendars.py` is reached two ways:
- the import fingerprint of `Ethiopia/2013-14/_/mapping.py`;
- the closure of `parse_datetime`, which the `interview_date` build fingerprint and the internal operand tokens fold.

| hash | moved |
|---|---|
| tables | 61 of 559: Ethiopia 25, `interview_date` in all 29 countries, and 8 operand cells in Burkina Faso, Mali, Niger, Malawi, Tanzania and Uganda |
| waves | 143 of 2,345 |
| `build_transforms_fingerprint` | 2 of 45 |
| country-level `framework_imports_fingerprint` | 0 of 38 |

The spellings add no hash: these are the same sets as the leap fix alone. A positive control moves 559, 2,315, 45 and 11. The fix rides the pending corpus re-warm (maintainer ruling, 2026-12-20).

**Tests.** On the compute node, at the head:
- 61 files: 1,419 passed, 6 skipped (`convertdate`, plus five `interview_date` tests needing a cache).
- The three calendar files: 244 passed, 3 skipped.
- With `calendars.py` at the round-1 commit (spellings missing), 3 tests fail; at base, 8 fail.
- Ten mutants of the predicate, the count, Pagume, the W2 hook and the spellings are each caught, by 1 to 49 tests.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
```

## Draft close comment for #2204 (round 2)

```markdown
Fixed by PR #2222 (`sweep/calendar-20261220`).

The leap rule is `year % 4 == 3`, and the leap-day count is `year // 4`. The tests pin a literal 1 Meskerem table, plus an independent Julian derivation over every day of EC 1900-2100.

The review also found that the month lookup could not read `Miaziya` and `Nehassie`, ESS2's spellings for months 8 and 12. The same PR adds them.

Measured cold against `04325397a`, in the served data:
- 14 ESS2 (2013-14) `household_roster` ages move.
  - One is from the leap year, 70 to 69: born 23 Tahsas 1936 EC, which is 2 January 1944.
  - 13 are from the spellings, 12 down and 1 up: 50 people are newly dated.
- Two of those cross a `household_characteristics` bracket.
- 169 dates of birth move one day later.
- Every other Ethiopia and EthiopiaRHS table, and every other country's `interview_date`, is unchanged.

The cache cost (Ethiopia, every `interview_date`, eight operand cells) rides the pending corpus re-warm. Details: `.coder/ledger/sweep-calendar-20261220.md` and `Ethiopia/_/CONTENTS.org` (2026-12-20).
```
