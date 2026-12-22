# Prior-Art Ledger -- sweep/agw-uganda-20261221 (AgWelfare Uganda lane: #2182, #2230, #2183)

> Per-task ledger.  Inherits `STANDING.md`, `CLAUDE.md` and
> `lsms_library/data_info.yml`.  Base: GitHub development `8034b77db`.
> Owner: Sue (AgW Uganda owner).

**Search tier used:** ripgrep+git floor (GitNexus MCP: connection closed).
Substitutes: `rg` call-site sweeps, `git diff --stat`, targeted tests.

## §1 Task, restated

Three items, one commit each, AgWelfare priority:

1. **#2182 (P3), Uganda `earnings`.** Ruling 2026-12-21: a reported amount
   wins; an all-blank household is 0 under a registered gate-zero key only
   where its members answer an explicit No to the GSEC8 paid-employment
   screen; every other all-blank household is NA, its deletion registered
   and counted; a wave with no screen serves every all-blank household NA.
2. **#2230 (P10), Uganda `crop_production.harvest_year`.** Optional, per row
   and per condition slot, the recorded END year of the harvest; NA where not
   recorded; 2015-16 year alone; 2010-11 and 2011-12 NA, documented.
3. **#2183 (P6), "switch now".** `people_last7days` becomes person-level
   seven-day work from GSEC8 at `(t, v, i, pid)`; today's household counts
   move, unchanged, to `members_present_last7days`.

## §2 Existing machinery (this task's area)

- Wave scripts `Uganda/{w}/_/earnings.py` (script path, `materialize: make`);
  the Makefile var rule calls `Country('Uganda').earnings()`, so the country
  `_/earnings.py` is a historical reference only (GH #788 / #1062). Both now
  carry `Derivation`.
- `_/income.py` reads `var/earnings.parquet[['Earnings']]`, `add(fill_value=0)`,
  then drops totals of 0. A household dropped from `earnings` or served 0 there
  contributes nothing either way, so `income` cannot move (measured below).
- Derivation registry (`Uganda/_/derivations.yml`, `lsms_library/derivations.py`);
  deletions are `rows: 0` entries with an inputs callable returning the
  deleted rows (CLAUDE.md "Derived Values").
- `missing_codes` (GH #1983): `get_dataframe(..., missing_codes=False)` is the
  native read; `derivation_inputs` runs under `missing_codes.native()`.
- `crop_production_for_wave` / `CROP_COLMAPS` (per-slot `'month'` key; the
  `harvest_status` precedent `2afafc51a`).
- Uganda `people_last7days` YAML blocks (GSEC14 / GSEC15A / GSEC15) and hook
  `uganda.people_last7days`; other ISA countries' person-level builders
  (Tanzania `people_last7days_for_wave`, Malawi).

## §3 Definitions & conventions in force

- A blank is not a zero (ruling 2026-12-21, #2182).
- `Derivation` is declared in canonical `data_info.yml` Columns, never in a
  country `data_scheme.yml` (`test_nothing_in_a_data_scheme_names_a_derivation`).
- Crop dates are "served as recorded" unless ruled (#1955 body, last section).
- Person-level work flags: `farm_work`, `SOB_work`, `wage_work`, `working_age`
  (bool); hours and industry optional (every ISA `data_scheme.yml`).

## §4 Invariants & assumptions

- A reported household's `Earnings` is the same float as before: the sum is
  taken in the old order (column sums, then the row sum), `min_count=1` only
  separates "no amount" from "0". Pinned bit-for-bit on held GSEC8 (test).
- "Recorded" is judged on the native read, so a decoded code cannot reach the
  gate.
- The gate reads the members GSEC8 holds (see §6 Q2 for roster members absent
  from GSEC8).

## §5 Reuse decision

- Reused: the existing wave-script build path, `derivations.yml` grammar,
  `missing_codes=False`, `crop_production_for_wave`'s per-slot reader,
  the uganda_baseline fixture as the frame-equal pin.
- New: `uganda.EARNINGS_SOURCES` / `earnings_household_rule` /
  `earnings_for_wave` and two inputs callables.
- #2230 reuses `crop_production_for_wave`'s per-slot reader (a `'year'` key
  beside `'month'`), the `harvest_status` precedent.
- #2183 reuses the script path (wave `people_last7days.py` + the Makefile
  pattern rule; no Makefile edit), Tanzania's `people_last7days_for_wave`
  shape and Malawi's `SOB_work` pair; new `uganda.PEOPLE_LAST7DAYS_SOURCES`
  / `people_last7days_for_wave`. The counts keep their YAML and hook.

## §6 Open questions for the human -- ruled 2026-12-21

(see below, per item; every question was ruled on 2026-12-21 -- see "Rulings
on section 6" near the end of this ledger, which governs where it differs from
the recommendations below)

---

## #2182 -- earnings: a blank is not a zero

### Idiosyncrasy named (CONTENTS.org read first)

- Section 8's universe is "5 years and above" in 2009-10 to 2011-12 and "10
  years and above" from 2013-14 (questionnaires: 2009-10 DDI, 2013-14 qx
  l.1930, 2015-16 l.1809, 2018-19 l.5425, 2019-20 l.5387). Only 2013-14's
  `GSEC8_1` holds the younger children, each with a blank screen (2,866 of
  2,961 blank screens are below 10).
- 2005-06's `GSEC8` is a roster of wage JOBS, reached from Section 7B col 12
  (`h7bq12`), with no screen.
- Second-job pay is asked of EVERY second job in 2009-10 and 2010-11 (2010-11
  form Q45: "IF NO CASH OR IN-KIND PAYMENT WAS RECEIVED, RECORD '0'"), but only
  of Q41 = 1 from 2011-12 ("(IF 41=1)", 2018-19 / 2019-20 forms). That is why
  992 (2009-10) and 654 (2010-11) members say No to Q4 and report a payment.
- 2019-20 records a main-job amount for 278 of 1,399 members with Q22 = 1
  (94-100% elsewhere).

### The screen, per wave (cited)

| wave | screen | main-job routing | second-job routing | amounts |
|---|---|---|---|---|
| 2005-06 | none (GSEC8 = wage-job roster) | - | - | `h8q8a/b` |
| 2009-10 | `h8q04` | `h8q22 == 1` | any recorded `h8q41` | `h8q31a/b`, `h8q45a/b` |
| 2010-11 | `h8q4` | `h8q22 == 1` | any recorded `h8q41` | same |
| 2011-12 | `h8q4` | `h8q22 == 1` | `h8q41 == 1` | same |
| 2013-14 | `h8q4` (GSEC8_1) | `h8q22 == 1` | `h8q41 == 1` | same |
| 2015-16 | `h8q4` | `h8q22 == 1` | `h8q41 == 1` | same |
| 2018-19 | `s8q04` | `s8q22 == 1` | `s8q41 == 1` | `s8q78`, `s8q80` |
| 2019-20 | `s8q04` | `s8q22 == 1` | `s8q41 == 1` | `s8q78`, `s8q80` |

Q4: "In the last week, did [NAME] work for a wage, salary, commission or any
payment in kind ... even if it was for only one hour?" 1 Yes / 2 No.

### Counts per wave (held GSEC8, step `agwu-c2182`; pinned in `test_held_counts`)

| wave | base rows | reported | reported 0 (kept 0) | gate-zero (0 -> 0, keyed) | dropped (0 -> NA, deleted) | nonzero dropped |
|---|---|---|---|---|---|---|
| 2005-06 | 1,467 | 1,456 | 2 | - | 11 | 0 |
| 2009-10 | 2,889 | 1,587 | 254 | 1,168 | 134 | 0 |
| 2010-11 | 2,618 | 1,312 | 190 | 1,219 | 87 | 0 |
| 2011-12 | 2,805 | 990 | 9 | 1,722 | 93 | 0 |
| 2013-14 | 3,119 | 1,161 | 13 | 797 | 1,161 | 0 |
| 2015-16 | 3,305 | 1,167 | 5 | 2,060 | 78 | 0 |
| 2018-19 | 3,180 | 1,190 | 21 | 1,953 | 37 | 0 |
| 2019-20 | 3,064 | 301 | 4 | 1,764 | 999 | 0 |
| total | 22,447 | 9,164 | 498 | 10,683 | 2,600 | 0 |

Every reported household's value is bit-identical to base (`reported_equal_bits`
true in every wave). Rows 0 -> NA are exactly the dropped rows (2,600); the
API does not serve NA rows (they are deleted, `rows: 0` registered).

**ALT measured (Q1 below):** judging only members at or above the module's age
floor would gate 1,855 households in 2013-14 (+1,058) and change no other wave.

### A7 note (missing-code decisions, `h8q31a` / `h8q45a`)

Two code-shaped amounts (`9999`) sit in the earnings inputs:
- 2009-10 `h8q45a` = 9999, household `4153000608` (its only amount);
- 2013-14 `h8q31a` = 9999, household `H28505-04-01` (its only amount).
This lane does NOT edit `missing_codes.yml`. After this change the A7 lane CAN
decode them: "recorded" is judged on the native read, so a household whose only
amount is a decoded code becomes `unrecorded` (dropped, NA), never gate-zero.
Today (not decoded) both are served `Earnings = 9999` as reported. If decoded,
each moves 9999 -> dropped; `income` would lose 9999 from those households'
totals (or drop them if they have no enterprise income).

### Measured (cold, private roots; base step `agwu-b0` at `8034b77db`, head = this commit's tree, step `agwu-w1`)

Served `Country('Uganda').earnings()`, base -> head, per wave: rows deleted
11 / 134 / 87 / 93 / 1,161 / 78 / 37 / 999 (all were 0 at base; 0 nonzero
deleted); gate-zero rows keyed 0 / 1,168 / 1,219 / 1,722 / 797 / 2,060 /
1,953 / 1,764 (all 0); reported values moved 0; NA rows served 0. Total
22,447 -> 19,847 rows; columns `Earnings` -> `Earnings, Derivation`.
`income()` FRAME-EQUAL (14,740 rows), and `var/income.parquet` matches the
existing fixture pin byte-for-byte; `var/enterprise_income.parquet` too.
Fixture `tests/fixtures/uganda_baseline.json` re-pinned for the 8 wave
`earnings.parquet` entries and `var/earnings.parquet` only.

### Tests and mutants

`tests/test_gh2182_uganda_earnings_gate.py`: 21 synthetic + wiring tests and
9 held-data tests (per-wave counts; bit-identical reported sums; the inputs of
both keys through `Country.derivation_inputs`). With
`test_uganda_invariance.py`, `test_gh772_uganda_earnings_shape.py`,
`test_gh1062_uganda_sibling_writes.py`, `test_derivations.py`: 126 passed, 33
skipped (invariance entries for tables not built in that root). Earlier run
with `test_gh1288_uganda_income_inputs.py` and `test_schema_consistency.py`:
376 passed.

Mutants of `uganda.earnings_household_rule` / `earnings_for_wave`, each must
fail the synthetic tier -- 8 of 8 killed:
M1 routing ignored; M2 2009-10/2010-11 second-job rule ignored; M3 "recorded"
judged on the decoded read; M4 a Yes counted as No; M5 an unexpected screen
code accepted; M6 a blank summed as 0; M7 gate rows not keyed; M8 a blank
screen passes the gate.

### §6 questions (#2182)

- **Q1 (2013-14 children).** The literal rule drops 1,058 2013-14 households
  only because `GSEC8_1` holds members below the module's floor (10) with a
  blank screen; every member at or above 10 answered No and none was routed.
  Options: (a) as committed, literal (NA); (b) judge only members at or above
  the floor (serve 0, keyed): 797 -> 1,855 gate-zero, 1,161 -> 103 dropped.
  Recommendation (b): the children were never asked, so their blank is not a
  non-answer. Cost: one Uganda re-warm, one-line rule change + test.
- **Q2 (members absent from GSEC8).** In 2009-10 / 2010-11 / 2011-12, 276 /
  396 / 476 gate-zero households (and 1,095 in 2018-19, mostly members aged
  10-15) have a roster member of module age with no GSEC8 row; most have left
  the household (`h2q7`), but 330 in 2009-10 are usual residents. The gate
  reads the members GSEC8 holds. Options: (a) as committed; (b) NA where a
  resident roster member of module age is absent from GSEC8. Recommendation
  (a) for now, with (b) measured before any change. Cost of (b): a roster
  read in the rule and a residence definition per wave.
- **Residual issue (draft).** "Uganda 2019-20 GSEC8 records a main-job amount
  (`s8q78`) for 278 of the 1,399 members with Q22 = 1 (94-100% in every other
  wave), so 999 2019-20 households are now NA rather than 0. Check whether
  the release dropped the amounts or the question was skipped (CAPI routing),
  and whether another 2019-20 file holds them."

---

## #2230 -- crop_production.harvest_year

### Idiosyncrasy named (CONTENTS.org read first)

- CONTENTS.org's visit mapping (#2151) cites the harvest START-year fields
  (`a5?q6e_1`, `s5?q06e_1_<slot>`); the END-year fields are their `f`
  twins, confirmed from the labels (step `agwu-meta`,
  `out/agwu-meta/agsec5_dates.txt`): 2013-14 / 2015-16 `a5aq6f_1` /
  `a5bq6f_1` "In what year did the harvest end?"; 2018-19 `s5?q06f_1_<slot>`
  "6f_1. In what year did the harvest end? (YY)"; 2019-20 "6f1. Year harvest
  ended (..., condition<slot>)".
- 2015-16's month is a running index (#1955) masked to 1-12, so the year is
  served on its own there; where the index is 1-12 it agrees with the year
  (index 12 = December 2014 carries 2014 on 5,534 of 5,587 visit-A rows).
- 2005-06 to 2011-12 record no harvest year (2010-11 / 2011-12 the month
  only, #1987): NA.
- 2019-20 5A part-harvest slots `_11` / `_21` stay unread (#647 ruling).

### Measured (cold, private roots; base `agwu-b0` at `8034b77db`, head step `agwu-w3`)

`Country('Uganda').crop_production()`: 156,351 rows both sides; head minus
`harvest_year` is `assert_frame_equal` to base (every other column, every
key). Rows with a year / rows (modal year): 2013-14 A 8,752 / 8,759 (2013),
B 8,481 / 8,887 (2013); 2015-16 A 10,674 / 10,676 (2014), B 8,962 / 8,963
(2015); 2018-19 A 7,138 / 7,153 (2017), B 8,472 / 8,477 (2018); 2019-20 A
8,358 / 8,367 (2018), B 8,675 / 8,679 (2019); 0 in 2005-06 .. 2011-12.
No missing-value code in any year field. December-January order (step
`agwu-a1`): see CONTENTS.org. crop_production is not pinned in
`uganda_baseline.json`.

### Tests and mutants

`tests/test_gh2230_uganda_harvest_year.py`: 5 synthetic, 2 wiring, 8 held
(per wave and visit: frame-equal without the year, mode of the year). With
`test_gh1204` (NATIVE_COLUMNS + fixture updated), `test_gh2153`,
`test_gh2152`, `test_gh1987`, `test_gh2129`, `test_schema_consistency`: 366
passed, 0 skipped. Mutants of `uganda.py`, 5 of 5 killed: Y1 year not read;
Y2 year masked to 2000-2030; Y3 a named year column not required; Y4 slot 1's
year read for slot 2; Y5 column order.

### §6 questions (#2230)

- **Q3 (impossible years).** 12 served rows hold a value that cannot be a
  year: 2013-14 B 150, 2041, 2301; 2018-19 B 201, 1500, 2818 x2; 2019-20 A
  24, 100; 2019-20 B 201, 2819 x2 (plus real years far from the season,
  such as 2001, 2010 and 2012). Options: (a) as committed,
  served as recorded (crop dates are served as recorded, #1955); (b) mask to
  NA outside a window (e.g. reference year -1 .. +2) and count. Recommend
  (a): a consumer bounding completion dates can apply its own window, and
  12 of 69,512 rows. Cost of (b): a window per wave, one test, one re-warm.

---

## #2183 -- people_last7days becomes person-level work ("switch now")

### Idiosyncrasy named (CONTENTS.org read first)

- The old table is the GH #323 member/visitor case: from 2018-19 GSEC15A is
  long (two rows per household, `CEA01`), and the `_category` myvar plus the
  hook select the member rows. Renamed, not touched: the hook is now
  `uganda.members_present_last7days` (a module function named after a table
  is applied as that table's hook, so no function may keep the old name).
- 2005-06's GSEC8 is a roster of wage jobs (#2182), so 2005-06 reads Section
  7A cols 2-4 of GSEC7 (complete, 13,423 rows). Labels (`out/agwu-meta/
  gsec7_2005.txt`): `hh7q2` "during the past 7days have you worked for pay
  ...", `hh7q3` "... worked on a land owned or occ[upied]...", `hh7q4` "...
  worked on your own account or [household business]": the same seven days.
  There is no unpaid-help question (`hh7q5` is the any-yes check, `hh7q6`
  temporary absence, `hh7q7`-`hh7q9` job search), so 2005-06's `SOB_work`
  is one question where later waves use Q6 OR Q8. Its hours are per day,
  not per activity (`hh7q10a`-`hh7q16a`), relevant to Q8.
- The module floor changes: Section 8 "for all household members 5 years and
  above" to 2011-12, "10 years and above" from 2013-14 (form headers,
  `out/agwu-meta/*.pdf.txt`). 2013-14's GSEC8_1 still holds members aged 5-9
  (2,872, 2,866 all blank). 2018-19's GSEC8 holds only members aged 16+
  (minimum roster age 16; 3,252 roster members aged 10+ have no row) though
  its form says 10.
- 2011-12 ages of 99 with no birth year are unknown (U14 ruling, #2068): 4
  GSEC8 people get `working_age` NA.
- 2009-10 spells the questions `h8q04/06/08`; later waves `h8q4/6/8`, then
  `s8q04/06/08/12` from 2018-19.

### Measured (cold, private roots; base `agwu-b0` at `8034b77db`, head WIP steps `agwu-w4` and `agwu-w6`; `agwu-w5` failed at clone)

- `members_present_last7days()` (head) vs `people_last7days()` (base):
  `assert_frame_equal`, 15,382 rows, index `(i, t, v)`; with
  `market='Region'` too (`(i, t, m)`, base read warm in `agwu-b0`).
  `var/members_present_last7days.parquet` fingerprint = the old
  `var/people_last7days.parquet` pin (content hash `44455b3c...`, 15,471 x 4).
- `people_last7days()` (head): 99,592 built, 99,578 served (14 all-blank
  rows with no age dropped by `_finalize_result`'s `dropna(how='all')`);
  served index `(i, t, v, pid)`, all four flags `boolean`. Per wave served:
  13,423 / 13,804 / 12,589 / 13,594 / 14,748 / 11,504 / 8,723 / 11,193.
- Key join: 100% of served `(t, i, pid)` are in the served
  `household_roster`, every wave.
- `working_age` vs served roster `Age >= floor`: 28 rows differ (2010-11 18,
  2011-12 10), all NA here where `age_handler` derives an age from the birth
  date; 0 rows where both are set and differ.
- Tallies (True, False, NA) per wave, helper level, are pinned in
  `test_held_wave`.
- `Feature('people_last7days')(['Uganda', 'Tanzania', 'Malawi'])` (step
  `agwu-w6`): 400,590 rows (Uganda 99,578, Tanzania 29,179, Malawi 271,833),
  index `(country, t, v, i, pid)`, the four flags `boolean` across all
  three; `pa.Table.from_pandas` and `to_parquet` succeed and round-trip
  400,590 rows. Uganda carries no hours, industry or `Derivation`. The
  issue's check, "cross-country assembly against person counts at country
  level": Uganda's Feature rows (99,578) equal `Country('Uganda')`'s served
  rows (99,578); none dropped at assembly.
- Coverage inventory (the issue's "two concepts distinguishable"): the two
  tables have different names, so the matrix will grade them separately;
  `.coder/coverage/latest.csv` is a generated snapshot and was NOT
  regenerated here (it still lists Uganda `people_last7days` from base).
- Wave scripts import the helper as 60 of Uganda's wave scripts do
  (`sys.path.append('../../_/')`, `from uganda import ...`); the lexical
  `_exec_declared_source_module` form is plot_features' alone (#1288).
- Fixture: `var/people_last7days.parquet` entry moved unchanged to
  `var/members_present_last7days.parquet`; the new `var/people_last7days`
  (99,592 x 4, all `boolean`) and its 8 wave parquets pinned.
- An earlier WIP wrote the flags with `.to_numpy()`, which hands an object
  column to the parquet writer as TEXT (`string` dtype in every wave with a
  blank); caught by the synthetic dtype test, fixed with `.array`, pinned by
  `test_the_flags_stay_boolean_through_a_parquet`.

### Tests (WIP, step `agwu-w6`; superseded by "Final head checks" below)

`test_gh2183` with `test_schema_consistency`, `test_gh2230`, `test_gh2182`,
`test_feature_vocabulary`, `test_feature_required_index`,
`test_no_v_join_declarative`, `test_derivations`, `test_gh1204`: 492 passed.
`test_uganda_323_grain` (moved to `members_present_last7days`): passed.

### §6 questions (#2183)

- **Q4 (2018-19 members aged 10-15).** The 2018-19 GSEC8 release holds only
  members aged 16 and over (3,252 roster members aged 10+ have no row;
  2,612 of them under 15), though its form says 10 and above. Options: (a) as
  committed, no row; (b) serve every roster member at or above the floor,
  NA flags where the activity file has no row. Recommend (a), plus the
  residual issue below. Cost of (b): a roster-driven row set in all waves
  (it would also add 414-2,106 rows per earlier wave), one re-warm.
- **Q5 (working_age from the stated age).** 28 rows (2010-11 18, 2011-12 10)
  have a blank stated age but a birth date from which `household_roster`
  derives an `Age`; `working_age` is NA there. Options: (a) as committed,
  stated age; (b) reproduce the roster's `age_handler` result in the wave
  scripts (birth-date columns plus the interview date). Recommend (a) now.
- **Q6 (2013-14 children aged 5-9).** GSEC8_1 carries 2,872 of them, 2,866
  blank on all four questions (the form is for 10+). Served with NA flags
  and `working_age` False. Options: (a) keep (as committed); (b) drop rows
  below the floor that answer nothing. Recommend (a): the row says who was
  not asked. Related: 14 built rows (blank on all four questions AND with no
  stated age) are dropped by `_finalize_result`'s `dropna(how='all')`
  (99,592 built, 99,578 served); a person-level row with nothing at all is
  the framework's to drop, so left as is.
- **Q7 (SOB_work = Q6 OR Q8 registration).** A disjunction of two survey
  answers. Malawi's IHS4 `SOB_work` reads the same pair (hh_e08 + hh_e09)
  and is unregistered; this follows that precedent. Options: register a key
  `Uganda::people_last7days::sob-q6-or-q8` (and Malawi's twin), or not.
  Recommend a cross-country decision rather than a one-country key.
  `working_age` is the same kind of question: here it is the stated age at
  or above the FORM's floor (5 to 2011-12, 10 after), i.e. module
  eligibility, as Malawi's is (`hh_e02 != "X"`); Mali, Niger and Togo serve
  the WB floor, Age >= 6. So the column means "eligible for this country's
  module", not one age, across the stack. Options: (a) as committed; (b)
  Age >= 6 everywhere (Uganda 2013-14 onward would then flag 6-9-year-olds
  the module never asked). Recommend (a), stated in data_info.yml's note when
  the column is declared there (framework-small's #2184 declares the flags,
  not `working_age`).
- **Q8 (hours and industry).** Not served; GSEC8's hours and industry
  questions were not examined in this lane. Recommend a follow-up issue.

### Release note (breaking)

- **Uganda (breaking, #2183).** `Country('Uganda').people_last7days()` now
  returns person-level seven-day work -- `wage_work`, `SOB_work`, `farm_work`
  and `working_age`, nullable booleans, one row per person, index
  `(i, t, v, pid)` -- like the other ISA countries, and
  `Feature('people_last7days')` now includes Uganda. The household counts it
  used to return (`Men`, `Women`, `Boys`, `Girls`) are
  `members_present_last7days()`, with the same values.

### Residual issue drafts (#2183)

- "Uganda 2018-19 GSEC8 holds no member under 16. The 2018-19 labour
  section's form is for members aged 10 and above, as in 2013-14 to
  2019-20, but the release's GSEC8 has a row for no one under 16 (minimum
  roster age 16; 3,252 roster members aged 10+ absent, against 46 in
  2019-20). Check whether another 2018-19 file holds the 10-15-year-olds, or
  whether the release dropped them."
- "Uganda people_last7days: hours and industry. GSEC8 asks hours and the
  industry of the main and secondary jobs; decide whether and how they map
  onto `wage_hrs` / `SB_hrs` / `farm_hrs` / `Industry`."

### Mutants (#2183, step `agwu-f1`, synthetic + wiring tier)

11 of 11 killed: N1 SOB reads Q6 only; N2 a blank read as No; N3 an unknown
code accepted; N4 the floor ignored; N5 the U14 age-99 rule dropped; N6 flags
written with `.to_numpy()`; N7 OR not Kleene (NA read as No); N8 an ambiguous
roster key kept; N9 an unknown age read as False; N10 the counts hook keeps
the old name; N11 duplicate keys allowed. Restored: 12 passed.

---

## Final head checks (`8b05e58d6`, clean clone, step `agwu-f1`)

- Cold full Uganda build in a private root, every table, against base
  `agwu-b0`: FRAME-EQUAL anthropometry, assets, cluster_features,
  enterprise_income, fct, food_acquired, food_expenditures, food_prices,
  food_quantities, household_characteristics, household_roster, housing,
  income, individual_education, interview_date, livestock,
  months_food_inadequate, nonfood_expenditures, nutrition, plot_features,
  plot_inputs, plot_labor, sample, shocks (24). Moved as intended: earnings
  (22,447 x 1 -> 19,847 x 2), crop_production (+ `harvest_year`, rest
  frame-equal, measured at `agwu-w3`), people_last7days (15,382 counts ->
  99,578 person rows). New: members_present_last7days, FRAME-EQUAL to base
  people_last7days (15,382 x 4).
- Tests: the 18 files listed in `scripts-agwu/final.sh` (#2182, #2230,
  #2183, 323 grain, invariance, schema consistency, gh1204 / 2153 / 2152 /
  1987 / 2129 crop, gh772 / 1062 / 1288 earnings and income, derivations,
  feature vocabulary / required index, no-v-join): 659 passed. Invariance
  COMPLETE, 62 of 62 entries matched.

## Warm-root reads and scanner tests (head `2635288dc`, step `agwu-wm1`)

The consumer upgrades over a root warmed at base: base wrote the counts as
`var/people_last7days.parquet` and as five stamped YAML-path wave parquets
`{2005-06,2009-10,2013-14,2018-19,2019-20}/_/people_last7days.parquet`, at
the paths the new wave scripts write.

- (A) a copy of the base root `agwu-b0`, read at head in a fresh process:
  `people_last7days`, `members_present_last7days`, `earnings`,
  `crop_production` each `assert_frame_equal` to the cold head build
  (`agwu-f1`); `people_last7days` rebuilds (`CacheRebuildWarning`, STALE)
  rather than serving the counts. A second fresh process: all four equal,
  no rebuild.
- (B) the same, with the five base wave parquets `touch`ed newer than the
  scripts (the order in which make could skip): all four equal, both
  passes. No "clear the cache" step is needed in the release note.
- The one `RuntimeWarning` on the rebuild is `sample`'s (`Issue with
  categorical mapping: h1bq1 / h1bq3`), base behaviour.
- Scanner tests: `test_build_transform_hash`,
  `test_gh1509_build_time_food_api_dependency`,
  `test_gh1287_uganda_plot_declarations`, `test_gh1455_no_cache_reducer`,
  `test_coverage_matrix`, `test_gh1906_feature_audit_harness`,
  `test_gh2076_working_age`, `test_feature_required_index`: 406 passed.
  `test_uganda_api_vs_replication.py` skips without the replication tree;
  `--collect-only` collects `test_api_matches_replication[members_present_last7days]`
  (15 tests). No other test keys Uganda's `people_last7days` by name.
- `development` moved to `386659e7c` (PR #2223, partial inputs); nothing
  since base touches `lsms_library/data_info.yml`, `countries/Uganda`, the
  fixture or `test_gh2184*`; #2184 has not landed.

---

## Hashes (all three commits; stash-probe, base `8034b77db` vs head `8b05e58d6`)

`hashprobe.py` / `hashcmp.py`, base in step `agwu-b0`, head in `agwu-h1`:

| kind | moved | where |
|---|---|---|
| `Country._table_cache_hash` | 56 of 560 | Uganda 29 of 29, Tanzania 27 of 27 (its `data_scheme.yml` comment) |
| `Wave._input_hash` | 232 of 2,353 (30 None both sides) | Uganda only, 232 of 232 (8 new `members_present_last7days` keys) |
| `build_transforms_fingerprint` | 1 of 46 | `members_present_last7days`: a new key, not a change |
| `framework_imports_fingerprint` | 0 of 38 | -- |

Positive control (head plus a no-op statement in `df_data_grabber`, same
step): 560 of 560 tables, 2,323 of 2,353 waves, 46 of 46 btf, 11 of 38
fwimp moved. Cost: one Uganda cold re-warm and a Tanzania L2-country re-warm
(no Tanzania wave hash moves).

---

### Final measurements at the head `c0b6754d1` (2026-12-21)

The data commits are Q1 (`3874a6ddd`), the Tanzania revert (`f027ead81`)
and the rulings' docs (`39c28e60e`, `c0b6754d1`); the PR-body and
measurement commit that adds this section changes the ledger only.

**Cold, private root (step `agwu-f2`), base `8034b77db` (`agwu-b0`) against
the head.** 28 Uganda tables: 24 frame-equal; `earnings` 22,447 x 1 ->
20,905 x 2 (`Derivation` added); `crop_production` 156,351 rows both sides,
`harvest_year` added, every other column frame-equal; `people_last7days`
15,382 x 4 at `(i, t, v)` -> 99,578 x 4 at `(i, t, v, pid)`;
`members_present_last7days` new, frame-equal to base `people_last7days`
(15,382 x 4). Earnings per wave, base -> head: 2005-06 1,467 -> 1,456,
2009-10 2,889 -> 2,755, 2010-11 2,618 -> 2,531, 2011-12 2,805 -> 2,712,
2013-14 3,119 -> 3,016, 2015-16 3,305 -> 3,227, 2018-19 3,180 -> 3,143,
2019-20 3,064 -> 2,065. Against the pre-ruling head `8b05e58d6` (`agwu-f1`)
only `earnings` differs (19,847 -> 20,905: Q1's 1,058 2013-14 households).
`income()` 14,740 rows, frame-equal to base.

**Tests and mutants (same step).** 18 files: 670 passed; Uganda invariance
COMPLETE, 62/62 entries, 310/310 field comparisons. Mutants: N1-N11 11/11
killed, Q1a-Q1f 6/6 killed; the restored files pass.

**Hash probe (step `agwu-h2`), base -> head.** `_table_cache_hash` 29 of
560 (Uganda 29), `Wave._input_hash` 232 of 2,353 (Uganda 232; 30 `None` on
both sides), `build_transforms_fingerprint` 1 of 46 (the new key
`members_present_last7days`), `framework_imports_fingerprint` 0 of 38.
Uganda only: Tanzania's 27 tables at `8b05e58d6` are gone with the revert.
Positive control (a no-op statement in `df_data_grabber`, same head): 560 of
560, 2,323 of 2,353, 46 of 46, 11 of 38.

**Merged trees (ruling item 9).** Cloned on the node from GitHub, not the
mirror; this branch fetched in from a git bundle; local merge commits, never
pushed. Each: the Uganda-relevant tests, then a cold build of every Uganda
table compared with the head's build, then the invariance test.

- GitHub `development` `d84f5ee6d` (the #2213 merge; `cb79949e3` is its
  ancestor) + `c0b6754d1` = `690fcca52`: clean merge (`data_info.yml`
  auto-merged). 31 test files (20 of mine plus 11 base-side files that
  mention Uganda): 1,181 passed, 64 skipped, 1 failed. The failure was
  `test_gh1062_uganda_sibling_writes.py::test_income_make_backend_expands_private_siblings_and_preserves_live_subset_caches`,
  a subprocess that timed out at 120 s on a node at load 13-15. Rerun
  alone in the same tree: 20 of 20 passed in 73 s. Cold build: all 28 tables
  frame-equal to the head's. Invariance 62/62 PASSED.
- U15 `b6036fb80` + `c0b6754d1` = `855398847`: clean merge (CONTENTS,
  `data_scheme.yml`, `derivations.yml`, `uganda.py`, `quantity_audit.py`,
  `transformations.py` auto-merged). U15 is not on GitHub, so it came from the
  mirror through a bundle. 22 files: 709 passed, 62 skipped (the invariance
  entries, before the build). Cold build: every table frame-equal to the
  head's except `plot_features` (42,593 -> 43,485 rows, one column added),
  which is U15's own change. Invariance 62/62 PASSED.

**Warm root at the head (step `agwu-wm3`, `c0b6754d1`).** A copy of the root
warmed at base, read by the head: (A) as is; (B) with the base wave
parquets of `people_last7days` and `earnings` touched newer than the
scripts. In each, two fresh processes read `people_last7days`,
`members_present_last7days`, `earnings` and `crop_production`, and all four
are frame-equal to the head's cold build (`agwu-f2`) in all four reads. The
first read rebuilds (`CacheRebuildWarning`); the second is served from the
cache. The PR body's "a cache warmed at base serves the new table" is
measured here, after Q1.

**#2235 head + this branch (step `agwu-m2235`).** GitHub `pull/2235/head`
(`c0f859afe`) + `c0b6754d1` = `55552b0ab`: clean merge (`AGENTS.md`, Mali
CONTENTS and `data_info.yml` auto-merged; the Index Info note and #2235's
`working_age` declaration both present). Uganda was added to
`ISA_FLAG_COUNTRIES` as an uncommitted local edit. Then
`test_gh2184_work_flag_dtype.py` (the static tests and
`test_served_flags_are_boolean[Uganda]`), `test_gh2183`,
`test_schema_consistency.py` and `test_gh2076_working_age.py`: 314 passed.
Uganda's four flags are served `boolean` (99,578 rows).
`Feature('people_last7days')(['Uganda', 'Malawi'])` gives 371,411 rows, all
four flags `boolean`, and writes to parquet. So the follow-up is one line
once #2235 merges.

**Merge-tree against the mirror's lane branches** (`origin/sweep/*-2026122[01]`,
35 branches): clean with every branch except `crop-kg-20261221`, which
conflicts with base `8034b77db` itself in `AGENTS.md` and Ethiopia's
CONTENTS. This branch touches neither file. `git diff --check
8034b77db...HEAD` is clean.

**#2235.** Still OPEN at `c0f859afe` (`gh pr view`, 2026-12-21 18:03 PST;
GitHub `development` still `d84f5ee6d` at the same time), so Uganda is not
added to `ISA_FLAG_COUNTRIES` here. That is a follow-up, with the rewording
of `working_age`'s note; its merged-tree check passed (above).

**Disclosures.** Commit `ad0c56c31`'s message names #2182 and #2230 bare, and
`c0b6754d1`'s names PR #2235 bare (no closing keyword in either). Both are
published and were not amended. `Uganda/_/data_scheme.yml`'s comment "Hours
and industry are not served yet (ledger §6)" still points at §6, which
holds Q8 and its ruling. It was left alone because the file is hashed.
`.coder/coverage/latest.csv` is not regenerated. Hours and industry are not
served (Q8 draft).

## Round 1 CI (PR #2243, runs 50977652796 and 50977652779, head `281fe4d21`)

**What failed.** 15 tests, the same 15 in both jobs (`unit-tests`: 15 failed,
21,108 passed; `pr-data-validation`'s data tier: junit failures=15), all in
two files:

- `tests/test_gh849_uganda_reported_factors.py`:
  `test_source_report_stays_with_its_own_native_quantity` (8 params:
  2013-14, 2015-16 and 2019-20, both seasons, both 2019-20 slots),
  `test_actual_wide_slots_keep_equal_and_partial_reports` (A, B) and
  `test_declared_report_column_missing_is_loud[2019-20-B-2]`;
- `tests/test_gh2146_uganda_kgfactor_sold.py`:
  `test_served_raw_zero_and_blank_are_nan_never_the_harvest_factor` (A, B),
  `test_a_sold_factor_alone_admits_no_row` and
  `test_a_named_sold_factor_column_absent_from_the_source_raises`.

The `test_gh1590_wave_failure_manifest.py` params, `assert yield_kg(cp,
pf).empty` and `assert _get_kg_factors(df)[label.lower()] == ...` appear in
the logs only in pytest's warnings summary, which prints the line that
raised a warning. None of them failed: the short test summary lists the 15
above and nothing else.

**Cause: the fixtures, not a regression.** Both files build synthetic
AGSEC5A/5B frames by naming the colmap keys they fill (`qty`, `unit`, ...,
`month`, `kg_factor_sold`). The #2230 commit (`d0666e14d`) added a `year`
key to `CROP_COLMAPS` for 2013-14 to 2019-20, and `_require` refuses a
declared column the source lacks (`CropColmapError`), as it does for every
key; `test_gh2230`'s `test_a_named_year_column_that_is_absent_is_refused`
pins that. The synthetic frames lacked the column, so 13 tests raised the
year error. The other 2 test that a missing column is refused by name
(`test_declared_report_column_missing_is_loud[2019-20-B-2]` expects the q6d
kg-factor column, `test_a_named_sold_factor_column_absent_from_the_source_raises`
expects `A5AQ7D`), and they got the year error first. The held files carry every
year column (cold build: 69,512 rows with a year), so the rule stays and the
fixtures change: `source()` in test_gh849 fills `year` like `month`, and
`_source()` in test_gh2146 adds `cond['year']`. No assertion was changed or
relaxed. Commit `81a235d73`.

**Why the lane's own runs missed it.** Every run before this one was a
topic selection: 18 files at head, 20-31 in the merged trees. Neither file
was in any of them, although both build Uganda `crop_production` from the
colmap. The whole unit tier was not run until this round.

**Checks.**
- Reproduced at `281fe4d21` (step `agwu-ci1`, `LSMS_SKIP_AUTH=1`): the two
  files 15 failed, 17 passed, exactly CI's 15; with the fixture change 32
  passed.
- **Whole unit tier**, merged tree (GitHub `development` `568143654` +
  `81a235d73` = `15a57c1a7`, cloned from GitHub; clean merge, Uganda
  CONTENTS, `data_info.yml` and `test_gh1204` auto-merged): `pytest tests/
  -n 10 --dist=loadfile --timeout=600 --timeout-method=thread`,
  `LSMS_SKIP_AUTH=1`, BLAS 1, `LSMS_BUILD_WORKERS=1`, fresh private data
  root, and with an empty `LSMS_CONFIG_DIR` so that, as on a fresh CI runner,
  no reader credentials exist (`aws_creds_available()` False; step
  `agwu-mdev2`, `-n 12`): **21,246 passed, 6,612 skipped, 4 xfailed, 0
  failed** in 15.5 min (CI on `281fe4d21`: 21,108 passed, 15 failed, 6,592
  skipped, on an older development).
  Two earlier attempts on the same tree did not see the node's credentials
  hidden, so they also ran the credentialed data tests. Each lost two xdist
  workers ("node down: Not properly terminated"), after which xdist's
  scheduler stopped with INTERNALERROR (`KeyError: <WorkerController ...>`):
  at 48% with `-n 12`, gw4 running
  `test_coverage_matrix.py::test_ghanalss_food_prices_grades_against_its_verdicts`;
  at 43% with `-n 10`, gw9 running
  `test_purchase_gap_valuation.py::TestQuantityRuleDelivered::test_the_ehcvm_rounds[Burkina_Faso-2018-19]`.
  The kernel log shows no OOM kill in either run. The Burkina test, run
  alone with credentials and the same `--timeout=600 --timeout-method=thread`,
  hit the timeout at 10:04 wall time (peak RSS 2.1 GB): pytest-timeout's
  thread method ends the process, which xdist reports as a crashed node.
  Only that one of the four lost workers was probed; the GhanaLSS one and
  the two whose test xdist did not name are inferred to be the same. Both
  named tests are cold credentialed builds of countries this branch does
  not touch (its hash moves are Uganda only). The credential-free unit tier
  skips them; `pr-data-validation` runs them and passed them at
  `281fe4d21`; `test_purchase_gap_valuation.py` passed with credentials
  and no timeout flag in the `d84f5ee6d` merged tree, and again in the run
  below. Logs: `out/agwu-mdev2/unit-run1-oom.log` (misnamed: not an OOM),
  `unit-run2-creds.log`, `unit.log`.
- Same merged code (a second clone, `6795340e3`, same parents), with
  credentials (step `agwu-mdev2bb`): a cold build of all 28 Uganda tables
  is frame-equal to the head's (`agwu-f2`); `test_uganda_invariance`,
  `test_gh849`, `test_gh2146`, `test_gh2230`, `test_gh2182` and `test_gh2183`
  170 passed (their data-gated tests included); invariance 62/62 PASSED.
- Credentialed, every `tests/test_*uganda*.py` (87 files: the colmap
  consumers gh1198, gh1204 -- edited on both sides and auto-merged --,
  gh1281 x2, gh2151, gh842, `uganda_99999`, `uganda_intercropped`,
  `uganda_sold_unit` among them) plus `test_schema_consistency`,
  `test_derivations`, `test_feature_vocabulary`,
  `test_feature_required_index`, `test_no_v_join_declarative`,
  `test_build_transform_hash`, `test_gh2076_working_age`,
  `test_coverage_matrix` and the whole of `test_purchase_gap_valuation.py`,
  on the `6795340e3` clone (warm Uganda root), `-n 12 --dist=loadfile`, no
  `--timeout`, nothing else on the hold: **2,326 passed, 17 skipped, 0
  failed** in 15.9 min; invariance 62/62 PASSED. The Burkina EHCVM test that
  lost a worker above passed here.
- No hashed file moved (tests only), so the hash probe at `c0b6754d1`
  stands.
- `git merge-tree` against GitHub `development` `568143654` (still the tip
  at 2026-12-22 07:10 PST) and every lane branch
  `origin/sweep/*-2026122[012]`: clean. `git diff --check
  8034b77db...HEAD`: clean.
- Disclosure: `81a235d73`'s message names PR #2243 and "the #2230 commit"
  bare (no closing keyword); published, not amended. A commit in this round
  printed git's gc warning for the shared clone ("run 'git prune'", remove
  `.git/worktrees/agw-uganda/gc.log`); not acted on, as it touches the
  shared object store.

## PR body (final draft, after the rulings of 2026-12-21 -- not posted)

```
Addresses #2182
Addresses #2230
Resolves #2183

AgWelfare Uganda lane (branch sweep/agw-uganda-20261221, base development
8034b77db). Uganda only: the cache hashes of no other country move.

**#2182 -- earnings: a blank is not a zero** (ruling 2026-12-21). A reported
amount wins. An all-blank household is served 0, under the registered key
`Uganda::earnings::gate-zero`, only where its members answer an explicit No
to the GSEC8 paid-employment screen and none was routed to a payment
question; every other all-blank household is dropped, counted under
`Uganda::earnings::unrecorded-dropped`. Only members at or above Section 8's
age floor are judged (ruling on Q1): a member below it with a blank screen
was never asked. 2005-06 has no screen. Served 22,447 -> 20,905 rows (2013-14
gate-zero 1,855, dropped 103); every deleted row was 0 at base; no reported
value moved; `income()` frame-equal.

**#2230 -- crop_production.harvest_year.** Optional `Int64`, per row and per
condition slot: the recorded END year (2013-14 / 2015-16 `a5?q6f_1`,
2018-19 / 2019-20 `s5?q06f_1_<slot>`); NA in 2005-06 to 2011-12. Served as
recorded, the 12 impossible values included (ruling on Q3). 156,351 rows
both sides; every other column frame-equal.

**#2183 -- people_last7days is person-level work (BREAKING).**
`people_last7days` now serves `wage_work`, `SOB_work` (Q6 or Q8),
`farm_work` and `working_age` (nullable booleans) per person at
`(t, i, pid)` from GSEC8 (GSEC7 7A in 2005-06), like the other ISA
countries. A skipped question is NA, never False. `working_age` means
eligible for this country's module (the form's floor, 5 then 10), not one
age across countries. `Feature('people_last7days')` includes Uganda (its
99,578 rows equal the country call) and serializes. The household counts
are `members_present_last7days`, frame-equal to the old table (with and
without `market='Region'`). A cache warmed at base serves the new table.

Release note (breaking): `Country('Uganda').people_last7days()` now returns
person-level seven-day work -- `wage_work`, `SOB_work`, `farm_work` and
`working_age`, nullable booleans, one row per person, index
`(i, t, v, pid)` -- like the other ISA countries, and
`Feature('people_last7days')` now includes Uganda. The household counts it
used to return (`Men`, `Women`, `Boys`, `Girls`) are
`members_present_last7days()`, with the same values.

Cold, private roots, base 8034b77db against the head: every Uganda table
frame-equal except earnings, crop_production (+ harvest_year) and
people_last7days, plus the new members_present_last7days. Hash probe:
Uganda only (29 of 560 tables, 232 of 2,353 waves). Tests, mutants,
merged-tree tests and the rulings: .coder/ledger/sweep-agw-uganda-20261221.md.

#2182 and #2230 are "Addresses": the ledger drafts residual issues for the
members GSEC8 omits (Q2, Q4) and the 2019-20 `s8q78` amounts, and the
2019-20 5A part-harvest slots (`_11` / `_21`) stay unread under the #647
ruling, so a part-harvest's year is not served.

Round 1 CI (head 281fe4d21): 15 tests failed in both tiers, all in
test_gh849_uganda_reported_factors.py and test_gh2146_uganda_kgfactor_sold.py.
Their synthetic AGSEC5A/5B frames lacked the harvest-year column that #2230
added to CROP_COLMAPS; the colmap refuses a declared column the source
lacks (CropColmapError), and test_gh2230 pins that. The held files carry the
column, so the fixtures now synthesize it and the rule is unchanged (no
assertion relaxed). The gh1590, yield_kg and _get_kg_factors lines in the
log were warnings, not failures. Whole unit tier on this branch merged with
development 568143654, no credentials as on CI: 21,246 passed, 6,612
skipped, 0 failed; with credentials, every Uganda test file plus the lane's
list: 2,326 passed, 0 failed. Details: the ledger's "Round 1 CI".

Follow-ups: once #2235 merges, add Uganda to `ISA_FLAG_COUNTRIES` in
tests/test_gh2184_work_flag_dtype.py and reword that PR's `working_age`
note to "eligible for this country's module". Hours and industry for
Uganda, and whether disjunctions such as `SOB_work` should be registered
derivations, are drafted as issues in the ledger. The Tanzania
`people_last7days` comment fix waits for the next Tanzania re-warm.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
```

---

## Rulings on section 6 (maintainer, 2026-12-21, relayed by the coordinator)

New commits on top of `5cadcaf80`, no rebase.

### Q1 (#2182): judge only members at or above the module's age floor -- done

- Rule (`earnings_household_rule`, new `roster=` argument, required where the
  wave has a screen): a member is skipped when the screen is blank AND the
  GSEC2 stated age is below Section 8's floor (5 to 2011-12, 10 after). A
  member who answered, or whose age is unknown, is judged; the household needs
  at least one explicit No. The ages are `_stated_ages` (GSEC2, the 2011-12
  U14 rule), factored out of `people_last7days_for_wave`, which now calls it
  (its output is unchanged: its held tallies and 11 mutants still pass). The
  seven screened wave scripts read their GSEC2 (`GSEC2_FILES`) and pass it;
  `inputs_earnings_*` do the same, so `derivation_inputs` selects the same
  households.
- Helper counts, held files (step `agwu-q1`, `out/agwu-q1/cntq1.json`):

| wave | literal rule (reported / gate-zero / dropped) | head | members below floor (answered) | age unknown |
|---|---|---|---|---|
| 2005-06 | 1,456 / - / 11 | same (no screen) | - | - |
| 2009-10 | 1,587 / 1,168 / 134 | same | 0 | 2 |
| 2010-11 | 1,312 / 1,219 / 87 | same | 23 (12) | 41 |
| 2011-12 | 990 / 1,722 / 93 | same | 6 (6) | 64 |
| 2013-14 | 1,161 / 797 / 1,161 | **1,161 / 1,855 / 103** (1,058 dropped -> gate-zero) | 2,872 (6) | 4 |
| 2015-16 | 1,167 / 2,060 / 78 | same | 0 | 0 |
| 2018-19 | 1,190 / 1,953 / 37 | same | 0 | 0 |
| 2019-20 | 301 / 1,764 / 999 | same | 0 | 0 |

- Served, cold private root (`Country('Uganda')`, step `agwu-q1`):
  `earnings()` 20,905 rows (base 22,447; previous head `8b05e58d6` 19,847);
  2013-14 1,958 -> 3,016, every other wave frame-equal to the previous head;
  0 value differences on rows common with base. `income()` frame-equal to base
  and to the previous head (14,740 rows): it drops a zero total.
- Fixture: `2013-14/_/earnings.parquet` (3,016 x 2) and
  `var/earnings.parquet` (20,905 x 2) re-pinned; the other 7 wave pins and
  `var/income` unchanged.
- Tests (step `agwu-q1m`, synthetic + wiring): `test_gh2182` and `test_gh2183`
  44 passed. New: a blank screen below the floor is not judged (7 cases over
  three floors), a child who answered or was routed is judged, a household
  with no explicit No stays out, a member absent from the roster is judged,
  a screened wave needs the roster; the wiring test now requires the GSEC2
  read and `roster` passed; `HELD_COUNTS` 2013-14 updated. Mutants Q1a-Q1f
  (floor ignored, no explicit No needed, an answered child skipped, unknown
  age skipped, roster optional, literal rule back): 6 of 6 killed.
- Registry: `Uganda::earnings::gate-zero` rule text, `raw_variables`
  (`h2q8`, `h2q9c`), a questionnaire assumption (the floors), a
  derived-from-data one (only 2013-14 holds children below its floor) and the
  ruling as a modelling-choice assumption.

### Tanzania comment hunk dropped (ruling item 7) -- done

The comment-only fix at `Tanzania/_/data_scheme.yml:436` (it still says
Uganda's `people_last7days` is the household-count construct Tanzania
mirrors) is reverted on this branch: `data_scheme.yml` is hashed by name,
so the comment alone moved 27 of 27 Tanzania table hashes, an L2-country
re-warm for no served change.

**Re-warm bundle note.** Carry into the next Tanzania re-warm:
`lsms_library/countries/Tanzania/_/data_scheme.yml`, the `people_last7days`
comment, "mirroring Uganda's people_last7days construct (the one country that
already has it)" -> "built to the World Bank's individual labour construct
(Uganda's table of this name counted people present until GH #2183 made it
person-level too)".

The same stale description is in Malawi (review of PR #2243, F5; added on
`sweep/agw-uganda-followup-20261222`, not edited, for the same reason: a
comment in `data_scheme.yml` moves every Malawi table hash). Carry into the
next Malawi re-warm: `lsms_library/countries/Malawi/_/data_scheme.yml`, the
`people_last7days` comment, lines 649-652, "Mirrors Uganda's
people_last7days at the per-individual grain GAP_RANKING.org specifies
(Uganda's existing feature is an HH-level Men/Women/Boys/Girls count; the
parity target is the per-individual activity record)" -> "Built at the
per-individual grain GAP_RANKING.org specifies, as Uganda's people_last7days
is since GH #2183 (its household Men/Women/Boys/Girls counts are now
members_present_last7days)".

### Q3 (#2230): impossible years served as recorded -- done

No code change. CONTENTS now records the ruling beside the 12 values
(2013-14 B 150, 2041, 2301; 2018-19 B 201, 1500, 2818 x2; 2019-20 A 24, 100;
2019-20 B 201, 2819 x2), of 69,512 rows with a year.

### Q2 (#2182): the "members absent from GSEC8" rule kept -- option (b) measured

Kept as committed: the gate reads the members GSEC8 holds. Option (b), not
built, would make a gate-zero household unknown where a roster member of
module age is absent from GSEC8. Measured under the head rule (step
`agwu-q2b`, GSEC2 `h2q7` residential status; codes 1-4 are usual or regular
members present or absent, 5 guest, 6 usual member gone over 6 months, 7
left permanently, 10 deceased):

| wave | gate-zero | households with an absentee of module age, h2q7 1-4 (members) | of which present, h2q7 1 or 3 |
|---|---|---|---|
| 2009-10 | 1,168 | 276 (392) | 252 (344) |
| 2010-11 | 1,219 | 32 (43) | 23 (29) |
| 2011-12 | 1,722 | 38 (75) | 30 (58) |
| 2013-14 | 1,855 | 0 | 0 |
| 2015-16 | 2,060 | 1 (1) | 1 (1) |
| 2018-19 | 1,953 | 1,095 (1,930) | 978 (1,639) |
| 2019-20 | 1,764 | 1 (1) | 1 (1) |

Without the residence filter (any absentee of module age, step `agwu-q1`):
276 / 396 / 456 / 0 / 1 / 1,095 / 1; 2010-11's and 2011-12's are mostly
"Left permanently" (588, 761 members) and guests. 2018-19's are its members
aged 10-15, whom the release omits (Q4). The 2019-20 `s8q78` residual draft
stands as written (#2182 section above).

**Residual issue draft (Q2).** "Uganda earnings: gate-zero households with a
resident member absent from GSEC8. The #2182 gate judges the members GSEC8
holds. In 2009-10, 276 of 1,168 gate-zero households have a roster member of
module age whom GSEC2 calls a usual or regular member (`h2q7` 1-4) and who has
no GSEC8 row (252 of them present); 32 in 2010-11, 38 in 2011-12, 1,095 in
2018-19 (the release's missing 10-15-year-olds), 1 elsewhere. Decide whether
such a household's earnings are unknown rather than 0 (residence defined per
wave from `h2q7`)."

### Q4 (#2183): no rows for the members the 2018-19 release omits -- kept

**Residual issue draft (filed in this ledger, not on GitHub).** "Uganda
2018-19 GSEC8 holds no member under 16. Section 8 of the 2018-19 form is for
members aged 10 and above, as in 2013-14 to 2019-20, but the released
`GSEC8.dta` has a row for no one under 16: its minimum GSEC2 stated age is
16, and 3,252 roster members aged 10 and over have no row (2,612 of them
under 15), against 46 in 2019-20. `people_last7days` serves no row for them
and the #2182 earnings gate does not see them (1,095 gate-zero households
hold one). Check whether another 2018-19 file holds the 10-15-year-olds, or
whether the release dropped them."

### Q5, Q6 (#2183): as recommended -- kept

`working_age` stays the stated age (28 rows NA where `household_roster`
derives an age from a birth date); 2013-14's 2,872 children aged 5-9 stay,
NA flags and `working_age` False. CONTENTS records both rulings.

### Q7 (#2183): `working_age` means "eligible for this country's module"

- `lsms_library/data_info.yml`: the Index Info comment on
  `people_last7days` now says so. On this branch `working_age` is declared
  nowhere in `data_info.yml`; PR #2235 (head `c0f859afe`) declares it with the
  note "the country's working-age filter (an age cutoff or the instrument's
  own skip)". The Index Info edit merges cleanly with `c0f859afe`
  (`git merge-tree`, rc 0); editing #2235's declaration from here would
  conflict, so **follow-up once #2235 merges**: reword that note to "eligible
  for this country's module (an age floor or the instrument's own skip), not
  one age across countries".
- CONTENTS (#2183 entry) records the ruling and the cross-country contrast
  (Malawi the module's skip; Mali, Niger, Togo Age >= 6; Uganda 5, then 10).
- `SOB_work = Q6 OR Q8` stays unregistered, as Malawi's.

**Cross-country issue draft.** "Should disjunctions of survey answers
(SOB_work) be registered derivations? Uganda (GH #2183) and Malawi IHS4
serve `SOB_work` as the OR of two questions (own business; unpaid help in a
household business: Uganda Q6 / Q8, Malawi hh_e08 / hh_e09), True if either
is Yes, False only if both are No. Neither is registered in
`derivations.yml`, although a served value built from two answers is a
construction under the fit rule (AGENTS.md, Derived Values). Decide: register
one framework-level key for the disjunction (`::people_last7days::sob-or`)
with each country's pair as raw variables, or record that a Kleene OR of
answers to one concept is exempt, and say which. The same question applies to
`working_age` where it is computed from an age (Uganda, Mali, Niger, Togo)
rather than read from a skip (Malawi)."

### Q8 (#2183): hours and industry -- follow-up issue draft

"Uganda people_last7days: hours and industry. GH #2183 serves the four
seven-day flags only. GSEC8 also asks the hours worked and the industry of
the main and secondary jobs (2009-10 to 2019-20), and 2005-06's GSEC7 asks
hours per day of the week (`hh7q10a`-`hh7q16a`, not per activity). Decide
how they map onto `farm_hrs` / `SB_hrs` / `wage_hrs`, `industry` and
`wage_industry` (Malawi's and Tanzania's construction), per wave, and whether
2005-06's day totals can be served at all."
