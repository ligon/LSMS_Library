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

## §6 Open questions for the human

(see below, per item)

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
