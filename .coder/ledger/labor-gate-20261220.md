# Prior-Art Ledger — plot_labor hire gate (#2115, U17/A1), member-day sum (#2142, U3), U1/U2, #2175 follow-ups

> Per-task ledger. Lane `sweep/labor-gate-20261220`, base GitHub development
> `04325397a`. Owner: Sue (labour owner). Rulings: maintainer, 2026-12-19
> (`.coder/ledger/uganda-rulings-20261219.md` on the mirror, items U1, U2, U3,
> U17 = decision-packet A1). Cites `STANDING.md`, `CLAUDE.md` and
> `lsms_library/data_info.yml` rather than copying them.

**Search tier used:** ripgrep+git floor. The gitnexus MCP server failed to
connect (CONNECTION_CLOSED); call sites were swept with `rg`.

## §1 Task, restated

`plot_labor` is a script-path table in Tanzania (2019-20, 2020-21; index
`(t, i, plot_id, source)`) and Uganda (seven waves; index
`(t, i, plot_id, source, season, labor_obs)`, `season` being the visit). Both
countries' builders zero a plot's hired `PersonDays` wherever the hire
question says "No", even where the day cells hold a positive count ("the gate
wins"). Ruling A1/U17 (c) replaces that: reported days win; a "No" fills 0
only where every hired day field is blank; that gate-implied 0 carries the
framework `Derivation` key `::plot_labor::hire-gate-zero`; and the rows where
"No" and a positive day count meet are counted and reported to the user. Ruling
U3 registers the per-member (or per-gender) day SUM that builds `PersonDays`
as the framework key `::plot_labor::member-day-sum`, stamped in Tanzania and
Uganda now and in other countries at their next re-warm. U1 and U2 are Uganda
documentation. The #2175 follow-ups are Tanzania documentation and one test.

Prior art this builds on: #2003 (PR #2173/#2175), which made Tanzania 2019-20
family `PersonDays` the sum of the `AG_SEC_3A_time` day slots; #2142, which
made Uganda 2019-20 family `PersonDays` the sum over the per-member rosters
`AGSEC3A_1` / `AGSEC3B_1`; #1250, which stopped a missing Uganda flag reading
as "No".

## §2 Existing machinery (this task's area)

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `plot_labor_for_wave` | `countries/Tanzania/_/tanzania.py` | hired = sum of `ag3a_74_{1,2,3}{a,b,c}` (clamped 0..730), `.where(ag3a_73 != 2, 0)`; wage likewise; family = sum of `ag3a_72{c,g,k}_*`; #905 duplicate reducer | extend |
| `_labor_persondays` | `countries/Uganda/_/uganda.py` | row sum `min_count=1`; `mask(flag == code, 0)` | extend (hire gate only) |
| `_family_roster_days` | same | 2019-20 member roster, sum over members `min_count=1` | extend (stamp) |
| `plot_labor_for_wave` | same | per visit and source; final `groupby(...).agg(max)` | extend |
| `derivations.records_for`, `summary_for_frame`, `call_inputs` | `lsms_library/derivations.py` | registry, attrs summary, inputs dispatch | extend |
| `_attach_table_derivations` | `lsms_library/country.py` | attach + #2147 unlisting precedent | reuse |
| `total_labor_days` etc. | `lsms_library/transformations.py` | consumers of `plot_labor` | unchanged (docstring) |

## §3 Definitions & conventions in force

- A derived value carries its registry key in `Derivation`; framework entries
  (empty country slot) live in `lsms_library/derivations.yml`; `MULTI_SEP` `+`
  joins two keys on one row. CLAUDE.md "Derived Values".
- A missing flag is not "No" (GH #1250; `uganda._labor_persondays` docstring).
- Tanzania `plot_labor` is built for 2019-20 and 2020-21 only; the 2008-15
  rounds are held but not read (#167; `Tanzania/_/plot_labor.py`).

## §4 Invariants & assumptions

- `tanzania.py` is digest-pinned by `tests/test_gh905_tanzania_signed_sums.py`,
  `tests/tanzania_crop_marker_oracle.py` and
  `tests/test_tanzania_labor_singletons_20261109.py`; the two Tanzania
  `plot_labor.py` wave scripts are pinned in `Tanzania/_/data_scheme.yml`.
- Uganda's known-plot reducer is `max` per
  `(t, i, plot_id, source, season, labor_obs)`.
- A served row whose `PersonDays` and `Wage` are both NA is removed by
  `_finalize_result`'s `dropna(how='all')` (U2 rests on that); a `Derivation`
  value would rescue it, so no NA-days row may be stamped.

## §5 Reuse decision

- **Extended, not rebuilt.** Each country keeps its own builder
  (`tanzania.plot_labor_for_wave`, `uganda.plot_labor_for_wave` and
  `_family_roster_days`). The new shared module `lsms_library/labor_days.py`
  holds only what both now share: the hire-gate rule (`hire_gate_days`), the
  day sum (`member_day_sum`), the key writer (`derivation_keys`) and the
  `derivation_inputs` dispatcher (`plot_labor_inputs`). It sits outside every
  build fingerprint except through the two country modules that import it.
- **Registry reused, one field added.** The three keys are framework entries
  in `lsms_library/derivations.yml`. A new `countries:` field scopes an entry
  to the countries that stamp it (`derivations.applies_to`), so the other
  thirteen `plot_labor` countries are not told "0 rows summed", which would be
  false. `call_inputs` passes the country to a framework `inputs` callable.
- **Reducers reuse `derivations.union_keys`**: Uganda's per-plot `max` keys
  the rows that attain the served maximum; Tanzania's #905 duplicate-key sum
  unions the group's keys.
- **Not reused:** the #2147 unlisting (`_attach_table_derivations`) is not
  needed, because these keys are stamped at build time on the rows they
  describe and the attrs summary is counted from the column.

## §6 Open questions for the human

None of these blocked a commit. Each is a decision the rulings do not settle;
nothing was decided for them beyond keeping today's behaviour.

**Q1. The Uganda 2009-10 family gate still wins (residual of #2115).**
- *Fact.* `a3aq38` / `a3bq38` ("how many household members worked on this
  plot?", 0 for none) zeroes family days. In 2009-10, 18 raw rows answer 0
  beside 581 reported family days (visit A 6 rows / 54 days, B 12 / 527), and
  are served 0, unkeyed. 2010-11 has no such row. Ruling A1 names the hire
  gate only.
- *Options.* (a) Leave it: the family gate wins, as now. (b) Apply rule (c):
  reported days win (18 rows, 0 -> 581 days), a 0 filled where every cell is
  blank carries a gate key (2009-10 150 and 2010-11 1,214 raw rows), and the
  contradictions carry an overruled key; the keys would be renamed
  (`::plot_labor::gate-zero`, `::plot_labor::gate-overruled`) or given family
  siblings. (c) Serve the 18 rows NA.
- *Recommendation.* (b), for the same reason as A1: a recorded count is
  more likely right than the 0 before it, and the reader is told.
- *Cost.* A Uganda re-warm (one country module); none if bundled with
  another Uganda change.

**Q2. A 2019-20 roster plot whose members all said "No" (Uganda).**
- *Fact.* The roster gate `s3aq33` / `s3bq33` is asked per member, and a
  member's "No" is a 0 the plot sum adds. 158 visit-A and 201 visit-B plots
  have every member "No", so their family 0 is implied by the answers, not
  recorded. They carry `::plot_labor::member-day-sum` only.
- *Options.* (a) Leave it. (b) Add a gate key to those plots, as the hire
  gate's zero has.
- *Recommendation.* Follow Q1: (b) if Q1 is (b), else (a).
- *Cost.* As Q1.

**Q3. Five Uganda hired rows: "No", every day cell blank, a wage recorded.**
- *Fact.* 2009-10 B 1, 2010-11 A 1, 2010-11 B 3 (raw). They are served
  `PersonDays` 0 keyed `hire-gate-zero`, with the wage as recorded, because
  Uganda's hired wage was never gated (#1250 ruling on wage-only rows). A wage
  beside a gate-implied zero is itself a contradiction, and nothing counts it.
- *Options.* (a) Leave it. (b) Serve those days NA (the wage then keeps the
  row). (c) Count them under `hire-gate-overruled` too.
- *Recommendation.* (a), unless the maintainer wants wages to overrule the
  gate as days do; then (b).

**Q4. Three choices made here that a ruling could reverse.**
1. A contradiction is counted by a third registered key,
   `::plot_labor::hire-gate-overruled`, so `attrs['derivations']` reports it
   on every read (A1 asked that it be "counted and reported"). The
   alternative was a warning; a key survives the cache and `Feature()`.
2. Tanzania fills a blank hired `Wage` with 0 only on gate-zero rows. Before,
   `.where(ag3a_73 != 2, 0)` zeroed the wage on every "No" row. No served
   Tanzania row is a contradiction, so nothing moved.
3. A "No" followed only by recorded zeros is served 0 as reported, with
   `member-day-sum` and no gate key (Uganda: 4 raw rows; Tanzania: none).

---

## Count first (item 2): the hire gate against the day cells, raw files

Measured 2026-12-20 at base `04325397a`, step `lab-count` on job 43569066,
private data root, `get_dataframe` with default missing-code decoding.
Script `/global/scratch/users/ligon/tmp/sue-compute/scripts-labor/lab_count.py`,
output `/global/scratch/users/ligon/tmp/sue-compute/out/lab-count/counts.json`.
Rows are RAW file rows (one per plot and visit; for the 2019-20 Uganda roster,
one per plot and member), before any key filter, so they are not served
counts. "No" is code 2 for every hire gate.

- (a) "No" and some day field positive: a contradiction.
- (b) "No" and every day field blank: a gate-implied zero.
- (c) "No" and every day field 0.
- "0+blank": "No", no positive field, at least one 0 and one blank.

### Tanzania, hire gate

| wave (round) | visit | served | gate | rows | No | (a) | (a) days | (b) | (c) | 0+blank |
|---|---|---|---|---|---|---|---|---|---|---|
| 2008-09 (R1, `NPS-R1/SEC_3A`) | long | no | `s3aq62` | 5,126 | 2,879 | 0 | 0 | 2,879 | 0 | 0 |
| 2008-09 (R1, `SEC_3B`) | short | no | `s3bq62` | 5,182 | 1,026 | 1 | 3 | 1,025 | 0 | 0 |
| 2010-11 (R2, `AG_SEC3A`) | long | no | `ag3a_71` | 6,038 | 3,506 | 0 | 0 | 3,506 | 0 | 0 |
| 2010-11 (R2, `AG_SEC3B`) | short | no | `ag3b_71` | 6,076 | 1,029 | 0 | 0 | 1,029 | 0 | 0 |
| 2012-13 (R3, `AG_SEC_3A`) | long | no | `ag3a_73` | 9,157 | 4,193 | 0 | 0 | 4,193 | 0 | 0 |
| 2012-13 (R3, `AG_SEC_3B`) | short | no | `ag3b_73` | 9,173 | 1,266 | 0 | 0 | 1,266 | 0 | 0 |
| 2014-15 (R4, `NPS-R4/ag_sec_3a`) | long | no | `ag3a_73` | 5,537 | 2,467 | 1 | 8 | 2,466 | 0 | 0 |
| 2014-15 (R4, `NPS-R4/ag_sec_3b`) | short | no | `ag3b_73` | 5,551 | 1,350 | 1 | 2 | 1,349 | 0 | 0 |
| 2014-15 (Extended, `2014-15-EXT/ag_sec_3a`) | long | no | `ag3a_73` | 1,726 | 800 | 0 | 0 | 800 | 0 | 0 |
| 2014-15 (Extended, `ag_sec_3b`) | short | no | `ag3b_73` | 1,731 | 403 | 0 | 0 | 403 | 0 | 0 |
| 2019-20 (`AG_SEC_3A`) | long | **yes** | `ag3a_73` | 2,305 | 760 | **0** | 0 | 760 | 0 | 0 |
| 2019-20 (`AG_SEC_3B`) | short | no | `ag3b_73` | 2,305 | 154 | 0 | 0 | 154 | 0 | 0 |
| 2020-21 (`ag_sec_3a`) | long | **yes** | `ag3a_73` | 6,560 | 2,499 | **0** | 0 | 2,499 | 0 | 0 |
| 2020-21 (`ag_sec_3b`) | short | no | `ag3b_73` | 6,560 | 661 | 0 | 0 | 661 | 0 | 0 |

The hire gate is not `ag3a_73` in every round: R1 asks it as Q62 (`s3aq62`,
days `s3aq63_{1,2,4,5,7,8}`, wages `_3,_6,_9`) and R2 as Q71 (`ag3a_71`, days
`ag3a_72_{1,2,21,4,5,51,61,62,63,7,8,81}`); R2's `ag3a_73` is "when was the
last short rainy season" and R2's `ag3b_73` is "did you already list this plot
in 3A". The three contradictions are the ones #2115 reported (R1 short rains,
R4 long and short rains); each also carries a positive wage. (A first run read
only R1's harvest wage `_9` as a wage; the table is from the corrected run,
which reads `_3`, `_6` and `_9`.) **No served Tanzania wave
has a contradiction, a "No" with a recorded zero, or a day cell over the 730
clamp**, so rule (c) changes no Tanzania `PersonDays` or `Wage`: it only keys
the 760 + 2,499 gate-implied zeros (raw rows; served counts below).

### Uganda, hire gate (the one the ruling changes)

| wave | visit | gate | rows | No | (a) | (a) days | (a) with wage > 0 | (b) | (b) with wage > 0 | (c) | 0+blank | off-scheme gate |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2009-10 | A | `a3aq41` | 9,898 | 6,084 | **7** | 83 | 7 | 6,076 | 0 | 0 | 1 | `0` x2 |
| 2009-10 | B | `a3bq41` | 9,789 | 6,135 | **6** | 61 | 3 | 6,127 | 1 | 0 | 2 | `0` x2, `3` x1 |
| 2010-11 | A | `a3aq41` | 8,107 | 5,762 | 0 | 0 | 0 | 5,761 | 1 | 0 | 1 | |
| 2010-11 | B | `a3bq41` | 6,911 | 5,307 | 0 | 0 | 0 | 5,307 | 3 | 0 | 0 | |
| 2011-12 | A | `a3aq34` | 7,529 | 5,867 | 0 | 0 | 0 | 5,867 | 0 | 0 | 0 | |
| 2011-12 | B | `a3bq34` | 6,500 | 5,326 | 0 | 0 | 0 | 5,326 | 0 | 0 | 0 | |
| 2013-14 | A | `a3aq34` | 7,550 | 5,657 | 0 | 0 | 0 | 5,657 | 0 | 0 | 0 | |
| 2013-14 | B | `a3bq34` | 6,756 | 5,387 | 0 | 0 | 0 | 5,387 | 0 | 0 | 0 | |
| 2015-16 | A | `a3aq34` | 7,787 | 5,935 | 0 | 0 | 0 | 5,935 | 0 | 0 | 0 | |
| 2015-16 | B | `a3bq34` | 6,792 | 5,343 | 0 | 0 | 0 | 5,343 | 0 | 0 | 0 | |
| 2018-19 | A | `s3aq34` | 6,073 | 4,299 | 0 | 0 | 0 | 4,299 | 0 | 0 | 0 | |
| 2019-20 | A | `s3aq34` | 5,884 | 4,253 | 0 | 0 | 0 | 4,253 | 0 | 0 | 0 | |
| 2019-20 | B | `s3bq34` | 6,378 | 4,670 | 0 | 0 | 0 | 4,670 | 0 | 0 | 0 | |

All 13 hired contradictions (144 days) are in 2009-10. The 17 "No" rows with a
recorded wage that `Uganda/_/CONTENTS.org` describes (#1250 entry) are the
7 + 6 + 1 + 3 rows here with any wage recorded. The off-scheme codes 0 and 3 are
not "No" and are untouched by either rule.

### Uganda, the other gates (not changed by the ruling; counted as the brief asks)

| wave | visit | gate | meaning | rows | No | (a) | (a) days | (b) | (c) |
|---|---|---|---|---|---|---|---|---|---|
| 2009-10 | A | `a3aq38` | family workers (count; "No" = 0) | 9,898 | 1,214 | **6** | 54 | 78 | 1,130 |
| 2009-10 | B | `a3bq38` | same | 9,789 | 1,024 | **12** | 527 | 72 | 940 |
| 2010-11 | A | `a3aq38` | same | 8,107 | 635 | 0 | 0 | 635 | 0 |
| 2010-11 | B | `a3bq38` | same | 6,911 | 579 | 0 | 0 | 579 | 0 |
| 2019-20 | A | `s3aq33` | member worked on plot (roster row) | 28,566 | 12,198 | 0 | 0 | 12,198 | 0 |
| 2019-20 | B | `s3bq33` | same | 31,147 | 12,991 | 0 | 0 | 12,991 | 0 |

The family gate still wins in 2009-10: 18 rows carrying 581 reported family
days are served as 0. That is a question for the maintainer (§6), not a change
made here.

The 2019-20 roster gate acts per member: a member's "No" is a 0 that the plot
sum then adds. 158 (visit A) and 201 (visit B) of the 5,900 and 6,445 roster
plots have every member row "No", so their family total is a sum of
gate-implied member zeros; 236 and 245 plots have one member row.

---

## Commits

| item | commit | what |
|---|---|---|
| 1 plumbing | `c80ba15f6` | `Derivation` optional on `plot_labor` (`data_info.yml`); three framework entries in `lsms_library/derivations.yml`, scoped by a new `countries:` field; `call_inputs` passes the country |
| 2 count first | `1884588b7` | this ledger's count tables, raw files, before any build change |
| 3 rule (c) | `c3e07e121` | Tanzania and Uganda: reported hired days win; gate-implied zeros keyed `hire-gate-zero`; contradictions keyed `hire-gate-overruled` |
| 4 U3 | `8e2b15a3b` | `member-day-sum` stamped on every multi-cell sum, both countries; reducers union keys |
| 5 U1, U2 | `d27d3f990` | Uganda `CONTENTS.org` entries; `transformations.total_labor_days` docstring |
| 6 #2175 follow-ups | `af56fae1a` | Tanzania comments (`data_scheme.yml`, `livestock.py`, `categorical_mapping.org`), `sweep-tanzania` ledger, `CONTENTS.org`, the gh2003 test loop |
| docs | `71462cab0` | `CONTENTS.org` entries for items 3 and 4 in both countries; this ledger's results and PR body |
| docs | this commit | the three-country `Feature` check, the head test run, the `market=` sentence, a Tanzania wage sentence, the coordinator notes |

Idiosyncrasies that shaped the change (from each country's `CONTENTS.org`,
read first, and from the files):
- **Tanzania.** `plot_labor` is built for 2019-20 and 2020-21 only; the 2008-15
  folder is one folder for four rounds (`wave_folder_map`) and its round
  directories are partial holdings. The hire question is not `ag3a_73` in
  every round (R1 Q62 `s3aq62`, R2 Q71 `ag3a_71`; R2's `ag3a_73` is another
  question). 2019-20's family days live in `AG_SEC_3A_time` (#2003).
  `tanzania.py` is digest-pinned by three test modules, so the change ships a
  reviewed exact-text inverse rather than new pins.
- **Uganda.** `season` is the visit; a missing flag is not "No" (#1250); the
  2009-10 and 2010-11 family gate is a worker COUNT (0 = none), not yes/no;
  2019-20 family days come from per-member rosters whose gate is asked per
  member (#2142); the known-plot reducer is `max`.

## Measurements at head (`af56fae1a`), cold, private data roots

Base `04325397a` and head built cold in separate private roots on job
43569066 (`lab_measure.py`; outputs `out/lab-base-{Ta,Ug}`,
`out/lab-head-{Ta,Ug}`; comparisons `out/lab-cmp/head-*.txt`).

### `plot_labor`

| country | wave | source | rows base = head | PersonDays base | PersonDays head | moved cells | Wage |
|---|---|---|---|---|---|---|---|
| Tanzania | 2019-20 | family | 1,017 | 61,246 | 61,246 | 0 | equal |
| Tanzania | 2019-20 | hired | 1,031 | 8,517 | 8,517 | 0 | equal (46,491,540) |
| Tanzania | 2020-21 | family | 3,758 | 245,456 | 245,456 | 0 | equal |
| Tanzania | 2020-21 | hired | 3,838 | 17,301 | 17,301 | 0 | equal (128,772,879) |
| Uganda | 2009-10 | hired | 16,363 | 104,667 | 104,811 | **13** (A 7, B 6; +144 days; 11 households; item 3) | equal |
| Uganda | every other wave and source | | 160,661 | | | 0 | equal |

Every unmoved cell is equal, dtype-strict; no row is added or lost (Tanzania
9,644, Uganda 177,024). The only other difference is the new `Derivation`
column and `attrs['derivations']`. Every moved cell is attributed to item 3
(rule (c)); item 4 moved no value (c3 against c4: `PersonDays` and `Wage`
equal, only keys added).

Keys served at head (counted from the column; `attrs['derivations']` agrees):

| country | member-day-sum | hire-gate-zero | hire-gate-overruled |
|---|---|---|---|
| Tanzania | 6,385 | 3,259 | 0 (listed) |
| Uganda | 62,588 | 70,005 | 13 |

The per-wave tables are in each country's `CONTENTS.org` 2026-12-20 entry.
The same counts arrive cold, warm, in a fresh process, for each one-wave
request (attrs, column and the slice of the all-waves frame agree) and through
`Feature('plot_labor')([C])` (`lab_carrier.py`, `out/lab-c4-*/carrier.json`,
at `8e2b15a3b`; nothing after it touches labour code).
`Country(C).derivation_inputs(key)` joins every keyed served row, 0 unjoined
(Tanzania 8,865 input rows, Uganda 155,667).

### Every other table

Frame-equal (exact), with equal `attrs` and equal warnings, base against head:
- **Tanzania (25):** anthropometry, assets, cluster_features,
  community_cluster_xwalk, community_prices, crop_production, food_acquired,
  food_coping, food_expenditures, food_prices, food_quantities,
  household_characteristics, household_geovariables, household_roster,
  housing, individual_education, interview_date, life_satisfaction,
  livestock, people_last7days, plot_features, plot_geovariables,
  plot_inputs, sample, shocks.
- **Uganda (26):** anthropometry, assets, cluster_features,
  crop_production, earnings, enterprise_income, fct, food_acquired,
  food_expenditures, food_prices, food_quantities,
  household_characteristics, household_roster, housing, income,
  individual_education, interview_date, livestock, months_food_inadequate,
  nonfood_expenditures, nutrition, people_last7days, plot_features,
  plot_inputs, sample, shocks.

`plot_labor`'s own warnings are unchanged in both countries (Uganda's Site Q
`QuantityImplausibleWarning`, 2 of 32,758 rows in 2009-10, and the U1 Site I
warning are there at base too).

### Labour transforms

| transform | Tanzania base -> head | Uganda base -> head |
|---|---|---|
| `total_labor_days` | 332,520 -> 332,520 (2,865 households) | 3,486,652 -> 3,486,796 (16,449 households; 11 move) |
| `total_family_labor_days` | 306,702 -> 306,702 | 3,135,062 -> 3,135,062 |
| `total_hired_labor_days` | 25,818 -> 25,818 | 338,341 -> 338,485 (16,438 households; 11 move) |

### Hash probe (`scripts-ugr/hashprobe.py`, whole corpus)

| comparison | tables (559) | waves (2,345) | btf (45) | fwimp (38) |
|---|---|---|---|---|
| base -> item 1 (`data_info.yml`, `derivations.yml`, `derivations.py`, `country.py`) | 0 | 0 | 0 | 0 |
| item 1 -> item 3 | 55 (Tanzania 27, Uganda 28) | 386 (162, 224) | 0 | 2 (Tanzania, Uganda) |
| item 3 -> item 4 | 55 (the same) | 386 (the same) | 0 | 0 |
| item 4 -> item 5 (docstring + `CONTENTS.org`) | **0** | **0** | **0** | **0** |
| item 5 -> item 6 (Tanzania comments, `livestock.py`, `categorical_mapping.org`) | 27 (Tanzania) | 162 (Tanzania) | 0 | 0 |
| **base -> head** | **55 (every Tanzania and Uganda table)** | **386** | **0** | **2** |
| control: a no-op statement in `total_labor_days`' body, on item 5 | 0 | 0 | 0 | 0 |
| control: a no-op in `transformations.food_kg_factors`, on item 5 | 75 (Ethiopia 25, GhanaLSS 22, Uganda 28) | 503 | 0 | 3 |
| control: a no-op in `labor_days.member_day_sum`, on head | 55 (Tanzania 27, Uganda 28) | 386 | 0 | 2 |

So `data_info.yml`, `derivations.yml` and the docstring move nothing. The
docstring result is weak evidence on its own: a CODE edit to
`total_labor_days` moves nothing either, because no build reaches that
function; the `food_kg_factors` control shows the probe does see a
`transformations.py` edit where one is reached (and reproduces the 75 / 503 / 3
/ 0 that `CLAUDE.md` records for that control). The re-warm is the two
country modules' new imports: every Tanzania and Uganda table, cold, and
nothing else. Item 6 adds no cache beyond item 3's set. A later edit to
`lsms_library/labor_days.py` re-warms both countries.

## Tests and mutants

### Mutants (each against the tests at that commit; all killed)

| item | mutant | killed by |
|---|---|---|
| 1 | `applies_to` ignores `countries:` | 3 tests in `test_plot_labor_derivations.py` (scope, `call_inputs`, gate-key scope) |
| 3 | A: `hire_gate_days` sets `gate_zero = said_no` ("the gate wins") | 10 tests, both countries |
| 3 | B: Tanzania `.where(hire_yn != 2, 0)` appended | `test_tanzania_reported_hired_days_win_over_the_gate` x2, the duplicate test, the digest guard |
| 3 | E: Uganda hired back to `_labor_persondays` (gate wins) | 3 tests |
| 4 | C: Tanzania union replaced by `.first()` | the duplicate test, the digest guard |
| 4 | D: Uganda reducer keys every row of the group | `test_uganda_the_reducer_keys_the_served_maximum` |
| 4 | F: a single-cell question stamped | 3 tests |
| 4 | G: Tanzania family unstamped | the gh2003 test |
| 4 | H: the 2019-20 roster unstamped | the roster test |
| 6 | M1: listed-worker check on slot 1 only, weeding and harvest | 18 new tests (0 old) |
| 6 | M2: listed-worker check on slots 1-2 only | 24 new (0 old) |
| 6 | M3: a blank gate read as agreement | 6 new (0 old) |
| 6 | M4: a one-sided blank read as agreement | 36 new (0 old) |
| 6 | M5: empty text read as agreement | 7 new (0 old) |
| 6 | M6: weeding IDs and `plotname` not compared | 44 new (0 old) |

"(0 old)": the mutant passes every test of the gh2003 file as it stood at item
5. Items 2 and 5 change no code, so no mutant applies.

### Suite
Node, `af56fae1a`, `-n 8 --dist=loadfile`, BLAS pinned, `LSMS_BUILD_WORKERS=1`,
one private data root holding the cold head builds of both countries (step
`lab-tests`; list `out/lab-tests/testlist.txt`, output
`out/lab-tests/pytest.txt`). 173 files: every test file this branch touches;
every `plot_labor`, labour, `derivations`, Tanzania livestock and
categorical-mapping test; every test that mentions `CONTENTS.org`;
`test_schema_consistency.py` and `test_build_transform_hash.py`.
**7,317 passed, 0 failed, 109 skipped, 4 xfailed** (23 min). The skips are
other countries' tables not built in that root (e.g. "fewer than three
plot_labor caches are warm", "Nigeria/plot_labor not warm"); no Tanzania or
Uganda served-tier test skipped.

Node, head `71462cab0` (`af56fae1a..71462cab0` changes only the two
`CONTENTS.org` files and this ledger; hash probe c6 -> c7: 0 / 0 / 0 / 0),
step `lab-tests2`, the same data root plus a cold GhanaSPS `plot_labor`:
- **Three-country `Feature('plot_labor')(['GhanaSPS', 'Tanzania', 'Uganda'])`**
  (`out/lab-tests2/feature3.json`): 276,555 rows (89,887 / 9,644 / 177,024).
  GhanaSPS, which does not stamp, has `Derivation` NA on every row and no
  entry in `attrs['derivations']`; Tanzania's and Uganda's key counts, from
  the column and from `attrs`, equal their single-country calls.
- The 52 test files that read a country's `CONTENTS.org` (by name or by
  glob), plus `test_feature_canonical_index.py`: **2,768 passed, 0 failed,
  82 skipped, 4 xfailed**. The `plot_labor` three-warm-country assembly test,
  which skipped in the first run, ran and passed.
- `Country('Uganda').plot_labor(market='Region')`: 177,024 rows, 766 with `m`
  NA. The U1 entry's sentence now says so (it had said the rows drop out of
  a `market=` call, unmeasured).

Local, data-free: the gh2003 file 197 passed at item 6; the three
`CONTENTS.org` guards (`test_no_build_input_in_contents_org.py`,
`test_notes.py`, `test_no_c1_controls_in_curated_labels.py`) 24 passed on the
docs commit. `git diff --check 04325397a...HEAD` is clean.

## For the coordinator

- **Uganda `data_scheme.yml`: no line is required** (`Derivation` is declared
  once, canonically, in `lsms_library/data_info.yml`, and the schema tests
  pass). One comment is now inexact: the `plot_labor` block says "Columns are
  REPORTED values only", but a hired 0 filled by a "No" over blank cells is
  implied, not reported (true at base too). Suggested line after the
  `PersonDays` description: `#                A hired 0 implied by a "No"
  with every day cell blank carries Derivation ::plot_labor::hire-gate-zero
  (GH #2115); a multi-cell sum carries ::plot_labor::member-day-sum (GH
  #2142).` A `data_scheme.yml` edit moves every Uganda hash, so bundle it.
- Swept for other sentences rule (c) made false (`data_scheme.yml`
  `plot_labor` blocks, the country and wave `plot_labor.py` scripts of both
  countries, `docs/`): none found beyond the line above.
- **PR #2175's body** (its review's finding 2) still says each round holds a
  livestock Section 10. This lane does not write to GitHub; the corrected
  facts are in the `sweep-tanzania` ledger and Tanzania's `CONTENTS.org`.

## Residual drafts (not filed; the coordinator files)

**R-2142: stamp the member-day sum in the other `plot_labor` countries.**
Ruling U3 registers `::plot_labor::member-day-sum` framework-wide and stamps
it country by country at each country's next re-warm. Tanzania and Uganda are
done here. Every other country with `plot_labor` sums day cells the same way
and serves its rows unkeyed. For each: add the country to the entry's
`countries:` list, stamp `Derivation` in its builder after any collapse, and
define a `plot_labor_inputs(wave=None)` in its country module that returns the
raw cells at the input grain. Cost: one re-warm per country, as its module
then imports `labor_days`. Until then the entry is not listed for it, so its
`attrs` makes no claim.

**R-2115: the family gate (Q1, Q2 above).** Uganda 2009-10's family-worker
count gate still wins over 581 reported family days in 18 rows, unkeyed, and
the 2019-20 all-"No" roster plots carry no gate key. #2115 also asks to
diagnose "affirmative answers without counts" and "partially observed tasks";
this change neither counts nor keys those, and serves them as before (a
hired "Yes" with blank days has no served days; Uganda serves its wage where
one is recorded, #1250). The Tanzania 2008-15
contradictions #2115 counts are in rounds nothing serves.

**R-2175: the country `crop_production.py` sentence.** "2008-15 has no
agriculture source on disk" is still wrong and still pinned as
`old_answer_compiler` in `Tanzania/_/data_scheme.yml`; fold into the next
re-pin.

## Draft PR body (not opened; the coordinator merges)

Title: **plot_labor: reported hired days win over the hire gate, and the day sums are keyed (Tanzania, Uganda)**

Addresses #2115. Addresses #2142. Also carries the five follow-ups from the
review of PR #2175, which have no issue of their own.

Neither issue is closed by this branch: #2142's other countries still need
their member-day-sum stamps (ruling U3 stamps them at each country's next
re-warm), and #2115's family gate and "Yes without days" cases are open
questions (below).

**What changes**
- `plot_labor` gains an optional `Derivation` column (declared in
  `lsms_library/data_info.yml`) and three framework entries in
  `lsms_library/derivations.yml`, each scoped to the countries that stamp it
  by a new `countries:` field:
  - `::plot_labor::member-day-sum`: `PersonDays` sums more than one day cell
    of one question (members, or woman / man / child). Ruling U3.
  - `::plot_labor::hire-gate-zero`: the hire question says "No" and every
    hired day cell is blank, so 0 is served. Ruling A1 / U17 (c).
  - `::plot_labor::hire-gate-overruled`: the hire question says "No" beside a
    positive day count; the reported days are served and counted.
- Rule (c) in both countries: reported hired days win over a "No". New
  shared module `lsms_library/labor_days.py`.
- Uganda: 13 hired cells in 2009-10 go from 0 to their reported days (144 in
  all, 11 households). Nothing else moves in either country.
- Documentation: Uganda rulings U1 and U2 (`CONTENTS.org`); the
  `total_labor_days` docstring; the Tanzania 2008-15 holdings (livestock,
  community questionnaire) in `data_scheme.yml`, `livestock.py`,
  `categorical_mapping.org` and the `sweep-tanzania` ledger; and one
  gh2003 test that disturbs each of the 36 shared columns and 30 day slots.

**Measured** (cold, private roots, base `04325397a` against head): Tanzania
`plot_labor` 9,644 rows, no value moves; Uganda 177,024 rows, 13 cells move;
the other 25 Tanzania and 26 Uganda tables are frame-equal with equal `attrs`
and warnings; `total_labor_days` and `total_hired_labor_days` rise by 144 days
in Uganda only. Keys served: Tanzania 6,385 / 3,259 / 0, Uganda 62,588 / 70,005
/ 13 (sum / gate-zero / overruled), the same cold, warm, per wave and through
`Feature()`; `derivation_inputs` joins every keyed row.

**Cache cost:** every Tanzania and Uganda table re-warms cold (55 of 559
tables, 386 of 2,345 wave tables, the two countries' framework-import
fingerprints); no other country's hash moves. `data_info.yml`,
`derivations.yml` and the docstring move nothing. A later edit to
`labor_days.py` re-warms both countries.

**Questions for the maintainer** (ledger section 6): the Uganda 2009-10
family gate (18 rows, 581 days, still zeroed); the 2019-20 all-"No" roster
plots; five hired rows with "No", no days and a wage; and three choices made
here (a third key to count contradictions, Tanzania's wage fill on gate-zero
rows only, a "No" with recorded zeros served unkeyed by the gate).

**Not done:** the other countries' member-day-sum stamps (#2142 residual);
the family gate (#2115 residual); the Tanzania `crop_production.py`
sentence (pinned).

GitNexus was unavailable (MCP connection closed); call sites were swept with
`rg`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
