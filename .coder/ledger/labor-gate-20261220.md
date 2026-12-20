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

(filled as the commits land)

## §6 Open questions for the human

(filled as the commits land)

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
