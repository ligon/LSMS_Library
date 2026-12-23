# Prior-Art Ledger — plot_labor hire gate (#2115, U17/A1), member-day sum (#2142, U3), U1/U2, #2175 follow-ups

> Per-task ledger. Lane `sweep/labor-gate-20261220`, base GitHub development
> `04325397a`. Owner: Sue (labour owner). Rulings: maintainer, 2026-12-19
> (`.coder/ledger/uganda-rulings-20261219.md` on the mirror, items U1, U2, U3,
> U17 = decision-packet A1; that file is not on this branch and arrives with
> the Uganda rulings PR), and maintainer, 2026-12-20, on this ledger's §6
> (Q1 (b), Q2 (b), the gate-neutral key names, Q3 (a), Q4 accepted; relayed
> by the coordinator), and maintainer, 2026-12-20, on Q5 and Q6 (both as
> recommended; recorded in section G5 of
> `.coder/ledger/uganda-rulings-20261219.md` on the clone's `development`).
> Cites `STANDING.md`, `CLAUDE.md` and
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
framework `Derivation` key `::plot_labor::gate-zero`; and the rows where
"No" and a positive day count meet are counted and reported to the user
(`::plot_labor::gate-overruled`). (The two keys were `hire-gate-zero` and
`hire-gate-overruled` until the maintainer renamed them on 2026-12-20, when
ruling Q1 (b) put Uganda's family gates under the same rule.) Ruling
U3 registers the per-member (or per-gender) day SUM that builds `PersonDays`
as the framework key `::plot_labor::member-day-sum`, stamped in Tanzania and
Uganda now and in other countries at their next re-warm. U1 and U2 are Uganda
documentation. The #2175 follow-ups are Tanzania documentation and one test.

Round 2 (2026-12-20): rule (c) also governs Uganda's 2009-10 / 2010-11 family
worker count (`a3aq38` / `a3bq38`, Q1 (b)) and the 2019-20 member rosters'
per-member gate, whose all-"No" plots carry the gate key (Q2 (b)). Tanzania
applied no family gate; whether it should was §6 Q5.

Round 3 (2026-12-20): Tanzania's three family task gates (`ag3a_72a` / `72e`
/ `72i`) are applied together: a plot whose three answers are all "No", every
day slot blank, is served a family 0 keyed `gate-zero` (Q5, 94 new rows).
The five Uganda 2019-20 roster plots served 0 from "No" members beside
members with no answer are keyed `gate-zero+member-day-sum` too (Q6, five
keys, no values).

Prior art this builds on: #2003 (PR #2173/#2175), which made Tanzania 2019-20
family `PersonDays` the sum of the `AG_SEC_3A_time` day slots; #2142, which
made Uganda 2019-20 family `PersonDays` the sum over the per-member rosters
`AGSEC3A_1` / `AGSEC3B_1`; #1250, which stopped a missing Uganda flag reading
as "No".

## §2 Existing machinery (this task's area)

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `plot_labor_for_wave` | `countries/Tanzania/_/tanzania.py` | hired = sum of `ag3a_74_{1,2,3}{a,b,c}` (clamped 0..730), `.where(ag3a_73 != 2, 0)`; wage likewise; family = sum of `ag3a_72{c,g,k}_*`; #905 duplicate reducer | extend (round 3: the family task gates through `gate_days`) |
| `_labor_persondays` | `countries/Uganda/_/uganda.py` | row sum `min_count=1`; `mask(flag == code, 0)` | replaced by `_gated_persondays` (round 2): every Uganda gate under rule (c) |
| `_family_roster_days` | same | 2019-20 member roster, sum over members `min_count=1` | extend (stamp) |
| `plot_labor_for_wave` | same | per visit and source; final `groupby(...).agg(max)` | extend |
| `derivations.records_for`, `summary_for_frame`, `call_inputs` | `lsms_library/derivations.py` | registry, attrs summary, inputs dispatch | extend |
| `_attach_table_derivations` | `lsms_library/country.py` | attach + #2147 unlisting precedent | reuse |
| `total_labor_days` etc. | `lsms_library/transformations.py` | consumers of `plot_labor` | unchanged (docstring) |

## §3 Definitions & conventions in force

- A derived value carries its registry key in `Derivation`; framework entries
  (empty country slot) live in `lsms_library/derivations.yml`; `MULTI_SEP` `+`
  joins two keys on one row. CLAUDE.md "Derived Values".
- A missing flag is not "No" (GH #1250; `uganda._gated_persondays` docstring,
  `_labor_persondays` before 2026-12-20).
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
  holds only what both now share: the gate rule (`gate_days`, `hire_gate_days`
until the 2026-12-20 rename), the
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

Q1 to Q4 were put to the maintainer at `297b450d8` and RULED on 2026-12-20.
Q5 and Q6, found while carrying out those rulings and put at `955d98826`,
were RULED on 2026-12-20 too, both as recommended. The authoritative text of
those two rulings is section G5 of `.coder/ledger/uganda-rulings-20261219.md`
on the clone's `development` branch (not on this branch).

**Q1. The Uganda 2009-10 family gate still wins (residual of #2115).**
RULED (maintainer, 2026-12-20): **(b)**, done in `97cf971b9`.
- *Fact.* `a3aq38` / `a3bq38` ("how many household members worked on this
  plot?", 0 for none) zeroed family days. In 2009-10, 18 raw rows answer 0
  beside 581 reported family days (visit A 6 rows / 54 days, B 12 / 527), and
  were served 0, unkeyed. 2010-11 has no such row. Ruling A1 named the hire
  gate only.
- *Options put.* (a) Leave it. (b) Apply rule (c): reported days win (18
  rows, 0 -> 581 days), a 0 filled where every cell is blank carries a gate
  key (2009-10 150 and 2010-11 1,214 raw rows), and the contradictions carry
  the overruled key, under gate-neutral names. (c) Serve the 18 rows NA.
- *Done.* The 18 rows are served their 581 days, keyed
  `::plot_labor::gate-overruled` (a single cell, so no `member-day-sum`); the
  150 + 1,214 zeros are keyed `::plot_labor::gate-zero`; a 0 beside a recorded
  0 (2,070 raw rows in 2009-10) is served 0 unkeyed, as Q4.3. No plot-visit
  has two rows tied at the `max` reducer with a gate zero beside a reported
  value (0 in every wave and visit).

**Q2. A 2019-20 roster plot whose members all said "No" (Uganda).**
RULED (maintainer, 2026-12-20): **(b)**, done in `1002b7a5c`.
- *Fact.* The roster gate `s3aq33` / `s3bq33` is asked per member. 158
  visit-A and 201 visit-B plots have every member "No" over a blank cell.
- *Done.* Each member goes through `labor_days.gate_days`; those 359 plots
  are served 0 as before and keyed
  `::plot_labor::gate-zero+::plot_labor::member-day-sum`. A member "No"
  beside a day count would be served the count and the plot keyed
  `gate-overruled+member-day-sum` (no held member does it).

**Q3. Five Uganda hired rows: "No", every day cell blank, a wage recorded.**
RULED (maintainer, 2026-12-20): **(a)**, leave them as served (0 days keyed
`gate-zero`, the wage as recorded). Nothing to do.

**Q4. Three choices made here that a ruling could reverse.** RULED
(maintainer, 2026-12-20): all three accepted.
1. A contradiction is counted by a third registered key (now
   `::plot_labor::gate-overruled`), so `attrs['derivations']` reports it on
   every read.
2. Tanzania fills a blank hired `Wage` with 0 only on gate-zero rows.
3. A "No" followed only by recorded zeros is served 0 as reported, with no
   gate key (`member-day-sum` where the question has several cells).

**Q5. Tanzania's family task gates.** RULED (maintainer, 2026-12-20): **(b)**,
done in `04281c48d`. G5: "Tanzania: add a family row of 0 days, keyed
gate-zero, where all three task gates (`ag3a_72a` / `72e` / `72i`) say "No"
(94 rows, 14 in 2019-20 and 80 in 2020-21)." Before the ruling this lane
STOPPED: the coordinator had asked for a stop if applying them would move a
served value. The question as put:
- *Fact.* `plot_labor_for_wave` reads no family gate: a family row is built
  from the `ag3a_72{c,g,k}_1..10` day slots alone, and a plot whose slots are
  all blank has no family row. `AG_SEC_3A` asks three task gates, `ag3a_72a`
  (land preparation), `ag3a_72e` (weeding) and `ag3a_72i` (harvest), 1 Yes /
  2 No, each over its task's ten slots. Counted on the raw files at
  `297b450d8` (`scripts-labor/lab_tzfam.py`, `out/lab-tzfam/tzfam.json`;
  2019-20 merged with `AG_SEC_3A_time` as the wave script does):

  | wave | gate | Yes | No | missing | No over blank slots | No beside days | No beside zeros | Yes with all slots blank | days under a missing gate |
  |---|---|---|---|---|---|---|---|---|---|
  | 2019-20 | `ag3a_72a` | 933 | 98 | 1,274 | 98 | 0 | 0 | 0 | 0 |
  | 2019-20 | `ag3a_72e` | 980 | 51 | 1,274 | 51 | 0 | 0 | 0 | 0 |
  | 2019-20 | `ag3a_72i` | 961 | 70 | 1,274 | 70 | 0 | 0 | 0 | 0 |
  | 2020-21 | `ag3a_72a` | 3,606 | 232 | 2,722 | 232 | 0 | 0 | 0 | 0 |
  | 2020-21 | `ag3a_72e` | 3,466 | 372 | 2,722 | 372 | 0 | 0 | 0 | 0 |
  | 2020-21 | `ag3a_72i` | 3,550 | 288 | 2,722 | 288 | 0 | 0 | 0 | 0 |

  So rule (c) would neither move nor key any existing row. Its one effect
  would be new rows: a plot whose three gates all say "No" (14 in 2019-20,
  80 in 2020-21, every slot blank; no plot mixes a "No" with unanswered
  gates) would be served a family 0 keyed `gate-zero`, 94 rows that do not
  exist today.
- *Options.* (a) Leave it: no family gate, no row for an all-"No" plot (as
  now). (b) Serve the 94 all-"No" plots a family 0 keyed `gate-zero`, as
  Uganda serves its 359 all-"No" roster plots. (Applying the gates only to
  rows that already exist changes nothing: such a row has at least one task
  with a recorded day slot, and a "No" task beside it adds only blank slots.)
- *Recommendation.* (b), for symmetry with Uganda's roster plots: a plot
  whose household answered "no member did any of the three tasks" has a
  recorded family 0, and today's table cannot tell it from an unasked plot.
- *Cost.* +94 `plot_labor` rows; `total_family_labor_days` gains 0 days but
  may gain households (at most 94; not counted, since a household with any
  other family row is already there). `tanzania.py` is digest-pinned, so the
  oracle's `LABOR_GATE_SHA256` moves again. If Q5 is ruled before this branch
  merges, the Tanzania re-warm is already paid (every Tanzania hash moves
  here anyway).
- *Done.* `plot_labor_for_wave` reads the three gates and passes "all three
  answered 2" to `labor_days.gate_days` with the family slots: blank slots
  give 0 keyed `gate-zero`; a positive slot would give the days keyed
  `gate-overruled+member-day-sum`; a recorded 0 gives 0 keyed
  `member-day-sum`. A missing answer is not "No", so two "No" and a missing
  (or a "Yes") is not gated. A frame carrying some but not all three gate
  columns is refused (`KeyError`); one carrying none (the invented frames of
  the #905 and singleton tests) is not gated. `plot_labor_inputs` returns the
  three gates. The 2019-20 wave script's last guard ("the time-file merge
  produced no family rows") now asks for a family row that is not a gate
  zero, since a gate zero shows nothing about the merge; without that, the
  14 gate zeros would have satisfied it (caught by
  `test_script_refuses_a_bad_pairing[no-workers]`). Measured: §"Round 3
  measurements". Pins moved: §"Round 3 pins".

**Q6. Five Uganda 2019-20 roster plots summed from gate zeros alone, not
all-"No".** RULED (maintainer, 2026-12-20): **(b)**, done in `04281c48d`.
G5: "the five Uganda 2019-20 roster plots served 0 from "No" members, with
the other members blank, are keyed gate-zero too (five keys, no values)."
The question as put:
- *Fact.* Ruling Q2 names the all-"No" plots (158 / 201). Two visit-A and
  three visit-B plots are also served 0 from "No" members only: their other
  members have neither a gate answer nor a day count (every unanswered member
  in both rosters has blank days: 452 in A, 359 in B). They carry
  `member-day-sum` only.
- *Options.* (a) Leave them (literal Q2). (b) Key them `gate-zero` too: the
  0 is still implied by "No" answers, and the unanswered members contribute
  nothing.
- *Recommendation.* (b), but it reads Q2 more widely than it was put, so it is
  not done.
- *Cost.* Bundle with any Uganda change (5 rows' keys; no value moves).
- *Done.* `_family_roster_days` keys `gate-zero+member-day-sum` on a served
  plot where some member is a gate zero and no member has a recorded day
  count (`gate_zero.any() & ~has_days.any()`), in place of "every member a
  gate zero". On the held rosters that is the 359 all-"No" plots plus these
  five, i.e. every one of the 364 served roster zeros. Measured cold at
  `04281c48d`: exactly five rows change key (visit A: `H42908-04-01` plot
  `956c...-1-1`, `415300070603` plot `f30b...-1-1`; visit B: `H37405-04-01`,
  `H15109-04-02`, `415300070603`), from `member-day-sum` to
  `gate-zero+member-day-sum`; no value moves.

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
has a contradiction, a "No" with a recorded zero, or a "No" beside a day cell
over the 730 clamp**, so rule (c) changes no Tanzania `PersonDays` or `Wage`:
it only keys the 760 + 2,499 gate-implied zeros (raw rows; served counts
below). [Corrected 2026-12-20, review of PR 2200, F2: this sentence used to
say no served wave holds a day cell over the clamp at all. 2020-21 holds 10,
all hired cells after a "Yes", on 9 plots; see "Round 4".]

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

### Uganda, the other gates (counted as the brief asks; put under rule (c) by rulings Q1 and Q2, 2026-12-20)

| wave | visit | gate | meaning | rows | No | (a) | (a) days | (b) | (c) |
|---|---|---|---|---|---|---|---|---|---|
| 2009-10 | A | `a3aq38` | family workers (count; "No" = 0) | 9,898 | 1,214 | **6** | 54 | 78 | 1,130 |
| 2009-10 | B | `a3bq38` | same | 9,789 | 1,024 | **12** | 527 | 72 | 940 |
| 2010-11 | A | `a3aq38` | same | 8,107 | 635 | 0 | 0 | 635 | 0 |
| 2010-11 | B | `a3bq38` | same | 6,911 | 579 | 0 | 0 | 579 | 0 |
| 2019-20 | A | `s3aq33` | member worked on plot (roster row) | 28,566 | 12,198 | 0 | 0 | 12,198 | 0 |
| 2019-20 | B | `s3bq33` | same | 31,147 | 12,991 | 0 | 0 | 12,991 | 0 |

At `297b450d8` the family gate still won in 2009-10: 18 rows carrying 581
reported family days were served as 0. Ruling Q1 (b) changed that (round 2).

The 2019-20 roster gate acts per member: a member's "No" is a 0 that the plot
sum then adds. 158 (visit A) and 201 (visit B) of the 5,900 and 6,445 roster
plots have every member row "No", so their family total is a sum of
gate-implied member zeros; 236 and 245 plots have one member row.

Re-counted for round 2 (`scripts-labor/lab_ugfam.py`,
`out/lab-ugfam3/ugfam.json`): every member "No" is over a blank cell (12,198
A, 12,991 B); every member with no gate answer has a blank cell (452 A, 359
B); no "Yes" has 0 days. Of the plots served, 160 (A) and 204 (B) are 0; 158
and 201 are all-"No", and the other 2 and 3 mix "No" members with unanswered
ones (§6 Q6). The 2009-10 / 2010-11 family worker count carries no value
labels; its variable labels read "How many household members worked on this
plot during the first [second] season" (2010-11: "... of 2010").

---

## Commits

Round 1 (rulings of 2026-12-19). Key names in this table are the ones those
commits wrote; round 2 renamed them.

| item | commit | what |
|---|---|---|
| 1 plumbing | `c80ba15f6` | `Derivation` optional on `plot_labor` (`data_info.yml`); three framework entries in `lsms_library/derivations.yml`, scoped by a new `countries:` field; `call_inputs` passes the country |
| 2 count first | `1884588b7` | this ledger's count tables, raw files, before any build change |
| 3 rule (c) | `c3e07e121` | Tanzania and Uganda: reported hired days win; gate-implied zeros keyed `hire-gate-zero`; contradictions keyed `hire-gate-overruled` |
| 4 U3 | `8e2b15a3b` | `member-day-sum` stamped on every multi-cell sum, both countries; reducers union keys |
| 5 U1, U2 | `d27d3f990` | Uganda `CONTENTS.org` entries; `transformations.total_labor_days` docstring |
| 6 #2175 follow-ups | `af56fae1a` | Tanzania comments (`data_scheme.yml`, `livestock.py`, `categorical_mapping.org`), `sweep-tanzania` ledger, `CONTENTS.org`, the gh2003 test loop |
| docs | `71462cab0` | `CONTENTS.org` entries for items 3 and 4 in both countries; this ledger's results and PR body |
| docs | `297b450d8` | the three-country `Feature` check, the head test run, the `market=` sentence, a Tanzania wage sentence, the coordinator notes |

Round 2 (rulings of 2026-12-20):

| item | commit | what |
|---|---|---|
| merge | `c72b5be00` | the `plot_labor:` block of `data_info.yml` moved, verbatim, before `plot_inputs`, out of the hunks `sweep/uganda-rulings-20261220` edits (hash: 0 / 0 / 0 / 0) |
| rename | `b13e54f28` | `hire-gate-zero` -> `gate-zero`, `hire-gate-overruled` -> `gate-overruled`, `hire_gate_days` -> `gate_days`, everywhere; the Tanzania oracle's `LABOR_GATE_SHA256` re-pinned (`ab78a444...`; `LABOR_INPUTS_SHA256` unchanged) |
| Q1 | `97cf971b9` | Uganda: `_hired_persondays` becomes `_gated_persondays`, used for the hire gate, the 2009-10 / 2010-11 family worker count and the ungated `other` source; registry raw variables and assumptions for the family gate |
| Q2 | `1002b7a5c` | Uganda roster: each member through `gate_days`; all-"No" plots keyed `gate-zero+member-day-sum`; `_labor_persondays` removed |
| docs | `955d98826` | both countries' `CONTENTS.org` (dated 2026-12-20), this ledger |
| docs | `2c2604f12` | the round-2 suite, two ledger corrections (the R-2115 residual's Uganda bullet, Q5's cost) |

Round 3 (rulings Q5 and Q6, 2026-12-20):

| item | commit | what |
|---|---|---|
| Q5, Q6 | `04281c48d` | Tanzania: the family task gates through `gate_days`, `plot_labor_inputs` returns them, the 2019-20 wave script's guard asks for a family row of reported days; oracle `LABOR_GATE_SHA256` and `LABOR_INPUTS_SHA256` and the 2019-20 wave-script pin re-pinned. Uganda: gate-only roster plots keyed. Registry text, the `data_info.yml` note, the `labor_days` docstring; tests for both rules |
| docs | `1d9ab3c07` | both countries' `CONTENTS.org`; the gh2003 served counts |
| docs | `1a0ba5089` | this ledger: §6 RULED, round-3 measurements, pins, hash, mutants, suite, residuals, PR body |
| docs | `76ef0555b` | Tanzania `CONTENTS.org`: the #2003 entry's "no family row results" refusal, as Q5 changed it (dated note) |
| docs | this commit | this ledger: the wider round-3 test run, the commit-message references, the final merge check |

Round 4 (review of PR 2200, `82231a046`, REQUEST_CHANGES):

| item | commit | what |
|---|---|---|
| F1, F2, F3 | `8f6e325a0` | Tanzania: refuse family day slots without all three gates and gate answers that are not codes; the 2020-21 wave-script asserts; `plot_labor_inputs` returns the `_clamped` cells; the registry states the clamp (rule, assumption) and N1; the oracle's two labour digests and the 2020-21 pin re-pinned; `tests/test_plot_labor_derivation_inputs.py`; two builder fixtures given the gate columns |
| F1 | `8d08d49b9` | `tests/test_tanzania_2020_21_plot_labor_script.py` |
| F3 | `e8614e36d` | the served index put in the inputs' level order (found on the node) |
| F3 | `930989fb7` | Tanzania `gate-overruled` is none held on both sides; each key checked both ways |
| docs | `602b24598` | Tanzania `CONTENTS.org` (the clamp sentence corrected, a dated review entry), this ledger (round 4, the corrected clamp sentence, coordinator notes, PR body), `docs/guide/derivations.md` (`countries`, N3) |
| docs | `63c189549` | Uganda's keyed `unknown_plot` rows named as not reproduced; the cache-breach note says what `assume_cache_fresh=True` would serve; a pin prefix |
| docs | this commit | this ledger: the suite and the final-head checks |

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

## Round 4: review of PR 2200 (`82231a046`, REQUEST_CHANGES), 2026-12-20

Review: `sucoder-dispatch/4455bd72f5e5466b83c8b259130589c9/evidence/review.md`
(F1 to F3, N1 to N5). New commits only.

### F1: a frame without the family task gates is refused

`plot_labor_for_wave` (`tanzania.py`) applied the family gate only when all
three of `ag3a_72a` / `ag3a_72e` / `ag3a_72i` were present, and refused one
or two. With none of them it applied no gate and said nothing, so ruling Q5's
gate zeros (80 in 2020-21) vanished if the columns were dropped or renamed.
Now:
- a frame with family day slots and any gate missing raises `KeyError`
  ("family day slots without the family task gates [...]");
- a gate answer that is not null and does not read as a number raises
  `ValueError` ("N answer(s) to <gate> are not codes ... read the file with
  convert_categoricals=False"). This covers the reviewer's third scenario
  (value labels), and it is applied to the hire gate `ag3a_73` too, which
  the review did not ask: read with labels, `ag3a_73` used to coerce to
  blank, read as unanswered, and lose its gate zeros the same way. A
  numeric answer other than 1 or 2 is still allowed (the singletons test
  pins `3` as an unknown hire answer). The helper `_gate_codes` is nested in
  `plot_labor_for_wave`, because the oracle digests that function and the
  inputs block and swaps the function whole (`restore_pre_labor_gate`); a
  module-level helper would have moved the historical whole-module digests.
- Held domain, counted on the raw files (`lab_r4probe.py`): every answer to
  the four gates, both served waves, is 1, 2 or blank (2019-20: `72a`
  933 / 98 / 1,274, `72e` 980 / 51 / 1,274, `72i` 961 / 70 / 1,274, `73`
  271 / 760 / 1,274; 2020-21: `72a` 3,606 / 232 / 2,722, `72e` 3,466 / 372 /
  2,722, `72i` 3,550 / 288 / 2,722, `73` 1,339 / 2,499 / 2,722).

`2020-21/_/plot_labor.py` now asserts what 2019-20's script does, less the
two-file merge: 3 gates and 30 worker-ID slots, exactly 30 day slots, every
listed worker has days in the matching slot (27,690 listed, 0 without days,
0 days without a listed worker), a unique non-empty index, and a family row
whose `Derivation` is not `gate-zero`.

On the held 2020-21 file, through `plot_labor_for_wave` on the node
(`lab_r4silent.py`, `out/lab-r4-Ta/silent.txt`):

| frame | result |
|---|---|
| as held | 7,676 rows (3,838 family); `member-day-sum` 5,097, `gate-zero` 2,579; equal to the round-3 build in rows and `PersonDays` sum (262,757) |
| 3 gates dropped | `KeyError` (all three named) |
| 3 gates renamed (upper case) | `KeyError` |
| 1 gate dropped | `KeyError` (`ag3a_72a`) |
| gates as value labels | `ValueError`, 3,838 answers to `ag3a_72a` not codes (`'YES'`) |
| file read with `convert_categoricals=True` | `ValueError`, 3,838 answers to `ag3a_73` not codes (`'yes'`) |
| hire gate as labels | `ValueError` (`ag3a_73`) |
| hire gate dropped | `KeyError: 'ag3a_73'` (as at base) |
| gates all blank | 7,596 rows: the 80 Q5 gate zeros go, which is right for unanswered gates |
| day slots dropped | 3,838 rows, no family row (the wave script refuses it: it asks for 30 day slots) |

### F2: the 730-day clamp is part of `member-day-sum`

`_clamp_days` blanks a day cell below 0 or above 730 before the sum. The
round-3 ledger and `CONTENTS.org` said no served wave holds a day cell over
the clamp; that was true only beside a "No". Recount (`lab_r4probe.py`):
2019-20 none; 2020-21 10 hired cells after a "Yes", on 9 plots, none below 0,
none in a family slot. Served at `8f6e325a0` (`lab_r4clamp.py`, through
`Country('Tanzania').derivation_inputs`):

| plot (served `i`, `plot_id`) | cells over 730 | raw sum | served |
|---|---|---|---|
| 1198-001, 2 | `74_2b` 60,000 | 60,003 | 3 |
| 1843-001, 1 | `74_3a` 6,000 | 6,003 | 3 |
| 2919-001, 3 | `74_3a` 15,000 | 15,005 | 5 |
| 4594-001, 1 | `74_1c` 450,000 | 450,480 | 480 |
| 4747-001, 1 | `74_1b` 5,000 | 5,000 | 0 |
| 5547-001, 2 | `74_2c` 80,000 | 80,011 | 11 |
| 7729-001, 3 | `74_1b` 8,000 | 8,008 | 8 |
| 8455-001, 4 | `74_3b` 25,000 | 25,014 | 14 |
| 9661-001-99, 1 | `74_2a` 20,000, `74_2b` 20,000 | 40,000 | 0 |

All nine are keyed `member-day-sum`. Seven are served the sum of their other
cells; two are served 0, their other cells being recorded zeros.

**Choice: `derivation_inputs` returns what the function needs; the shared
function does not clamp.** `plot_labor_inputs` now returns every hired and
family day cell twice: as read, under its own name, and as summed,
`<name>_clamped` (85 columns, was 46). `member_day_sum` over the `_clamped`
cells, or `gate_days` with the `_clamped` cells and the as-read cells as
`raw`, reproduces every served Tanzania value. The registry's
`member-day-sum` rule states the clamp and its counts, with a third
assumption (basis `modelling-choice`: the ceiling is the library's, no
document states one). Why not clamp in `labor_days.member_day_sum`:
- it is shared with Uganda, which does not clamp and holds day cells above
  730 (13, `lab_r4ug.py`: 2009-10 visit A family `a3aq39` 9 cells up to 999,
  visit B family `a3bq39` 1 cell of 960, visit B hired `a3bq42c` 3 cells up
  to 18,600). A clamp there would change served Uganda values, which no
  ruling covers;
- the gate keys are judged on the as-read cells (`gate_days(raw=)`), so
  the inputs must keep them under their original names in any case;
- there are no options on a derivation function, so a clamp parameter was
  not available.
The reviewer's N1 edge (a "No" whose only positive cells are over the clamp
is served blank with no key) is stated in the `gate-overruled` rule; none is
held.

### F3: tests that call `Country(C).derivation_inputs(...)`

`tests/test_plot_labor_derivation_inputs.py`:
- data-free, both countries: `Country.derivation_inputs` hands the country
  to `labor_days.plot_labor_inputs` for all three keys (kills R10, the
  mutant that breaks every call, with no data);
- served (`requires_s3`), Tanzania: both waves, the gates and the
  `_clamped` cells present; for each key, every served row carrying it is
  reproduced from the inputs by the registered functions (the #905 duplicate
  reducer with its key union), and every row the inputs key is served with
  that key; `gate-overruled` is none held on both sides; the clamp test pins
  the 10 cells and 9 rows above;
- served, Uganda: for each key, every keyed known-plot row reproduced (per
  wave and season column maps, the `max` reducer with the union of keys of
  the rows attaining it, the 2019-20 roster plots by member); the 2019-20
  family rows come from the roster members (kills R9). Not covered:
  Uganda's `unknown_plot` rows, each one source observation kept apart by
  `labor_obs` (its original row position) rather than reduced per plot,
  which the test does not rebuild. 141 such rows, 77 keyed: `member-day-sum` 25 (2009-10 hired 21,
  2013-14 family 2 and hired 2), `gate-zero` 52 (2009-10 hired 44 and family
  1, 2011-12 hired 6, 2013-14 hired 1), `gate-overruled` 0 (`lab_r4unk.py`,
  `602b24598`).
`tests/test_tanzania_2020_21_plot_labor_script.py` runs the 2020-21 wave
script on invented frames: the held shape, and ten refusals (the F1 cases
and each new assert).

First node run (`e8614e36d`, warm root): 10 passed, 1 failed, Tanzania
`gate-overruled`, which no served row carries (none held). Fixed in
`930989fb7` (the case now asserts none on both sides). At `930989fb7`: 9 of
9 data tests pass (step `lab-r4-mut`, clean run), and the 2 data-free tests
pass locally.

### Measurements at `8f6e325a0`, cold, private data root

Step `lab-r4-Ta` on job 43595150 (`lab_measure.py`; outputs
`out/lab-r4-Ta/`), compared with the round-3 build of `04281c48d`
(`out/lab-r3-Ta/pk`): **all 26 Tanzania tables frame-equal**
(`allcmp.txt`). `plot_labor` 9,738 rows, 0 cells moved, keys by wave and
source unchanged (2019-20 family `gate-zero` 14 / `member-day-sum` 1,017,
hired 760 / 271; 2020-21 family 80 / 3,758, hired 2,499 / 1,339), `attrs`
6,385 / 3,353 / 0; `total_labor_days`, `total_family_labor_days` and
`total_hired_labor_days` unchanged (2,865 households; 332,520, 306,702 and
25,818 days). Uganda code is not touched in round 4, so no Uganda build was
repeated.

### Hash (`hashprobe.py`, whole corpus; `out/lab-hash/r4.json`, `cmp.txt`)

| A -> B | tables | wave tables | btf | fwimp |
|---|---|---|---|---|
| base `04325397a` -> `8f6e325a0` | 55 of 559 (Tanzania 27, Uganda 28) | 386 of 2,345 (162, 224) | 0 of 45 | 2 of 38 |
| round 3 `1d9ab3c07` -> `8f6e325a0` | 27 of 559 (Tanzania only) | 162 of 2,345 (Tanzania only) | 0 | 0 |
| `8f6e325a0` -> the same with a no-op in `labor_days.py` (control) | 55 (Tanzania 27, Uganda 28) | 386 | 0 | 2 |

So round 4 moves every Tanzania hash again (`tanzania.py`, the 2020-21
script, `data_scheme.yml`'s pin) and no Uganda hash, inside the same
two-country re-warm the PR already costs. The later commits change tests and
documentation only (no build input).

### Round 4 pins (each a reviewed change)

1. `tests/tanzania_crop_marker_oracle.py` `LABOR_GATE_SHA256`
   (`plot_labor_for_wave`): `f8a1098743f9...0f9f` -> `23d2dd305aac...d4cf`.
   Why: the family block refuses a frame missing any gate, the gates and the
   hire gate are read through `_gate_codes`, and the docstring says so.
2. The same file's `LABOR_INPUTS_SHA256` (`plot_labor_inputs`):
   `16386a152061...89c5` -> `46a11213be59...53d7`. Why: it returns the
   `_clamped` cells (F2), and its docstring says so.
3. `Tanzania/_/data_scheme.yml`, `Independent Wave Leaves > plot_labor >
   scripts > "2020-21"`: `440d9791a839...af62` -> `b1a92c84f2b0...da4e`.
   Why: the new asserts (F1).

Unchanged: the 2019-20 wave-script pin (`05f3646ad707...b776`),
`LABOR_GATE_PRE_SHA256` and its frozen fixture.

### Mutants
Node (step `lab-r4-mut`, a copy of the warm `lab-r4-Ta` root, `930989fb7`,
`lab_mutate.py`, which restores the file; the clone was clean after each),
against `-m requires_s3 tests/test_plot_labor_derivation_inputs.py` (9 data
tests; R10 against the whole file). The four the review found surviving, and
one for F2:

| mutant | killed by |
|---|---|
| clean | 9 of 9 pass |
| R9: Uganda inputs drop the 2019-20 rosters (`frames.append(rout)` -> `pass`) | 3: the Uganda `member-day-sum` and `gate-zero` reproductions, and the roster-member test |
| R10: `Country.derivation_inputs` stops passing the country (every call breaks) | 2 data-free tests fail, and all 9 data tests error |
| R11: Tanzania inputs drop the three task gates | 4: the columns test and the three Tanzania reproductions |
| R12: Tanzania inputs drop 2020-21 | 4: the columns test, `member-day-sum`, `gate-zero` and the clamp test |
| F2m: the `_clamped` cells not clamped | 2: the Tanzania `member-day-sum` reproduction and the clamp test |

R11 and R12 die on behaviour, not only on the oracle digest (that test is
not in this file). Locally, data-free, the F1 changes (`lt.sh`, private root,
`test_plot_labor_derivations.py`, the new script test file and, for the
builder, `test_gh1831_tanzania_plot_publication.py`):

| mutant | killed by |
|---|---|
| F1a: only a partial set of gates refused (`if missing and len(missing) < 3`) | 2 (the all-gates-dropped and renamed refusals) |
| F1b: unreadable answers allowed (`if unreadable.any()` -> `if False`) | 6 (the four value-label refusals, and the two script refusals) |
| F1c: the hire gate read with `to_numeric` again | 2 (the hire-gate value-label refusals) |
| W1: the 2020-21 listed-worker assert disabled | 2 |
| W2: the "family row of reported days" assert disabled | 1 |
| W3: the 33 gates-and-IDs assert loosened | 4 |
| W4: the 30 day-slots assert loosened | 1 |
| W5: the last assert counts a gate zero as a family row | 1 |

### Nits
- N1: stated in the `gate-overruled` rule (none held).
- N2 (Uganda's gate-column absence is silent, `uganda.py:4201`, predates
  the PR) and N4 (Uganda `data_scheme.yml` comment): outside this lane's
  Uganda limits; passed to the coordinator (below). N4's suggested line is
  in "For the coordinator".
- N3: `docs/guide/derivations.md`'s field table lists `countries`.
- N5: the rulings file is on `sweep/uganda-rulings-20261220`, not on this
  branch or its base; the PR body says so.

### Suite and the final-head checks

- Node, `930989fb7`, step `lab-r4-tests`: 144 files (every test file that
  mentions Tanzania, `plot_labor`, `labor_days` or the crop-marker oracle,
  plus `test_derivations.py`; list `out/lab-r4-tests/testlist.txt`), `-n 3
  --dist=loadfile`, BLAS pinned, `LSMS_BUILD_WORKERS=1`, the private root of
  the cold `8f6e325a0` Tanzania build (Uganda `plot_labor` built there too).
  **6,520 passed, 0 failed, 112 skipped, 4 xfailed** (94 min). The list was
  written before `tests/test_tanzania_2020_21_plot_labor_script.py`
  existed, so that file ran separately (below).
- Node, `63c189549`, step `lab-r4-final` (a copy of that root): the hash
  probe against `8f6e325a0` moves **0 of 559 tables, 0 of 2,345 wave tables,
  0 of 45 btf, 0 of 38 fwimp**; the new script test file, both labour test
  files, `test_derivations.py` and the 21 files that read Tanzania's
  `CONTENTS.org`, `-n 1`: 1,425 passed, 99 skipped, 4 xfailed, and one
  worker crash, `test_coverage_matrix.py::test_ghanalss_food_prices_grades_against_its_verdicts`,
  an out-of-memory kill of that 4G step (Slurm: "2 oom_kill events"). That
  test builds GhanaLSS `food_prices` and passed in the 11G suite run above;
  no GhanaLSS input changed (hash 0), so it is a step-size artefact.
- Local, `63c189549`, private empty root, data tests deselected: the same
  files, 751 passed, 2 skipped.
- `git merge-tree --write-tree` at `63c189549`: no conflict with
  `sweep/uganda-rulings-20261220` (`044fd8dfb`) or with
  `sweep/uganda-u15-20261220` (`25cbe727c`, then its new head `2ba686260`,
  which contains `044fd8dfb`). A textual check only: the new served Uganda
  test was not run on a merged tree.

### Process: a test run wrote the shared cache

My first local test run of round 4 (`test_plot_labor_derivations`, the
#905 file, the singletons, the gh2003 file) ran without a private
`LSMS_DATA_DIR` and without `-m "not requires_s3"`, so
`test_gh2003::test_served_2019_20_family_rows` rebuilt Tanzania
`plot_labor` and `sample` into the shared root named by
`~/.config/lsms_library/config.yml` (`data_dir`), about 15:54 PST on
2026-12-20, from working-tree code. Seven files: `Tanzania/var/plot_labor.parquet`,
`Tanzania/var/sample.parquet`, `Tanzania/2020-21/_/{sample,plot_labor}.parquet`,
`Tanzania/2008-15/_/sample.parquet`, `Tanzania/2019-20/_/{sample,plot_labor}.parquet`.
I did not touch them again or delete them; cleanup is the coordinator's
call. Their stamped hashes are this working tree's, so a hash-checked read
by any other code version grades them stale and rebuilds (the wave parquets
of script-path tables are hashless and are evicted before a rebuild, issue
479). **But a read with `assume_cache_fresh=True` skips the hash and would
serve this branch's Tanzania `plot_labor` (with its keys and the 94 Q5 rows)
and `sample` to anyone using that root**, so the cost is not only a rebuild.
Every later local run used a private root.

## Round 3 measurements at `04281c48d`, cold, private data roots

Base `04325397a` (`out/lab-base-{Ta,Ug}`) against `04281c48d`, built cold in
new private roots on job 43569066 (steps `lab-r3-Ta`, `lab-r3-Ug`;
`lab_measure.py`, then `lab_carrier.py`; outputs `out/lab-r3-{Ta,Ug}/`, with
`compare.txt`, `allcmp.txt` and `keytab.txt` there). Also compared row by
row against the round-2 builds (`out/lab-r2-{Ta,Ug}`). The commits after
`04281c48d` change only `CONTENTS.org`, one test and this ledger.

### `plot_labor`, Tanzania (ruling Q5)

| wave | source | rows base | rows `04281c48d` | new rows | PersonDays base | PersonDays `04281c48d` |
|---|---|---|---|---|---|---|
| 2019-20 | family | 1,017 | 1,031 | **14** | 61,246 | 61,246 |
| 2019-20 | hired | 1,031 | 1,031 | 0 | 8,517 | 8,517 |
| 2020-21 | family | 3,758 | 3,838 | **80** | 245,456 | 245,456 |
| 2020-21 | hired | 3,838 | 3,838 | 0 | 17,301 | 17,301 |
| all | | 9,644 | 9,738 | **94** | 332,520 | 332,520 |

- The 94 new rows are all `family`, `PersonDays` 0, `Wage` NA, keyed
  `::plot_labor::gate-zero` alone. They are 10 households in 2019-20 and 67
  in 2020-21; 7 and 27 of those already had a family row on another plot.
- The 9,644 base rows keep `PersonDays` and `Wage`, dtype-strict, and no row
  is lost. Against round 2 (`1002b7a5c`), nothing else differs: 0 keys
  move on the 9,644 common rows.
- Every family plot still has a hired row (1,031 and 3,838 plots in each
  source, the same plots).
- Keys: `member-day-sum` 6,385 (unchanged), `gate-zero` 3,259 -> 3,353,
  `gate-overruled` 0 (listed).

| wave | source | member-day-sum | gate-zero |
|---|---|---|---|
| 2019-20 | family | 1,017 | 14 |
| 2019-20 | hired | 271 | 760 |
| 2020-21 | family | 3,758 | 80 |
| 2020-21 | hired | 1,339 | 2,499 |

### `plot_labor`, Uganda (ruling Q6)

177,024 rows, values as round 2 (against base: the same 31 cells move, 725
days, every other cell equal, dtype-strict). Against round 2, exactly five
rows change key, all 2019-20 family roster plots served 0, 2 in visit A and
3 in B, from `member-day-sum` to `gate-zero+member-day-sum`. 2019-20 family
now: `member-day-sum` alone 11,837, `gate-zero+member-day-sum` 364 (was
11,842 / 359). Keys (rows carrying each): `member-day-sum` 62,588
(unchanged), `gate-zero` 71,728 -> 71,733, `gate-overruled` 31 (unchanged).

### Carriers, inputs, other tables, transforms

`attrs['derivations']` and the column agree cold, warm (same process), in a
fresh process, through `Feature('plot_labor')([C])`, and for every one-wave
request (`attrs`, the column and the slice of the all-waves frame agree in
each wave of both countries; Tanzania 2019-20 alone 1,288 / 774 / 0, 2020-21
5,097 / 2,579 / 0; Uganda 2019-20 alone 15,396 / 9,287 / 0).
`Country(C).derivation_inputs(key)` joins every keyed served row for all
three keys, 0 unjoined (Tanzania 8,865 input rows, now 46 columns with the
three task gates; Uganda 155,667).

The other 25 Tanzania and 26 Uganda tables are frame-equal to base, with
equal `attrs` and warnings. `plot_labor`'s warnings are equal in both
countries; its `attrs` differ only in `derivations`.

| transform | Tanzania base -> `04281c48d` | Uganda base -> `04281c48d` |
|---|---|---|
| `total_labor_days` | 332,520 -> 332,520 (2,865 households, 0 move) | 3,486,652 -> 3,487,377 (19 move, as round 2) |
| `total_family_labor_days` | 306,702 -> 306,702; rows 2,822 -> **2,865** (43 households gain a family total of 0) | 3,135,062 -> 3,135,643 (8 move) |
| `total_hired_labor_days` | 25,818 -> 25,818 (0 move) | 338,341 -> 338,485 (11 move) |

### Round 3 pins (each a reviewed change)

1. `tests/tanzania_crop_marker_oracle.py` `LABOR_GATE_SHA256`, the digest of
   this branch's `plot_labor_for_wave` text: `ab78a4441c1a...87bb` ->
   `f8a1098743f9...0f9f`. Why: the family block now reads the three task
   gates and goes through `gate_days`, and its docstring says so.
2. The same file's `LABOR_INPUTS_SHA256`, the digest of the
   `plot_labor_inputs` block: `2de166193b50...5748` -> `16386a152061...89c5`.
   Why: it also returns `ag3a_72a` / `ag3a_72e` / `ag3a_72i`, the raw
   variables of the new family gate zeros (one list extended, a local
   renamed, its docstring extended).
3. `Tanzania/_/data_scheme.yml`, `Independent Wave Leaves > plot_labor >
   scripts > "2019-20"`, the digest of `2019-20/_/plot_labor.py`:
   `5df7bf1d19e7...e2d4` -> `05f3646ad707...b776`. Why: the script's last
   guard (no family rows from the time-file merge) would have been satisfied
   by Q5's 14 gate zeros; it now asks for a family row whose `Derivation` is
   not `gate-zero`, and its docstring says so. This pin was not named in the
   round-3 instruction; it moved because the guard would otherwise have been
   weakened silently.

Unchanged: `LABOR_GATE_IMPORTS`, `LABOR_GATE_PRE_SHA256` and its frozen
fixture `tests/fixtures/tanzania_plot_labor_pre_2115.txt` (so
`restore_pre_labor_gate` still recovers the base text, and the #905 and
singleton tests' own digests of the base text are unchanged), and the
2020-21 wave script's pin.

## Round 2 measurements at `1002b7a5c`, cold, private data roots

Base `04325397a` (the round-1 base builds, `out/lab-base-{Ta,Ug}`) against
`1002b7a5c`, built cold in new private roots on job 43569066 (steps
`lab-r2-Ta`, `lab-r2-Ug`; `lab_measure.py`, then `lab_carrier.py`; outputs
`out/lab-r2-{Ta,Ug}/`, comparisons `compare.txt`, `allcmp.txt`,
`keytab.txt` there). Nothing after `1002b7a5c` touches code.

### `plot_labor`

| country | wave | source | rows base = head | PersonDays base | PersonDays head | moved cells | Wage |
|---|---|---|---|---|---|---|---|
| Tanzania | both | both | 9,644 | 332,520 | 332,520 | 0 | equal |
| Uganda | 2009-10 | family | 16,395 | 572,583 | 573,164 | **18** (Q1: 0 -> 581 days, 8 households) | equal |
| Uganda | 2009-10 | hired | 16,363 | 104,667 | 104,811 | **13** (A1: 0 -> 144 days, 11 households) | equal |
| Uganda | every other wave and source | | 144,266 | | | 0 | equal |

Every unmoved cell is equal, dtype-strict; no row is added or lost. All 31
moved cells were 0 at base and carry `gate-overruled` at head (the 13 hired
with `member-day-sum`, the 18 family alone: a single cell). Tanzania's only
change against round 1 is the key names.

Keys served at `1002b7a5c`, Uganda, by wave and source (each row once, under
its full value; `gzs` = `gate-zero+member-day-sum`, `gos` =
`gate-overruled+member-day-sum`):

| wave | source | member-day-sum | gate-zero | gzs | gate-overruled | gos | none |
|---|---|---|---|---|---|---|---|
| 2009-10 | family | 0 | 150 | 0 | 18 | 0 | 16,227 |
| 2009-10 | hired | 4,080 | 12,203 | 0 | 0 | 13 | 67 |
| 2010-11 | family | 0 | 1,214 | 0 | 0 | 0 | 13,520 |
| 2010-11 | hired | 3,628 | 11,068 | 0 | 0 | 0 | 18 |
| 2011-12 | family | 0 | 0 | 0 | 0 | 0 | 13,217 |
| 2011-12 | hired | 2,811 | 11,190 | 0 | 0 | 0 | 0 |
| 2011-12 | other | 1,022 | 0 | 0 | 0 | 0 | 0 |
| 2013-14 | family | 13,488 | 0 | 0 | 0 | 0 | 0 |
| 2013-14 | hired | 3,248 | 11,044 | 0 | 0 | 0 | 0 |
| 2015-16 | family | 13,856 | 0 | 0 | 0 | 0 | 0 |
| 2015-16 | hired | 3,295 | 11,278 | 0 | 0 | 0 | 0 |
| 2018-19 | hired | 1,751 | 4,299 | 0 | 0 | 0 | 0 |
| 2019-20 | family | 11,842 | 0 | 359 | 0 | 0 | 0 |
| 2019-20 | hired | 3,195 | 8,923 | 0 | 0 | 0 | 0 |

The served family gate zeros equal the raw counts (2009-10: 78 + 72 = 150;
2010-11: 635 + 579 = 1,214; roster 158 + 201 = 359).

| country | member-day-sum | gate-zero | gate-overruled |
|---|---|---|---|
| Tanzania | 6,385 | 3,259 | 0 (listed) |
| Uganda | 62,588 | 71,728 | 31 |

`attrs['derivations']` and the column agree cold, warm (same process), in a
fresh process, through `Feature('plot_labor')([C])`, and for every one-wave
request (`attrs`, the column, and the slice of the all-waves frame agree in
each of Uganda's seven waves and Tanzania's two; Uganda 2009-10 alone: 4,093
/ 12,353 / 31). `Country(C).derivation_inputs(key)` joins every keyed served
row for all three keys, 0 unjoined (Tanzania 8,865 input rows, Uganda
155,667).

### Every other table, labour transforms, warnings

The other 25 Tanzania and 26 Uganda tables (the lists under round 1) are
frame-equal, with equal `attrs` and equal warnings. `plot_labor`'s warnings
are equal in both countries (the 18 family values trip no new Site Q
report); its `attrs` differ only in `derivations`.

| transform | Tanzania base -> `1002b7a5c` | Uganda base -> `1002b7a5c` |
|---|---|---|
| `total_labor_days` | 332,520 -> 332,520 | 3,486,652 -> 3,487,377 (16,449 households; 19 move) |
| `total_family_labor_days` | 306,702 -> 306,702 | 3,135,062 -> 3,135,643 (14,177; 8 move) |
| `total_hired_labor_days` | 25,818 -> 25,818 | 338,341 -> 338,485 (16,438; 11 move) |

## Round 1 measurements at head (`af56fae1a`), cold, private data roots

Key names in this section are round 1's (`hire-gate-zero`,
`hire-gate-overruled`); round 2 above has the current names and counts.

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
| round 2: `71462cab0` -> `c72b5be00` (docs, the `data_info.yml` block move) | **0** | **0** | **0** | **0** |
| round 2: `71462cab0` -> `1002b7a5c` (rename, Q1, Q2) | 55 (the same) | 386 | 0 | 2 |
| **base -> `1002b7a5c`** | **55 (every Tanzania and Uganda table)** | **386** | **0** | **2** |
| control: a no-op statement in `labor_days.gate_days`, on `1002b7a5c` | 55 (Tanzania 27, Uganda 28) | 386 | 0 | 2 |
| round 3: `1002b7a5c` -> `04281c48d` (Q5, Q6; `tanzania.py`, `uganda.py`, the Tanzania 2019-20 wave script and its `data_scheme.yml` pin, registry, `data_info.yml`, `labor_days.py` docstring) | 55 (the same) | 386 | 0 | 0 |
| **base -> `04281c48d`** | **55 (every Tanzania and Uganda table)** | **386** | **0** | **2** |
| control: a no-op statement in `labor_days.gate_days`, on `04281c48d` | 55 (Tanzania 27, Uganda 28) | 386 | 0 | 2 |
| round 3: `04281c48d` -> `1d9ab3c07` (both `CONTENTS.org`, a test) | **0** | **0** | **0** | **0** |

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
| rename | R: `GATE_ZERO` reverted to the string `::plot_labor::hire-gate-zero` | 10 tests in 5 files |
| Q1 | Q1: the family worker count wins again (`gate_zero` = said 0 workers) | 3 (`test_builder_serves_no_fabricated_zero`, `test_uganda_reported_days_win_over_the_hire_and_the_family_gate`, `test_uganda_2010_family_gate_is_the_worker_count`) |
| Q2 | Q2: the roster all-"No" key removed | 2 |
| Q2 | Q2b: a member's "No" wins over that member's days | 1 (`test_uganda_2019_roster_gate_follows_rule_c_per_member`) |
| Q2 | Q2c: the roster gate key widened to every served 0 plot | 1 (the same test: its "No" + unanswered plot) |
| Q5 | Q5a: the family task gate never applies (`all_no` all False) | 2 (`test_tanzania_three_family_task_gates_all_no_imply_a_family_zero`, `test_family_days_come_from_the_time_file`) |
| Q5 | Q5b: any one task "No" gates the plot (OR over the three in place of AND) | 2 (the same two) |
| Q5 | Q5c: the 2019-20 wave-script guard counts a gate zero as a family row | 2 (`test_script_refuses_a_bad_pairing[no-workers]`, and the wave-script pin `test_independent_leaf_pin_names_this_script`) |
| Q6 | Q6a: back to "every member a gate zero" (`.all()`) | 1 (`test_uganda_2019_roster_gate_follows_rule_c_per_member`: its "No" + unanswered plot) |
| Q6 | Q6b: recorded days ignored (`gate_zero.any()` alone) | 2 (`test_uganda_2019_roster_sums_are_keyed_and_an_unknown_total_is_not`, the per-member test: its "No" + recorded-0 plot) |

"(0 old)": the mutant passes every test of the gh2003 file as it stood at item
5. Items 2 and 5 change no code, so no mutant applies. Round-2 mutants were run
locally against the data-free Uganda and labour test files at `1002b7a5c`
(`mutate.py`, which restores the file; the worktree was clean after each).
Round-3 mutants likewise at `04281c48d`, against `test_plot_labor_derivations.py`,
the gh2003 file and (Q6) the two Uganda roster files. Q5a and Q5b also
fail 42 setups of `test_tanzania_labor_singletons_20261109.py`, because that
file restores the base text through the oracle's digest of
`plot_labor_for_wave`, which any edit moves; the kills named above are the
behavioural ones, from a run without that file.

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

Round 2: node, `955d98826` (code as at `1002b7a5c`; the commit after it
changes only this ledger), step `lab-tests3`, `-n 8 --dist=loadfile`, BLAS
pinned, `LSMS_BUILD_WORKERS=1`, one private data root holding the cold
`1002b7a5c` builds of both countries (`lab-r2-Ta`, `lab-r2-Ug`) and the
GhanaSPS `plot_labor` from `lab-tests2`. The 173 files of the round-1 list,
which include every test file this branch touches and every test that reads a
country's `CONTENTS.org` (list `out/lab-tests3/testlist.txt`, output
`out/lab-tests3/pytest.txt`): **7,321 passed, 0 failed, 107 skipped, 4
xfailed** (25 min). No Tanzania or Uganda test skipped; the skips are other
countries' tables not built in that root (Nepal, Nigeria, Malawi, GhanaLSS,
Mali) and design-dependent weight checks. The three-warm-country
`plot_labor` assembly test in `test_feature_canonical_index.py` ran and
passed.

Round 3: node, `1d9ab3c07` (code as at `04281c48d`, plus the gh2003 served
counts), step `lab-tests4`, the same recipe, one private data root holding
the cold `04281c48d` builds of both countries (`lab-r3-Ta`, `lab-r3-Ug`) and
the GhanaSPS `plot_labor` from `lab-tests2`. The same 173 files (list
`out/lab-tests4/testlist.txt`, output `out/lab-tests4/pytest.txt`), which hold
every labour, Tanzania and Uganda test file this branch touches,
`test_derivations.py`, and every test that reads a country's `CONTENTS.org`:
**7,323 passed, 0 failed, 107 skipped, 4 xfailed** (28 min). No Tanzania or
Uganda test skipped (0 skip reasons name either); the skips are the round-2
set (other countries' tables not built in that root, design-dependent weight
checks). The served gh2003 test checks the new 2019-20 family counts (1,031
rows, 608 households, 14 gate zeros). Locally at `04281c48d`, data-free:
the labour, Uganda roster and Tanzania labour files plus
`test_derivations.py` 299 passed; the gh2003 file and the three
`CONTENTS.org` guards 221 passed on `1d9ab3c07`.

The 173-file list is round 1's, and it does not hold every Tanzania and
Uganda test file. Round 3 therefore also ran, at `76ef0555b` (code as at
`04281c48d`), step `lab-tests5`, the same recipe and data root, the 200
files that are outside that list and either name Tanzania, Uganda, labour or
derivations, or reference `plot_labor`, `labor_days`, the Tanzania oracle,
`Independent Wave Leaves` or `_owned_wave_contract`, or read a country's
`CONTENTS.org` (list `out/lab-tests5/testlist.txt`, output
`out/lab-tests5/pytest.txt`): **5,277 passed, 0 failed, 112 skipped, 4
xfailed** (19 min). The only Tanzania or Uganda skip is
`test_uganda_api_vs_replication.py` (15 tests): the replication package is
not on the node. The rest are other countries' tables not built in that
root and design-dependent weight checks.

Local, data-free: the gh2003 file 197 passed at item 6; the three
`CONTENTS.org` guards (`test_no_build_input_in_contents_org.py`,
`test_notes.py`, `test_no_c1_controls_in_curated_labels.py`) 24 passed on the
docs commit. `git diff --check 04325397a...HEAD` is clean.

## For the coordinator

- **A local test run wrote the shared data cache (round 4).** Seven Tanzania
  parquets (`plot_labor`, `sample`) were rebuilt from this working tree into
  the shared root at about 15:54 PST on 2026-12-20; details in "Round 4 >
  Process". Not deleted; cleanup is yours to decide. A hash-checked read by
  other code grades them stale and rebuilds, but `assume_cache_fresh=True`
  would serve this branch's Tanzania `plot_labor` and `sample` from them.
- **Uganda serves day cells above 730 (finding, not fixed; outside this
  lane's limits).** 13 cells, none below 0: 2009-10 visit A family `a3aq39`
  9 cells up to 999 (perhaps a missing-value code; a single-cell answer), visit
  B family `a3bq39` one of 960, visit B hired `a3bq42c` 3 cells up to 18,600
  (a member-day sum). Tanzania blanks such cells; Uganda does not.
- **Review nits N2 and N4 are Uganda's** (`uganda.py:4201`, gate-column
  absence silent, predates the PR; the `data_scheme.yml` comment, line
  suggested below). The reviewer notes N4 costs nothing now, because this PR
  already re-warms every Uganda table.

- **Merge with the Uganda rulings branch.** `git merge-tree --write-tree
  sweep/uganda-rulings-20261220 HEAD` reports no conflict (checked at
  `1002b7a5c` against that branch's `96a22987a`; in round 3 at `1d9ab3c07`
  against `7a0650200`, and again at the final head: see the report). Before
  `c72b5be00` it conflicted in
  `lsms_library/data_info.yml`, where both branches edited the hunks around
  the old `plot_labor:` block.
- **`.coder/ledger/uganda-rulings-20261219.md` is not on this branch**, as
  asked; this ledger cites it (the `CONTENTS.org` entries name the rulings by
  number and date and point here), and the PR body says it arrives with the
  Uganda rulings PR.

- **Uganda `data_scheme.yml`: no line is required** (`Derivation` is declared
  once, canonically, in `lsms_library/data_info.yml`, and the schema tests
  pass). One comment is now inexact: the `plot_labor` block says "Columns are
  REPORTED values only", but a hired 0 filled by a "No" over blank cells is
  implied, not reported (true at base too). Suggested line after the
  `PersonDays` description (key names as renamed on 2026-12-20):
  `#                A 0 implied by a "No" (or 0 workers) with every day cell
  blank carries Derivation ::plot_labor::gate-zero (GH #2115); a multi-cell
  sum carries ::plot_labor::member-day-sum (GH #2142).` A `data_scheme.yml`
  edit moves every Uganda hash, so bundle it.
- Swept for other sentences rule (c) made false (`data_scheme.yml`
  `plot_labor` blocks, the country and wave `plot_labor.py` scripts of both
  countries, `docs/`): none found beyond the line above.
- **Issue references in published commit messages.** The brief asks for
  "(issue N)", not `#N`. These published commits carry bare `#N` references
  in their bodies (none is a closing keyword; each names an issue or PR as
  context): `1d9ab3c07` (#2003), `955d98826` (#1250, #2142), `1002b7a5c`
  (#1250), `97cf971b9` (#1250), `297b450d8` (#2175), `71462cab0` (#1250),
  `af56fae1a` (#2175, also in its subject), `d27d3f990` (#2142), `c3e07e121`
  (#2003). Published commits are not amended, so they stand; GitHub will
  show them as mentions on those issues once the branch reaches GitHub.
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

**R-2115: what #2115 asks beyond contradictions.** #2115 asks the builders
to diagnose "affirmative answers without counts", "partially observed tasks"
and "contradictory positive work", and to keep the policy explicit. This
branch does the last two for Tanzania and Uganda: rule (c) is the policy,
registered, and every contradiction is served its reported days and counted
by `::plot_labor::gate-overruled` (Uganda 31 rows, Tanzania 0 served). Not
done, and served as before:
- A "Yes" with every day cell blank. Tanzania's family task gates have none
  (0 per gate, §6 Q5); its hired gate was not counted for this case. Uganda's
  hire gate was not counted by answer for this case either: it serves 85 hired
  rows with a wage and `PersonDays` NA (#1250's wage-only rows, 67 in 2009-10
  and 18 in 2010-11; a "No" over blank days is served 0, so none of them
  answered "No"), and its one 2019-20
  roster plot with a "Yes" member and no days is built NA and dropped (ruling
  U2). Nothing counts these rows on a read.
- A partially observed task: some of a question's day cells recorded, others
  blank. `PersonDays` sums what is recorded (`min_count=1`), keyed
  `member-day-sum`, with no count of the blank cells beside it.
- The 2008-15 contradictions #2115 counted (R1 short rains, R4 long and short
  rains) are in rounds nothing serves.
A follow-up would count the first two per wave and source, as a warning or a
registered key, in each `plot_labor` country.

**R-2175: the country `crop_production.py` sentence.** "2008-15 has no
agriculture source on disk" is still wrong and still pinned as
`old_answer_compiler` in `Tanzania/_/data_scheme.yml`; fold into the next
re-pin.

## Draft PR body (not opened; the coordinator merges)

Title: **plot_labor: reported days win over the hire and family gates, and the day sums are keyed (Tanzania, Uganda)**

Addresses #2115. Addresses #2142. Also carries the five follow-ups from the
review of PR #2175, which have no issue of their own.

Neither issue is closed by this branch: #2142's other countries still need
their member-day-sum stamps (ruling U3 stamps them at each country's next
re-warm), and #2115 also asks to diagnose affirmative answers without counts
and partially observed tasks, which this branch does not count (residual
drafted in the ledger).

The rulings cited (U1, U2, U3, U17 = A1, maintainer 2026-12-19) are recorded
in `.coder/ledger/uganda-rulings-20261219.md`, which is not on this branch: it
arrives with the Uganda rulings PR (`sweep/uganda-rulings-20261220`). The
2026-12-20 rulings on this branch's own questions (Q1 to Q6) are recorded in
`.coder/ledger/labor-gate-20261220.md` §6; the authoritative text of Q5 and
Q6 is section G5 of the same Uganda rulings file.

**What changes**
- `plot_labor` gains an optional `Derivation` column (declared in
  `lsms_library/data_info.yml`) and three framework entries in
  `lsms_library/derivations.yml`, each scoped to the countries that stamp it
  by a new `countries:` field:
  - `::plot_labor::member-day-sum`: `PersonDays` sums more than one day cell
    of one question (members, or woman / man / child). Ruling U3.
  - `::plot_labor::gate-zero`: a gate says "No" (or 0 workers) and every day
    cell it gates is blank, so 0 is served. Ruling A1 / U17 (c), extended to
    Uganda's family gates by ruling Q1 (b).
  - `::plot_labor::gate-overruled`: a gate says "No" beside a positive day
    count; the reported days are served and counted.
  The two gate keys name no source; the `source` index level does.
- Rule (c), the shared module `lsms_library/labor_days.py` (`gate_days`):
  - Tanzania: the hire gate (`ag3a_73`), and the three family task gates
    (`ag3a_72a` / `72e` / `72i`) together: all three "No" over blank day
    slots is a family 0 keyed `gate-zero` (ruling Q5).
  - Uganda: the hire gate (every wave), the 2009-10 / 2010-11 family worker
    count (`a3aq38` / `a3bq38`), and each member's gate in the 2019-20 family
    rosters, whose plots served 0 from gate zeros alone are keyed
    `gate-zero+member-day-sum`: 359 all-"No" plots (ruling Q2 (b)) and 5
    whose "No" members sit beside unanswered ones (ruling Q6).
- Uganda 2009-10: 31 `PersonDays` cells go from 0 to their reported days, 725
  in all: 13 hired (144 days, 11 households) and 18 family (581 days, 8
  households).
- Tanzania: 94 new `plot_labor` rows, each a family `PersonDays` of 0 keyed
  `gate-zero` (14 in 2019-20, 80 in 2020-21; ruling Q5). Nothing else moves
  in either country.
- After review (F1 to F3): Tanzania refuses a frame that has family day
  slots and lacks any of the three task gates, or whose gate answers are not
  codes (value labels); the 2020-21 wave script asserts what 2019-20's does;
  the registry's `member-day-sum` rule states Tanzania's 0..730 clamp (10
  hired cells on 9 plots of 2020-21), and `derivation_inputs` returns each
  day cell also as summed (`<name>_clamped`), so the registered function
  reproduces every served value; tests call `Country(C).derivation_inputs`
  for the three keys in both countries.
- Pins moved, each reviewed: the Tanzania oracle's `LABOR_GATE_SHA256`
  (`plot_labor_for_wave`) and `LABOR_INPUTS_SHA256` (`plot_labor_inputs`, which
  now returns the task gates and the clamped cells), and both Tanzania wave
  scripts' pins in `data_scheme.yml` (2019-20: its guard against an empty
  time-file merge now ignores gate zeros, which would otherwise have
  satisfied it; 2020-21: the new asserts).
- Documentation: Uganda rulings U1 and U2 and the gate changes
  (`CONTENTS.org`); the Tanzania family-gate count (`CONTENTS.org`); the
  `total_labor_days` docstring; the Tanzania 2008-15 holdings (livestock,
  community questionnaire) in `data_scheme.yml`, `livestock.py`,
  `categorical_mapping.org` and the `sweep-tanzania` ledger; and one gh2003
  test that disturbs each of the 36 shared columns and 30 day slots.

**Measured** (cold, private roots, base `04325397a` against `04281c48d`):
Tanzania `plot_labor` 9,644 -> 9,738 rows (the 94 above; no existing value
moves), `total_family_labor_days` gains 43 households at 0 days (306,702
days unchanged); Uganda 177,024 rows, the 31 cells above move; the other 25
Tanzania and 26 Uganda tables are frame-equal with equal `attrs` and
warnings; Uganda `total_labor_days` +725 days, `total_hired_labor_days`
+144, `total_family_labor_days` +581. Keys served (rows carrying each key):
Tanzania 6,385 / 3,353 / 0, Uganda 62,588 / 71,733 / 31 (member-day-sum /
gate-zero / gate-overruled), the same cold, warm, per wave and through
`Feature()`; `derivation_inputs` joins every keyed row and, through the
registered functions, reproduces its value and key (in Uganda, on known
plots: its 77 keyed `unknown_plot` rows are joined, not reproduced by the
test). After review, Tanzania
again at `8f6e325a0`: all 26 tables frame-equal to `04281c48d`.

**Cache cost:** every Tanzania and Uganda table re-warms cold (55 of 559
tables, 386 of 2,345 wave tables, the two countries' framework-import
fingerprints); no other country's hash moves. `data_info.yml`,
`derivations.yml` and the docstrings move nothing. A later edit to
`labor_days.py` re-warms both countries (a no-op there: the same 55, 386 and
2). The review's changes move Tanzania's hashes again, and no Uganda hash,
inside the same re-warm.

**Questions for the maintainer:** none open. Q1 to Q6 are ruled and done
(ledger §6).

**Not done:** the other countries' member-day-sum stamps (#2142 residual);
#2115's diagnostics for "Yes" without days and partially observed tasks; the
Tanzania `crop_production.py` sentence (pinned); Uganda's day cells above 730
(13, served as recorded; a finding for the Uganda lane).

Merges cleanly with `sweep/uganda-rulings-20261220` and with
`sweep/uganda-u15-20261220`, which contains it (`git merge-tree`, no
conflict; the `plot_labor:` block of `data_info.yml` was moved out of the
rulings branch's hunks).

GitNexus was unavailable (MCP connection closed); call sites were swept with
`rg`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
