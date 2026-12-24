# Prior-Art Ledger — missing-code decisions (GH #2059, #2060, #2062, #2161)

> Per-task ledger (from `TEMPLATE.md`).  Lane brief:
> `sue-compute/tasks/lane-missing-code-decisions-20261221.md`; common brief
> `lane-country-common-20261220.md`.  Branch
> `sweep/missing-code-decisions-20261221`, base GitHub development `ca9424412`.

## Status (2026-12-23, PR #2328, after reviews 97cc294b and eaaa6774)

Branch `sweep/missing-code-followup-20261222` = PR #2328.  The tested head is
`c4b83391a`: review eaaa6774's text corrections and finding 5's test
(`8df6690b9`), then GitHub development `fcdb1c114` merged (`9b2ba645a`; before
it `ae2415eb1` at `500c59ee0`, `48f00fa28` at `e225c1110` and `1ab8d3a92` at
`6c669c0b7`).  The commit after it changes this ledger only (the final checks
below and the PR body's numbers).  `fcdb1c114` holds the #2300 fix and #2331,
which also re-pins `tests/fixtures/uganda_baseline.json` (it adds the
`household_geovariables` and `household_rainfall` entries); this branch lands
second, so the merged fixture is checked against a cold Uganda build of the
merged head (§7).  Every commit is published to the mirror origin.  The
gitnexus MCP server did not connect (CONNECTION_CLOSED); `rg`, `git` and `gh`
(read-only) stood in.  Review 97cc294b passed everything but the seed text;
the maintainer's 2026-12-23 ruling (§6) is built in `a14fc5d21`, pinned and
documented in `be1ce530b`, and a test-helper fix is in `a0a10f373`.  Review
eaaa6774 confirmed the code and every served row and asked for the text
corrections in `8df6690b9`.

| ruling | commit | state |
|---|---|---|
| N1 text | `9f41635f6` | Nigeria `CONTENTS.org`, text only |
| A: Uganda `CEB07` 999 served | `3a72d827a` | built; mutant 4 failed; cold: `food_acquired` 356,836 rows both sides, 2 Expenditures NA -> 999; `food_expenditures` and `food_prices` +2 rows each (+1,998 UGX); 26 of 29 tables equal; `check_uganda_invariance --complete` on the head's cold root: 65 of 65 entries, 325 of 325 comparisons, PASSED |
| B: Nigeria `s8q4` 999 served | `a7d491f24` | built; mutant 3 failed; cold: `nonfood_expenditures` +1 row (260004, Water, +999), every common row equal |
| I: Nigeria asset ages | `bc31cd4ec`, pin `f3923b18a` | built; mutants 5 and 6 failed; cold: `assets` 432,659 rows both sides, `Age` 21 to NA and 6 to another unit's age; served pin passes |
| N (#2273): seed `Purchased` | `5f5f71fa3` | built; cold against development: `Purchased` changes on 24,316 rows (74 False -> True, 24,242 False -> NA); 3,742 seed rows leave `plot_inputs` (96,620 -> 92,878) |
| 2026-12-23: a seed line whose `s11eq3` says yes stays | `a14fc5d21`, pins and CONTENTS `be1ce530b`, test fix `a0a10f373` | built; mutants: exception removed, `eq(1)` -> `notna()`, exception always on, W2 call without it -- each fails one test; cold (base `e225c1110`): `plot_inputs` 92,839 -> 92,878, +39 seed rows (2010Q3 35, 2012Q3 4), `u` Unknown and the rest NA, 23 of 24 tables equal; `Feature('plot_inputs')` serves the same 39 |
| D: refused harvest totals, `rows: 0` | `008dd20c8`, moved in `baed65e8a` | built; mutants 1 and 1 + 1 failed; cold: Benin 23 of 23 tables equal, Cote d'Ivoire 22 of 22 equal; the served attrs checked by `test_served_table_names_the_deletion` (passed) |
| E: Nigeria non-food `../Data/` | `a23d906c8` | built; mutant 7 failed; cold: `assert_frame_equal(base, head)` passes once B's row is dropped (`out/mcd-fin`) |
| J (a): grappe 2's petrol | `af22d35af` | built; cold: `community_prices` 130,457 rows both sides, 1 Quantity 999 -> NA (grappe 2's petrol) |
| J (b): unit repair | `dd37858dc` | issue drafted in §8, not filed |
| C/K: Niger 3 decodes, Ethiopia hours 98 served | `9e28ba4d5`, `c836814ae`, `6f68d76fc`, `64903ca77` | built; mutants 2-3 failed each; cold: Ethiopia `people_last7days` only (14 cells back at 98, the work dummies NA -> True on them, 118,233 rows), 24 of 25 tables equal; Niger `cultivation_records` 768 rows, 1 `as03bq05` 98 -> NA; `plot_inputs` loses household 15312's 998-cart line (97,346 -> 97,345); `assets` 1 `Age` 98 -> NA; with J (a), 21 of 25 Niger tables equal |
| review eaaa6774: text and finding 5's test | `8df6690b9` | text in Nigeria `CONTENTS.org`, the comment above `KEPT` and the PR body; `test_the_seed_marker_rescues_no_empty_row_of_another_input`, whose mutant (a missing marker read as yes) fails it; 0 hashes, no served value moves |
| #2260 review notes 2 and 3 (Mali) | `c01e381ce`, `b9f57030b` | evidence text and the census test's selection; mutant 1 failed; cold: Mali 26 of 26 tables equal (at `c01e381ce`; `b9f57030b` rewords text only) |

Decisions: 164 (the loader).  Cache (development `fcdb1c114` -> `c4b83391a`,
measured): every table of Benin, Cote d'Ivoire, Ethiopia, Mali, Niger, Nigeria
and Uganda re-warms (178 of 567 tables, 871 of 2,371 waves; btf 0 of 50,
fwimp 0 of 38).  Checks at `c4b83391a`: §7, "Final checks, 2026-12-23".
Earlier checks: §7, "Follow-up, 2026-12-22 and 23" and "Follow-up,
2026-12-23".

## Status at the pause point (2026-12-22, follow-up branch head `af22d35af`; superseded by the block above)

Branch `sweep/missing-code-followup-20261222`, with GitHub development
`dec18ef52` merged first (`df8f85946`).  Every commit is published to the
mirror; nothing is pushed to GitHub and no PR is open.  No cold build is left
running (the base arm `mcd-fu6b` for Niger, Benin, CotedIvoire and Ethiopia
was cancelled at the pause).  The gitnexus MCP server did not connect
(CONNECTION_CLOSED); `rg`, `git` and `gh` (read-only) stood in.

| ruling | state | commit | what was run |
|---|---|---|---|
| A: Uganda `CEB07` = 999 served as recorded | built, tested | `3a72d827a` | Census tests passed on a cold root (232 passed at `bc31cd4ec`). The cold arms (base `dec18ef52`, head `bc31cd4ec` + N) measured Uganda `food_acquired` 356,836 rows on both sides, with 2 rows back at Expenditure 999 (one each in 2018-19 and 2019-20); `food_expenditures` +2 rows (+1,998 UGX); `food_prices` +2 rows; `food_quantities` unchanged. `check_uganda_invariance --complete` against the head cold root passed 62/62, so the hand-restored fixture hashes are right. |
| B: Nigeria 2010-11 `s8q4` = 999 served as recorded | built, tested | `a7d491f24` | `nonfood_expenditures` 2010Q3 went from 56,411 to 56,412 rows and from 124,488,780.1 to 124,489,779.1 naira (household 260004, Water, 999). |
| I: Nigeria asset age `s5q3`, 99, and 98 where `s5q2` = 98 | built, tested | `bc31cd4ec` | **The loader accepted the `s5q2` companion** (it is unlabelled numeric in all three files), so both the 99s and the conditional 98s shipped. `assets` has 432,659 rows on both sides, and `Quantity` and `Value` are unchanged. `Age` changed on 27 rows. 21 became NA: 2010Q3 2, 2012Q3 12, 2015Q3 7. 6 took another unit's age: 2010Q3 3, 2012Q3 3. The W1/W2 detail roster is per unit, and the collapse to (t, i, j) sums `Value` and keeps the most complete unit's `Age`. Served `Age` in {97, 98, 99}: base 2010Q3 1/10/3, 2012Q3 0/15/3, 2015Q3 0/2/6; head 1/8/0, 0/3/0, 0/1/0. **Still to do:** a served pin for these counts, and the config mutants. |
| N (#2273): seed `Purchased` reads `s11eq14` | built, tested | `5f5f71fa3` | 51 passed. Three mutants die: the old where-chain, the rule without its yes line, and `plot_inputs.py` without the screen argument. Cold: False -> True on 74 rows, False -> NA on 24,203. **3,781 seed rows whose only payload was the fabricated False leave the table** (2010Q3 1,213, 2012Q3 949, 2015Q3 41, 2018Q3 1,086, 2023Q3 492). These rows have no quantity, unit or improved flag, so they are hollow and removed by `dropna(how='all')`. No keep-alive was added. Served counts are pinned, and the Nigeria `CONTENTS.org` entry is written. A `feature.py` docstring still quotes the dated 2026-10-23 measurement "96,620 rows in"; it was left alone. |
| E: Nigeria 2012-13, 2015-16, 2018-19 `nonfood_expenditures.py` read `../Data/` | built, statically tested | `a23d906c8` | Both #1288 files passed (in the 209 below). The W5 proof's four leaf digests are re-pinned. No open branch edits those leaves. **Still to do:** the base-vs-head frame-equality check. The head arm predates E. |
| J (a): grappe 2's petrol 999 | built, tested | `af22d35af` | No unlabelled column names the petrol line alone: its price is also grappe 109's rice, a real 999 g reading. One decision on `grappe` = 2 therefore replaces the firewood's price key. It decodes the firewood, the petrol and the electricity line, which the script drops for its missing unit. The served change is the petrol alone: 2011-12 serves 18 gram 999s, down from 19. Checked on a cold build, which also confirms no unit-missing 999 is served. The curated count does not move. 209 passed (census, review_fixes, test_missing_codes, both #1288 files). Keying on either price fails 3 tests. |
| J (b): grappe 203's Kg sugar served; unit-repair issue | not started | | Draft the issue: title, body, tier. |
| D: Benin and CotedIvoire refused harvest totals as a `rows: 0` derivation entry | not started | | |
| C and K: the seven values | **ruled 2026-12-22, not built** | | See "Rulings at the pause point" below and the evidence table. |

### Rulings at the pause point (maintainer, 2026-12-22; recorded, not built)

- **Niger C/K: decode all three.** One commit per variable.

  | file | variable | code | meaning | condition | cells |
  |---|---|---|---|---|---|
  | `2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3b_p1.dta` | `as03bq05` | 98 | `missing` | none | 1 |
  | `…/ecvmaas2c_p1.dta` | `as02cq05a` | 998 | `unknown` | `when: {variable: hid, equals: 15312}` | 1 |
  | `…/ecvmaactif_p1_en.dta` | `ms07q04` | 98 | `unknown` | none | 1 |

  - `unknown` is in `missing_codes.MEANINGS`; these are the first shipped decisions to use it.
  - `hid` must be checked unlabelled on both reads before the `when:` ships. The proposal says it is; `_when_hits` refuses a labelled companion.
  - Correct the two records the decode contradicts: Niger `CONTENTS.org` ("The one 98 (a simple bed) is served") and the comment in Niger `missing_codes.yml` ("98 … is not decided").
  - Expected served effect, from the throwaway-clone build:

    | table | effect |
    |---|---|
    | `cultivation_records` | stays at 768 rows; the column maximum becomes 31 |
    | `plot_inputs` 2011-12 | goes from 9,598 to 9,597 rows; the line becomes empty and leaves |
    | `assets` | stays at 19,485 rows; `Age`'s maximum becomes 60 |

- **Ethiopia hours: serve 98 in every hours field.** Withdraw the six 2026-12-21 decisions whose `codes` is exactly `[98]` (14 cells):

  | file | variable |
  |---|---|
  | `2011-12/Data/sect4_hh_w1.dta` | `hh_s4q04`, `hh_s4q05`, `hh_s4q07` |
  | `2013-14/Data/sect4_hh_w2.dta` | `hh_s4q07` |
  | `2015-16/Data/sect4_hh_w3.dta` | `hh_s4q04`, `hh_s4q07` |

  - The 99 decisions stay decoded (`hh_s4q05` 2013-14 and 2015-16, and the rest).
  - In the census test, move their MANIFEST rows to `SERVED_AS_RECORDED`.
  - Update Ethiopia `CONTENTS.org`'s 2026-12-21 entry.
  - Ethiopia re-warms.
- **Ethiopia silver 98 g** (`hh_s10q01` 2013-14 and 2015-16): served as recorded, no entry.
- **N:** the drop of the 3,781 now-empty seed rows is accepted. The count is already recorded in Nigeria `CONTENTS.org`.
- D and the J (b) issue draft stay queued as before.

Curated count after these are built: 159 − 6 + 3 = **156** on the branch, and **162** once #2271's 6 merge.

**Not yet done for the branch as a whole:**
- Final cold base/head arms at the final head, by country and table: Nigeria (E and N together), Uganda, Niger, and Benin and CotedIvoire for D; Ethiopia only if a C value is decoded.
- Mutants for A, B, I and E.
- Hash probe against `dec18ef52`.
- Wide test run.
- §6-§8 entries for this round.
- PR body.

**Curated decision count:** 159 on this branch. Development `dec18ef52` has 156; A -2, B -1, I +6, J (a) +-0. #2271 is now at `cb922c9fd`, not `c7b313166`, and adds 6, so after both merge the count is **165**.

**Merge-tree at `af22d35af`:**
- 52 refs merge cleanly.
- #2271 (`refs/pr/2271` = `sweep/agw-nigeria-niger-20261221`) conflicts only in `tests/test_gh1983_review_fixes.py`, on the count pin: theirs is 36 on its old base, and the resolution is 165. Nigeria `CONTENTS.org`, `nigeria.py` and the Niger files auto-merge.
- Every other conflict reproduces against `dec18ef52` alone: #2247, #2267, `followups-20261219`, `framework-20261220`, `review-followups-20261219`, `uganda-u15-20261220` and `ehcvm-b-20261220`. None is caused by this branch.

**Re-warm cost so far:** Uganda (A), Nigeria (B, I, E, N) and Niger (J (a)). The pause-point rulings add Ethiopia (the six withdrawals); Niger is already re-warmed. D adds Benin and CotedIvoire.

**Next session, in order** (as the coordinator set it):
1. Build C/K: the three Niger decodes, one commit per variable, and the Ethiopia withdrawal, one commit.
2. Build D, with the `inputs` callable in each wave's `mapping.py`.
3. Draft J (b)'s issue.
4. Finish the remaining checks:
   - the I served pin;
   - the final base/head arms (Nigeria, Uganda, Niger, Ethiopia, Benin, CotedIvoire), including E's frame equality;
   - mutants for A, B, I, E, C/K and D;
   - the hash probe against `dec18ef52`;
   - the wide tests;
   - merge-tree, with the count pin resolving to 162;
   - ledger §6-§8 and the PR body.

### C and K: per-value evidence (2026-12-22)

**Method.** Probed on the held files at `dec18ef52`. Questionnaire page numbers are PDF pages. The three Niger decodes were also tried in a throwaway clone, built cold.

**Rule applied.** Decode a value that reads as a code: a code family with its decoded neighbour, a printed code, or an implausible value with no peer near it. Serve a value whose peers make it plausible (item 10).

**Sources.** Probe scripts `sue-compute/scripts-mcd/ck_probe*.py` and `ck_arm.py`. Outputs: `sue-compute/out/mcd-ck1/ck_report.md` (full report), `mcd-ck2/pdf/` (extracted questionnaire text) and `mcd-ck3/{base,head}.json`.

| value | variable label | value labels | questionnaire (PDF page) | decoded neighbour, and why | next value down, gap | item, cells | peers | verdict |
|---|---|---|---|---|---|---|---|---|
| Ethiopia 2013-14 `SB_hrs` 98 (`sect4_hh_w2` `hh_s4q05`) | "How many hours in the last 7 days did you run or help with any kind of non-agric…" | none, on this or any hours sibling (`q01`-`q08`) | `Household_Questionnaire_English_wave2.pdf` p.14, Q5: "How many hours in the last seven days did [NAME] run or help with any kind of non-agricultural or non-fishing household business… RECORD ZERO IF NO PARTICIPATION". No code printed. The ESS3 field manual (p.34) says to ask hours in one day and days, and multiply. | 99 on 2 cells (rank 65), decoded by the blanket 2026-12-21 ruling, not judged on its own | 96 (1 cell), gap 2 | 10 people in 9 households, across regions; each reports 0 hours on every other activity | n = 1,712 positive values; p50 30, p90 70. Values heap at multiples of 7: 70 x79, 77 x18, 84 x54, 91 x9, 98 x10 | **SERVE**: 98 = 14 h x 7 days, the manual's own calculation, and it heaps like 91 |
| Ethiopia 2015-16 `SB_hrs` 98 (`sect4_hh_w3` `hh_s4q05`) | same | none | `ESS3 HH Questionnaire_English.pdf` p.16, the same Q5; manual p.34 | 99 on 1 cell (rank 76), blanket ruling | 96 (1 cell), gap 2 | 8 people. Weekly totals across all activities: one of 152 h, one of 128, one of 105, and five of exactly 98 | n = 1,542; p50 28. 84 x39, 91 x3, 98 x8 | **SERVE**, for the same reason. The 152-hour week is implausible as a total, not because of the 98 |
| Ethiopia 2013-14 `assets.Quantity` 98 (`sect10_hh_w2` `hh_s10q01`) | "How many of this [item] does your household own?" | none (the item variable is labelled) | wave 2 questionnaire p.28: "How many of this [ITEM] does your household own? IF NONE RECORD 0…". The item is printed "36 Silver(in grams)" | 99 on 5 cells (rank 55), blanket ruling; 3 of the 5 are in one enumeration area | 97 (1 cell, also silver), gap 1 | silver, 1 cell, household `030902088803201111` | silver holders n = 1,041; p50 7 g, p90 32, max 97. In the same enumeration area, holdings of 60 g and 84 g. The household reports 90 g in 2015-16 | **SERVE**: grams, inside a continuum, and the household's next answer agrees |
| Ethiopia 2015-16 `assets.Quantity` 98 (`sect10_hh_w3` `hh_s10q01`) | same | none | ESS3 questionnaire pp.37-38: "24b Jewels - Silver (in grams)" | 99 on 11 cells (rank 38). 8 of the 11 sit in one enumeration area (`03090101202`) and look like a fill. The 98 is in another zone | 96 (3 cells), gap 2 | silver, 1 cell, household `030710088801703166` | n = 979; p90 30. In its own enumeration area the median is 45 g, with 60 g and 80 g present. Weaker panel match: 4 g in 2013-14 | **SERVE** (weaker): plausible grams for that enumeration area, and nothing code-like about it |
| Niger 2011-12 `as03bq05` 98 (`ecvmaas3b_p1`, `cultivation_records`) | "numéro d'ordre de la sous parcelle" | none. Siblings use 9 = manquant; no 97/98/99 in any sibling | AGR P1 English p.23, Q3B.5: "ID number of the sub-parcel (compared to rainy season plots)"; manual p.86. No code is printed for 3B.5, but the same questionnaire prints 98 as a code elsewhere. p.6: "Write 98 if the household has always been in possession of this land". p.12: "…worked by several members of the household, write 98". | 99 on 4 lines, every line of household 27006 (rank 16) | 31 (1 cell), gap 67 | household 6201's only dry-season line (field 1, parcel 1, cassava); its parcels also carry the printed 98 "always held" code | It is a sequence number: 1 x388, 2 x89, 3 x55. No household has more than 12 lines | **DECODE**: not a sub-parcel number but a code, with the decoded 99 above it |
| Niger 2011-12 `plot_inputs.Quantity` 998 (`ecvmaas2c_p1` `as02cq05a`, traced through `2011-12/_/plot_inputs.py`) | "quantité de cet intrant utilisé durant la saison des pluies 2010/2011" | none. The unit `as02cq05b` has 10 = charette asine, 99 = manquant | AGR P1 English p.20, Q2C.5a: "Can you remember the amount of the input used during the 2011/12 rainy season?" No code printed. The questionnaire's don't-know codes end in 98: 9998 (pp.8, 12), 9999998 (p.7). | 999 on 35 lines (`q05a`) and 19 (`q08a`); most have the unit missing or coded purchase fields | 900 (1 cell), gap 98 | manure in donkey carts, household 15312, 1 cell. On the same line, purchased = 9 (manquant), purchased quantity 999 and amount 999999 | manure in donkey carts: n = 212, p90 50, max 300. The neighbouring households (15311, 15313) report 98 carts each, inside the range, and are not proposed | **DECODE**: 3.3 x the highest peer, on a line whose other fields are all codes |
| Niger 2011-12 `assets.Age` 98 (`ecvmaactif_p1_en` `ms07q04`) | "How long have you been in possession of [ARTICLE](YEARS)?" | none | MEN P1 English p.39, Q7.04, in years, no code printed. The roster (p.6) prints "98 98 9998" for an unknown birth day, month and year; manual p.20: "Si l'enquêté ne connaît pas le jour… marquer 98" | 99 on 25 cells (rank 33), decoded under the 2026-12-22 ruling | 60 (1 cell), gap 38; nothing from 61 to 97 | a simple bed, bought for 8,000 FCFA, now worth 2,000; household 15416; 1 cell. The oldest member is 70; the spouse's birth day and month are recorded 98/98 | simple beds: n = 1,918, p90 20, max 60 | **DECODE**: an isolated maximum next to the decoded 99, longer than anyone in the household has lived, and the instrument's printed don't-know code |

**Contradictions with the records.** The K verdict contradicts Niger `CONTENTS.org` ("The one 98 (a simple bed) is served") and the comment in Niger `missing_codes.yml` ("98 … is not decided"). Both would change with the decode.

**Consistency issue raised by serving the Ethiopia hours.** The multiples-of-7 evidence also covers 98s the blanket 2026-12-21 ruling already decoded:

| wave | variable | cells |
|---|---|---|
| 2011-12 | `hh_s4q04` | 1 |
| 2011-12 | `hh_s4q05` | 3 |
| 2011-12 | `hh_s4q07` | 1 |
| 2013-14 | `hh_s4q07` | 4 |
| 2015-16 | `hh_s4q04` | 1 |
| 2015-16 | `hh_s4q07` | 4 |

Serving `SB_hrs` 98 leaves 98 decoded in some hours fields and served in others. The maintainer chooses one of:
- withdraw those 6 decisions (14 cells; Ethiopia re-warms);
- decode `SB_hrs` 98 too (the fallback below).

**Decisions that would ship.** Each is a new entry with no `when:`, because each code occurs once in its field:
- `2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3b_p1.dta` `as03bq05` [98]. Measured in the throwaway clone: `cultivation_records` keeps 768 rows; the line serves NA; the maximum becomes 31.
- `…/ecvmaas2c_p1.dta` `as02cq05a` [998]. `plot_inputs` 2011-12 goes from 9,598 to 9,597 rows, because every value on the line becomes NA; the maximum becomes 900. To confine it, condition on `hid` = 15312, not on `as02cq07` / `as02cq05b`, which are labelled.
- `…/ecvmaactif_p1_en.dta` `ms07q04` [98]. `assets` keeps 19,485 rows; the bed's Age becomes NA; the maximum becomes 60.

The research proposes `meaning: unknown` for the two whose questionnaire 98-codes mean don't-know. All 159 shipped decisions use `missing`, so that choice is open.

**Fallbacks if the Ethiopia serve verdicts are overruled:**
- `2013-14/Data/sect4_hh_w2.dta` `hh_s4q05` [98]: 10 cells.
- `2015-16/Data/sect4_hh_w3.dta` `hh_s4q05` [98]: 8 cells.
- `hh_s10q01` [98] in `sect10_hh_w2.dta` and `sect10_hh_w3.dta`: 1 cell each. Following the 99 precedent, those rows would leave the table rather than serve NA.

Ethiopia re-warms only if one of these is taken.

**Noticed, not examined.** In the dry-season inputs file (`ecvmaas3c_p1`), `as03cq05a` and `as03cq08a` each hold 99 on 13 lines. That is the top value of each, and neither is decoded.

**Search tier used:** ripgrep + git floor.  The gitnexus MCP server did not
connect this session (connection closed), so `rg` call-site sweeps stand in
for `gitnexus_impact`, and `gh` (read-only) for the github server.

## §1 Task, restated
Four maintainer rulings (2026-12-21) turn served, unlabelled code-shaped
values into missing at the read, through tier-B decisions in
`countries/{C}/_/missing_codes.yml`.  Each decision is keyed on a SOURCE
(file, variable), not on a served table, so one decision reaches every table
that reads that variable.  #2059: Burkina Faso EMC 2014 `pm4`/`pm5` =
9,999,999.  #2060: Niger ECVMA asset purchase/resale all-nine amounts, only
in pairs.  #2062: EHCVM Section 12 `s12q08`/`s12q09` = 9,999 in Benin 2021-22,
Burkina Faso 2021-22, Niger 2018-19.  #2161: every non-age row of the #1983
census queue (`1983-missing-codes-census/tierb_queue.json`, 230 rows), traced
to its source variable; an identifier, a computed value, a labelled code, or
a candidate that cannot be traced to one variable is listed, not decoded.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `load_decisions` | `lsms_library/missing_codes.py` | parses and refuses curated tier-B/C decisions (evidence kinds, labelled codes, `when:`, `pair:`, `value_labels`) | yes (`tests/test_missing_codes.py`, `test_gh1983_review_fixes.py`) | reuse, unedited |
| `decode` / `_when_hits` | `lsms_library/missing_codes.py` | masks codes; every `when:` is evaluated on the frame before any mask, so two symmetric `when:` decisions decode a pair together | yes | reuse (expresses #2060's "paired" with no extension) |
| `apply_on_read` | `lsms_library/missing_codes.py`, called in `local_tools.get_dataframe` | the read-time decode | yes | reuse |
| `config_hash_parts` | `lsms_library/missing_codes.py` | folds the curated file into `Wave._input_hash` by name | yes | reuse: only edited countries' hashes move |
| `niger._na_exact`, `QTY_SENTINELS`, `VALUE_SENTINELS` | `countries/Niger/_/niger.py`, wave scripts | per-script sentinel NA for crop/input quantities (GH #865) | yes | left alone; a decision on a variable a script already NAs changes nothing served |
| census queue | `sue-compute/scripts/tierb_queue.py` + `scripts-mcd/queue_filter.py` | first stage (2,568 candidates) + the s10.8 filter (max-or-≥999, or negative) | re-run here | reuse; the second stage is rebuilt in `queue_filter.py` |

## §3 Definitions & conventions in force
- Tier B: a code adjudicated by hand, with evidence, decoded at the read
  (CLAUDE.md "Missing-value codes in source files"; `docs/guide/missing-codes.md`).
- Evidence kinds are a closed set (`questionnaire`, `documentation`,
  `field-maximum`, `storage-width`, `mass-point`, `impossible`, `issue`); a
  maintainer ruling is recorded as `kind: issue` with the ruling in the
  locator.  No new kind is added: `load_decisions` is in every build
  fingerprint, so editing it is a corpus-wide cold re-warm.
- A code matches in the column's own precision (float32 rule).
- Native access: `get_dataframe(fn, missing_codes=False)`.

## §4 Invariants & assumptions
- A decision names a variable that exists in its file
  (`test_every_curated_decision_names_a_variable_of_its_file`, requires_s3).
- A labelled code may not be curated (tier A owns it); a label read of a
  variable whose code is nowhere a number needs `value_labels`.
- The shipped-decision count is pinned
  (`test_every_curated_decision_names_a_file_the_library_can_fetch`).
- Ages are out of scope by ruling (#2161: "Ages 97-99 are EXCLUDED and stay
  served").  This lane reads "age" as any served `Age` / `Age_months`
  column, including asset ages (see §6 H).

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| paired decode (#2060) | reuse `when:` twice | `decode` reads `when:` on the raw frame before masking |
| ruling evidence | reuse `kind: issue` | no new kind; see §3 |

## §6 Open questions for the human

The fourteen items this lane raised were all ruled by the maintainer on
2026-12-21 (two relays); what each ruling settled and where it was
implemented is below.  The items still open follow the list.

### Rulings of 2026-12-21, as implemented (commits after `1f07913fc`)

1. **Burkina `pm2` = 999 (rank 12):** #2161 governs, overriding #2059's "leave
   `pm3`/`pm2` alone" for `pm2`.  Decoded (`2bcbc087a`); `pm3` untouched.
2. **Benin / CIV crop dispositions:** decode them and refuse partial totals.
   Decisions restored (Benin `s16dq05a`; CIV `s16dq02a`, `s16dq05a`, `s16dq13a`)
   plus Benin `s16dq02a` = 9,999 (the variable's maximum, 1 cell: grappe 139,
   menage 5, crop 56 `Ananas`, Kg, beside `s16dq05a` = 9,999 Tonne; the operand
   that made the first decode serve 9,999 Kg for 139005).  `ehcvm.harvest_totals`
   refuses a pair with a decoded operand and counts it in `attrs`
   (`06d3a9ccc`).  Measured below (§7).
3. **Ethiopia work dummies:** a blank answer serves NA; False only where a gate
   or screen question says no such work, checked wave by wave.  ESS W1-W3 have
   no per-activity gate (`hh_s4q01` is the age-7 eligibility mark, `hh_s4q09`
   asks about 12-month employment), so False is hours == 0 alone; `_dummy`
   takes an explicit NA path (`428dd4944`).  W4-W5 ask a per-activity screen
   (`s4q05`, `s4q08`, `s4q12`; 1 yes, 2 no), so False is its "no" alone; the
   screen used to be read through `_yesno_bool`, which serves a blank as
   False, and now through `_yesno_bool_col` (`4f4b75c0f`; the shared
   `_yesno_bool`, 5 call sites, is untouched).  The dummies are `boolean`
   (nullable) in every wave.  Counts in §7.  The W4-W5 reading was confirmed
   by the maintainer on 2026-12-21 (second-round relay; open item G).
4. **Nigeria `s8q4`:** the 2010-11 non-food script reads through `../Data/`
   and the 999 decision ships (`c5cee923b`).
5. **Elevations** (Ethiopia `PlotElevation`, Tanzania `HouseholdElevation`):
   not decoded; exceptions in #2161's residual.
6. **EthiopiaRHS `LivestockIncome` 999:** exception, confirmed.
7. **Uganda `CEB07` = 999:** decoded (`f7704b042`); baseline fixture
   regenerated as its own last commit (`8012e0484`; three entries move, §7).
8. **GhanaLSS `Occupation` 99:** exception, confirmed.
9. **New maxima** (Ethiopia 98 in `assets` and `SB_hrs`; Niger 98 and 998):
   "left to tier C".  Read as: no decision decodes them, and they are
   exceptions in #2161's residual.  No `tier: C` entry was added (no shipped
   file has one; a tier-C entry would count and warn, which the ruling did not
   ask for) -- see open item C below.
10. **Values that read as real:** the in-range ones are reversed (Panama 999 g;
    GhanaLSS 2016-17 `g7price` prices and grams) and served as recorded; GhanaLSS
    1987-88 `EARN` 7,777 and Ethiopia W1 `Weight` 97 stay decoded
    (`b635d4179`).  `missing_codes.yml` has no record for "not decoded" (a
    decision is a code to decode, tier B or C), so the reversed cells are
    exceptions in #2161's residual, with their peers' ranges in CONTENTS.
    GhanaLSS's peers are also in a comment in its decision file.  Panama's only
    decision was this one, so Panama has no decision file at head and its
    peers are in CONTENTS only: a comment-only file would move every Panama
    hash, since the decision files are hashed into `Wave._input_hash`.
11. **GhanaLSS non-food partial sum:** accepted as recorded.
12. **Mali `derivations.yml`:** the assumption now says 999998 is decoded
    upstream by tier B, citing the decision (`922c4118b`); 0 hashes (§7).
13. **Native derivation inputs:** accepted; `derivation_inputs` stays native.
14. **Flags that follow a decoded quantity:** accepted.  *Correction after
    the merge (review N1, 2026-12-22):* the ruling was made on a description
    that said Nigeria's `Purchased` turns NA on the 10 rows whose purchased
    quantity was 999.  9 are NA (2010Q3 fertilizer); one seed row (household
    220066, 2012Q3, plot 1, `Yam--roots`, `Tuber`) is False, through the
    older seed fill (`seed_rows_for_wave`'s `purchased.where(~(pq == 0),
    False)` fills False where the purchased quantity is NA).  Corrected in
    `Nigeria/_/CONTENTS.org` on `sweep/missing-code-followup-20261222`; the
    fill is drafted as its own issue (§8, open item N).
- **#2061** (Guatemala `p14a05`): decoded here; "Resolves #2061" in the PR body.

### Round 2 of the #2248 review, and the rulings of 2026-12-22 (commits after `124512f18`)

The review of PR #2248 at `af2de5718` (F1-F7) and the coordinator's relay of
2026-12-22.  Each item, and where it went:

- **F1 (blocking): Niger 999 g community-price readings.**  Item 10 applied
  as for Panama (`eaf2b704f`): 999 g is served; 9,998 (P1 `cs07q04`) and
  9,997 (2014-15 `cs07q05`) stay decoded, next to the field's own 9,999 code;
  the two non-gram P1 reading-1 cells (the Kg sugar of grappe 203, the Unite
  firewood of grappe 2) stay decoded, each by a `when:` decision; 999 leaves
  every other decision, and the decisions left with no code go (nine
  removed, four kept or added).  **Departure from the review's suggestion,
  for the maintainer to see:** the review proposed `when:` entries keyed on
  the unit `cs07q05`.  The wave script reads the file twice, the second time
  with value labels, and on that read `missing_codes._when_hits` refuses a
  labelled companion whose code is not tier A ("when: cs07q05 was read as
  value labels and code 1 cannot be identified by its label; read the file
  with convert_categoricals=False"; `cs07q05`'s only tier-A code is 9).  So
  each decision is keyed on an unlabelled column that singles out its cell:
  `grappe == 203` (the only P1 999 in grappe 203) and `cs07q03 == 250` (the
  only P1 999 at that price).  `grappe == 2` would hit three cells,
  including grappe 2's gram `essence` 999; `cs07q03 == 550` two (grappe
  202's gram sugar).  A test pins the refusal of the unit key
  (`test_niger_unit_keyed_when_would_be_refused`).
  The neighbourhood test on `ms13q03a` P1 999 g (asked by the relay): a
  continuum.  Purchased grams near it run 990-1005; grappe 67, where it sits,
  holds 996 three times and 1,000 twice; its price per gram (0.300 FCFA) sits
  beside the 888 / 740 / 592 g lines at 0.338, against the item's median
  0.735 (n = 103).  So it is served under item 10 (the P1 decision is
  withdrawn; P2's 71 cells, 70 of them with the unit-99 "manquant", stay
  decoded).  Peer table and counts: `Niger/_/CONTENTS.org`, PR body.
- **F2: Ethiopia `assets` rows disappear.**  `Ethiopia/_/CONTENTS.org` says
  so (16 rows, 5 + 11, `b143e16f0`) and points here; §7 ("Rows that
  disappear") and the PR body list every row that disappears in the 20
  countries, measured cold; no code change.
- **F3:** by ruling, no change.
- **F4:** the `ehcvm.py` sentence corrected: a no-op edit in
  `harvest_totals` moves Benin, Burkina Faso and CotedIvoire 2021-22 (the
  review's 67 / 67; re-measured below), all inside the 19; it moves nothing
  outside them.
- **F5:** the probe is committed with this ledger
  (`.coder/ledger/sweep-missing-code-decisions-20261221/hashprobe.py`,
  `hashcmp.py`).  559 vs 547: `Country.data_scheme` lists `panel_ids` in the
  twelve panel countries, and the earlier probe counted it as a table (12
  tables, 65 waves, one btf key).  Excluded by default now; the
  `--include-panel-ids` flag gives the old denominators.  Base against
  `eaf2b704f`: 390 of 547 tables, 1,710 of 2,280 waves, 0 of 44 btf, 0 of 38
  framework (401 / 559, 1,767 / 2,345, 0 / 45 with the flag); §7.
- **F6:** a new issue is drafted (§8), not fixed here.
- **F7:** closing keywords do not close issues on a `development` merge; the
  PR body says the four issues are closed by hand, with the comments in §8.
- **CI** (`pr-data-validation`, run 50984540685,
  `test_burkina_faso_2021_wave_writer.py::test_actual_wrapper_helper_writer_resolves_private_wave_and_keeps_payload`,
  line 96, `0 == 1`): reproduced on the node (`scripts-mcd/ci4_repro.py`:
  passes on a clean ledger, fails after an earlier Burkina 2021-22
  `plot_inputs` build in the same worker).  Cause: that build files
  missing-code reports for `s16bq03a` / `s16bq07a` (this branch's
  decisions) in the process-wide `_MISSING_CODE_LEDGER`; the writer then
  stamps them and writes through pyarrow (`_atomic_write_table`), not
  `df.to_parquet`, so the test's spy sees no call.  Test isolation, not a
  library defect: the test now gives the writer a private ledger
  (`124512f18`).
- **Asset ages, ruled 2026-12-22 "Check each, decode if code":** decoded, tier
  B (`eaf2b704f`), where 99 is a code: Burkina 2014 `pm3` (rank 30; mass
  point, the PM3 wording, phones and solar panels of 99 years), Niger
  2011-12 `ms07q04` (33) and 2014-15 `MS07Q04` (51), Guatemala 2000 `p14a03`
  (54), Serbia 2007 `s28` (104; Serbia's first curated file) and Malawi
  2004-05 `m04a` (119; one cell, the isolated maximum alone, the weakest).
  None of the questionnaires prints a code; each decision cites its wording.
  **Kept:** Nigeria `s5q3` (ranks 68, 92, 93): not isolated (98 is the larger
  heap beside 99 in two waves), no label, no wording; open item I.
- **EthiopiaRHS 1997 `Age_months` 999 (rank 78), ruled 2026-12-22: served as
  recorded.**  That is what the branch built (no decision); open item F
  closes.

### Still open (new observations from implementing the rulings)

A. **Uganda `CEB07` 999 reads as a real value.**  Both cells are item 124,
   unit 85, quantity 3, so 333 a unit; other households' purchases of the
   same item and unit run 350-500 in 2018-19 (p10-p90, median 500, 321 rows)
   and 330-500 in 2019-20 (333 rows).  By item 10's rule it would be served.
   Decoded as ruled (the last commit, so it reverts alone).
B. **Nigeria `s8q4` 999 also reads as real.**  Item 312: 1,019 other positive
   amounts, 5-12,000 naira, median 350, 20% at 999 or more.  Decoded as ruled.
C. **Item 9 "left to tier C":** no tier-C entry added (see above).  If the
   maintainer wants them counted and warned, that is one `tier: C` entry per
   variable.
D. **`attrs` counts of refused totals do not reach the Country API.**
   `harvest_totals` / `derive_hh_crop_harvest_total` carry
   `harvest_from_dispositions_refused` in `attrs`, and the wave parquet keeps
   it, but the country concat drops it (the pandas `attrs` rule), so
   `Country(...).crop_production().attrs` has no count.  The counts are stated
   in each country's `derivations.yml` assumption and CONTENTS.  The existing
   route to `attrs['derivations']` is a registry deletion entry (`rows: 0`, an
   `inputs` callable returning the refused pairs); offered, not built.
E. **Nigeria's other three non-food waves** still read their sources through
   countries-root paths (guarded by `_DECLARED_NONFOOD_SOURCES`); no decision is
   shipped on those files, so nothing is lost today, but a future decision
   there would not reach them.
F. **Closed 2026-12-22: served as recorded, by the maintainer's ruling.**
   What follows is the note that asked for the re-ruling.
   **EthiopiaRHS 1997 `anthropometry.Age_months` = 999** (queue rank 78, 5
   cells).  Ruled 2026-12-21: decode it, on the premise that 999 months is not
   a possible age for the children measured.  **Not implemented: the premise
   does not hold, and a re-ruling is requested.**  This lane's earlier
   sentence here ("on a child-anthropometry table it reads as a code") was
   written before the cells were traced to their source, and it was wrong;
   the ruling was made on it.  Traced on the node (`scripts-mcd/erh_age.py`,
   `scripts-mcd/erh2.log`):
   - The 1997 slice reads `age4` of `1997/Data/Anthropometry_R1-R4.tab`, age
     in YEARS; the `anthropometry` hook in `_/ethiopiarhs.py` multiplies it
     by 12.  The five cells are `age4` = 83.25.  `age4` holds no 999 (max
     104.54, served `Age_months` 1,254.5).
   - The file measures every age: 4,771 of 9,397 `age4` values are 18 or
     more (median 18.25).
   - The five people (households 7_86, 14_75, 14_118, 15_70, 17_2) are
     79.96-80.00 in round 1, 80.50-80.75 in round 2 and 80.92-81.00 in round
     3, with adult heights and weights (149-173 cm, 45-71 kg, rounds 3-4).
   - A decision on `age4` code 999 would match no cell; a decision on 83.25
     would blank five real ages and leave their neighbours (83.17, 83.29,
     83.33).
   Recorded in `EthiopiaRHS/_/CONTENTS.org` (`d81bbf2a3`).  If the re-ruling
   keeps it served, it belongs with the computed rows of #2161's residual
   (the served value is the library's `age4 x 12`, not a read code).
G. **Ethiopia W4-W5 (item 3): ruled 2026-12-21, confirmed as built** (a
   blank screen answer serves NA, not False); recorded in Ethiopia CONTENTS
   (`3655f0a31`).  Closed.  What follows is the note that asked for it.
   **Ethiopia W4-W5 (item 3) is this lane's reading, in its own commit.**
   The relay's example was a blank hours answer (W1-W3).  W4-W5 have no hours
   question behind the dummy: they read a per-activity screen, whose blank was
   served False.  Reading item 3's "False only where a gate or screen question
   says no such work" as covering that screen, `4f4b75c0f` serves the blank
   NA: 6,334 cells per activity in 2018-19 and 3,668 in 2021-22, about 30,000
   in all, False -> NA.  It reverts alone (its test edits are in the same
   commit; `git revert 4f4b75c0f` applies cleanly on `77151c9f0`, checked by
   a three-way merge in the scratch clone) if the ruling meant hours only.
H. **Ruled 2026-12-22 ("Check each, decode if code") and implemented
   (`eaf2b704f`); see the round-2 list above.**  What follows is the note
   that asked for it.
   **Asset ages are kept under this lane's reading of "age"** (§4), not by a
   ruling that names them.  Ten queue rows are `assets.Age` (years of
   possession): 99 in nine country-waves (ranks 30, 33, 51, 54, 68, 92, 93,
   104, 119) and -1 in Burkina Faso 2021-22 (rank 202, kept as unresolved by
   GH #2058).  The census line, the PR body and #2161's narrowed body counted
   them as `household_roster` rows until this correction (19 are, 10 are
   not).  A 99-year possession may be a code; a decision is wanted.
I. **Nigeria asset ages (`s5q3`, ranks 68, 92, 93) are kept, and the 97-99
   cluster needs a ruling.**  None of the three code tests holds: 2010Q3
   holds 97 x3, 98 x13, 99 x3; 2012Q3 98 x31, 99 x5 (3 served); 2015Q3 98
   x2, 99 x6, then 90, 65; no value labels; "How long ago was [ITEM]
   acquired? (IF LESS THAN ONE YEAR ENTER 0)", YEARS, no code.  Nor is 99
   plausible as a continuum (a cassette recorder and a radio of 99 years;
   item maxima below 97 of 40 and 42).  In 2012Q3, 28 of the 31 lines at 98
   also carry 98 in the owner question `s5q2`, where W1-W2 print "IF THE
   ITEM IS OWNED BY THE HOUSEHOLD IN COMMON, WRITE 98", which suggests the
   owner code copied into the years column.  Decoding 99 alone would leave
   that larger heap served.  Options: (a) keep all served (today); (b)
   decode 99 only; (c) decode 98 where `s5q2` = 98 (a `when:`) and 99.
   Recorded in `Nigeria/_/CONTENTS.org`.
J. **Niger community prices, two follow-ons of F1** (in
   `Niger/_/CONTENTS.org`): (a) grappe 2 records a reading-1 999 with no
   sibling on three lines, which looks like one enumerator's fill value:
   the firewood (decoded), `essence ordinaire` in `Gramme` although sold by
   the litre (served, by the ruling's letter) and `electricite` (unit
   missing, so the wave script drops it); (b) grappe 203's Kg sugar line keeps its siblings 1,002
   and 962, served as kilograms although they read as grams (grappe 202's
   gram line at the same price reads 999 / 1,002 / 962).  Neither is a
   missing code; the unit is wrong.
K. **Niger 2011-12 asset age 98** (one simple bed) is exposed as the column
   maximum once 99 is decoded, as with item 9's new maxima; served.
L. **Non-ISA trace** (`sue-compute/tasks/nonisa-trace-20261222.md`): traced
   Guatemala `p14a05`, Guyana `valiNN`, Panama `05alimentos`, Tajikistan
   `m7aq9` and South Africa `dura_n` to their sources.  Every one was
   already ruled in round 1; the trace changes nothing reported here.  It
   records residual questions (Guyana's served values can be sums of
   detail rows, so a code may not sit in any source cell; Panama's 999 may
   sit in `s11a6c` through the value-only rule; South Africa's
   questionnaire `za94hh85_V2.pdf` is unread), cited for whoever takes them.
M. **F6, Tanzania MUAC** (new issue drafted in §8, for the maintainer to
   approve before filing).

N. **Nigeria seed `Purchased` fill** (review N1 of PR #2248): every seed row
   with no purchase quantity is served False (56,043 rows); new issue drafted
   in §8, for approval.  Seen in the same count, not traced: Nigeria 2012Q3
   non-seed inputs serve no `Purchased` True and no purchase quantity at all
   (3,884 rows, all NA), where 2010Q3 and 2015Q3 serve 2,042 and 2,041 True.
   It may be a second defect (2012Q3 fertilizer goes through the same
   `fert_rows_long_typed` as 2010Q3's); not adjudicated.

### The open items as questions for the maintainer (after the merge, 2026-12-22)

Each question stands alone; the recommendation follows it.

**A. Uganda `CEB07` = 999: keep it decoded, or serve it as recorded?**
Uganda `food_acquired.Expenditure` holds 999 once in 2018-19 and once in
2019-20, both item 124 (Eggs), unit 85, quantity 3, so 333 shillings a unit.
Other households' purchases of that item and unit run 350-500 in 2018-19
(p10-p90, median 500, 321 rows) and 330-500 in 2019-20 (333 rows).  The
2026-12-21 ruling (item 7) decoded them, and PR #2248 does.  Under item 10's
rule (a value inside its peers' range is served, as for Panama, GhanaLSS and
Niger) they would be served.
*Recommendation:* serve as recorded (remove the decision), for consistency
with item 10.  Cost: Uganda re-warms; the three `food_acquired` entries of
`tests/fixtures/uganda_baseline.json` move back; `food_expenditures` and
`food_prices` regain the 2 rows.

**B. Nigeria 2010-11 `s8q4` = 999: keep it decoded, or serve it as recorded?**
One non-food expenditure (household 260004, item 312 `Water`, 2010Q3) of 999
naira.  Item 312 holds 1,019 other positive amounts, 5-12,000 naira, median
350, 20% at 999 or more.  Decoded by the 2026-12-21 ruling (item 4).
*Recommendation:* serve as recorded, for the reason in A.  Cost: Nigeria
re-warms; the row returns, and the pinned 2010Q3 non-food total moves back
by exactly 999.

**C. Seven values that became a column maximum once the code above them was
decoded: add `tier: C` entries, or leave them?**  Ethiopia `SB_hrs` 98
(2013-14, 2015-16), Ethiopia `assets.Quantity` 98 (2013-14, 2015-16), Niger
2011-12 `as03bq05` 98 and `plot_inputs.Quantity` 998, and Niger 2011-12
`assets.Age` 98 (K).  Ruled "left to tier C" (item 9); no `tier: C` entry
was written, so none is decoded or warned.  A `tier: C` entry counts the
value and warns `SuspectCodeWarning` on every read (`LSMS_CODES_STRICT=1`
raises).
*Recommendation:* leave them, with no entry.  Each is a single value, not a
mass point, and a warning on every Ethiopia and Niger read would be noise;
they are listed in #2161's residual.  Cost of the alternative: one re-warm
each of Ethiopia and Niger.

**D. Should refused harvest totals be visible through the Country API?**
Where a crop-disposition operand is decoded, `ehcvm.harvest_totals` refuses
the total (item 2) and counts it in `attrs['harvest_from_dispositions_refused']`.
The wave parquet keeps the count, but the country concat drops `attrs`, so
`Country(...).crop_production().attrs` shows nothing (CotedIvoire 2021-22:
3 pairs refused, on one s16c line; Benin 0).  The counts are stated in each
country's `derivations.yml` assumption and CONTENTS.
*Recommendation:* register the refusals as a derivation deletion entry
(`rows: 0`, an `inputs` callable returning the refused pairs), the
registry's existing route for deletions, so `ll.derivations()` and
`attrs['derivations']` name them.  Small; cost: Benin and CotedIvoire
re-warm (the callable lives in a wave-level module).

**E. Switch Nigeria's other three non-food scripts to `../Data/` paths now?**
`2012-13`, `2015-16` and `2018-19` `_/nonfood_expenditures.py` read their
sources through countries-root paths (`Nigeria/<wave>/Data/...`), which the
missing-code decoder keys differently, so a decision on those files would
not reach the read.  PR #2248 switched 2010-11 for exactly this reason.  No
decision exists on those files, so nothing is lost today.
*Recommendation:* switch them with the next Nigeria re-warm (for instance
with I or N), checked frame-equal.  Cost: Nigeria re-warms; no served value
should move.

**I. Nigeria asset ages of 97-99 (`assets.Age`, `s5q3`, queue ranks 68, 92,
93): what to decode?**  2010Q3 holds 97 x3, 98 x13, 99 x3; 2012Q3 98 x31,
99 x5; 2015Q3 98 x2, 99 x6 (then 90, 65).  No value labels; the question
("How long ago was [ITEM] acquired? (IF LESS THAN ONE YEAR ENTER 0)", in
years) prints no code.  99 is not plausible (a cassette recorder or a radio
held 99 years).  In 2012Q3, 28 of the 31 lines at 98 carry 98 in the owner
question `s5q2` too, where the W1-W2 questionnaires print "IF THE ITEM IS
OWNED BY THE HOUSEHOLD IN COMMON, WRITE 98": the owner code copied into the
years column.  Kept served under the 2026-12-22 asset-age ruling, because no
code test held.  Options: (a) keep all served (today); (b) decode 99 only;
(c) decode 99, and 98 where `s5q2` = 98 (a `when:` decision).
*Recommendation:* (c), if the loader accepts the `when:` (it refuses a
companion whose code is labelled and not tier A; `s5q2` is to be checked);
otherwise (b), with the 98s recorded in CONTENTS.  Cost: Nigeria re-warms.

**J. Niger 2011-12 community prices, two leftovers of F1: decode or serve?**
(a) Grappe 2 records a reading-1 999 with no sibling reading on three
lines, which looks like one enumerator's fill value: firewood in `Unite`
(decoded by F1), `essence ordinaire` in `Gramme` although petrol is sold by
the litre (served, by the ruling's letter), and `electricite` (unit
missing; the wave script drops it).  (b) Grappe 203's Kg sugar line keeps
its two sibling readings, 1,002 and 962, served as kilograms although they
read as grams (grappe 202's gram line at the same price reads 999 / 1,002 /
962).  Neither (b) nor the petrol unit is a missing code: the unit is wrong.
*Recommendation:* (a) decode grappe 2's petrol 999, in the same `when:`
form as its firewood, as the same fill value.  It is one of the 19 gram
999s of 2011-12 that F1 serves, so the test that pins 19 + 8 served gram
999s (`tests/test_gh2161_census_code_values.py`) moves to 18 + 8.  (b) Serve
as recorded and
leave unit repairs to their own issue, since the library has no
unit-correction record and a missing-code decision would discard two real
readings.  Cost of (a): Niger re-warms.

**K. Niger 2011-12 `assets.Age` 98 (one simple bed): decode, warn, or
serve?**  It became the column maximum once 99 was decoded, like C's values.
*Recommendation:* serve, with no entry, as in C.

**L. The non-ISA trace's residual questions: file them?**  Guyana's served
asset values can be sums of detail rows, so a code may sit in a detail cell
rather than in a served value; Panama's 999 may sit in `s11a6c` through the
value-only rule; South Africa's questionnaire (`za94hh85_V2.pdf`) is
unread.  None changes a cell ruled so far
(`sue-compute/tasks/nonisa-trace-20261222.md`).
*Recommendation:* file one low-priority issue for a later non-ISA pass; no
action now.

**M. File the Tanzania MUAC issue (§8)?**  2010-11 MUAC is served in
millimetres (2,775 of 2,776 values above 30, median 148), and 2019-20 and
2020-21 hold MUAC of 51-165.
*Recommendation:* file it, tier B.

**N. File the Nigeria seed `Purchased` issue (§8), and which option?**
56,043 seed rows are served `Purchased = False` because their purchase
quantity is missing; in 2010-11 to 2015-16 an explicit "no" supports about
28,300 of them, 74 contradict a "yes", and about 2,350 have no answer;
2018-19 and 2023-24 ask nothing at that grain.
*Recommendation:* file it, tier B, and rule option 3 (read the purchase
screen; a blank is NA), as GH #1183 ruled for Ethiopia.

### Ruling of 2026-12-23 (maintainer, on review 97cc294b of PR #2328)

- **The seed lines whose `s11eq3` says yes stay.**  Item N's drop removed
  every W1-W3 seed line with no payload; review 97cc294b found 37 of them
  (35 in 2010Q3, 2 in 2012Q3) answer yes to `s11eq3` ("have you used any seed
  on this plot?") with no quantity, unit or purchase answer.  Ruled: those
  stay in `plot_inputs`, meaning "seed used, amount unknown"; `Purchased` NA,
  not False, unless `s11eq14` answers; the exception to `dropna(how='all')`
  explicit and narrow; the other dropped lines still drop.
- Check the whole population: any other `s11eq3` = yes line not served, and
  whether W4/W5 have an equivalent question.  Report the W4/W5 trees-planted
  lines (289 and 152); do not build them.
- Correct Nigeria `CONTENTS.org` ("record no seed at all") and every count
  that changes; say what an all-missing seed row means, and that `s11eq3` =
  no lines are not served.  (Measured: true in W1 and W2 but for one 2012Q3
  line, not in W3, where 892 rows come from no lines.  Recorded as measured
  and reported; see §7, "Follow-up, 2026-12-23".)
- The Benin half of the refused-harvest test: one sentence saying it cannot
  fail while Benin has no refused pairs.
- Review finding 2 (four other derivations whose `derivation_inputs` count
  differs from the served count) has its own issue; not touched.
- **Ruled later on 2026-12-23** (maintainer, after review eaaa6774): the 892
  2015Q3 rows from lines that say no seed was used and none bought stay
  served as they are.  The 486 keep-first losses are GH #2351, "file and
  start now", on its own branch from this PR's head.  The `seed_kg`
  docstring in `transformations.py` (review eaaa6774 finding 3) is updated
  there, not here, with its hash effect measured.

## §7 Work log
- 2026-12-21: #2059 committed (`9151fe966`), #2060 (`72ad6f93f`), #2062
  (`17e8c651b`).

- 2026-12-21: #2161 committed per country (`885e51715` .. `5c08fd2b1`), then the
  measured fix-forwards: test neighbour (`af5d288b3`), disposition and `s8q4`
  withdrawal (`3b971c60f`), Ethiopia dummy wording (`bdf407299`), non-food pins
  (`a275bf176`), CONTENTS placement (`0fcb17e40`), re-pinned records
  (`902db779d`), CONTENTS notes (`68d4ef2f0`).
- The shipped-decision count pin (`test_gh1983_review_fixes.py`) moves 30 -> 44
  (#2059/#2060/#2062) -> 151 (#2161: 107 new decisions, and the Niger P2
  `ms13q03a` entry made unconditional) -> 155 (the rulings of the two relays:
  Burkina `pm2`, Benin `s16dq05a` and `s16dq02a`, CIV `s16dq02a` / `s16dq05a`
  / `s16dq13a`, Nigeria `s8q4`, Uganda `CEB07` x2 added; Panama and GhanaLSS
  `g7price` x4 removed) -> 156 (round 2, `eaf2b704f`: nine Niger decisions
  removed and four kept or added under item 10, six asset ages added; the
  loader counts 156 in 20 countries).  It FAILS at the per-country #2161 commits between
  `885e51715` and `49d312398` (it was updated with Tanzania, Guyana and
  GhanaSPS); only the head is meant to pass.
- 2026-12-21, after the two relays (on `1f07913fc`, no rebase): `2bcbc087a`
  Burkina `pm2`; `b635d4179` Panama / `g7price` served as recorded; `922c4118b`
  Mali `derivations.yml` text; `c5cee923b` Nigeria `../Data/` and `s8q4`;
  `428dd4944` Ethiopia W1-W3 dummies; `06d3a9ccc` Benin / CIV dispositions and
  the refusal; `f7704b042` Uganda `CEB07`; `bdc5d4a80` CONTENTS exceptions;
  `e7fc31659` the Nigeria 2010-11 digest re-pin; `19967df99` CIV pins;
  `68e3cf905` #2061 tests; `5833b0f44` Benin / CIV `derivations.yml` and
  CONTENTS; `cb348872b` Benin marking test; `4f4b75c0f` Ethiopia W4-W5
  dummies; `8012e0484` Uganda baseline fixture (its own commit, so it reverts
  with `f7704b042` alone); then, from the full suite, `8a4e8f4f4` the Nigeria
  2010Q3 non-food total pin and `8b9ee3507` the Benin `derivations.yml` repair
  (below).  Reverting `8012e0484` and then `f7704b042` on the head applies
  cleanly (three-way merges in the scratch clone): 5 files, the count pin back
  to 153, the manifest without the two entries, and the fixture and Uganda's
  CONTENTS as they were before `f7704b042`.

### Decisions shipped (head)

| | Benin | Burkina | CIV | Ethiopia | GhanaLSS | GhanaSPS | Guatemala | GNB | Guyana | Malawi | Mali | Niger | Nigeria | Panama | Senegal | Serbia | S. Africa | Tajikistan | Tanzania | Togo | Uganda |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| #2161 | 5 | 7 | 7 | 12 | 4 | 2 | 2 | 1 | 2 | 21 | 5 | 16 (+1 edited) | 11 | 0 | 4 | 1 | 1 | 1 | 2 | 2 | 6 |
| #2059/60/62 | 2 | 6 | | | | | | | | | | 6 | | | | | | | | | |

Round 2 (`eaf2b704f`): Niger 19 -> 16 (nine removed and four kept or added
under item 10, F1; two asset ages added); the asset ages add one each to
Burkina (`pm3`), Guatemala (`p14a03`), Malawi (`m04a`) and Serbia (`s28`).
#2161's new decisions go 111 -> 112 (111 - 9 + 4 + 6; plus the one widened
P2 entry, unchanged); with #2059/#2060/#2062's 14 the branch adds 126, so
30 -> 156.

Overlap: queue ranks 1, 2, 3, 5 are #2060's pairs; 8 and 15 are #2059's;
137, 140, 156, 183, 196, 214 are #2062's.  Rank 6 (Guatemala `p14a05`) is #2061's
cell, decoded here under #2161.

### Census (s10.8 filter; `out/mcd-cen-base`, `out/mcd-cen-head3`)
- Base `ca9424412`: 2,522 candidates, 233 kept = the 230 queue rows exactly, plus
  Burkina `plot_inputs.s16bq07a` 9,999 and Senegal `s16bq07a` (both decoded
  here by the `s16bq07a` decisions) and Mali `plot_labor.PersonDays` 2018-19 999
  (a sum; exception).
- Head `8012e0484` (every country from the arm its hashes license, §7 hash
  probe): 2,393 candidates, 110 kept.  Of the 230 queue rows 127 are gone and
  103 remain: the 29 `Age` rows (19 `household_roster`, 10 `assets`), EthiopiaRHS
  `Age_months` 999 (rank 78: an age of 83.25 years, ruled decode on a false
  premise, re-ruling requested; §6 open item F) and 73 non-age exceptions, each
  listed with its reason in the narrowed #2161 body (§8).  The 7 kept rows outside the queue are Mali 2018-19
  `plot_labor.PersonDays` 999 (a sum, kept at base too) and the six values that
  became a column maximum once the code above them was decoded (§6 item 9:
  Ethiopia `SB_hrs` 98 in 2013-14 and 2015-16, Ethiopia `assets.Quantity` 98 in
  2013-14 and 2015-16, Niger `as03bq05` 98 and `plot_inputs.Quantity` 998,
  2011-12).
- Against the census at `1f07913fc` (114 kept): 7 rows go (Burkina `pm2`,
  Benin and CIV dispositions, Nigeria `s8q4`, Uganda `CEB07` x2) and 3 return
  (Panama 999 g, GhanaLSS 2016-17 `community_prices` `Price` and
  `NumberOfUnits`, served as recorded by item 10).
- Round 2, head `eaf2b704f` (`out/mcd-r2c/queue_head4.diff.txt`,
  `scripts-mcd/merge_head4.sh`: Niger, Burkina Faso, Guatemala, Malawi and
  Serbia from the round-2 arm `r2h`, every other country from the arm its
  hashes license, as above): 2,390 candidates, 108 kept.  Of the 230 queue
  rows 130 are gone and 100 remain: the 19 `household_roster` `Age` rows,
  four asset-age rows (Nigeria ranks 68, 92, 93, kept with a reason;
  Burkina 2021-22 -1, rank 202, under #2058), EthiopiaRHS rank 78 (served by
  ruling), the 73 non-age exceptions of round 1 and three rows served under
  item 10 by F1 (Niger `community_prices` 999 ranks 80 and 102, and
  `food_acquired` 999 rank 136).  Against round 1, six rows go (the asset
  ages of Burkina, Niger x2, Guatemala, Serbia and Malawi: 134 cells), and
  three return (ranks 80, 102, 136); rank 80 holds 19 of its 21 cells and
  rank 136 one of its two, the others being the decoded non-gram and
  passage-2 cells.  The 8 kept rows outside the queue are round 1's seven
  and Niger 2011-12 `assets.Age` 98 (1 cell; §6 open item K), now the
  column maximum.

### Measured, cold, base `mcd-base3` vs head arms (private roots)
Arms: `h-nonisa` (`aae636950`), `h-isa` (`e5aec9175`), `h-tg` (`203bd91c1`),
`h-gh` (`5c08fd2b1`), `h2` (`f7704b042`; Panama, GhanaLSS, Benin, CIV, Burkina,
Uganda) and `h3` (head `8012e0484`; Ethiopia, Nigeria and the EHCVM countries
not in `h2`: Mali, Niger, Senegal, Guinea-Bissau, Togo).  The hash probe
licenses each arm for the countries taken from it: none of their hashes moves
between the arm's commit and the head (§7 hash probe).  Mali, Niger, Senegal,
Guinea-Bissau and Togo rebuilt at head give the same compare as their
`h-isa` / `h-tg` builds, row for row, and `h3` Nigeria the same as `h2`.
Every other table of each country is frame-equal; every changed column's code
cells go to NA with no code -> other value, except where noted.  "code cells"
= cells holding a ruled code that are NA at head, plus rows dropped while
holding one.

| country | arm | tables equal / built | changed tables: code cells -> NA (rows dropped) | other cells moved |
|---|---|---|---|---|
| Benin | mcd-cmp-g | 18 / 22 | assets 88; crop_production 2; plot_inputs 5; plot_labor 1 |  |
| Burkina_Faso | mcd-cmp-h | 22 / 24 | assets 1107; plot_inputs 12 |  |
| CotedIvoire | mcd-cmp-g | 20 / 21 | crop_production 33 (2) | crop_production: Derivation 6 |
| Ethiopia | mcd-cmp-i | 21 / 24 | anthropometry 4; assets 16 (16); people_last7days 17 | people_last7days: SOB_work 23277, farm_work 23247, wage_work 23266 |
| GhanaLSS | mcd-cmp-h | 18 / 21 | labor 1; nonfood_expenditures 8 (8); plot_features 1 | nonfood_expenditures: Expenditure 1 |
| GhanaSPS | mcd-cmp-e | 11 / 13 | food_acquired 2 (1); food_quantities 0 (1) |  |
| Guatemala | mcd-cmp-e | 10 / 11 | assets 138 |  |
| Guinea-Bissau | mcd-cmp-i | 21 / 22 | crop_production 3 |  |
| Guyana | mcd-cmp-e | 7 / 8 | assets 2 |  |
| Malawi | mcd-cmp-d | 17 / 25 | assets 51; crop_production 5; food_acquired 13 (8); food_expenditures 12 (12); food_prices 2 (5); food_quantities 0 (1); livestock 5; plot_inputs 4 (2) | food_prices: Price 281; food_quantities: Quantity 288; plot_inputs: Received_as_gift 1, Unit_received_as_gift 1 |
| Mali | mcd-cmp-i | 21 / 23 | community_prices 4 (4); crop_production 13 |  |
| Niger | mcd-cmp-i | 15 / 24 | assets 123; community_prices 32; crop_production 42; cultivation_records 4; farm_cost_operands 1; food_acquired 2; food_prices 0 (1); food_quantities 0 (1); plot_inputs 64 (7) | crop_production: Derivation 1; food_prices: Price 1; food_quantities: Quantity 1 |
| Nigeria | mcd-cmp-i | 17 / 24 | anthropometry 1; assets 1; food_acquired 10 (4); food_prices 0 (6); food_quantities 0 (10); nonfood_expenditures 1 (1); plot_inputs 34 | food_prices: Price 1271; food_quantities: Quantity 1296; plot_inputs: Purchased 10 |
| Panama | mcd-cmp-g | 5 / 5 |  |  |
| Senegal | mcd-cmp-i | 20 / 22 | crop_production 9; plot_inputs 25 |  |
| South Africa | mcd-cmp-e | 8 / 9 | assets 9 (9) |  |
| Tajikistan | mcd-cmp-e | 9 / 10 | housing 3 |  |
| Tanzania | mcd-cmp-d | 22 / 26 | anthropometry 1; food_acquired 1; food_expenditures 1 (1); food_prices 0 (1) |  |
| Togo | mcd-cmp-i | 20 / 22 | assets 1; nonfood_expenditures 1 |  |
| Uganda | mcd-cmp-h | 22 / 27 | food_acquired 2; food_expenditures 2 (2); food_prices 0 (2); nonfood_expenditures 1 (1); plot_labor 9 (1) |  |

Notes on the "other cells moved" column, each traced:
- Derived kilograms: Malawi `food_prices` / `food_quantities` (281 / 288 rows)
  and Nigeria (1,271 / 1,296), Niger `Tourteaux d'arachide` 1.587 -> 0.588 kg:
  the decoded food rows were evidence for the price-ratio kg inference.
  Panama and GhanaLSS `community_prices` are back to base (item 10): every
  Panama table and every GhanaLSS `community_prices` cell is frame-equal.
- GhanaLSS non-food: the one partial sum of §6 item 11.
- Ethiopia dummies: §6 item 3; the other cells are the work dummies, True /
  False / NA per activity and wave in `Ethiopia/_/CONTENTS.org`, measured cold
  (`out/mcd-eth4/eth.txt`): W1-W3 NA equals blank or decoded hours, W4-W5 NA
  equals the screen's blanks (6,334 per activity in 2018-19, 3,668 in 2021-22)
  and False equals its code 2 (16,332 / 21,446 / 21,177 and 14,134 / 17,598 /
  17,373).  The same counts on the head merged with PR #2235 (`c0f859afe`,
  merged cleanly in a step clone, `out/mcd-eth3`), through
  `Country('Ethiopia').people_last7days()`.  `boolean` in every wave.
- Nigeria `Purchased`, Malawi gift flags, CIV and Niger `Derivation`: §6
  item 14.  Nigeria's `Purchased` 10 are 9 True -> NA (2010Q3 fertilizer) and
  1 True -> False (the seed row of household 220066, 2012Q3; review N1, §6
  item 14), not 10 to NA as first written.
- Benin / CIV harvest totals (item 2, `scripts-mcd/disp_meas.py`,
  `out/mcd-dm1/disp.json`): Benin 2 records with a decoded operand
  (`E2_139005` `Ananas`, `E2_503124` `Maïs en grain`), 0 pairs refused, 5,237
  derived rows at base and head.  CIV 9 records (`s16dq02a` 1, `s16dq05a` 3,
  `s16dq13a` 6), 3 pairs refused, all on a single s16c row (`E2_439011` crop 4
  Maïs, `E2_996003` crop 47 Igname, `E2_996008` crop 55), 8,932 -> 8,930
  derived rows; the base's two 9,999 totals (`E2_1006012` Rubber,
  `E2_703007` Coton) are not derived at head, no derived total exists at head
  that base lacks, and served `Quantity` == 9,999 goes 8 -> 0.  The counts
  ride on `harvest_totals`' return and the wave parquet, not on the Country
  API frame (§6 open item D).
- Nigeria 2010-11 non-food: exactly one row goes, 2010Q3 household 260004
  item 312 `Water` 999; the `../Data/` read moves nothing else (every other
  Nigeria table compares as before the change).
- Uganda `CEB07`: `food_acquired.Expenditure` 2 cells (2018-19 household
  1053003001, 2019-20 household 1133001209; Eggs, `Number of Units
  (General)`, quantity 3) go to NA; `food_expenditures` and `food_prices` lose
  those 2 rows; `food_quantities` and `nutrition` are frame-equal.
- Totals: e.g. Niger `assets.Value` 49.43e9 -> 25.23e9; Burkina `assets.Value`
  34.23e9 -> 31.17e9; Guatemala `assets.Value` 192.7e6 -> 54.7e6; Malawi
  2016-17 harvest 1,871,058 -> 870,060; Malawi `livestock.HeadCount` 641,729 ->
  540,731.  Positive diffs are the negative codes (Malawi `-5`: +5).
- Reconciliation (`reconcile.py`): for every decoded (country, table, column,
  code) the census cells equal the head's code -> NA plus dropped rows holding
  the code, except the listed exceptions and derived tables.

### Round 2, measured cold (`eaf2b704f`, arm `mcd-r2h`; base `mcd-base3`)
The round's build inputs are the decision files of Niger, Burkina Faso,
Guatemala, Malawi and Serbia; those five were rebuilt cold at `eaf2b704f`
(Niger, Guatemala and Serbia in step `mcd-r2h`, whose clone was `124512f18`
plus the round's working patch `scripts-mcd/r2wip1.patch`: its tree equals
`eaf2b704f`'s in every file but Ethiopia's `CONTENTS.org`, documentation
and not a build input, checked with `git apply --cached` on a scratch index;
Malawi and Burkina Faso a second time, into a fresh root, after a full
`/local` stopped the first build of some of their tables;
`scripts-mcd/r2b_step.sh`) and compared with base (`scripts-mcd/compare.py`,
`out/mcd-r2c-cmp1` for Niger, Guatemala and Serbia, `out/mcd-r2c` for
Malawi and Burkina Faso):

| country | tables equal / built | changed tables: code cells -> NA (rows dropped) | other cells moved |
|---|---|---|---|
| Niger | 15 / 24 | assets 154 (21); community_prices 5; crop_production 42; cultivation_records 4; farm_cost_operands 1; food_acquired 1; food_prices 0 (1); food_quantities 0 (1); plot_inputs 64 (7) | crop_production: Derivation 1 |
| Guatemala | 10 / 11 | assets 150 |  |
| Serbia | 11 / 12 | assets 5 |  |
| Burkina_Faso | 22 / 24 | assets 1192 (3); plot_inputs 12 |  |
| Malawi | 17 / 25 | assets 52; crop_production 5; food_acquired 13 (8); food_expenditures 12 (12); food_prices 2 (5); food_quantities 0 (1); livestock 5; plot_inputs 4 (2) | food_prices: Price 281; food_quantities: Quantity 288; plot_inputs: Received_as_gift 1, Unit_received_as_gift 1 |

Against round 1 (the table above): Niger `assets` +31 (the asset ages: 10
cells to NA and 21 in the rows that go), `community_prices` 32 -> 5 (F1:
9,998 x2, the grappe-203 Kg sugar and grappe-2 Unite firewood 999s, 9,997
x1), `food_acquired` 2 -> 1 (the P1 `ms13q03a` 999 g served), and the
derived `food_prices` / `food_quantities` "other" cells (the Tourteaux
kilogram factor) back at base; Burkina `assets` +85 (`Age`: 82 cells to NA
and 3 in rows that go, whose quantity, value and price were already codes);
Guatemala `assets` +12 (`Age`); Malawi `assets` +1 (`Age`); Serbia new
(`Age` 5).  Every other count of the five countries is round 1's.

### Rows that disappear (review F2; cold, base `mcd-base3` against the head arms)
A decoded cell is served NA in a row that stays, except in these rows, which
a reader does not see at all.  Two mechanisms:
- The row has nothing left that a filter keeps (its other values blank; in
  Malawi 2016-17's five `food_acquired` rows a zero quantity beside the
  decoded 9,999 or 999 expenditure), so `_finalize_result`'s
  `dropna(how='all')` (`country.py`) or the wave's own filtering drops it
  (the mechanism was not traced row by row): Ethiopia `assets` 16 (5 in 2013-14, 11 in 2015-16; one column,
  `Quantity`, on a complete item grid: 404,763 zeros and no NA at base);
  Niger `assets` 21 (2011-12, household 24009, whose 21 lines carry a code in
  every column; 2 of its 23 lines stay) and `plot_inputs` 7 (2011-12);
  Burkina Faso `assets` 3 (2014; quantity 999, age 99, value and price
  9,999,999); South Africa `assets` 9 (1993, -3 / -4); Malawi
  `food_acquired` 8 and `plot_inputs` 2; Nigeria `food_acquired` 4 (2012Q3,
  999 g, two in kind and two produced) and `nonfood_expenditures` 1 (2010Q3, `Water`); GhanaSPS
  `food_acquired` 1 (2017-18, Plantain); Mali `community_prices` 4
  (2014-15); GhanaLSS `nonfood_expenditures` 8 (2016-17); Uganda
  `nonfood_expenditures` 1 (2019-20) and `plot_labor` 1 (2009-10).
- A derived food table serves no row for an NA measure: Malawi
  `food_expenditures` 12, `food_prices` 5, `food_quantities` 1; Nigeria
  `food_prices` 6, `food_quantities` 10; Niger `food_prices` 1 and
  `food_quantities` 1 (2011-12, household 21410, Manioc in units, the
  passage-2 `ms13q03a` 999); GhanaSPS `food_quantities` 1; Tanzania
  `food_expenditures` 1 and `food_prices` 1 (2014-15, Cooking Oil); Uganda
  `food_expenditures` 2 and `food_prices` 2 (the two `CEB07` Eggs).
- Not a disappearance: CotedIvoire `crop_production` keeps its two rows whose
  9,999 harvest total is no longer derived (`E2_1006012` Rubber, `E2_703007`
  Coton), with `Quantity` NA and `u` `Unknown` for `Autres`, so the compare
  counts 2 rows lost and 2 added on the key.
Every other country of the 20 loses no row.  Read from the compare JSONs
(`out/mcd-cmp-*`, `out/mcd-r2c-cmp1`, `out/mcd-r2c`), `scripts-mcd/f2_check.py`.

### Hash probe
Round 2 (`out/mcd-hp6/cmp.txt`; the probe is committed beside this ledger,
`sweep-missing-code-decisions-20261221/hashprobe.py` and `hashcmp.py`, one
worktree per commit, `scripts-mcd/hp6_step.sh`):
- Base `ca9424412` vs `eaf2b704f`: `table` 390 of 547, `wave` 1,710 of 2,280
  (30 `None` on both sides), all and only the 20 countries with a decision or
  script change, every table and wave of each (Serbia's 12 tables and 12
  waves are the round's only new country); `build_transforms_fingerprint` 0
  of 44; `framework_imports_fingerprint` 0 of 38.
- Denominators (review F5): the round-1 probe below counted `panel_ids` as a
  table in the twelve panel countries (`Country.data_scheme` lists it), 12
  tables, 65 waves and one btf key more.  The committed probe leaves it out
  unless `--include-panel-ids` is given; with the flag the same commits give
  401 of 559, 1,767 of 2,345, 0 of 45, 0 of 38 (round 1 at `8012e0484`: 389
  of 559 and 1,755 of 2,345 in 19 countries; plus Serbia's 12 and 12).
  `hashcmp.py --exclude-panel-ids` on the flagged probes gives 390 / 1,710
  again.
- Positive control (a comment appended to Albania's tier-A file at
  `eaf2b704f`): Albania 11 tables and 66 waves, nothing else.
- `ehcvm.py` no-op (one statement added in `harvest_totals`, review F4):
  Benin 22, Burkina Faso 24 and CotedIvoire 21 tables, and the same counts
  of waves, all 2021-22 (67 / 67); Burkina because its 2021-22 `mapping.py`
  imports `ehcvm`.  All three are inside the 20; nothing outside moves; 0
  btf, 0 framework.
- After `eaf2b704f`: `b143e16f0` edits Niger's decision file (evidence text
  only) and Ethiopia's CONTENTS (not a build input).  Probed at `b143e16f0`
  (`out/mcd-hp6/cmp_fin.txt`, `scripts-mcd/hp7_step.sh`): against
  `eaf2b704f`, Niger only (24 tables, 96 waves; 0 btf, 0 framework), the
  decision file being hashed whole; against base, the same 390 / 1,710 / 0 /
  0 in the same 20 countries.  The Niger frames measured at `eaf2b704f` stand
  for `b143e16f0`: the edit changes one evidence locator, which the decoder
  does not read.  Later commits touch only this ledger and its two scripts.

Round 1 (`out/mcd-hp3/cmp.txt`; `scripts-ugr/hashprobe.py`, one worktree per commit):
- Base `ca9424412` vs head `8012e0484`: `table` 389 of 559, `wave` 1,755 of
  2,345, all and only the 19 countries with a decision or script change (every
  table and wave of each; Panama is back to base); `build_transforms_fingerprint`
  0 of 45; `framework_imports_fingerprint` 0 of 38.
- `8012e0484` vs `8b9ee3507` (the Nigeria non-food pin and the Benin
  `derivations.yml` repair; `out/mcd-hp4/cmp.txt`): 0 of 559, 0 of 2,345, 0 of
  45, 0 of 38.  Base vs `8b9ee3507` is the same 389 / 1,755 / 0 / 0.  After
  `8b9ee3507` only `77151c9f0` touches the library tree, and only two
  `CONTENTS.org` files (GhanaLSS, Senegal), which are not build inputs: the
  probe already measured that: `h2` (`f7704b042`) -> `8012e0484` edits the
  CONTENTS of Benin, CIV, Ethiopia, GhanaLSS, Niger and Tanzania and moved
  Ethiopia alone (its `ethiopia.py`).  The other later commits touch only this ledger.
- `8012e0484` vs `d81bbf2a3` (after the CONTENTS move and the two CONTENTS
  entries of the second relay; `out/mcd-hp5/cmp.txt`): 0 of 559, 0 of 2,345,
  0 of 45, 0 of 38, EthiopiaRHS included (no decision is written for it; its
  CONTENTS is not a build input).  Base vs `d81bbf2a3`: the same 389 / 1,755 /
  0 / 0, the same 19 countries.
- `1f07913fc` (before the two relays) vs head: Benin, Burkina, CIV, Ethiopia,
  GhanaLSS, Nigeria, Panama, Uganda only (174 tables, 1,015 waves).  The
  `ehcvm.py` edit moves no hash of the other EHCVM countries (Mali, Niger,
  Senegal, Guinea-Bissau, Togo): 0 tables, 0 waves, 0 framework fingerprints.
  (Corrected in round 2, review F4: the PR body's "moves no hash of another
  EHCVM country" was wrong for Burkina Faso, whose 2021-22 `mapping.py`
  imports `ehcvm`, so a no-op in `harvest_totals` moves Benin, Burkina Faso
  and CotedIvoire 2021-22; Burkina's hash also moves for its own decisions.
  The true statement is "nothing outside the 19", now 20; measured above.)
- Mali `derivations.yml` text alone (`b635d4179` -> `922c4118b`): 0 / 0 / 0 / 0.
- Nigeria item 4 alone (`922c4118b` -> `c5cee923b`): Nigeria only, 25 tables
  and 250 waves; 0 btf, 0 fwimp.
- The `country.py` digest re-pin alone (`bdc5d4a80` -> `e7fc31659`): 0 / 0 / 0
  / 0 (`_nigeria_w5_nonfood_answer` is under `_serve_with_proven_empty_visits`,
  an excluded callable).
- Positive control (a comment appended to Albania's tier-A file at head):
  Albania 11 tables and 66 waves, nothing else.
- Arm licences: each arm's build SHA vs head, read for the countries the
  census takes from that arm: `aae636950` (Tajikistan, South Africa,
  Guatemala), `203bd91c1` (Guyana), `5c08fd2b1` (GhanaSPS), `e5aec9175`
  (Malawi, Tanzania) and `f7704b042` (Panama, GhanaLSS, Benin, CIV, Burkina,
  Uganda, Nigeria) all move 0 hashes of those countries; `f7704b042` -> head
  moves Ethiopia only (25 tables, 125 waves), which `h3` rebuilt.

### Tests
- `tests/test_gh2161_census_code_values.py`: the shipped #2161 decisions equal a
  manifest of (country, file, variable, {code: held count}); each is tier B,
  missing, cites the ruling; none cites an Age row of the queue (the no-age
  test); a synthetic decode per country (config tier); held-file counts per
  country (`requires_s3`).  The no-age test is a proxy: it checks that no #2161
  decision cites an Age row of the queue.  The direct evidence that no age is
  decoded is measured: `household_roster` (and `household_characteristics`) is
  frame-equal base vs head in all 19 edited countries that have one (Panama
  has none), and the 30 Age rows of the queue all remain in the head census.
- Lane files at `af5d288b3` (`mcd-t3`): 171 passed.  Every test file naming a decoded
  variable, plus the non-food and Tanzania food totals (`mcd-t4`, 81 files):
  2,051 passed, 23 failed, all records the decodes move; re-pinned in
  `902db779d` (`mcd-t5`: 338 passed in those 11 files).
- Every test file whose name names an edited country, EHCVM, assets, community
  prices, non-food or missing codes, with the t4 list and the Uganda baseline
  tests (`mcd-t6`, 546 files, at `68d4ef2f0`): 12,050 passed, 24 skipped, 5
  failed, all in `test_niger_ecvma_food.py` and all the ms13q03a record of §6
  item 12 (#1997's known-unit 999); re-pinned in `94c40faa4` (`mcd-t7`, cold:
  42 passed).
- The merge of this branch (`94c40faa4`) with development `8034b77db`, built as
  an unpublished commit in the step's own clone (tree `3d5f3f2c0`), cold
  private root: the 41 test files development added or changed since the base,
  the issue test files and every test file this branch edits (`mcd-mrg2`, 58
  files): 1,681 passed, 4 skipped, 0 failed.
- Every other test file (`mcd-t8`, the 350 files not in t6, at `90cc5989f`,
  warm root): 13,823 passed, 946 skipped, 9 xfailed, 1 xpassed, 3 failed, all
  data pins the decodes move: Niger 2021-22 survey-kg screen rows judged
  (9,020 -> 9,019), GhanaSPS `food_quantities` kilograms and `unit` rung
  (1,438,671.82 -> 1,438,581.19; 281,085 -> 281,084), Panama 2008
  `food_prices` `kgprice` / `unitvalue` rows (483,661 -> 483,660).  Re-pinned
  in `f425c6609` (`mcd-t9`, those three files: 60 passed; on the merge with
  development `8034b77db`, `mcd-mrg3`: 60 passed).  With t6 this
  covers every `tests/test_*.py` (889 files).
- Mutants (`out/mcd-mut1/mutants.txt`): for each of the 20 countries, dropping
  its first #2161 decision fails the manifest test AND that country's synthetic
  decode; #2059 (code shifted by one), #2060 (`when:` removed) and #2062 (code
  shifted) each fail their issue's tests; a #2161 locator rewritten to cite an
  Age rank fails the no-age test.  Every control run passed.
- After the two relays, new and changed tests:
  `tests/test_gh2161_disposition_refusal.py` (synthetic refusal and `attrs`
  counts; Benin's two marked records, read built and native);
  `tests/test_gh2161_ethiopia_work_dummies.py` (W1-W3 hours and W4-W5 screen,
  synthetic and served against the source's counts);
  `tests/test_gh2061_guatemala_asset_value.py` (the decision, the held file,
  cold and warm `Country` and `Feature` assets); the #2161 manifest (155
  decisions), CIV 2021-22 sale and harvest-total pins (the oracle reads s16d
  natively and refuses a pair with a 9,999 operand: 8,930), the Nigeria W5
  non-food digest, `tests/fixtures/uganda_baseline.json`.
- Focused runs: `mcd-q1` at `f7704b042` (405 tests: 7 failed, the Nigeria
  digest pin and the CIV pins, re-pinned in `e7fc31659` / `19967df99`); `mcd-q2`
  at `68e3cf905` (116 passed).
- Mutants for the relays (`out/mcd-mut2`, `out/mcd-mut3`), every control
  passing and every mutant failing the named tests: the refusal disabled
  (3 tests, the CIV served oracle among them); CIV's `coded_operand` wiring
  removed (CIV served oracle); Benin's wiring set to False (both Benin marking
  tests); the W1-W3 `mask` path restored (2 synthetic tests); the W4-W5
  screen read through `_yesno_bool` again (the W4-W5 synthetic test, and the
  served W4-W5 test, cold); Burkina `pm2` dropped (3 tests); Panama's and
  GhanaLSS's `g7price` decisions restored (manifest); Nigeria's `../Data/`
  path reverted for one source (3 source tests); `s8q4` dropped (manifest);
  Guatemala's code shifted to 999,998 (the #2061 decision test); `CEB07`
  dropped (manifest).
- Full suite at head `8012e0484` (every `tests/test_*.py`, 892 files, split in
  two, `-n` 9 and 6, `--dist=loadfile`, BLAS pinned, a warm root assembled
  from the head arms' roots): tA (539 files, `-n` 9): 18 failed, 12,025 passed, 24 skipped
  (1 h 21 min); tB (353 files, `-n` 6): 13 failed, 14,079 passed, 693 skipped,
  9 xfailed, 1 xpassed (1 h 20 min).  The 31 failures were three things:
  - 27 were one defect of this branch.  `5833b0f44` inserted the Benin
    decoded-operand assumption between another assumption's `basis:` and its
    `evidence:` line, so that line became a duplicate `evidence:` key and
    Benin's `derivations.yml` stopped loading (yaml `ConstructorError`).  Every
    test that loads the registry failed (`test_derivations`, `test_sampling`'s
    strata-registry checks, `test_ehcvm_7day`, Benin's wave, panel-id, strata
    and community-price tests, `test_gh1562_coping_build`,
    `test_gh1045_parse_datetime`, `test_malawi_sale_basis`).  Repaired in
    `8b9ee3507`.  The focused runs and mutants after `5833b0f44` did not load
    the registry, so they missed it.  The cold measurements did not see it:
    Benin's head frames were built at `f7704b042`, before the break, and the
    file is not a build input.
  - 1 was a data pin the decodes move: `test_reshaping_moved_no_money[Nigeria]`,
    2010Q3 total 124,489,779.07 -> 124,488,780.07, exactly the decoded `s8q4`
    999.  Re-pinned in `8a4e8f4f4`.
  - 3 were subprocess timeouts under load (`test_gh1480_uganda_invariance_coverage`
    xdist transport, 90 s; `test_gh1275_malawi_assets`
    `test_default_make_and_warm_public_assets`;
    `test_gh1062_uganda_sibling_writes` income make backend).
  The 15 files holding the 31 failures, rerun at `8b9ee3507` (`out/mcd-tC`, the
  same assembled root): 1,265 passed, 1 skipped, 0 failed.  The three timed-out
  tests run alone (`-p no:cacheprovider -rs`): 7 passed, none skipped.
  At `24d4f68f1` (after the CONTENTS move; `out/mcd-tE`, the same root, `-rs`):
  the lane's 7 test files, `test_derivations`, `test_gh1983_review_fixes`,
  `test_missing_codes` and 7 tests selected because they open a GhanaLSS or
  Senegal CONTENTS file or sweep every country's (cache-hash invalidation,
  catalog, `test_ehcvm_7day`, `test_ghanalss_12b`, metric decimal comma,
  Senegal paquet, notes): 724 passed, 0 skipped, 0 failed, so
  the `@requires_s3` served tests ran.  A strict duplicate-key load of the
  22 YAML files the branch changes: 0 duplicates (`missing_codes.py` reads
  decision files with `yaml.safe_load`, which would keep the last of two
  keys silently, so this is checked here rather than by the loader).
- At `d81bbf2a3` (after the Ethiopia and EthiopiaRHS CONTENTS edits of the
  second relay; `out/mcd-tF`, the same root, `-rs`): the 20 test files that
  open a CONTENTS file and name Ethiopia (`rg -l CONTENTS tests | xargs rg -l
  Ethiopia`) plus the six all-country sweepers of the `mcd-tE` run: 1,809
  passed, 4 xfailed, 80 skipped, 0 failed.  All 80 skips are in
  `test_sample` (Nepal has no microdata, waves without both weights, no
  refreshment sample identified, 8 "no raw sample parquet" in that root).

- Round 2 (review F1-F7, the CI fix and the asset ages).  New and changed
  tests: in `tests/test_gh2161_census_code_values.py` the manifest now
  carries each decision's `when:`; `test_niger_coms_p1_decodes_only_the_two_non_gram_cells`
  (synthetic, on the native read and on the value-label read the wave script
  makes second: the two non-gram cells and the 9,998s go to NA, the gram 999s
  stay); `test_niger_unit_keyed_when_would_be_refused` (the review's
  unit-keyed `when:` raises `MissingCodeConfigError` on the label read);
  `test_niger_999_readings_are_served` (no 999 decision is left on P2
  `cs07q04`, 2014-15 `cs07q05` or P1 `ms13q03a`); held files
  (`requires_s3`): `test_niger_held_999_cells_served_and_conditional` (the
  two `when:` cells decoded, every other 999 served) and
  `test_niger_community_prices_serve_999_grams` (served `community_prices`:
  999 rows by (t, u) are exactly 2011-12 `Gramme` 19 and 2014-15 `Gramme`
  8; no 9,998 or 9,997); `test_ages_are_decoded_only_by_the_asset_age_ruling`
  (an `Age`-rank locator appears only on the six asset-age decisions) and
  `test_nigeria_asset_age_is_not_decoded`; Burkina `pm3` = 99 in
  `tests/test_gh2059_burkina_emc_asset_amounts.py` (synthetic and held, 85
  cells); P1 `ms13q03a` served in `tests/test_niger_ecvma_food.py`; the count
  pin at 156; `tests/test_burkina_faso_2021_wave_writer.py` with a private
  ledger (`124512f18`).
- At `124512f18` plus the patch that became `eaf2b704f`
  (`out/mcd-r2t-run1`), the lane's files and the CI test (10 files:
  the four issue test files, `test_gh1983_review_fixes`,
  `test_niger_ecvma_food`, `test_missing_codes`,
  `test_burkina_faso_2021_wave_writer`, `test_community_prices_variety`,
  `test_gh1087_niger_second_entries`, `test_niger_cs07_rice_variety`):
  328 passed, 0 failed, 0 skipped (`-rs`), held-file tests included.  The
  loader counts 156 curated decisions in 20 countries.
- Mutants for round 2 (`out/mcd-mut4/mutants.txt`, at `eaf2b704f`), every
  control passing and every mutant failing the named tests: the grappe-203
  decision dropped (6 tests) or re-keyed to grappe 2 (5); the price-250
  decision's `when:` removed (5); P1 `ms13q03a` 999 restored (5, including
  the two `test_niger_ecvma_food` reconciliations); Serbia's `s28` dropped
  (5); Burkina `pm3`'s code shifted to 98 (5); Nigeria `s5q3` 99 decoded (2:
  the manifest and the Nigeria asset-age test).
- One defect of round 2, found by the merge runs below but not caused by the
  merge: `tests/test_gh2061_guatemala_asset_value.py::test_only_the_exact_maximum_is_listed`
  listed every decision of `ECV17E14.DTA` and decoded a frame holding only
  `p14a05`, so the new `p14a03` asset-age decision failed it.  The test
  carries no `requires_s3` mark, so it fails on the branch alone from
  `eaf2b704f` to `b143e16f0`, and CI on the pushed `b143e16f0` will report
  it.  The round-2 targeted run left that file out (it named the files of F1
  and the Burkina and Niger asset decisions, not Guatemala's): a file list
  built by grep is the kind of selection that misses such a test.  Fixed in
  `f55c05b95` (the test lists both decisions and decodes both columns).
- After the fix (`f55c05b95`, `out/mcd-r2x`, `scripts-mcd/r2x_step.sh`): every
  test file that reads `assets` and names one of the five round-2 countries,
  every one naming Serbia or Guatemala, every one reading Niger community
  prices or Niger food (`scripts-mcd/r2_extra2.txt`, 97 files), on a root
  seeded with the round-2 arm's caches of the five countries, `-n 6`: 4,913
  passed, 0 failed, 101 skipped, 9 xfailed (45 min).  The skips (`-rs`):
  Nepal has no microdata (16); `test_sample` cases with nothing to compare,
  or no raw sample parquet in a cold root; ten `test_gh866` cells not warm
  here; Uganda `food_acquired` and Mali / Tanzania `interview_date` not
  cached; two cases skipped by design (`basis=total`, the Nigeria
  uniqueness contract).  None is in a test of this branch's decisions.  The
  9 xfails are marked in `test_canonical_shape_via_cache_miss`,
  `test_gh1454_code_prefixed_units`, `test_purchase_gap_valuation` and
  `test_sample`.  The run rebuilt Niger at `f55c05b95` (the seeded caches
  were stale from `b143e16f0`'s evidence edit): all 20 Niger country
  parquets it rebuilt are frame-equal to the `eaf2b704f` arm's
  (`scripts-mcd/r2x_eq.py`, `r2x_eq.txt`), which confirms at the head the
  Niger counts measured at `eaf2b704f`.

### Merge-tree (`git merge-tree --write-tree <other> HEAD`, `scripts-mcd/mt_local.sh`, in a scratch bare clone from GitHub, `/local/job43405246/mcd-mt.git`)
Round 2: at `eaf2b704f` (`scripts-mcd/mt8.txt`, development `dd2ed12a0`:
48 clean, the same three conflicts as below) and at `b143e16f0`
(`scripts-mcd/mt9.txt`, `scripts-mcd/mt_local2.sh`, which also fetches every
open PR head from GitHub): GitHub development `98a72e59d` (PR #2235 merged
since `dd2ed12a0`), the fourteen PR heads fetched (#2267 `afeef9060`, #2262
`d359bd74c`, #2261 `8d40ea702`, #2260 `17fc3692f`, #2247 `3a0dbc2cd`, #2245
`dfcf0b048`, #2243 `e2eea5d07`, #2237 `6b8caa711`, #2235 `fd40ed6ab`,
#2233, #2227, #2225, #2213, #2165 `bdb6268e6`) and 45 of the 48 other
`sweep/*` branches: clean.  The three conflicts are the known ones:
`sweep/agw-nigeria-niger-20261221` (`bee6d4424`) in the count pin of
`tests/test_gh1983_review_fixes.py` only (that lane 36, this one 156), and
`sweep/followups-20261219` / `sweep/review-followups-20261219` in their
five files against development itself.  At `3d9e51a67` (`scripts-mcd/mt10.txt`;
`f55c05b95` adds the Guatemala test fix, `3d9e51a67` this ledger), against
development `98a72e59d` (unchanged), 14 PR heads (#2262 refetched, now
`e38379295`) and the 49 other sweep branches of the mirror: 61 of 64 clean,
and the same three conflicts in the same files.  The new PR #2268
(`1c0216013`, `sweep/framework-small-fu-20261222`, fetched from GitHub by
hand) is clean too, as its sweep branch.

Round 1: run at `8012e0484` (`scripts-mcd/mt3.txt`), `687f5b840` (`mt4`), `77151c9f0`
(`mt5`), `e03fba41c` (`mt6`) and `d81bbf2a3` (`mt7`, after the second relay);
the commits after `d81bbf2a3` touch only this ledger, a file no other branch
has.  GitHub development and the open PR heads are fetched from GitHub on each
run; the `sweep/*` branches (46 at `mt7`) from the origin mirror's
`refs/heads`; the branch tip fetched equals this worktree's HEAD.  At
`d81bbf2a3`:
- GitHub development `05f3ea86f` (fresh; `7b85e5e52` an hour earlier, `d84f5ee6d`
  at `mt6`): clean.  Its count pin is still `== 30`.
- PR #2235 (`c0f859afe`), #2233 (`137388b12`, merged into development),
  #2227 (`047ef6acf`, merged), #2225 (`f3f0f0f11`; `9216dd35f` at `mt6`),
  #2213 (`6e3ea2a68`): clean.  The merge with #2235 was also built in a step
  clone and measured (Ethiopia work dummies, §7).
- `sweep/agw-uganda-20261221` (`281fe4d21`): clean.
- `sweep/crop-kg-20261221` (`2c3105e3d`; `4c8b5c6b6` at `mt4`): conflicted at
  `687f5b840` in `GhanaLSS/_/CONTENTS.org` and `Senegal/_/CONTENTS.org`, where
  both branches appended an entry at the end of each file.  `77151c9f0` moved
  this branch's two entries above each file's last entry at base, text
  unchanged; clean since.  The EthiopiaRHS entry of `d81bbf2a3` is placed the
  same way.
- Every other `sweep/*` branch: clean, except three:
  - `sweep/followups-20261219` and `sweep/review-followups-20261219` conflict
    with development itself in the same five files (AGENTS.md, two metrology
    docs, `Uganda/_/CONTENTS.org`, `tests/test_metrology_reader.py`); against
    this branch's base `ca9424412` they conflict in the same five, with the
    same `Uganda/_/CONTENTS.org` hunk, so this branch adds no conflict there.
  - `sweep/agw-nigeria-niger-20261221` (`0a2c2d5c9` at `mt7`; `107c44110`,
    `2d42e020c` and `2fbf2c5fc` earlier; the same one line each time)
    conflicts in the shipped-decision count pin in
    `tests/test_gh1983_review_fixes.py`: that branch sets it to 34 (30 plus
    four Niger Section 1 decisions, GH #2187) and this one to 155.  Both bump
    the same literal.  By the coordinator's instruction (2026-12-21) this
    branch keeps 155 and the PR body says that whichever PR merges second sets
    the sum, 30 + that lane's additions + 125 (159 at today's 4); the
    coordinator applies it at merge.  The two branches' decisions do not
    overlap (different Niger files and variables; that branch's CIV edit is a
    comment and a corrected locator, no new decision), the other files both
    touch auto-merge, and this branch's #2161 manifest test selects only
    decisions that cite #2161, so that lane's decisions do not disturb it.

### Merged with GitHub development (step clones on the node; never published)
Round 2:
- `dd2ed12a0` (`out/mcd-r2t-merge`, `scripts-mcd/mg4_step.sh` /
  `mg3_step.sh`): `git merge` of development into `b143e16f0`, rc 0, local
  merge commit `ce1515131`; pin 156 and the loader counts 156.  135 test
  files (`scripts-mcd/mrg_list4.txt`: every test file development changed
  since the base, every test file this branch changes, the lane's files and
  `test_burkina_faso_2021_wave_writer`), `-n 6 --dist=loadfile -rs`, cold
  private root with the lane's L1: 4,373 passed, 1 failed, 6 skipped.  The
  failure is the round-2 defect above (`test_gh2061 ...
  test_only_the_exact_maximum_is_listed`).  The skips: `convertdate` not
  installed, two `basis=total` cases by design, two "interview_date not
  cached here", and GhanaLSS "no pinned totals" by design.  The Burkina
  writer test passed.
- `98a72e59d` (development after PR #2235 merged; `out/mcd-mg5-run1`,
  `scripts-mcd/mg5_step.sh`): merge rc 0, local merge commit `8f2ac24b2`, pin
  156.  42 files (`scripts-mcd/mrg_list5.txt`: development's 8 changed test
  files since `dd2ed12a0` (MonthsSpent, visit level and work-flag dtypes,
  Malawi H text, metrology provenance, Guinea-Bissau), every test file this
  branch changes, Malawi `plot_inputs` / `people_last7days` tests and
  `test_gh2076_working_age`): 978 passed, 1 failed (the same defect), 1
  skipped (GhanaLSS, by design).
- `f55c05b95` merged with `98a72e59d` (`out/mcd-mg5`, `scripts-mcd/mg6_step.sh`):
  the fixed test, `test_gh2161_census_code_values`,
  `test_gh2059_burkina_emc_asset_amounts`, `test_gh1983_review_fixes` and
  the Burkina writer test: merge rc 0, local merge commit `02ff66500`, pin
  156, loader 156; 101 passed, 0 failed, 0 skipped (`-rs`), held-file tests
  included.

Round 1:
- `7b85e5e52` (`out/mcd-mg`): `git merge` of development into `d81bbf2a3`,
  rc 0, local merge commit `21ef621d8`; the pin line reads 155.  Lane tests
  (`scripts-mcd/tM.txt`: the lane's 7 files, `test_gh1983_review_fixes`,
  `test_derivations`, `test_missing_codes`, the Uganda invariance and cache
  coverage tests, CIV 2021-22, Nigeria non-food sources and schema), `-rs`, on
  a copy of the `mcd-tC` warm root: 446 passed, 44 skipped, 0 failed.  43
  skips are `test_uganda_invariance` ("Parquet not built": that root holds no
  Uganda parquets for those entries), so the Uganda fixture is checked on its
  own cold build below; 1 is `test_nonfood_expenditures_schema` "no pinned
  totals for GhanaLSS", a skip by design.
- `05f3ea86f` (`out/mcd-mg2`; development moved during the run, PR #2239,
  plot_labor for Mali and Niger): merge rc 0, local merge commit `06a279374`,
  pin 155.  The same list plus development's new plot_labor tests
  (`test_plot_labor_keys_ehcvm`, `test_gh2009_mali_ehcvm_plot_labor`,
  `test_plot_labor_derivations`): 535 passed, 44 skipped (the same 43 Uganda
  and 1 GhanaLSS), 0 failed.
- Uganda on the merged tree (`out/mcd-mgug`): development `7b85e5e52`
  re-pins `var/household_roster` in `tests/fixtures/uganda_baseline.json`
  (U14, GH #2068) and this branch re-pins the three `food_acquired` entries,
  so the merged fixture holds both.  A cold Uganda build of the merge
  `21ef621d8` in a fresh private root (620 s), then
  `check_uganda_invariance.py --complete`: 53/53 entries, 265/265 field
  comparisons, PASSED; `test_uganda_invariance` on that root: 53 passed, 0
  skipped.  (#2239, the later development, touches no Uganda file.)

### Follow-up branch `sweep/missing-code-followup-20261222` (from development `eae55b123`)
After PR #2248 merged.  Review N1's text correction (`Nigeria/_/CONTENTS.org`,
§6 item 14, §7) and the seed `Purchased` issue draft (§8, open item N),
counted cold at `eae55b123` (step `mcd-fu1`, `scripts-mcd/fu_seed.py`,
`fu_seed2.py`); the open items restated as questions with recommendations
(§6); the tracker drafts reworded for the merge (§8).  No code change; no
build input changes (`CONTENTS.org` and this ledger are not hashed).
- Tests at `2f8433769` (`out/mcd-fu2`, `scripts-mcd/fu2_step.sh`): the 27
  test files that read a `CONTENTS.org` and name Nigeria, or glob the
  CONTENTS files, plus `test_gh1983_review_fixes`,
  `test_gh2161_census_code_values`, `test_nigeria_crop_markers` and
  `test_gh1118_nigeria_retained_units` (`scripts-mcd/fu_tests2.txt`):
  1,947 passed, 0 failed, 96 skipped (`test_sample` cases with nothing to
  compare, Nepal's absent microdata, uncached tables), 4 xfailed.
- Merge-tree at `2f8433769` (`scripts-mcd/mt_fu2.txt`): clean against
  development `b2b59c8f1` (PR #2261 merged since `eae55b123`); 54 refs
  clean; 6 conflicts (#2247, #2267, #2271, `sweep/followups-20261219`,
  `sweep/review-followups-20261219`, `sweep/framework-20261220`), each of
  which conflicts with development itself in the same or more files, none
  in a file this branch touches.  #2271 is the Nigeria/Niger lane's count
  pin, which now needs 162.

### Follow-up, 2026-12-22 and 23: C/K, D, J (b), development `1ab8d3a92`, the #2260 review notes

Commits after `017c448ee`: `3abb984c7` (merge `ff07199b9`), `9e28ba4d5`,
`c836814ae`, `6f68d76fc` (Niger C/K), `64903ca77` (Ethiopia hours), `008dd20c8`
(D), `dd37858dc` (J (b) draft), `6c669c0b7` (merge `1ab8d3a92`, which holds
#2260 and #2309), `c01e381ce` (#2260 review notes 2 and 3), `baed65e8a`
(merge-tree moves), `f3923b18a` (I served pin).

- **Decisions: 164**, counted with the loader at `6c669c0b7` + the notes patch
  (`out/mcd-notes2`).  Development `ff07199b9` pinned 162 and `1ab8d3a92` 164
  (+2 for #2214); this branch's net change is 0 (-2 -1 +6 +3 -6).  The one
  conflict of the merge was that pin.
- **C/K tests** (`out/mcd-ckt`, at `64903ca77`): 259 passed, no skips (census,
  review_fixes, test_missing_codes, the new `test_gh2161_ck_niger_served`,
  the Ethiopia work dummies, #2060, the two Niger native suites; held and served
  pins included).  Mutants: no `as03bq05` 98, 3 failed; no `ms07q04` 98, 3; the
  `as02cq05a` 998 decision without its `hid` key, 2; without the decision, 2;
  the Ethiopia hours-98 decisions put back, 3; on the served pins, no
  `as03bq05` 98 fails the cultivation pin and no `ms07q04` 98 the assets pin.
- **D tests** (`out/mcd-dt2`, `mcd-dt3`, at `64903ca77` + the D patch, n0092):
  the first run on n0228 (`mcd-dt`) failed because the two `contents:` lines
  nested single quotes in a single-quoted scalar (invalid YAML); fixed before
  the commit.  The second: 312 passed, 2 failed, both
  `test_the_entry_is_a_deletion`: `from lsms_library import derivations` binds
  the package's `derivations()` function, not the module, so
  `derivations.resolve_callable` raised `AttributeError`; imported from
  `lsms_library.derivations` instead, then
  49 passed (`test_derivations`, the new test; data-free).  Mutants: the refused
  pairs computed on native values give `['E2_1006012', 'E2_703007']` instead
  of the three (1 failed); the entry without `rows: 0`, 1 failed per country.
- **Notes 2 and 3 of the #2260 review** (`c01e381ce`; `out/mcd-notes2`):
  selecting #2161's decisions by "an `issue` locator begins `GH #2161`" gives
  113, the set the old any-locator rule gave before the Mali citation.  A
  first-`issue` rule was tried first and dropped Niger's P2 `ms13q03a` (a
  #1997 decision #2161 widened), so it was not used.  235 passed (census,
  review_fixes, #2214, #1235, test_missing_codes).  Mutant, the old rule with
  the citation in place: 1 failed (`test_the_shipped_decisions_are_the_manifest`).
- **I served pin** (`out/mcd-mut`, at `baed65e8a` + the test): 1 passed.
- **Mutants of the earlier rulings** (`out/mcd-mut`, `mcd-mutb`): A (Uganda
  `CEB07` decisions back) 4 failed; B (Nigeria `s8q4` back) 3 failed; I (the
  six asset-age decisions removed) 5 failed; I without its three `when:` lines
  6 failed, the served pin among them; E (2012-13 `nonfood_expenditures.py` on
  its pre-E path) 7 failed.
- **Hash probe** (config and sidecar reads only, `scripts-mcd/ck/hpf_step.sh`).
  `ff07199b9` -> `008dd20c8` (`out/mcd-hpf`): 148 of 560 tables, 742 of 2,333
  waves; Benin 23, Cote d'Ivoire 22, Ethiopia 25, Niger 25, Nigeria 24, Uganda
  29; btf 0 of 46, fwimp 0 of 38.  `1ab8d3a92` -> `c01e381ce` (`out/mcd-hpf2`):
  174 of 563 tables and 846 of 2,346 waves, the same six plus Mali 26 (the
  #2260 note edits are in `Mali/_/missing_codes.yml`); btf 0 of 47, fwimp 0 of
  38.  `baed65e8a` and `f3923b18a` touch no build input (`CONTENTS.org`, a
  `derivations.yml` sibling, a test).
- **Merge-tree** (`scripts-mcd/mt_fu.sh`, `mt_fu4.txt`, `mt_fu5.txt`).  At
  `c01e381ce` two conflicts were this branch's, both append-append at end of
  file: `sweep/infant-ages-20261223` (Niger `CONTENTS.org`) and
  `sweep/ehcvm-b-20261220` (Benin and Cote d'Ivoire `derivations.yml`; that
  branch has commits after its PR #2208 merged, and conflicts with development
  in 4 other files).  `baed65e8a` moves the Niger note before the item it
  supersedes and the D entries after the entries they qualify; `git merge-file`
  against each branch: no conflict.  At `baed65e8a`: clean against development
  `23ac02291` and 75 refs.  At `b02f30d67` (`mt_fu6.txt`, more PR heads
  fetched): clean against development `23ac02291` and 90 refs; 5 conflict.
  Four of them (`ehcvm-b-20261220`, `followups-20261219`,
  `review-followups-20261219`, `framework-20261220`) conflict with development
  in the same files and in no file only this branch touches.  The fifth,
  `sweep/uganda-u15-20261220`, is already in development `23ac02291`; it
  conflicts with this head only in files this branch does not touch
  (`Uganda/_/CONTENTS.org`, `transformations.py`), because the head holds
  `1ab8d3a92`, not `23ac02291`.  `b9f57030b` (Mali text) and this ledger
  change nothing merge-tree sees.
- **Cold, base development `1ab8d3a92` against head `c01e381ce`**
  (`scripts-mcd/pair.sh`, `out/mcd-pa2`, `out/mcd-pb2`; every table of each
  country built from L1 in a private root per arm, then `compare.py`;
  `baed65e8a` and `f3923b18a` change no build input):

  | country | tables equal | what moves | ruling |
  |---|---|---|---|
  | Benin | 23 of 23 | nothing served | D |
  | Cote d'Ivoire | 22 of 22 | nothing served | D |
  | Ethiopia | 24 of 25 | `people_last7days` (118,233 rows both sides): SB_hrs +3 cells, farm_hrs +2, wage_hrs +9, each NA -> 98, and the work dummy on each NA -> True | C/K |
  | Mali | 26 of 26 | nothing served | #2260 review notes (evidence text) |
  | Niger | 21 of 25 | `cultivation_records` (768 rows) 1 `as03bq05` 98 -> NA; `plot_inputs` 97,346 -> 97,345 (household 15312's 998 carts); `assets` 1 `Age` 98 -> NA; `community_prices` (130,457 rows) 1 Quantity 999 -> NA | C/K, J (a) |
  | Nigeria | 21 of 24 | `assets` (432,659 rows) `Age` 21 -> NA (98 11, 99 10) and 6 to another unit's age; `nonfood_expenditures` +1 row (260004, Water, 999), every common row equal; `plot_inputs` 96,620 -> 92,839 and `Purchased` changed on 24,277 rows | I, B and E, N |
  | Uganda | 26 of 29 | `food_acquired` (356,836 rows) 2 Expenditures NA -> 999; `food_expenditures` 247,728 -> 247,730, `food_prices` 348,619 -> 348,621 | A |

  `check_uganda_invariance --complete` on the head's Uganda cold root: 65 of
  65 entries, 325 of 325 comparisons, PASSED.  D's attrs (`rows: 0` in
  `attrs['derivations']`, the wave parquet's refused count 3) are checked by
  `test_served_table_names_the_deletion`, which passed in the wide run.
- **Wide tests at `baed65e8a`** (`out/mcd-wide`, n0092, `-n 6
  --dist=loadfile`, two batches in their own roots; lists
  `scripts-mcd/wide_n.txt`, `wide_e.txt`): batch n (44 files: the follow-up
  round-2 list, the Nigeria and Uganda files, `test_uganda_invariance`,
  `test_gh866_*`, `test_build_transform_hash`, `test_867_*`, `test_a5_*`,
  `test_derivations`, `test_missing_codes`): 2,415 passed, 167 skipped, 4
  xfailed, 0 failed.  Batch e (30 files: the round-2 Ethiopia list, the C/K,
  D, #2214, #1235 files and the EHCVM wave suites): 783 passed, 1 skipped
  (Ethiopia `interview_date` not cached), 0 failed.
- **After the advisor's review** (`out/mcd-fin`, at `b9f57030b`, n0092):
  - `b9f57030b` rewords the Mali 999,999 text: `c01e381ce` had called
    999,999 FCFA for 10 kg of manure (100,000 FCFA/kg) and for 150 kg of urea
    (6,667) "merely high"; the weak cases are the NPK (1,429) and other-organic
    (909) lines.  Census, review_fixes and #2214 tests: 147 passed.
  - E: `assert_frame_equal` on the cold `nonfood_expenditures` frames
    (`out/mcd-pa2/frames`), head with the one B row (260004, 2010Q3, Water,
    999) dropped against base: equal (464,929 rows).
  - The 50 test files development added or changed between `ff07199b9` and
    `1ab8d3a92` that the wide lists did not hold (`scripts-mcd/dev_a.txt`, 26
    on the countries this branch moves, EHCVM and framework; `dev_b.txt`, 24
    on Burkina, Cambodia, Malawi and Tanzania), each batch in its own root:
    819 passed, 1 skipped (Tanzania 2020-21 crop_production not warm), root
    531 MB; 675 passed, root 3.1 GB.  None failed.
  - Development `23ac02291`'s two new test files
    (`test_gh1288_uganda_seven_plot_wave_sources`,
    `test_gh2126_uganda_unchanged_carry`) with the census and review_fixes,
    on a merge of `23ac02291` and `b9f57030b` made in the step clone only
    (`c659f995c`, never published): 158 passed.
  - Hash probe `c01e381ce` -> `b9f57030b`: Mali 26 of 563 tables and 104 of
    2,346 waves (the text edit), nothing else; btf 0 of 47, fwimp 0 of 38.  So
    `baed65e8a`, `f3923b18a` and `b02f30d67` move no hash, measured, and
    development -> head moves the same seven countries as at `c01e381ce`.
- **#2307** (not merged; roster ages read as text: Niger 2021-22 birth months,
  Niger 2011-12 `ms01q06a`, Cambodia, Timor-Leste).  **This branch pins no
  roster age.**  Its one Niger `Age` pin is the ASSET age (`assets`, 2011-12,
  `ms07q04`, maximum 60), which #2307 does not touch.  #2307 maps
  `ms01q06a`'s 98 and 99 to null.  **An observation for the coordinator, not
  checked:** `Niger/_/missing_codes_tier_a.yml` records `ms01q06a` as
  `{role: keep, labels: 3, codes: {98: unknown, 99: missing}}`, so 98 and 99
  are labelled nonresponse codes in that file, which is not the case the
  #2161 age ruling ("ages 97-99 stay served") was about.  Whether the served
  2011-12 roster carries any `Age` of 98 or 99 today, and so whether #2307
  changes a served age the ruling covers, was not measured here.  No pin of
  this branch moves either way.

### Follow-up, 2026-12-23: the seed-use ruling, development `48f00fa28`

Review 97cc294b of PR #2328 (at `b5dd306b0`) asked for one text change: the
Nigeria seed entry's "record no seed at all".  The maintainer then ruled that
the yes lines stay (§6, "Ruling of 2026-12-23").  Read first:
`Nigeria/_/CONTENTS.org` (each wave has a post-planting and a post-harvest
round; W1-W3 seed lines carry a seed-use question `s11eq3` and a purchase
screen `s11eq14`; W4/W5 `sect11f` is a plot-crop planting roster where tree
crops skip the planting quantity; the #1118 rule that a retained missing unit
is `Unknown` and an all-NA record stays hollow for `dropna(how='all')`; the
keep-first dedup before that drop).

- **Merge.**  GitHub development `48f00fa28` (fetched read-only into
  FETCH_HEAD; 68 commits; no file of this branch's) merged cleanly as
  `e225c1110`.  It touches no `missing_codes.yml`, so the loader count stays
  164.
- **Build** (`a14fc5d21`).  `seed_rows_for_wave(seed_used=...)` reads
  `s11eq3` (1 yes, 2 no; checked raw against decoded in all three files) into
  a private `_seed_used` column; `assemble_plot_inputs` counts that marker,
  and only it, as payload, so the line takes `u` = `Unknown` and passes the
  finalizer.  W1-W3 calls pass it; W4/W5 pass nothing.
- **Cold, base `e225c1110` against `a14fc5d21`** (`out/mcd-sd`, n0175, every
  Nigeria table, private roots and one L1, deleted): 23 of 24 tables equal;
  `plot_inputs` 92,839 -> 92,878, +39 rows, 0 lost, every common row equal.
  The 39 are seed rows, `u` = `Unknown`, every other payload NA (2010Q3 35,
  2012Q3 4), all among the 3,781 item N dropped (`out/mcd-pop/pop.txt`).
  **The review counted 37 (2012Q3: 2); the build's own constructor finds 4
  lines in 2012Q3** (households 30143 plot 3, 60026 plots 1 and 2, cassava;
  140048 plot 1, pawpaw).  29 of the 39 say the seed was left over
  (`s11eq4` = 1).  The two the review did not count are household 60026's
  plots 1 and 2: each records a leftover-seed unit code (`s11eq6b` 60 and
  40; the variable's value labels hold neither, and each occurs once in the
  file) and no quantity (`scripts-mcd/ck/seed_3739_probe.py`,
  `s11eq6b_probe.py`).  The review's test reads a unit code as an answer
  (`evidence/scripts/yes.py`).  The build's unit reader returns NA for a code
  the file does not label, so these two lines hold nothing the table reads.
  (Corrected after review eaaa6774: this bullet first said "the build reads
  a unit only beside its quantity", which is false -- 37 other seed rows,
  11 in 2010Q3 and 26 in 2012Q3, are served with a labelled unit and no
  quantity.)  In 2010Q3 the two sets agree (35).
- **Development's own Nigeria change**: none.  `c01e381ce` (Nigeria frames
  equal to `b5dd306b0`'s, no later Nigeria build input) against `e225c1110`:
  24 of 24 equal (`out/mcd-pop/cmp_dev.txt`).  So the only Nigeria
  difference from `b5dd306b0` is the 39 rows.
- **The PR's Nigeria effect against development `1ab8d3a92`**
  (`out/mcd-pop/cmp_pr.txt`): `plot_inputs` 96,620 -> 92,878, 3,742 rows lost
  (1,178 / 945 / 41 / 1,086 / 492), `Purchased` changed on 24,316 rows (74
  False -> True, 24,242 False -> NA); `assets` and `nonfood_expenditures` as
  before.
- **Population** (`scripts-mcd/ck/seed_pop_probe.py`, `seed_dup_probe.py`;
  raw lines rebuilt with the library's `seed_rows_for_wave`, matched to the
  served keys):

  | wave | `s11eq3` yes | yes not served | no | no served | blank | blank served |
  |---|---|---|---|---|---|---|
  | 2010-11 | 11,248 | 218: 3 crop gate (no crop code), 215 keep-first losers | 847 | 0 (845 record nothing, 2 lose keep-first) | 351 | 0 |
  | 2012-13 | 11,606 | 152 keep-first losers | 840 | 1 (`s11eq14` = 2) | 117 | 0 |
  | 2015-16 | 10,881 | 119 keep-first losers | 934 | 892 (`s11eq14` = 2; 7 more lose keep-first) | 25 | 18 |

  - No yes line is empty any more.  The keep-first losers (486) share the
    served line's `(t, i, plot_id, input, crop)` key, and the key holds the
    library's crop LABEL: 449 of them have a different crop code under that
    label (443 kinds of yam, codes 1120-1124 all `Yam--roots`; 5 pepper; 1
    maize) and 37 repeat the served code (review eaaa6774, which corrected
    "the same crop listed twice").  479 carry a quantity and 393 differ from
    the served line.  Pre-existing; filed as GH #2351.
  - **"`s11eq3` = no lines are not served" is not true in W3**: 892 2015Q3
    rows come from no lines that also answer `s11eq14` = 2 and are served
    `Purchased` False with nothing else (as under the old fill).  W1 serves
    none, W2 one.  CONTENTS states it as measured; no behaviour changed.
  - **W4/W5** ask no seed-use question at the plot-crop grain: `sect11f` is
    the planting roster (field crops always carry a planting quantity, 14,275
    / 10,114 lines) and `sect11e1` asks per household and crop with no plot.
    The dropped lines are the tree-crop lines, 1,088 / 492; of them 289 (W4,
    `s11fq7` > 0) and 152 (W5, `s11fq17` > 0) record trees planted this
    season, with `s11fq7a` / `s11fq18` answered on exactly those lines.  Not
    read by `plot_inputs`; reported, not built.  W5 also has 14 field lines
    that fail the crop gate.
- **Feature** (`out/mcd-sv/feature_pi.txt`, at `be1ce530b`):
  `Feature('plot_inputs')(['Nigeria'])` serves 92,878 rows, equal to
  `Country()` by wave; the 39 rows are there with `u` = `Unknown` in the
  index and the same keys.  `_finalize_result`, the collapse (none: the index
  is unique) and the concatenation keep them.
- **Hashes.**  `e225c1110` -> `a14fc5d21`: Nigeria only, 24 of 563 tables and
  240 of 2,346 waves; btf 0 of 47, fwimp 0 of 38 (`out/mcd-hp3`).
  Development `48f00fa28` -> `be1ce530b`, the whole PR: the same seven
  countries as before, 174 of 563 and 846 of 2,346 (Benin 23 / 23, Cote
  d'Ivoire 22 / 22, Ethiopia 25 / 125, Mali 26 / 104, Niger 25 / 100, Nigeria
  24 / 240, Uganda 29 / 232); btf 0 of 47, fwimp 0 of 38 (`out/mcd-hp4`).
- **Tests.**  Focused with data at `be1ce530b` (`out/mcd-sv`, 11 files:
  #2273, #1118, crop markers, #1047, #1120, #867, the refused-harvest test,
  the census and review_fixes, the asset-age pin, `test_missing_codes`): 369
  passed, 3 skipped, 1 failed -- my new test called its helper with
  `used=None` and the helper took `len(None)`; fixed in `a0a10f373`.
  At `a0a10f373` (`out/mcd-sv2`): the #2273, #1118, crop-marker and
  refused-harvest files with credentials hidden, 85 passed, 5 skipped; #2273
  with data, 7 passed.
- **Unit tier, credentials hidden** (`out/mcd-ut`, at `be1ce530b`, n0092;
  empty `HOME` and `XDG_CONFIG_HOME`, AWS, `LSMS_S3_CREDS` and
  `MICRODATA_API_KEY` unset, `LSMS_SKIP_AUTH=1`; the `requires_s3` gate read
  closed; `-n 12 --dist=loadfile --timeout=600`): 22,124 passed, 7,092
  skipped, 4 xfailed, 2 failed.  One is the helper bug above.  The other is
  `test_gh1288_zero_exit_freshness.py::test_literal_other_native_selected_script_yields_exact_15_25_and_preserves_live_other[Alpha]`:
  its `make` child aborted ("terminate called without an active exception",
  core dumped).  The file touches nothing of this branch's.  Rerun at
  `a0a10f373` with credentials hidden (`out/mcd-re1288`): the whole file
  132 passed, three times in a row, and once more under `-n 6
  --dist=loadfile` with `test_gh1590_wave_failure_manifest.py`: 193 passed.  Read as a flake; not reproduced.
- **Mutants** (`out/mcd-sv`, `out/mcd-sv2`, each against the four files
  above, data-free): the exception removed (`retained_payload` without
  `| seed_used`) fails `test_seed_used_keeps_a_line_with_nothing_else`, and
  with data also `test_served_seed_purchase_counts`; `eq(1)` -> `notna()`
  (a no or blank answer kept too) fails the first; the exception always on
  fails it as well; the W2 call without `seed_used` fails
  `test_plot_inputs_reads_the_screen_in_w1_to_w3_only`.
- **Final merge and checks, at `2d560043b`** (development `ae2415eb1` merged
  at `500c59ee0`, clean; it adds Nigeria and Uganda `comparable_sets.yml`,
  Mali `market_prices` and the CI split):
  - Cold, development `ae2415eb1` against `2d560043b` (`out/mcd-png`,
    `out/mcd-pug`, n0175, private roots deleted): Nigeria 21 of 24 tables
    equal -- `assets` 21 `Age` cells to NA and 6 to another unit's age,
    `nonfood_expenditures` +1 row (+999), `plot_inputs` 96,620 -> 92,878
    (3,742 lost, 0 added) and 24,316 `Purchased`; Uganda 26 of 29 --
    `food_acquired` 2 Expenditures, `food_expenditures` and `food_prices` +2
    rows each (+1,998).  The same as against `1ab8d3a92`.
  - Nigeria frames at `2d560043b` against those at `a14fc5d21`: 24 of 24
    equal (`out/mcd-cx`).  So development's `48f00fa28` -> `ae2415eb1`
    changes no Nigeria frame either.
  - `check_uganda_invariance --complete` on the head's cold Uganda root: 65 of
    65 entries, 325 of 325 comparisons, PASSED.
  - Hashes, development `ae2415eb1` -> `2d560043b` (`out/mcd-hp5`): 175 of
    564 tables, 850 of 2,350 waves, the same seven countries (Mali 27 / 108,
    its new `market_prices` included); btf 0 of 48, fwimp 0 of 38.
  - With data, cold (`out/mcd-dt`, n0175, `-n 6 --dist=loadfile`, root 4.5
    GB, deleted): the 19 test files development added or changed in
    `1ab8d3a92..ae2415eb1`, 633 passed, 1 skipped; this branch's 14 Nigeria
    and #2161 files, 470 passed, 5 skipped; `test_feature_canonical_index -k
    plot_inputs`, 5 passed.
  - Unit tier, credentials hidden as above (`out/mcd-ut2`, n0092, `-n 10`):
    22,290 passed, 7,113 skipped, 4 xfailed, 0 failed.
  - The four new test files with data and `-rs` (`out/mcd-new4`, at
    `5109afb1a`, cold root, deleted): 18 passed, 0 skipped -- so no runtime
    skip for the CI-split manifest to declare.
  - The mutants were run at `a0a10f373`; the merge touches neither
    `nigeria.py`, `plot_inputs.py` nor the test files they ran against.
    None of them fails `test_without_the_question_a_line_with_nothing_else_stays_hollow`,
    which is checked only by its own pass.
- **Merge-tree at `0b98e5bb7`** (`scripts-mcd/mt_fu10.txt`): clean against
  development `ae2415eb1` and 111 refs, among them #2331, #2333, the
  infant-ages, food-away and build-keys (`aa4dc7f36`) branches.  Five sweep
  branches conflict only where development itself conflicts with them
  (`ehcvm-b-20261220`, `followups-20261219`, `framework-20261220`,
  `review-followups-20261219`, `merge-queue-20261221`).  **One conflict is
  this branch's own: `sweep/nigeria-nonfood-recall-20261223` (`f512b167d`),
  in `lsms_library/country.py`'s `leaves` tuple** -- the sha256 of each
  Nigeria wave's `_/nonfood_expenditures.py`, pinned in
  `Country`'s structural-empty check for `nonfood_expenditures`.  Both
  branches edit those four scripts (this one for E's `../Data/` reads, that
  one for the recall periods); the scripts themselves merge without
  conflict, so the four pinned digests are wrong on both sides after either
  lands, and a textual conflict there is the honest outcome.  It cannot be
  removed from this side.  Whichever lands second sets the four leaves to
  the merged scripts' digests:

  ```sh
  for w in 2010-11 2012-13 2015-16 2018-19; do
    sha256sum lsms_library/countries/Nigeria/$w/_/nonfood_expenditures.py; done
  ```

  (On the two current tips the merged scripts give 2010-11 `89f6c9e6…`,
  2012-13 `55a36949…`, 2015-16 `9a4d12d0…`, 2018-19 `9c8728e3…`; the
  compiler digest is that branch's alone and merges cleanly.)  Then run
  `tests/test_gh1288_nigeria_nonfood_structural_empty.py`,
  `tests/test_gh2326_nigeria_nonfood_recall.py` and a cold Nigeria
  `nonfood_expenditures` on the merge: the merged scripts have not been run.
- **Coordinator notes, 2026-12-23.**
  - `tests/fixtures/uganda_baseline.json` is also re-pinned by #2331 and the
    infant-ages branch; whichever lands second re-pins on the merge.  **This
    branch's entries are the three food ones** (ruling A, `3a72d827a`),
    `content_hash` only, shapes unchanged:
    `2018-19/_/food_acquired.parquet` (53,719 x 3) `2e2de2e5…d826d`,
    `2019-20/_/food_acquired.parquet` (48,978 x 3) `dbc65f26…59598`,
    `var/food_acquired.parquet` (356,836 x 3) `9dd74905…2879f`.  To redo
    them on a merge, from the merged tree on a compute node, with `R` a
    private empty root (the first line builds every Uganda table into `R`;
    any such build will do, the script is this lane's scratch copy):

    ```sh
    LSMS_DATA_DIR=$R PYTHONPATH=. LSMS_COUNTRIES_ROOT=$PWD/lsms_library/countries \
      python /global/scratch/users/ligon/tmp/sue-compute/scripts-mcd/build_country.py cold Uganda $R/../meas
    PYTHONPATH=. python scripts/check_uganda_invariance.py --data-root $R --complete --report /tmp/ug.json  # names each mismatch
    PYTHONPATH=. python tests/generate_baseline.py lsms_library/countries/Uganda $R/Uganda               # rewrites the whole manifest
    git diff tests/fixtures/uganda_baseline.json
    PYTHONPATH=. python scripts/check_uganda_invariance.py --data-root $R --complete                     # must pass
    ```

    `generate_baseline.py` rewrites every entry and drops the one
    `content_hash_variants` list (`var/nutrition.parquet`, the two OpenBLAS
    fingerprints); put that list back, and keep only the entries the merged
    branches move.
  - Development has since moved to `76b3596aa` (#2319, #2321; it adds
    Nigeria `comparable_sets.yml` and a Nigeria `CONTENTS.org` entry); it
    merges cleanly with `be1ce530b` and is not merged here.
  - CI split (#2317): merged in development `ae2415eb1`, which this branch
    merged at `500c59ee0` (coordinator, 2026-12-23: use `ae2415eb1` or
    later).  This branch adds four test files against development:
    `tests/test_gh2161_ck_niger_served.py`,
    `tests/test_gh2161_harvest_refused_deletion.py`,
    `tests/test_gh2161_nigeria_asset_age_served.py` and
    `tests/test_gh2273_nigeria_seed_purchased.py`.  None calls `pytest.skip`
    or `importorskip` while running; each data test carries the
    `requires_s3` mark (a `skipif`, settled before any test runs, which the
    shard plugin only counts) and builds its own tables through the API.  So
    none needs an entry under "skips" or "builds" in
    `.github/pr_data_shards.json`, and none has one.

### Final checks, 2026-12-23: review eaaa6774, development `fcdb1c114`

Review eaaa6774 confirmed the code and every served row and asked for text
corrections, all made: why 39 rows are kept, not 37 (finding 1: codes 60 and
40 have no label in the file, so the unit reads NA), in `CONTENTS.org`, the
comment above `KEPT` and the PR body; why the 486 lines are lost (finding 2:
449 carry another crop code under one library label, 443 of them kinds of
yam, and 37 repeat a code; GH #2351), in `CONTENTS.org` and the PR body;
"recorded no amount" softened for the one key where a second yam line does
record one (finding 4); and the invented empty fertilizer row in a test of
the assembler (finding 5,
`test_the_seed_marker_rescues_no_empty_row_of_another_input`).  Finding 3,
the `seed_kg` docstring in `transformations.py`, moves to #2351 with its hash
effect measured there.  The maintainer's ruling on the 892 2015Q3 rows is in
§6 and `CONTENTS.org`.  GitHub development `fcdb1c114` (the #2300 fix, #2331)
was then merged, and that merge is the tested tree.

- **Hashes** (`out/mcd-hpa`, `out/mcd-hpb`).  The text corrections (`8df6690b9`), against
  `2d560043b`: 0 of 564 tables, 0 of 2,350 waves,
  btf 0 of 48, fwimp 0 of 38.  Development `fcdb1c114` -> `c4b83391a`: 178
  of 567 tables and 871 of 2,371 waves, all in the same seven countries
  (Benin 23 / 23, Cote d'Ivoire 22 / 22, Ethiopia 26 / 130, Mali 27 / 108,
  Niger 25 / 100, Nigeria 24 / 240, Uganda 31 / 248); btf 0 of 50, fwimp 0
  of 38.
- **No served value moves** against `4b115122a`, the head reported
  before review eaaa6774.  Cold Nigeria at `c4b83391a` (`out/mcd-hb`, n0128) against the
  Nigeria frames saved after `500c59ee0` (`out/mcd-png`; no hash
  moved between that head and the reported one): 24 of 24 tables equal.
  Cold Uganda against `out/mcd-pug`'s frames: 28 of 31 equal; the other three
  are #2331's: `household_geovariables` and `household_rainfall` are new, and
  `cluster_features` keeps its 4,964 rows with `Derivation` set on 251 2005-06
  rows (NA -> `Uganda::cluster_features::point-from-2009-10`).
  `check_uganda_invariance --complete` on that root: 67 of 67 entries, 335 of
  335 comparisons, PASSED, so the merged fixture holds both #2331's two new
  entries and this change's three food entries.
- **Seed tests with data** (`out/mcd-seedd`, cold private root, `-n 8
  --dist=loadfile`; #2273, #1118, crop markers, #1047, #1120, the four #2161
  files, #1983 review fixes, missing codes): 341 passed, 0 skipped.
- **Finding 5's test** (`out/mcd-mut5`, n0022, cold private root):
  `tests/test_gh2273_nigeria_seed_purchased.py` as committed, 8 passed; with
  `assemble_plot_inputs`'s marker fill turned from `fillna(False)` to
  `fillna(True)` (a missing marker read as yes), 1 failed, 7 passed, the one
  failure being the new
  `test_the_seed_marker_rescues_no_empty_row_of_another_input`.
- **Docs check** (`make docs-check`'s two commands, `LSMS_SKIP_AUTH=1`,
  `out/mcd-docs2`): 7 passed; `mkdocs build --strict` exit 0.  The venv image
  has no docs group, so mkdocs 1.6.1 with `mkdocs-material` and `mkdocstrings`
  went into a throwaway venv layered on it, deleted with the step.
- **Unit tier, credentials hidden** (`out/mcd-ut3`, n0206, `-n 16
  --dist=loadfile`): 22,497 passed, 7,164 skipped, 4 xfailed, none failed.
- **Merge-tree** at `c4b83391a`, re-run against GitHub development `74a1a3f92`
  (`scripts-mcd/mt_fu14.txt`): clean against development and 133 other refs,
  among them PR #2328's GitHub head `b5dd306b0`, #2331, #2333,
  `sweep/build-keys-20261223` and `sweep/nigeria-demand-labels-20261223`.  Eight
  conflict (#2324, `ehcvm-b-20261220`, `followups-20261219`,
  `framework-20261220`, `household-geovariables-design-20261222`,
  `merge-queue-20261221`, `review-followups-20261219`,
  `uganda-rainfall-20261223`), each in exactly the files where it conflicts
  with development `fcdb1c114` and `74a1a3f92` (measured per ref).  This
  change's own conflict is still `sweep/nigeria-nonfood-recall-20261223`
  (`3faf5e810`), in `country.py`'s four pinned digests only; the recipe above
  stands.  (The first run, `mt_fu12.txt`, against `4c6257649`: 121 refs clean,
  the same own conflict.)

## §8 Drafts (not posted)

### PR body (PR #2328, branch `sweep/missing-code-followup-20261222`; corrected 2026-12-23 after reviews 97cc294b and eaaa6774)

Title: Missing-code follow-up: #2161's open items (A, B, I, N, D, E, J, C/K), served as ruled on 2026-12-22 and 23

Addresses #2161 and #2273.  The base is `development`; nothing here closes an
issue on merge.  Follows PR #2248 (merged), whose review (N1) and open items
the maintainer ruled on 2026-12-22.  Lane ledger:
`.coder/ledger/sweep-missing-code-decisions-20261221.md` (§6 the rulings and
the questions they answer, §7 the measurements, §8 this text and the J (b)
issue draft).

The shipped curated decisions stay at 164: this branch's changes net to zero
(-2 Uganda, -1 Nigeria, +6 Nigeria, +3 Niger, -6 Ethiopia), and development
added 2 for #2214.  Counted with the loader.

**N1 (text).**  `Nigeria/_/CONTENTS.org`: of the 10 `plot_inputs` rows whose
purchased quantity was 999, 9 serve `Purchased` NA, and one seed row
(household 220066, 2012Q3) served False through the older seed fill.  Item N
below removes that fill.

**A. Uganda `CEB07` = 999 served as recorded** (2018-19 and 2019-20, Eggs,
333 shillings a unit, inside the item's 350-500 range): the two decisions are
removed.  `food_acquired` keeps 356,836 rows, with 2 Expenditures back at 999.
`food_expenditures` gains 2 rows (+1,998 UGX) and `food_prices` 2 rows.
`tests/fixtures/uganda_baseline.json`'s food entries move back, and
`check_uganda_invariance --complete` passes on the head's cold root (65 of 65
entries, 325 of 325 comparisons).

**B. Nigeria 2010-11 `s8q4` = 999 served as recorded** (household 260004,
Water): `nonfood_expenditures` 2010Q3 gains the row (+999 naira).

**I. Nigeria asset ages.**  In the three wave 1-3 asset files `s5q3` = 99 is
decoded, and 98 only where the owner code `s5q2` is also 98 (6 decisions,
3 of them with a `when:`).  `assets` keeps 432,659 rows; `Age` goes to NA on
21 cells and takes another unit's age on 6 (the W1/W2 roster is per unit and
the collapse keeps the most complete unit's row).  Served `Age` = 97/98/99:
2010Q3 1/10/3 -> 1/8/0, 2012Q3 0/15/3 -> 0/3/0, 2015Q3 0/2/6 -> 0/1/0, pinned
in `tests/test_gh2161_nigeria_asset_age_served.py`.

**N (#2273). Nigeria seed `Purchased` reads the purchase screen** (`s11eq14`)
instead of filling False where the purchased quantity is missing.  False ->
True on 74 rows, False -> NA on 24,242.  **3,742 seed rows leave
`plot_inputs`** (2010Q3 1,178, 2012Q3 945, 2015Q3 41, 2018Q3 1,086, 2023Q3
492): their only value was the fabricated False, so they are empty and
`dropna(how='all')` removes them.  The maintainer accepted the drop.  In
W1-W3 they are lines whose seed-use question `s11eq3` answers no or is blank
and that record nothing else; in W4/W5, tree-crop lines, which the planting
roster asks no quantity.  Of those, 289 (W4) and 152 (W5) record trees
planted this season in columns `plot_inputs` does not read; reported, not
built.

**The 2026-12-23 ruling: a seed line whose `s11eq3` says yes stays.**  39
W1-W3 lines (2010Q3 35, 2012Q3 4; review 97cc294b counted 37, with 2 in
2012Q3) say seed was used and record no quantity, unit or purchase answer.
They are served as "seed used, amount unknown": `u` = `Unknown`, everything
else NA (`Purchased` NA unless `s11eq14` answers).  The two the review did not
count are household 60026's plots 1 and 2 (2012Q3, cassava): each holds a
leftover-seed unit code, `s11eq6b` 60 and 40, which the variable's value
labels do not hold, and no quantity.  The review read the code as an answer;
the build's unit reader returns NA for a code the file does not label, so the
line holds nothing the table reads.  (A labelled unit with no quantity is
served: 37 such seed rows.)  So these two are outside the ruling's literal "no
quantity, unit or purchase answer"; 60 and 40 may be quantities keyed into the
unit column (a possibility, not a finding).  One of the 39 is not "no amount"
for its plot: on one 2010Q3 yam plot a second yam line, with another crop code,
records a purchase and 14 units of seed, and the keep-first step drops it.  `seed_rows_for_wave`
carries `s11eq3` in a private marker that `assemble_plot_inputs` counts as
payload, and nothing else rescues an empty line.  The canonical consumer rule
counts 39 more unknown-unit rows.  `Feature('plot_inputs')` serves them too.
Ruled 2026-12-23 (maintainer): the 892 2015Q3 rows from lines that answer no
to `s11eq3` and no to `s11eq14` stay served as they are (`Purchased` False).
Not built here: 486 yes lines lose the existing keep-first step, which keys on
the library's crop label; 449 of them have another crop code under that label
(443 kinds of yam, codes 1120-1124 all `Yam--roots`) and 37 repeat the served
code.  Filed as GH #2351.  Nigeria `CONTENTS.org` records both.

**D. Refused harvest totals registered as a deletion** (Benin, Cote
d'Ivoire): `<C>::crop_production::harvest-from-dispositions-refused`,
`rows: 0`.  `ll.derivations()` and `crop_production().attrs['derivations']`
list it at 0 rows, and `derivation_inputs` returns the refused pairs' s16d
records as recorded: Cote d'Ivoire 2021-22 E2_439011 (maize), E2_996003
(yam), E2_996008 (crop 55); Benin none.  The pairs are computed on decoded
values, because `derivation_inputs` reads natively; read as stored, the set
would be the two 9999-only crops instead (a mutant shows it).  `ehcvm.py` is
not edited.  No served value moves.

**E. Nigeria 2012-13, 2015-16 and 2018-19 `nonfood_expenditures.py` read their
sources through `../Data/`**, so the decisions reach them.  Cold,
`nonfood_expenditures` is frame-equal to development once B's row is dropped
(`assert_frame_equal` on the cold frames).

**J. Niger 2011-12 community prices.**  (a) Grappe 2's petrol 999 is decoded,
with its firewood, by one decision keyed on `grappe` = 2.  2011-12 serves 18
gram readings of 999, not 19.  (b) Grappe 203's sugar and about 20 other
Kilogramme readings near 1,000 at one-kilogram prices are served as recorded;
the unit repair is drafted as its own issue (ledger §8), not filed.

**C/K. Values re-checked against peers and the questionnaire.**  Niger
2011-12: `as03bq05` = 98 decoded as missing (household 6201's sub-parcel
number; `cultivation_records` keeps 768 rows, maximum 31); `as02cq05a` = 998
decoded as `unknown` for household 15312 only (998 donkey carts; the line
leaves `plot_inputs`, 2011-12 maximum 900); `ms07q04` = 98 decoded as
`unknown` (a bed's age; `assets` maximum 60).  These are the first shipped
decisions meaning `unknown`.  Ethiopia: the six hours-98 decisions are
withdrawn, so 98 hours are served in every hours field (14 cells) and the
work dummies on those cells go from NA to True; 99 stays decoded.

**Review notes 2 and 3 of PR #2260 (Mali).**  The census test counts a
decision as #2161's when an `issue` locator begins "GH #2161", so Mali's
`s2dq09c` 999,998 entry (a #2214 decision) now cites #2161's ruling.  Its
999,999 evidence rests on the value recurring on 66 lines, not on an implied
price.  Evidence text only.

**Measured cold** (base development `1ab8d3a92`, head `c01e381ce`, and for
Nigeria head `a14fc5d21`; every table of each country, private roots,
deleted):

| country | tables equal | what moves |
|---|---|---|
| Benin | 23 of 23 | nothing served (D) |
| Cote d'Ivoire | 22 of 22 | nothing served (D) |
| Ethiopia | 24 of 25 | `people_last7days`: 14 hours cells NA -> 98, their work dummies NA -> True (C/K) |
| Mali | 26 of 26 | nothing served (the #2260 review notes) |
| Niger | 21 of 25 | `cultivation_records` 1 cell, `plot_inputs` 1 row, `assets` 1 cell (C/K); `community_prices` 1 cell (J (a)) |
| Nigeria | 21 of 24 | `assets` 27 `Age` cells (I); `nonfood_expenditures` +1 row (B; otherwise equal, E); `plot_inputs` -3,742 rows and 24,316 `Purchased` (N and the 2026-12-23 ruling) |
| Uganda | 26 of 29 | `food_acquired` 2 cells, `food_expenditures` and `food_prices` +2 rows (A) |

Development `48f00fa28`, `ae2415eb1` and `fcdb1c114` change no Nigeria frame
(cold, 24 of 24 equal each time), so against review 97cc294b's `b5dd306b0` the
only served change is the 39 rows (cold, `e225c1110` against `a14fc5d21`: 23
of 24 tables equal, `plot_inputs` +39, nothing else), and review eaaa6774's
corrections (`8df6690b9`) move no served value (cold Nigeria at `c4b83391a`
24 of 24 equal; 0 hashes).  At the final merge, on development `fcdb1c114`,
cold Uganda differs from the table above only in #2331's own tables
(`household_geovariables` and `household_rainfall` new, `cluster_features`
`Derivation` set on 251 2005-06 rows), and `check_uganda_invariance
--complete` passes on the head's cold root (67 of 67 entries).

**Cache.**  Every table of the seven countries re-warms, against `fcdb1c114`:
178 of 567 L2-country hashes and 871 of 2,371 wave hashes (Benin 23, Cote
d'Ivoire 22, Ethiopia 26, Mali 27, Niger 25, Nigeria 24, Uganda 31);
`build_transforms_fingerprint` 0 of 50 and `framework_imports_fingerprint` 0
of 38.  No other country moves.

**Tests.**  At the final merge (`c4b83391a`), with data, on a cold private
root: the 11 seed, #1118, crop marker, unit-code, #2161 and missing-code
files, 341 passed, 0 skipped (#2273's `test_served_seed_purchase_counts` pins
the 39 rows and every served `Purchased` count;
`test_the_seed_marker_rescues_no_empty_row_of_another_input` covers an empty
non-seed row beside a marked seed line).  The unit tier with credentials
hidden (`LSMS_SKIP_AUTH=1`, `-n 16 --dist=loadfile`): 22,497 passed, 7,164
skipped, 4 xfailed, none failed.  `make docs-check`'s commands: 7 passed,
`mkdocs build --strict` clean.  After the `ae2415eb1` merge (`2d560043b`): the
19 test files development had added or changed since `1ab8d3a92`, 633 passed,
1 skipped; 14 Nigeria and #2161 files, 470 passed, 5 skipped;
`test_feature_canonical_index -k plot_inputs`, 5 passed.  (At `be1ce530b` the
unit tier had failed on a new test's helper, fixed in `a0a10f373`, and on one
`test_gh1288_zero_exit_freshness` case whose `make` child aborted; that file
then passed 132 of 132 three times and under xdist.)  Mutants of the
exception (removed, kept on any answer, always on, W2 call without it, a
missing marker read as yes) each fail a test.  Earlier: at `baed65e8a`, 74
test files in two batches on cold private roots: 2,415 passed, 167 skipped, 4
xfailed; 783 passed, 1 skipped.  At `b9f57030b`, the 50 test files
development changed since `ff07199b9`: 819 passed, 1 skipped; 675 passed.  On
a local merge with `23ac02291`, its two new test files with the census tests:
158 passed.  None failed.  One mutant per ruling fails: A 4 tests, B 3, I 5, I
without its `when:` 6 (the served pin among them), N 5/1/1, D 1 (pairs read
natively) and 1 per country (no `rows: 0`), E 7, J (a) 3, C/K 2-3 each, the
#2260 note 1.

**Merges.**  Development `fcdb1c114` (#2317, the CI split; #2331; the #2300
fix) is merged.  The four new test files skip only through the `requires_s3`
mark and build their own tables, so `.github/pr_data_shards.json` needs no
entry for them.  Clean against development `74a1a3f92` and 133 other refs,
among them #2331, #2333, `sweep/build-keys-20261223` and
`sweep/nigeria-demand-labels-20261223`.  Eight that conflict (#2324,
`ehcvm-b-20261220`, `followups-20261219`, `framework-20261220`,
`household-geovariables-design-20261222`, `merge-queue-20261221`,
`review-followups-20261219`, `uganda-rainfall-20261223`) conflict with
development in the same files.  **One conflict is this branch's own:
`sweep/nigeria-nonfood-recall-20261223`, in `country.py`'s pinned sha256 of
the four Nigeria wave `nonfood_expenditures.py` scripts.**  Both branches edit
those scripts (here E's `../Data/` reads), which merge without conflict, so
whichever lands second sets the four digests to the merged scripts'
`sha256sum` and runs the #1288 structural-empty and #2326 tests and a cold
Nigeria `nonfood_expenditures` (ledger §7).  #2307 (not merged) changes Niger
roster ages; this branch pins no roster age.
`tests/fixtures/uganda_baseline.json`: this branch moves the three
`food_acquired` entries (ruling A) and lands after #2331's re-pin; the merged
file passes the invariance check (67 of 67 entries).

The gitnexus MCP server did not connect (CONNECTION_CLOSED); `rg`, `git` and
`gh` (read-only) were used instead.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

### PR body (PR #2248, merged; kept for the record)

Title: Missing-value decisions: #2059, #2060, #2062, #2061, the non-age rows of #2161 and its asset ages

Implements #2059, #2060, #2062 and #2061.  The base is `development`, so
GitHub will not close them on merge (review F7): they are to be closed by
hand, with the comments drafted in the lane ledger (§8).
Addresses #2161 (the non-age rows and the asset ages; the person ages 97-99
stay open by ruling).

Implements the maintainer's rulings of 2026-12-21 (the four issue rulings and
the two relays on ledger §6, items 1-14) and of 2026-12-22 (the review of
this PR, F1-F7; the asset ages; EthiopiaRHS rank 78).  Most of it is tier-B
decisions in `countries/{C}/_/missing_codes.yml`, which the existing
machinery decodes at the read.  The shipped curated decisions go from 30 to
156, in 20 countries:
- #2059: Burkina Faso EMC 2014 `pm4` / `pm5` = 9,999,999.  Under the ruling
  that #2161 governs `pm2`, `pm2` = 999 is decoded too (40 cells); `pm3` = 99
  is decoded by the asset-age ruling (below).
- #2060: Niger ECVMA purchase and resale amounts at all nines, only in pairs
  (two symmetric `when:` decisions per wave).
- #2062: `s12q08` / `s12q09` = 9,999 in Benin 2021-22, Burkina Faso 2021-22 (both
  catalog entries) and Niger 2018-19.
- #2061: Guatemala `p14a05` = 999,999 (`assets.Value` 2000, 138 cells).
- #2161: every non-age row of the #1983 queue that traces to one source
  variable, plus the cells the rulings added, less the values item 10 serves
  as recorded; and the asset ages where 99 is a code.  The rows not decoded
  are #2161's residual, each with a reason (ledger §8, narrowed #2161 body).

**Niger community prices (review F1; item 10 applied 2026-12-22).**  A
reading of 999 g sits among its peers, as Panama's 999 g did, so it is
served.  Counts of each gram value 995-1003:

| source | 995 | 996 | 997 | 998 | 999 | 1000 | 1001 | 1002 | 1003 |
|---|---|---|---|---|---|---|---|---|---|
| 2011-12 P1, native | 39 | 11 | 11 | 20 | 8 | 413 | 48 | 55 | 45 |
| 2011-12 P2, native | 12 | 10 | 19 | 21 | 12 | 495 | 80 | 89 | 52 |
| 2011-12, served at base | 47 | 18 | 26 | 36 | 19 | 813 | 128 | 140 | 96 |
| 2014-15, native | 4 | 22 | 27 | 26 | 8 | 497 | 52 | 53 | 23 |
| 2014-15, served at base | 4 | 22 | 27 | 26 | 8 | 477 | 52 | 53 | 23 |

The neighbourhood test (distinct values within 1% of 999, not multiples of
10): 14-18 in each community-price field, 7 in P1 `ms13q03a`, at most 3 in
every other field this branch decodes at 999.  What stays decoded: 9,998 (P1
`cs07q04`, 2 cells) and 9,997 (2014-15 `cs07q05`, 1), next to the field's
own 9,999 code; and two P1 reading-1 cells that are not in grams, the Kg
sugar of grappe 203 (999 kg for 550 FCFA; grappe 202's gram line at the same
price reads 999 / 1,002 / 962) and the Unite firewood of grappe 2 (999 heaps
for 250 FCFA).  **One departure from the review's suggestion:** a `when:`
keyed on the unit `cs07q05` is refused by the loader's decode on the wave
script's second read, which converts value labels (`_when_hits` needs the
companion's code to be tier A; `Kilogramme` and `Unite` are not).  So each
of the two decisions is keyed on an unlabelled column that singles out its
cell: `grappe` = 203, and the price `cs07q03` = 250 (grappe 2 also holds a
gram 999, which is served).  A test pins the refusal.  P1 `ms13q03a` 999 g
(tourteaux, 300 FCFA) is in a continuum too (grappe 67 itself records 996 g
three times and 1,000 g twice; its price per gram, 0.300, sits beside peers
at 0.338) and is served; P2's 71 cells, 70 with the unit missing, stay
decoded.  Measured cold, base against `eaf2b704f` (`b143e16f0` changes only
the evidence wording of one Niger decision, which moves Niger's hashes and
no served value):
`community_prices` keeps every row (130,457) and moves 5 cells, all to NA
(9,998 x2, the two `when:` cells, 9,997 x1); the 27 gram 999s are served as
at base.  The P1 `Tourteaux d'arachide` row and its kilogram factor are back
at base, so `food_prices` and `food_quantities` move only by the one P2
`ms13q03a` cell that carries a unit (2011-12, Manioc in units, which leaves
both).

**Asset ages (ruled 2026-12-22, "Check each, decode if code").**  99 is
decoded, tier B, where it is a code: Burkina Faso 2014 `pm3` (85 cells, a
mass point: nothing from 86 to 98, and mobile phones and solar panels of 99
years), Niger `ms07q04` 2011-12 (25) and `MS07Q04` 2014-15 (6), Guatemala
2000 `p14a03` (12), Serbia 2007 `s28` (5; Serbia's first curated file) and
Malawi 2004-05 `m04a` (1, the isolated maximum alone).  No questionnaire
prints a code; each decision quotes its question.  Nigeria `s5q3` (ranks 68,
92, 93) stays served: 98 lies beside 99 and is the larger heap in two waves,
and in 2012Q3 28 of its 31 lines carry 98 in the owner question too, where
W1-W2 print "IF THE ITEM IS OWNED BY THE HOUSEHOLD IN COMMON, WRITE 98".  It
is an open question for the maintainer (ledger §6 I).  Measured cold, base
against `eaf2b704f`: `assets.Age` cells to NA, Burkina 82, Niger 10,
Guatemala 12, Serbia 5, Malawi 1; and rows that go because every column of the line is now a code: Burkina 3 (2014), Niger 21
(2011-12, all of household 24009's lines but two).  The asset ages move no
other table.

**EthiopiaRHS 1997 `Age_months` = 999 (rank 78)** is served as recorded, by
the maintainer's ruling of 2026-12-22.  That is what this branch built: no
decision is written.  It is an age, not a code: the source `age4` is in
years (83.25 for five adults recorded at about 80-81 in earlier rounds) and
the library multiplies it by 12.

Library and script changes, each with its own ruling:
- `lsms_library/ehcvm.py` (`harvest_totals`, `derive_hh_crop_harvest_total`):
  a pair whose disposition operand was decoded gets no harvest total, and
  `attrs['harvest_from_dispositions_refused']` counts the refusals.  Only a
  dispositions frame that carries the new `coded_operand` column is affected;
  Benin's `2021-22/_/mapping.py` and CIV's `2021-22/_/crop_production.py` set
  it.  The count reaches the wave parquet, not `Country(...).attrs`; it is
  stated in each `derivations.yml` assumption and CONTENTS.
- `Ethiopia/_/ethiopia.py` `_dummy`: a blank answer serves the work dummy NA.
  W1-W3 recode from hours (no per-activity gate); W4-W5 read the per-activity
  screen (`s4q05`, `s4q08`, `s4q12`) through `_yesno_bool_col`, so a blank
  screen answer is NA, not False (confirmed by the maintainer, 2026-12-21).
  The shared `_yesno_bool` is untouched.  The dummies are `boolean` (nullable)
  in every wave.
- `Nigeria/2010-11/_/nonfood_expenditures.py` reads its sources through
  `../Data/`, so the decisions reach them; `country.py` re-pins that script's
  digest in the W5 non-food proof (one line).
- Panama 999 g, GhanaLSS 2016-17 `g7price` 999s and Niger's 999 g
  community-price and P1 purchase readings read as real and are served as
  recorded (decisions removed; peers' ranges in CONTENTS).  GhanaLSS 1987-88
  `EARN` 7,777 and Ethiopia W1 `Weight` 97 stay decoded.  Uganda `CEB07` and
  Nigeria `s8q4` 999 are decoded by ruling although each reads as a real
  value against its peers (ledger §6 A and B).
- Mali `derivations.yml`: the tree-sale-window assumption now says 999998 is
  decoded upstream by tier B (text only).
- `tests/test_burkina_faso_2021_wave_writer.py` (the `pr-data-validation`
  failure, run 50984540685, line 96): reproduced; an earlier Burkina 2021-22
  `plot_inputs` build in the same worker files missing-code reports for this
  branch's `s16bq03a` / `s16bq07a` decisions in the process-wide ledger, the
  writer then stamps them and writes through pyarrow, and the test's spy on
  `DataFrame.to_parquet` sees no call.  The test now gives the writer a
  private ledger; no library change.

Rulings accepted with no change beyond what the tests already pin: #2161
items 13 (derivation inputs stay native) and 14 (flags that follow a decoded
quantity).

**Rows that disappear rather than serve NA (review F2).**  Where a decode
leaves a row with nothing a filter keeps, `_finalize_result`'s
`dropna(how='all')` or the wave's own filtering removes the row, and a
derived food table serves no row for an NA measure: a reader sees no row,
not an NA.  Ethiopia `assets` loses 16 rows (5 in 2013-14, 11 in 2015-16;
one column, `Quantity`, on a complete item grid; stated in Ethiopia's
CONTENTS).  Measured cold, the other rows that go:
- the row has nothing left that a filter keeps: Niger `assets` 21 and
  `plot_inputs` 7; Burkina Faso `assets` 3; South Africa `assets` 9 (-3 /
  -4); Malawi `food_acquired` 8 and `plot_inputs` 2; Nigeria
  `food_acquired` 4 and `nonfood_expenditures` 1; GhanaSPS `food_acquired`
  1; Mali `community_prices` 4; GhanaLSS `nonfood_expenditures` 8; Uganda
  `nonfood_expenditures` 1 and `plot_labor` 1;
- a derived food table: Malawi `food_expenditures` 12, `food_prices` 5,
  `food_quantities` 1; Nigeria `food_prices` 6, `food_quantities` 10; Niger
  `food_prices` 1 and `food_quantities` 1; GhanaSPS `food_quantities` 1;
  Tanzania `food_expenditures` 1 and `food_prices` 1; Uganda
  `food_expenditures` 2 and `food_prices` 2.
CotedIvoire's two `crop_production` rows whose 9,999 harvest total is no
longer derived stay, with `Quantity` NA (their `u` becomes `Unknown`).  No
other country loses a row.  Waves, households and items: ledger §7, "Rows
that disappear".

Measured cold, base `ca9424412` against the branch, in private roots.  Round
1's arms were built at the commits named in ledger §7, each licensed by the
hash probe (none of its countries' hashes moves from the arm's commit to
`8012e0484`); round 2's five countries at `eaf2b704f`.  After that,
`b143e16f0` changes one Niger decision's evidence text (Niger's hashes move;
a rebuild of Niger at `f55c05b95` is frame-equal to the `eaf2b704f` arm in
all 20 of its country tables) and the later commits change tests and this
ledger:
- In every table that reads a decoded variable, the ruled code cells go to NA
  and no code becomes another value.  Every other table of the 20 countries
  is frame-equal.  Each downstream movement is traced in ledger §7: derived
  kilograms in Malawi and Nigeria; the work dummies; one GhanaLSS non-food
  partial sum; the refused harvest totals.
- Benin / CIV harvest totals: Benin 2 records carry a decoded operand and 0
  pairs are refused (5,237 derived rows at base and head).  In CIV, 9 records
  carry one and 3 pairs are refused, all on a single s16c row (8,932 -> 8,930
  derived rows).  No new partial total is served, and served `Quantity` ==
  9,999 goes 8 -> 0.
- Ethiopia work dummies, True / False / NA per activity and wave: ledger §7.
  W1-W3 NA equals blank or decoded hours; W4-W5 NA equals the screen's
  blanks (6,334 per activity in 2018-19, 3,668 in 2021-22).
- Nigeria 2010-11 non-food: exactly one row goes (2010Q3, household 260004,
  item 312 `Water`, 999); every other Nigeria table is as before the path fix.
- Uganda: `food_acquired.Expenditure` 2 cells (one per wave, Eggs, 999) go to
  NA; `food_expenditures` and `food_prices` lose those 2 rows.
  `food_quantities` and `nutrition` are frame-equal.
- The census at `eaf2b704f` keeps 108 rows (2,390 candidates): 100 of the 230
  queue rows and 8 outside it.  The 100: the 19 `household_roster` `Age`
  rows (#2161's narrowed body); four asset-age rows (Nigeria's three, kept
  with a reason; Burkina 2021-22 -1, under #2058); EthiopiaRHS rank 78,
  served by ruling; the 73 non-age exceptions of round 1; and three rows
  served under item 10 by F1 (Niger `community_prices` 999 in 2011-12 and
  2014-15, `food_acquired` 999 in 2011-12; the first keeps 19 of its 21
  cells and the last one of its two).  The 8: the six values that became a
  column maximum once the code above them was decoded (left to tier C by
  ruling), Niger 2011-12 `assets.Age` 98 (one line, now the maximum; ledger
  §6 K), and Mali 2018-19 `plot_labor.PersonDays` 999, a sum kept at base
  too.  Round 1 kept 110: the six asset ages leave, the three F1 rows
  return and Niger's age 98 arrives.
- Hashes (`.coder/ledger/sweep-missing-code-decisions-20261221/hashprobe.py`,
  committed; `hashcmp.py` compares), base against `eaf2b704f`: all and only
  the 20 countries move, every table and wave of each: 390 of 547 tables,
  1,710 of 2,280 waves; 0 of 44 build-transform and 0 of 38 framework
  fingerprints.  These are the denominators the review used.  The earlier
  559 / 2,345 / 45 counted `panel_ids` as a table in the twelve panel
  countries (`--include-panel-ids`: 401 of 559, 1,767 of 2,345, 0 of 45).
  Positive control (a comment in Albania's tier-A file): Albania only (11
  tables, 66 waves).  A no-op statement in `ehcvm.harvest_totals` moves
  Benin, Burkina Faso and CotedIvoire 2021-22 (67 tables, 67 waves; Burkina
  because its 2021-22 `mapping.py` imports `ehcvm`), all inside the 20, and
  nothing outside them.  `b143e16f0` (Niger evidence text, Ethiopia CONTENTS)
  moves Niger only against `eaf2b704f`; base against `b143e16f0` is the same
  390 / 1,710 / 0 / 0.  The commits after it change tests and the ledger
  only.
- Tests, round 1: the full suite at `8012e0484`, split in two (539 and 353
  files): 26,104 passed, 31 failed.  27 failures were one defect of this
  branch (a split entry in Benin's `derivations.yml` stopped the registry
  loading), repaired in `8b9ee3507`; 1 was the Nigeria 2010Q3 non-food
  total, moved by exactly the decoded 999 and re-pinned; 3 were subprocess
  timeouts under load.  The 15 files holding them, rerun at `8b9ee3507`:
  1,265 passed, 0 failed.  Later CONTENTS edits: the tests that open those
  files, 724 and 1,809 passed, 0 failed (ledger §7).
- Tests, round 2: new tests pin F1 (the two `when:` decodes, on the native
  read and on the label read; the refusal of a unit-keyed `when:`; no 999
  decision left on the gram fields; the held files; served
  `community_prices` keeps exactly 19 + 8 gram 999 rows and no 9,998 or
  9,997), the asset ages (only the six asset-age decisions cite an `Age`
  rank; Nigeria's `s5q3` is not decoded; Burkina `pm3` synthetic and held,
  85 cells) and the count pin at 156.  The lane's ten files with the CI test:
  328 passed, 0 failed, 0 skipped.  Seven mutants (each F1 decision dropped,
  re-keyed or un-`when:`ed; P1 `ms13q03a` restored; Serbia's decision
  dropped; Burkina `pm3`'s code shifted; Nigeria `s5q3` decoded) each fail
  the tests named in ledger §7; every control passes.
- Merged with GitHub development (local merge commits in step clones, never
  published): with `dd2ed12a0`, 135 test files (every test file development
  changed since the base, every one this branch changes, the Burkina writer
  test): 4,373 passed, 1 failed, 6 skipped; with `98a72e59d` (after PR #2235),
  42 files (development's newer tests and this branch's): 978 passed, 1
  failed, 1 skipped.  The one failure, in both, was this branch's: the #2061
  test listed every decision of Guatemala's asset file, and the asset-age
  ruling added `p14a03` to it.  It is not a merge effect: the test needs no
  data, so it fails on this branch alone from `eaf2b704f`, and CI on
  `b143e16f0` reports it.  Fixed in `f55c05b95`; on the merge with
  `98a72e59d`, that test with the lane's asset and count tests and the
  Burkina writer test: 101 passed, 0 failed, 0 skipped.  After the fix, the
  97 test files that read `assets` in one of the five round-2 countries, name Serbia or Guatemala, or
  read Niger community prices or food, on a root seeded with the round-2
  caches: 4,913 passed, 0 failed, 101 skipped (no microdata, nothing to
  compare, uncached or not-warm cells, two by design; none in a test of this
  branch's decisions), 9 xfailed (marked).  That run rebuilt Niger at
  `f55c05b95`: its 20 country tables are frame-equal to the `eaf2b704f`
  arm's.  The skips of the 135-file
  run are a missing optional module, two cases by design, two uncached
  tables and GhanaLSS's unpinned totals.  Round 2 did not re-run the full
  suite: these merge runs and the 97-file run stand in for it, and both are
  selections built by grep, the kind that missed the #2061 test.

Uganda baseline fixture (`tests/fixtures/uganda_baseline.json`, its own
commit): regenerated on a cold head root and diffed against the same
generator on the cold base root.  Exactly three of 53 entries move, each in
`content_hash` only (shape, columns and dtypes are equal), each the one 999
`Expenditure` per wave that the decode serves NA:
| entry | old `content_hash` | new `content_hash` |
|---|---|---|
| `2018-19/_/food_acquired.parquet` | `2e2de2e5eaf5506e8994c35500009f97c75d1ab17a0b81ecb67b4e4ada6d826d` | `917dae414e9a7939727393c7b9df688e233d7bde9b37d4b08436c2743bbff31d` |
| `2019-20/_/food_acquired.parquet` | `dbc65f26b38f3159da3ef7fbf5d4282623c10fcb1c4348fd904c25d5d7159598` | `e37c99c72bdb5ec9c0925eef868dfcd13838116220b190ec4eb8651797d08acb` |
| `var/food_acquired.parquet` | `9dd749050ac33d3b1734bf86402aa709c59feffc090d7e77a0e7f5e8c762879f` | `926c394275c139ae37458b73fbb9811de3168a00023dbdb86e8f9c65b873e120` |
`var/nutrition.parquet` does not move, so its `content_hash` and
`content_hash_variants` are unchanged.

Cache cost: a cold re-warm of the 20 countries' tables; nothing else.

Overridden records (quoted, not rewritten, in each CONTENTS): Niger R37 (a)
`as03eq08`, Section 2C, `as03dq04`, GH #1997 `ms13q03a` (P2), GH #1088;
Mali `derivations.yml` 999998; Malawi asset, livestock and `-5` notes;
#2059's "leave `pm3`/`pm2` alone" (`pm2` by the 2026-12-21 ruling, `pm3` by
the asset-age ruling).

Count pin: `tests/test_gh1983_review_fixes.py` pins the number of shipped
curated decisions.  This branch sets it to 156 (30 at base, plus 126 here).
The Nigeria/Niger lane (`sweep/agw-nigeria-niger-20261221`, `bee6d4424`)
sets the same line to 36 (30 plus 6 for #2187).  The two branches conflict
in that one line only.  Whichever PR merges second sets the sum: 30 + that
lane's additions + 126 (162 at today's 6: arithmetic, not measured on a
merge of both lanes).  Against GitHub development
`98a72e59d`, every open PR head and every other sweep branch, the merge is
clean, apart from that one line and two older branches
(`sweep/followups-20261219`, `sweep/review-followups-20261219`) that already
conflict with development in files this one does not change in those hunks.

Open for the maintainer (ledger §6): A and B (Uganda `CEB07`, Nigeria `s8q4`
decoded although they read as real); C (item 9's new maxima, no tier-C
entry); D (refusal counts do not reach the Country API); E (Nigeria's other
non-food waves); I (Nigeria asset ages 97-99); J (Niger grappe 2's
no-sibling 999s, one enumerator's fill value; grappe 203's sugar siblings
served as Kg); K (Niger 2011-12 asset age 98 exposed); L (the non-ISA trace's
residual questions); M (a new issue drafted for Tanzania MUAC served in
millimetres in 2010-11, review F6, for approval).

The gitnexus MCP server did not connect (CONNECTION_CLOSED); call sites were
swept with `rg`, and GitHub was read with `gh`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Close comment, #2059

Fixed by PR #2248, merged into `development` as `eae55b123` (the decision is
commit `9151fe966`), per the maintainer's ruling of 2026-12-21: `pm4` and `pm5` of the EMC 2014 asset file decode exactly
9,999,999 (tier B; evidence: the ruling, the field maximum and the mass share).
Measured cold, base against the branch: Burkina 2014 `assets.Value` 306 cells and
`Purchase Price` 186 cells hold the code at base and are no longer served:
303 of the `Value` cells and 183 of the `Purchase Price` cells are served NA,
and three lines (households `EMC_431011`,
`EMC_556011`, `EMC_884012`) no longer appear in `assets` at all, because
their quantity (999) and years of possession (99) are decoded too (the
rulings below), which leaves the row empty.  Every other cell that moves in
the table is another ruling's code, and no code becomes another value.  This
issue's ruling left `pm3` and `pm2` alone; both are decided by later rulings,
below.  Separately, #2161's ruling decodes the shorter code-shaped values
the census found in `pm4` / `pm5` (999,999, 9,999, 999), and, by the
maintainer's ruling of 2026-12-21 that #2161 governs `pm2`, overriding this
issue's "leave `pm3`/`pm2` alone" for `pm2`: `pm2` = 999 is decoded too
(commit `2bcbc087a`; 40 cells, `assets.Quantity` 2014; the next value below is
500).  And `pm3` (years of possession) = 99 is decoded, by the maintainer's
asset-age ruling of 2026-12-22 ("check each, decode if code"; commit
`eaf2b704f`): 85 cells, none from 86 to 98, the PM3 question prints no code,
and the newest mobile phone is 99 years old on 9 lines.  Tests:
`tests/test_gh2059_burkina_emc_asset_amounts.py`,
`tests/test_gh2161_census_code_values.py`.

### Close comment, #2061

Fixed by PR #2248, merged into `development` as `eae55b123` (commit
`344e77d37`; tests `68e3cf905` and `f55c05b95`), under #2161's ruling of
2026-12-21: `Guatemala/_/missing_codes.yml` decodes `2000/Data/ECV17E14.DTA`
`p14a05` = 999,999 exactly (tier B, missing; evidence: the ruling, census rank
6 and the CONTENTS entry).  999,999 is below 2^24, so the float32 field stores
it exactly and no float32 alternate is listed; the 141 cells at 10,000 and the
10 at 100,000 are not touched.  The asset ages of 99 (`p14a03`, 12 cells,
5 of them on lines carrying 999,999, as this issue noted) are decoded
separately, by the maintainer's asset-age ruling of 2026-12-22 (commit
`eaf2b704f`).  Measured cold, base against `eaf2b704f`: Guatemala `assets.Value`
138 cells and `assets.Age` 12 cells go to NA, every row and the (household,
item) key stay, and every other table is frame-equal.  Tests
(`tests/test_gh2061_guatemala_asset_value.py`): the `p14a05` decision lists
the exact maximum only (the file's other decision is `p14a03` = 99); the held file decodes the 138 and keeps 10,000 / 100,000; cold
and warm `Country('Guatemala').assets()` and `Feature('assets')(['Guatemala'])`
serve 37,995 rows, a unique key and no 999,999.

### Close comment, #2060

Fixed by PR #2248, merged into `development` as `eae55b123` (commit
`72ad6f93f`), per the maintainer's ruling of 2026-12-21: purchase and resale decode together, only where both fields
of a line carry the wave's code.  The format expresses the pair as two
symmetric `when:` decisions (each evaluated on the raw frame before any mask).
2011-12 `ms07q05` / `ms07q06` = 99,999,999: 42 lines, every one paired;
2014-15 `MS07Q05` / `MS07Q06` = 9,999,999,999: 2 lines.  Measured cold, base
against `eaf2b704f`: of the 44 lines, 23 keep their row with
`Purchase Price` and `Value` NA, and 21 (2011-12, household 24009) no longer
appear in `assets`, because the #2161 rulings decode their quantity and their
years of possession (99) too, which leaves the row empty (each of the 21
carried 99,999,999 in both amounts at base).  A one-sided code
stays served (synthetic test).  Tests:
`tests/test_gh2060_niger_ecvma_asset_pairs.py`.

### Close comment, #2062

Fixed by PR #2248, merged into `development` as `eae55b123` (commit
`17e8c651b`), per the maintainer's ruling of 2026-12-21: `s12q08` / `s12q09` = 9,999 decode in Benin 2021-22, Burkina
Faso 2021-22 (both catalog entries) and Niger 2018-19, each field on its own.
Measured cold, base against the branch (round 2 moves none of these cells):
Benin `assets` `Purchase Price` 65 and
`Value` 23 cells; Burkina 2021-22 248 and 318; Niger 2018-19 7 and 5.  Every
other cell that moves in those tables is another ruling's code, and no code
becomes another value.  Tests:
`tests/test_gh2062_ehcvm_section12_amounts.py`.

### New issue draft (F6; for the maintainer to approve, then the coordinator files it)

Tier: **B** (silent data defect: a served column on the wrong scale, no
error and no warning; Site Q does not screen `anthropometry`).

Title: Tanzania anthropometry: 2010-11 MUAC is served in millimetres; 2019-20 and 2020-21 hold MUAC of 51-165

Found by the review of PR #2248 (finding F6) while checking `hv_10`;
pre-existing, not that PR's.

`anthropometry.MUAC` (mid-upper-arm circumference) is read unscaled, as
centimetres, in every wave:
- NPS rounds 1-4: `2008-15/Data/upd4_hh_v.dta` `hv_10`, whose variable label
  says CM, read at `Tanzania/2008-15/_/anthropometry.py:54`.
- 2019-20 and 2020-21: `hh_v09`, which each script's docstring describes as
  "Upper arm circumference (CM)" (variable label not checked), read at
  `2019-20/_/anthropometry.py:41` and `2020-21/_/anthropometry.py:35`.

Served, measured by the review at the PR head (a cold build of
`anthropometry`), and on the source file by the lane:

| wave | n | median | p99 | max | values above 30 |
|---|---|---|---|---|---|
| 2008-09 (round 1) | 0 | | | | |
| 2010-11 (round 2) | 2,776 | 148.0 | 181.25 | 195.0 | 2,775 |
| 2012-13 (round 3) | 3,399 | 14.9 | 18.3 | 26.4 | 0 |
| 2014-15 (round 4) | 3,093 | 14.8 | 18.0 | 21.0 | 0 |
| 2019-20 | 1,005 | 15.1 | 18.5 | 94.9 | 4 (31.1, 31.6, 51.1, 94.9) |
| 2020-21 | 3,262 | 14.9 | 18.5 | 165.0 | 7 (32.6, 71.2, 99.0, 137, 138, 163, 165) |

Round 4's source maximum is 77.0, a single cell decoded as a code since PR
#2248 (GH #2161, `hv_10` = 77); its served maximum is 21.0.

- 2010-11 is ten times every other wave: 2,775 of 2,776 values exceed 30,
  median 148.  That is the distribution of MUAC in millimetres.
- The 2019-20 and 2020-21 tails are not centimetres either: a MUAC of 51 to
  165 cm is not a human arm.  Some may be millimetres keyed into a cm field
  (137, 138, 163, 165 read as 13.7-16.5 cm), and 99.0 may be a code.

To decide, then fix (not done in PR #2248):
1. Read the 2010-11 NPS questionnaire's unit for arm circumference.  If it
   records millimetres, divide round 2 by 10 in `2008-15/_/anthropometry.py`
   (round 2 only), and say so in `Tanzania/_/CONTENTS.org`.
2. Decide the 2019-20 / 2020-21 tail cell by cell (a scale slip, a code, or
   served as recorded), with evidence.
3. Consider adding `anthropometry` `MUAC` (and `Weight` / `Height`) to Site Q's
   screened columns, which would have named all of these.

### New issue draft (review N1 of PR #2248; for the maintainer to approve, then the coordinator files it)

Tier: **B** (silent data defect: a served flag says "not purchased" where the
survey recorded no answer, or a purchase; no error and no warning).

Title: Nigeria plot_inputs: seed `Purchased` is False wherever the purchased quantity is missing (56,043 rows, every seed row of 2018-19 and 2023-24)

Found by the review of PR #2248 (finding N1).  The behaviour is older than
that PR, which exposed one more row to it.

**What it does.**  `seed_rows_for_wave` (`lsms_library/countries/Nigeria/_/nigeria.py`)
builds `Purchased` from `pq`, the summed quantity of the purchase channels:

```python
purchased = pd.Series(pd.NA, index=df.index, dtype='boolean')
purchased = purchased.where(~(pq > 0), True)
purchased = purchased.where(~(pq == 0), False)
```

Where `pq` is NA both conditions are NA, `Series.where` counts an NA
condition as False and replaces the value, and the second line leaves False.
So every seed row with no purchase quantity is served `Purchased = False`.
The fertilizer and chemical rows (`fert_rows_long_typed`, `chem_rows`) test
for an NA quantity and serve NA.  In 2018-19 and 2023-24 the seed rows come
from the plot-crop planting roster (`sect11f`), which has no purchase
channel, so `pq` is NA on every row.

**Measured cold at `development` `eae55b123`** (`Country('Nigeria').plot_inputs()`,
`input == 'Seed'`):

| wave | False, `Quantity_purchased` NA | False, `Quantity_purchased` 0 | True | NA |
|---|---|---|---|---|
| 2010Q3 | 9,798 | 2 | 2,408 | 0 |
| 2012Q3 | 10,682 | 0 | 1,718 | 0 |
| 2015Q3 | 9,905 | 0 | 1,808 | 0 |
| 2018Q3 | 15,177 | 0 | 0 | 0 |
| 2023Q3 | 10,481 | 0 | 0 | 0 |
| all | 56,043 | 2 | 5,934 | 0 |

56,043 of the 56,045 served False values rest on a missing purchase
quantity, and no seed row is served NA.  The other inputs serve NA in the
same situation (30,558 rows) and never False.

What the source says in 2010-11 to 2015-16, where the seed module asks
`s11eq14`, "Did you purchase any seed that you used on [PLOT]?" (seed rows
rebuilt with `seed_rows_for_wave` as `plot_inputs.py` calls it, one per
source line, before the assembly step, which drops a few hundred of them:
the table counts the 30,751 source lines whose False rests on a missing
purchase quantity, against 30,385 such served rows; these waves have 36,840
seed lines in all):

| wave | `s11eq14` = no | `s11eq14` = yes | `s11eq14` blank (use question `s11eq3` blank / seed not used / seed used) |
|---|---|---|---|
| 2010-11 | 8,572 | 53 (see below) | 1,324 (345 / 847 / 132) |
| 2012-13 | 9,820 | 17 (9 with a positive purchase value) | 970 (117 / 839 / 14) |
| 2015-16 | 9,932 | 4 (value not checked) | 59 (10 / 35 / 14) |

So in these waves an explicit "no" supports the False on 28,324 source
lines, the household said it bought seed on 74 lines, and the question is
unanswered on 2,353.  Of the 2010-11 "yes" lines with a False flag, 55 in
all (the 53 with no purchase quantity and 2 with a quantity of 0), 23 carry
a positive purchase value (`s11eq20` + `s11eq31`); in 2012-13, 9 of the 17
do (`s11eq21` + `s11eq33`).  The row the review found is one of the 74: household 220066, 2012Q3,
plot 1, `Yam--roots`: `s11eq14` = 1, purchased quantity `s11eq18a` = 999 in
unit 51 (decoded as a code since PR #2248), and 12,000 naira paid
(`s11eq21`).  In 2018-19 and 2023-24 (25,658 served rows) nothing at this
grain records a purchase; seed acquisition is in `sect11e1` / `sect11e2`, at
another grain.

**Precedent.**  GH #1183 (Ethiopia, ruled by @ligon 2026-11-03, option 2): a
blank purchase answer is not an observed "No"; only an explicit No gives
False.

**Options** (none implemented):
1. Keep, and document it in `Nigeria/_/CONTENTS.org` (it is noted there as
   unadjudicated today).
2. NA wherever the purchased quantity is NA, the fertilizer rule: all 56,043
   served False values become NA, including those on the 28,324 source lines
   an explicit "no" supports.
3. Read the screen, the #1183 rule: in 2010-11 to 2015-16, True where
   `s11eq14` = yes or the purchased quantity is positive, False where it is
   no, NA where it is blank; in 2018-19 and 2023-24, NA.  Counted in source
   lines for 2010-11 to 2015-16 (the served rows are about 1% fewer): about
   28,300 False stay, about 74 become True and about 2,350 become NA; in
   2018-19 and 2023-24, all 25,658 served False rows become NA.
4. Option 3, and fill 2018-19 and 2023-24 from `sect11e1` / `sect11e2` where
   those join to the plot-crop grain (not checked).

Recommendation: option 3.  Cost: `nigeria.py` is Nigeria's country module, so
every Nigeria table re-warms (one country); tests that read Nigeria
`Purchased` (`tests/test_nigeria_crop_markers.py`,
`tests/test_gh1118_nigeria_retained_units.py`) need review.  Related: most of
the 2,353 blank-screen lines are the no-quantity seed rows whose place in
`plot_inputs` is itself an open question (`Nigeria/_/CONTENTS.org`,
2026-10-19 residual).

Measured cold, in a private data root, by two probe scripts kept with the
lane's compute notes (`sue-compute/scripts-mcd/fu_seed.py`, `fu_seed2.py`).

### New issue draft (J (b); ruling 2026-12-22: serve as recorded, draft the unit repair; for the maintainer to approve, then the coordinator files it)

Tier: **B** (silent data defect: a served quantity 1,000 times too large on a
handful of cells, no error and no warning; Site Q does not screen
`community_prices`).  One design decision before the fix (item 3 below).
Searched for a duplicate on 2026-12-22 (`gh issue list --search`, "Niger
community_prices unit", "community prices Kilogramme grams"): none.

Title: Niger 2011-12 community_prices: about 20 readings recorded in Kilogramme are grams (served as ~1,000 kg at a one-kilogram price)

Found while deciding GH #2161 item J (Niger community prices, 2026-12-22).
The maintainer ruled that these readings are served as recorded and that the
unit repair is its own issue, because a missing-value decision would discard
real readings.

The CS07 price grid records, per item variety, up to three readings: a price
(`cs07q03` / `cs07q06` / `cs07q09`), a quantity (`cs07q04` / `cs07q07` /
`cs07q10`) and its unit code (`cs07q05` / `cs07q08` / `cs07q11`; 1 =
Kilogramme, 2 = Gramme).  `community_prices` serves the price as `Price`, the
quantity as `Quantity` and the unit as `u` (Kilogramme -> `Kg`).  A reading of
about 1,000 in Kilogramme, on an item sold by the kilo, at that item's price for
one kilogram, is a gram reading under the wrong unit code.  Measured on the
held files (`missing_codes=False`; `scripts-mcd/ck/jb_probe3.py`, run on
`ff07199b9`, `out/mcd-jb3/jb3.txt`):

| file | grappe | item | readings (price FCFA, quantity, unit) |
|---|---|---|---|
| P1 `ecvmacoms07_p1.dta` | 53 | wheat flour, sold by the kilo | 450, 1,000 Kg; 450, 993 g; 450, 996 g |
| P1 | 203 | caster sugar, sold by the kilo | 550, 999 Kg; 600, 1,002 Kg; 600, 962 Kg |
| P1 | 204 | caster sugar, sold by the kilo | 600, 1 Kg; 600, 1,044 Kg |
| P2 `ecvmacoms07_p2.dta` | 52 | beef with bone / without bone, by the kilo | 2,000 / 2,500, 1,000 Kg, two readings each |
| P2 | 53 | beef with bone / without bone, by the kilo | 2,000, 1,000 Kg and 993 g; 2,500, 1,000 Kg twice |
| P2 | 139 | mutton, by the kilo | 3,000, 997 / 990 / 972 Kg |
| P2 | 144 | mutton, by the kilo | 3,000, 1,000 / 1,000 / 997 Kg |
| P2 | 168 | caster sugar, by the kilo | 600, 1 Kg; 650, 988 Kg |
| P2 | 217, 218 | wheat flour, by the kilo | 400, 1,000 g; 400, 1,000 Kg |

- P1: 5 readings.  Grappe 203's first (999) has been decoded as a code since
  GH #2161 (F1, item 10); the other 4 are read as recorded.  P2: 16 distinct
  readings on 30 rows: the file stores 14 of them twice (as the GH #2161 999
  census found for P2 rows 13540 and 13541), and grappes 217 and 218 once.
- Grappe 203's sugar line repeats grappe 202's gram line field for field
  (550, 999; 600, 1,002; 600, 962) under unit code 1 instead of 2.
- Served, checked on the cold base frame (`ff07199b9`, `out/mcd-jb2/jb2.txt`)
  for the four served sugar cells only: v 203 visit 1 obs 2 and 3 (1,002 and
  962 `Kg` at 600 FCFA), v 204 (1,044 `Kg` at 600) and v 168 (988 `Kg` at
  650).  Sugar sold by the kilo in `Kg` serves a median of 650 FCFA per kg
  (n = 379); these four serve 0.57-0.66.  The meat and flour cells were not
  checked on the served frame.
- Not the same slip: grappe 198 (P1), white maize sold in 100 kg sacks, reads
  100, 100 and 1,000 Kg at 20,000, 19,000 and 20,000 FCFA (a tenfold slip on
  the third reading).
- 2014-15 (`comprixcs07.dta`) has not been checked.

To decide, then fix:
1. Check the 2014-15 grid and the other waves the same way (a Kilogramme
   reading of 500-2,000 on a by-the-kilo variety, priced like one kilogram).
2. Decide the repair rule and where it lives.  The library has no
   unit-correction record.  One option is a wave-level rule in
   `Niger/2011-12/_/community_prices.py`: a Kilogramme reading whose quantity
   is at least 500 and whose price per stated unit is that variety's
   one-kilogram price is served in `Gramme`.  It would be registered as a
   derivation (`Niger::community_prices::<name>`), so the row carries the key
   and `derivation_inputs` returns the recorded unit.  The other option is to
   serve the cells as recorded and only report them (a Site Q screen on
   `community_prices.Quantity`, item 3).
3. Consider adding `community_prices.Quantity` and the implied price per unit to
   Site Q's screened columns.  Grouping by `(t, j, u)` would have named every
   cell above.
4. Grappe 198's maize sack is a separate decision (a tenfold slip, not a unit).

### Narrowed #2161 body

Title: Decide ages 97-99 in household_roster

Follow-up to #1983 and PR #2155.  The non-age rows of the tier-B queue were
decided on 2026-12-21 and the asset ages on 2026-12-22; both are implemented
by PR #2248, merged into `development` as `eae55b123`: 130 of the 230 queue
rows no longer reach the census (measured at `eaf2b704f`, whose decisions
are the ones merged).  The other
100 are the 19 `household_roster` `Age` rows (below), four asset-age rows
kept with a reason, and 77 other rows that stay served, each an exception by
ruling, with its reason (queue ranks in brackets):

- **Asset ages kept** (4): Nigeria `assets.Age` (`s5q3`, years owned) 99 in
  2015Q3, 2012Q3 and 2010Q3 [68, 92, 93] are kept under the 2026-12-22 ruling
  ("check each, decode if code"): 98 lies beside 99 and is the larger heap in
  two waves, and in 2012Q3 28 of the 31 lines at 98 carry 98 in the owner
  question `s5q2`, where W1-W2 print "IF THE ITEM IS OWNED BY THE HOUSEHOLD IN COMMON,
  WRITE 98"; a code there would be 98 as much as 99 (PR #2248; ledger
  `.coder/ledger/sweep-missing-code-decisions-20261221.md` §6 I).
  Burkina Faso 2021-22 `assets.Age` -1 [202] stays served as unresolved under
  GH #2058 (`Burkina_Faso/_/CONTENTS.org`).

- **Identifiers, not amounts** (17): Malawi `plot_inputs.Source_row` [162,
  166, 168, 170-173, 177, 203, 206, 210]; Burkina Faso
  `community_prices.SourceRow` 2018-19 [218-222, 229].
- **Computed by the library, not read** (32): `nutrition` nutrients, GhanaLSS
  [112, 143, 153, 154, 161], Ethiopia [125, 130, 175, 182, 185], Uganda [158,
  160, 189]; Uganda `shocks.Onset` [46, 79, 84, 99, 100, 110, 114, 123, 129,
  131, 135]; GhanaAHIES hours [90, 91, 94, 107, 108]; `plot_labor.PersonDays`,
  a sum of worker groups, Togo 2018 [115] and Mali 2017-18 [155]; GhanaLSS
  1998-99 8H `food_acquired.Expenditure` [226].
- **Sums that read a blank as 0** (15): Uganda earnings, enterprise income and
  income [142, 145, 147, 167, 178, 180, 184, 192, 193, 200, 204, 205, 208];
  Malawi `ag_i03` `crop_production.Value_sold` [23, 198].
- **A classification code** (2): GhanaLSS `labor.Occupation` 99, 1987-88 and
  1988-89 [27, 29] (ruling, item 8).
- **Read as real, by ruling** (11): EthiopiaRHS 1999 `LivestockIncome` 999 [35]
  (item 6); elevations of 999 m, Tanzania `HouseholdElevation` 2010-11 [127]
  and Ethiopia `PlotElevation` 2013-14 and 2015-16 [194, 195] (item 5); Panama
  2008 `food_acquired.Quantity` 999 g [191] and GhanaLSS 2016-17
  `community_prices` `Price` and `NumberOfUnits` 999 [128, 187], whose peers'
  ranges contain 999 (item 10); Niger `community_prices.Quantity` 999 g in
  2011-12 and 2014-15 [80, 102] and the 2011-12 passage-1 `food_acquired`
  `Quantity` 999 g of `Tourteaux d'arachide` [136], whose peers' ranges
  contain 999 too (item 10, applied by the maintainer on 2026-12-22; rank 80
  keeps 19 of its 21 cells, the other two being a Kg and a Unite reading,
  which are decoded, and rank 136 keeps one of its two, the other being a
  passage-2 reading in units, decoded); EthiopiaRHS 1997
  `anthropometry.Age_months` = 999 [78], an age of 83.25 years in a source
  measured in years and multiplied by 12 (ruling 2026-12-22, "serve as
  recorded").  `missing_codes.yml` has no record for "not decoded", so these
  are recorded in each country's CONTENTS (GhanaLSS's peers also in a comment
  in its decision file; Panama has no decision file).
- Not in the queue: six values that became a column maximum once the code
  above them was decoded (Ethiopia `SB_hrs` 98 in 2013-14 and 2015-16,
  Ethiopia `assets.Quantity` 98 in 2013-14 and 2015-16, Niger 2011-12
  `as03bq05` 98 and `plot_inputs.Quantity` 998) are left to tier C by ruling
  (item 9); no tier-C entry was added, so they are neither decoded nor warned.
  A seventh arrived with the asset ages: Niger 2011-12 `assets.Age` 98 (one
  line, a simple bed), now the column maximum; it is not decoded (PR #2248;
  the same ledger, §6 K).  Mali 2018-19 `plot_labor.PersonDays` 999 is a sum, as above.

Decoded although they read as real, by ruling: Uganda `CEB07` = 999 in
2018-19 and 2019-20 (one cell each: Eggs, quantity 3, so 333 a unit against
other purchases of 330-500) and Nigeria 2010-11 `s8q4` = 999 (item 312; other
amounts 5-12,000 naira, median 350, 20% at 999 or more).

What remains here is the `household_roster` ages.

## Ages 97-99

Served `household_roster` `Age` takes 97, 98 or 99 in 30 countries and 100
country-waves (`tierb_age_candidates.json`; 19 rows of the tier-B queue).  None
of the source variables is decoded: where they carry nonresponse labels they
also carry answer labels, so they are `keep`.

What the evidence is consistent with:

- **GhanaLSS 99 is a top code.** It is the maximum in all seven waves, and it
  holds 1.3 to 5.6 times the mean count at 94-96.
- **Uganda 2011-12 99 is a sentinel.** There are 116 ages of 99 against 0-3 at
  each of 94-98.  Of those 116, 67 carry birth year `h2q9c` = 9999, and six
  carry a birth year (1979-2008) that cannot give that age.
  `Uganda/_/CONTENTS.org` already says 99 in `h2q8` "needs its own evidence";
  this is that evidence.
- **Elsewhere 97-99 sit in a tail that continues past 100**, which reads as
  reported ages.

## Asset ages (decided 2026-12-22)

The nine queue rows of `assets.Age` = 99 (years of possession) were checked
one by one under the maintainer's ruling of 2026-12-22.  99 is decoded, tier
B, where it is a code: Burkina Faso 2014 `pm3` [30], Niger `ms07q04` 2011-12
[33] and `MS07Q04` 2014-15 [51], Guatemala 2000 `p14a03` [54], Serbia 2007
`s28` [104] and Malawi 2004-05 `m04a` [119].  Each decision states its
evidence: an impossible possession (in Serbia 2007 a satellite dish or a
video recorder held for 99 years; in Guatemala 2000 a beeper; in Burkina 2014
a mobile phone), a mass point (Burkina, 85 cells, none from 86 to 98), the
field's isolated maximum (Malawi, one cell), and lines whose other answers
are codes too (Niger 2011-12, 21 of 25 lines; Guatemala, 5 of 12 values of
999,999; Serbia, all 5 values of 99,999, labelled don't know).  No
questionnaire prints a
code; each decision quotes its question.  Nigeria [68, 92, 93] is kept,
above.

## Cache cost

Each decision edits a country's decision files and re-warms that country's
tables only.  Bundling decisions by country keeps the cost to one re-warm each.

## §9 Shared-repository footprint and items not done
- A ref `refs/mcd/dev` was created by mistake in the shared repository
  (`/local/job43405246/mirrors/LSMS_Library/.git`) and deleted at once
  (`git update-ref -d`); none remains.
- `git fetch https://github.com/ligon/LSMS_Library.git development` was run
  twice, read-only, into this worktree's FETCH_HEAD (`5b50bfdea`, then
  `8034b77db`); the objects land in the shared store.  `git fetch origin
  <sha>` fetched the sweep-branch tips that were missing, with no ref updated.
- Unreferenced scratch commits (`73e4e5fb7`, a merge of this branch and
  development, and one candidate tree for the CONTENTS move below) were written
  to the shared store by `git commit-tree` and are on no ref; the tested merge
  was rebuilt inside the compute step's own clone.
- After the relays, GitHub was read into a scratch bare clone outside the
  shared repository (`/local/job43405246/mcd-mt.git`, blobless: development,
  the five PR heads), the origin mirror's `sweep/*` heads were fetched into
  it, and merge-tree ran there.  Branch commits reached the compute node as
  bundles (`sue-compute/mcd{2..8}.bundle`), and GitHub development as
  `sue-compute/dev7b85.bundle` / `dev05f3.bundle`, made from the scratch
  clone (local refs `dev7b85`, `dev05f3` there); merges for measurement (with
  development, with PR #2235) were made only inside step clones on the node,
  never published.  The hash probe used `git worktree` inside its own step
  clone on the node.
- Round 2: the same pattern.  Bundles `sue-compute/mcd{10,11,12}.bundle`
  (branch tips `124512f18`, `eaf2b704f`, `b143e16f0`) and
  `dev5681.bundle` / `devdd2.bundle` (GitHub development `568143654`,
  `dd2ed12a0`; local refs `dev5681`, `devdd2`, `devgh` in the scratch bare
  clone).  The merge with development (`ce1515131`) exists only in the step
  clone `work/mcd-r2t` on the node.  Old step clones and private roots of
  this lane on the node's `/local` were deleted after a full disk stopped
  the `r2h` arm (`scripts-mcd/clean_step.sh`; this lane's directories
  only).
- Follow-up, 2026-12-22 and 23.  `git fetch` of GitHub development, read-only,
  into this worktree's FETCH_HEAD (`ff07199b9`, `1ab8d3a92`).  Merge-tree in
  the scratch bare clone as before (`mt_fu.sh`, which fetches the mirror's
  `sweep/*` and GitHub's PR heads there).  Compute on n0228 (until the
  coordinator moved new steps), then n0175 (43638242) and n0092 (43636818).
  Every step's private root was deleted at its end, except the first D test
  run on n0228 (`mcd-dt`): its script was rewritten in place while it ran,
  so bash failed before the cleanup line (72 MB root left; removed later, see
  below).  The cold pairs shared one
  L1 per pipeline inside the job's `data/`, deleted after each country (peak
  1.3 GB, Nigeria).  **One root exceeded the ~10 GB budget**: the wide test
  batch n (`mcd-wide`, n0092) reached 14 GB before it was deleted; batch e
  reached 2.1 GB.  **n0228** (job 43595150, `/local` 88% full): every
  directory of this lane was removed on 2026-12-23 by explicit path with a
  one-core `rm` (the 20 GB L1 `data/mcd-base3`, `mcd-dt`'s root, dvcsite, tmp
  and xdg, `meas/mcd-fb`, five step clones, their mpl dirs): none is left,
  and `/local` went to 85%.  Step clones `work/mcd-*` (source only, 1.3 GB
  each) were left on n0175 and n0092 until the last step; see the report.
- 2026-12-23 (PR #2328 review round): `git fetch` of GitHub development into
  this worktree's FETCH_HEAD (`48f00fa28`, `76b3596aa`), read-only.
  Merge-tree in the scratch bare clone (`mt_fu.sh`).  Steps on n0175 and
  n0092 only: `mcd-sd` (cold pair, one L1 shared by both arms, peak about
  1.3 GB), `mcd-pop`, `mcd-dup`, `mcd-hp3`, `mcd-hp4`, `mcd-sv` (3.8 GB root),
  `mcd-sv2`, `mcd-ut`, `mcd-re1288`, and after the `ae2415eb1` merge
  `mcd-png`, `mcd-pug` (cold pairs, one L1 per pair, deleted), `mcd-dt` (4.5
  GB root), `mcd-ut2`, `mcd-hp5`, `mcd-cx`, `mcd-p3739`, `mcd-p6b`,
  `mcd-new4`; every private root deleted at step end by the step itself.  Two
  steps (`mcd-ugd`, the first `mcd-dt`) were cancelled at 0:13 when the
  coordinator asked for the `ae2415eb1` merge; neither had created a root.
  Every step clone of this round (`work/mcd-*`, `mpl/mcd-*`) was removed by
  explicit path on n0175 and n0092; none is left but the last step's, removed
  after it.
- 2026-12-23 (review eaaa6774 round): `git fetch` of GitHub development into
  this worktree's FETCH_HEAD (`fcdb1c114`), read-only; merge-tree in the
  scratch bare clone (`mt_fu.sh`, `mt_fu12.txt`, `mt_fu14.txt`).  Steps on
  n0128 (`mcd-hb`: cold Nigeria and Uganda, one L1 in the step's root, 1.7 GB
  at the end; `mcd-seedd`, 3.8 GB; `mcd-hpa`, `mcd-hpb`, each probe in its own
  worktree under the step clone after a first pair collided on a shared one
  and was cancelled), on n0206 (`mcd-ut3`, `mcd-docs`, `mcd-docs2`) and on
  n0022 (`mcd-mut5`, and `mcd-kf`, the #2351 census probe); every private root
  deleted at step end by the step itself.  A second branch,
  `sweep/missing-code-followup-20261223b` (`0dde46f86`, one commit on
  `fcdb1c114`: this tree with prose reworded, two test identifiers
  renamed, three synthetic ids and one held-file selector in a test changed), was published to the mirror on the coordinator's instruction and
  then set aside on the coordinator's later instruction; it is left where it
  is.  Its checks ran in memory (`step_mem.sh`: `mcd-nb`, `mcd-hpc`, `mcd-hpd`,
  `mcd-pf1`, `mcd-pf2`), and `scripts-mcd/ck/hpf_step.sh` gained an optional
  `SUE_HPW` worktree path.
- Not edited (shared files): CLAUDE.md and AGENTS.md line 634 still list tier B
  as "(Burkina Faso, Mali, Niger)"; CotedIvoire was already curated at base, and
  this branch brings the curated countries to 20 (16 new, Serbia the last).  `docs/guide/missing-codes.md` names no
  list.  (Mali `_/derivations.yml`'s "Do not infer a 999998 mask" is now
  edited, by ruling: §6 item 12.)
