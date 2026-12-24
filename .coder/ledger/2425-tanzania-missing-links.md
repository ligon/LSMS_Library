# Tanzania: the household id follows the head (issue 2425, second change)

Branch `sweep/tanzania-missing-links-20261224`, stacked on `sweep/tanzania-panel-repair-20261224` (PR #2447, head fe9f356b1).
Scripts and results: `bench/research/tanzania_missing_links/`. The plan, with its three variants, is this file at 17685c186; the maintainer
approved all three (A, B, C) on 2026-12-24.

**In short.** 960 households had another id than the household their head headed in the round before. Now they have the same. 1,300 served
ids change: 738 in 2012-13, 297 in 2014-15, 265 in 2019-20, none in 2008-09, 2010-11 and 2020-21. The price: 130 pairs of households that share a
person lose their common id. The one link without a common person (0771-001) is gone.

## 1. What was missing

| round | household | persons (* head) | id before | id now |
|---|---|---|---|---|
| 2010-11 | 5502018021006807 | 8 16710* 16711 16712 | 5502018021006807 | the same |
| 2012-13 | 3923-001 | 8 16710* 16711 16712 21671 | 55020180210068-s02 | 5502018021006807 |

Usual cause: the earlier household is a split-off, which `map_08_15()` serves under its own number, while its continuation counts as an
original household or gets a new rank.

The audit (0076fe927) lists 977 such households on the crosswalk before change 1; I rebuilt that list from the person file with my own code and it
agrees. 20 of them are linked by change 1 and 957 here. Three more were not in the list, because another household had the id: 1604-001, 1605-001,
0414-001. `results/head_links.csv` has one row for each.

## 2. The rule

`follow_head` in `Tanzania/_/panel_ids.py`, after `repair_2008_15`, for 2012-13 and then 2014-15:
1. A household headed by the head of a household of the round before takes that household's id: same person number, no other sex, birth year within 10
   years (as in the audit). This comes before a link to an older household.
2. Every other household follows the household that last held its id.
3. 2019-20 follows 2014-15, as before.

It passes ids on and ranks nothing. `as_linkage` refuses the build if two households of a round would share an id. `heads_2008_15` refuses a round
in which a household has no head or two, or a person heads two. `SAME_PEOPLE_NEW_NUMBERS` (the exception 0771-001) is removed. `tanzania.py` stays as it
is (issue 905).

**The suffix 001.** `follow_head` does not use it. The links it leaves alone come from `map_08_15`, which does. The 16 households of 2012-13 where the
suffix and member 1 disagree, one by one (`suffix_001.py`): 6 now take the id of the household their head headed (0951-007, 1226-001, 1877-001, 2725-002,
2760-002, 3895-003); 9 keep the id of the household on their cover, whose head has left (0197-001, 0802-001, 1149-001, 1337-001, 1417-001, 1781-001, 2183-001,
2489-001, 3438-001; 1 to 9 persons shared); 3354-002 has no link, because a new head has joined and the former one is his spouse. None of the 16 changed
in change 1, and none of these links joins strangers.

## 3. Links

One person numbering for all rounds: people of 2019-20 and 2020-21 are looked up in the 2008-15 roster by household and member number
(`person_keys.py`). `UPI` of the 2019-20 key agrees with the uniform panel's up to 27884 only; compared directly, 46 good links look empty.

| a household and the next one with its id (nobody shared) | development before both | change 1 | now |
|---|---|---|---|
| 2008-09 to 2010-11 | 3,077 (0) | 3,077 (0) | 3,077 (0) |
| 2010-11 to 2012-13 | 2,904 (15) | 2,893 (1) | 3,629 (0) |
| 2012-13 to 2014-15 | 556 (70) | 502 (0) | 723 (0) |
| over a missed round | 91 (1) | 90 (0) | 8 (0) |
| 2014-15 to 2019-20 | 907 (0) | 907 (0) | 907 (0) |
| 2014-15 to 2020-21 | 3,042 (1) | 3,042 (0) | 3,042 (0) |

| head headed a household of the round before (sex and age fit), and same id | before | change 1 | now |
|---|---|---|---|
| 2008-09 to 2010-11 | 2,984 of 2,984 | 2,984 | 2,984 |
| 2010-11 to 2012-13 | 2,811 of 3,552 | 2,814 | 3,552 |
| 2012-13 to 2014-15 | 477 of 715 | 493 | 715 |

| households with one id in every round (in brackets: somebody shared at each step) | before | change 1 | now |
|---|---|---|---|
| 2008-09 to 2019-20, five rounds | 411 (400) | 400 (400) | 403 (403) |
| 2010-11 to 2019-20, four rounds | 411 (400) | 400 (400) | 503 (503) |
| 2012-13 to 2019-20, three rounds | 483 (454) | 470 (470) | 668 (668) |
| 2008-09 to 2012-13, three rounds | 2,904 (2,889) | 2,893 (2,892) | 2,905 (2,905) |
| 2010-11 to 2012-13 | 2,904 (2,889) | 2,893 (2,892) | 3,629 (3,629) |
| 2012-13 to 2014-15 | 556 (486) | 502 (502) | 723 (723) |

No household is in all six rounds: 2020-21 goes on from the 2014-15 Refresh sample, 2019-20 from the Extended one.

**Links given up: 169 pairs of households that share a person and had one id** (`results/links_given_up.csv`: rounds, raw ids, ids, shared persons, sizes,
and the rule and variant that cut them). 39 by change 1 (27 from 2008-09 and 3 from 2010-11 within 2008-15; 9 from 2008-09 to 2019-20), 130 by this change: 106 within
2008-15 (74, 20, 1, 10, 1 by pair of rounds) and 24 to 2019-20. 122 of the 130 follow from variant B, 8 from the four named households. None of the 39 comes back.

**One id, nobody shared, over a round in between:** 106 pairs before, 24 after change 1, 42 now. 20 are new here. In all of them every step shares somebody, and
the steps this change makes share the head too; at another step an older link stays (of `map_08_15`, or into 2019-20), mostly with another head. (The plan said that
every step shares its head. That was wrong.) Example: the head of 09020160030115 in 2008-09 is member 6 of the 2010-11 holder, and gone in 2012-13.

**Ranked ids** (`-sNN`): 564 to 26 in 2012-13, 177 to 11 in 2014-15. Prefixed numbers (`Y3-`): 52 to 16 in 2012-13. One of them goes on as a link: 0701-003 is 0170-001 in 2014-15 and 0170-001-001 in 2019-20, all `Y3-0701-003`.

## 4. Not linked, on purpose

- **8 households with the same head number but another sex or age**: 2304-001, 2821-001, 0658-001, 2380-001, 2998-001, 3531-001 (2012-13), 0546-001, 0643-001
  (2014-15). In 2304-001, 2821-001, 0546-001 and 0643-001 nearly everybody else is there and fits: probably errors in the head's age. Table in `CONTENTS.org`. For
  the maintainer. **14 others have the same contradiction and do have the id of the household before** (13 in 2012-13, 0358-001 in 2014-15): `map_08_15` links them and somebody is
  shared. In all 14 everybody of the household before is there, or all but one (in 4, the head lived alone). So the eight are treated more strictly than these. List: `results/not_linked.txt`.
- **8 heads who come back after a missed round**, with another id: 1556-101, 3055-101, 3172-002, 3189-005, 3311-101; 0061-001, 0526-001, 0736-001.
- **Former head still a member, but no longer head, and another id**: 47 households in 2012-13, 14 in 2014-15; 34 and 13 are the original household on their cover.
  (The plan's 41 counted only those with suffix 001 whose cover names a household with another id: 33 and 8.)
- **Original household, new head, no link**: 139 in 2012-13 and 34 in 2014-15 (24 and 7 of the previous line are among them). But 64 and 7 households do keep a link of
  `map_08_15` although their head changed. The two are treated differently only because of the suffix. That is for issue 2430.
  (`not_linked.py`)

## 5. Checks

Base is change 1 (fe9f356b1). The two crosswalk files are the same in every commit named here.
- **Lists.** `results/changed_ids.csv` is the final list. `changed_ids_A.csv`, `_B` and `_C` were written by `simulate.py` for the plan, and other scripts read them; `_C`
  names the same 1,300 ids. Their columns of shared persons are superseded: they still say "no common key" for 2019-20.
- **Crosswalk.** The 1,300 changed ids are exactly `results/changed_ids.csv` (`check_crosswalk.py`), and the generator writes both committed files again. No
  id is served twice in a round.
- **Tables** (46bcbce61 against fe9f356b1; every table built cold in private data roots): 27 tables and 4 further calls (`market=`, `basis=`, `units=`). After giving the
  listed households their new id, all 31 are equal: rows, values, columns and types (`results/tables_compared.txt`). Not built again after the later commits: under
  `lsms_library/` they change `CONTENTS.org`, `sampling.yml` and a docstring in `panel_ids.py`.
- **Other ways to read** (fresh process, all 31): second read, `assume_cache_fresh=True`, one-round requests against slices, and `Feature()` give the same ids and rows.
  Seven tables built by change 1 and then read by this change in the same data root are rebuilt with the new ids, and `LSMS_BUILD_BACKEND=make` gives the same seven frames
  (at b2003ae97).
- **`id_walk`**: 11,435 households renamed, a second pass changes nothing. Every table's ids are those of the covers, except six 2012-13 households of `farm_participation` that are on no cover, as
  before (`outside_cover`). `check_panel_consistency`: the same two warnings as before.
- **Hashes** (at b2003ae97): 28 of 588 table hashes and 168 of 2,495 wave hashes move, all Tanzania's; none of 53 build fingerprints. Control: a newline added to Uganda's
  crosswalk moves Uganda's 34 and 272 and nothing else.
- **`v`**: 761 of 3,629 linked households change `v` into 2012-13 (588 of 2,893), still 82 pairs. Into 2014-15, 69 of 670 (58 of 468), all in the 12 clusters that go back to
  their round 2 id. In 5 of the 12, 9 linked households (8 of them split-offs of 2012-13) keep the round 3 id, so 7 clusters count as renumbered, not 12.
  `v`, strata and weights of a household do not change.
- **Issue 1497**: the chosen households are the same. Two of its quoted ids follow their 2014-15 household (0106-001 to 0456-003, 0627-001 to 1704023001002008).
- **Issue 2428**: none of its six raw numbers is in the list.
- **Mutants** (`mutants.py`, at b2003ae97, the last one later): 32 faults put back one at a time, in both rules, the sources and the JSON; all 32 are caught, 29 of them without survey data. Two are the
  guards of change 1 that had no test.
- **Tests**, with data, at b2003ae97: 52 Tanzania files, the two changed ones included: 1,131 passed, none skipped. 8 files on ids, samples, population, dates and derivations: 1,429 passed, 95 skipped, 4
  expected failures. 16 of the 95 are GhanaAHIES tests, whose `sample` does not build in my 12 GB steps (out of memory, also alone). In the
  review of PR #2447 15 of them ran and passed, and one is a declared skip. This change moves nothing of that country.
  Without data, whole suite, at b2003ae97: 23,603 passed, 7,510 skipped, 4 expected failures, none failed. The five test files that read these notes: again after the last edit of them, 144 passed.
- **Merge** with development 555f16471: no conflict (`git merge-tree`); no Tanzania file has changed there since the merge in change 1.

**Not checked.** Whether the four probable age errors are errors. `household_residence` (issue 2290) is not on development; its numbers that rest on these ids (section 6 of
the ledger of change 1) have to be measured again when both are there.

## Draft PR body

> **Tanzania: the household id follows the head**
>
> Addresses #2425. Builds on #2447; merge that one first.
>
> From 2012-13 on, a household now has the id of the household its head headed in the round before. 960 households had another id.
> Mostly the earlier household was a split-off: 5502018021006807 of 2010-11 is 3923-001 in 2012-13, with the same three people, and was served
> as `55020180210068-s02`.
>
> 1,300 household ids change: 738 in 2012-13, 297 in 2014-15 and 265 in 2019-20. 2008-09, 2010-11 and 2020-21 stay as they are.
>
> **Households that can be followed**
>
> | rounds | before both changes | after #2447 | now |
> |---|---|---|---|
> | 2010-11 to 2012-13 | 2,904 (15 wrong) | 2,893 (1 wrong) | 3,629 |
> | 2012-13 to 2014-15 | 556 (70 wrong) | 502 | 723 |
> | 2008-09 to 2019-20, all five rounds | 411 (11 wrong) | 400 | 403 |
> | 2010-11 to 2019-20, four rounds | 411 (11 wrong) | 400 | 503 |
> | 2012-13 to 2019-20, three rounds | 483 (29 wrong) | 470 | 668 |
>
> 2020-21 is not in the last three rows: it goes on from other households of 2014-15 than 2019-20 does.
>
> **Links given up.** Sometimes the head's household and an older one had different ids, and the later household had the older id. Now it has the head's.
> 130 pairs of households that share a person lose their common id this way; #2447 cut 39. All 169 are listed with the shared persons and the reason in
> `bench/research/tanzania_missing_links/results/links_given_up.csv`.
>
> **0771-001.** #2447 kept one link without a common person, for a woman with three grandchildren in 2012-13. That rested on a wrong
> description. She lived alone in 2010-11, as head of 0701008005002403, and now has that id. No link between a household and the next one with its id is left in which
> nobody is shared.
>
> **Not linked**
> - 8 households whose head has the same person number but another sex or an age more than 10 years off. Four of them are probably age errors. `CONTENTS.org` lists all eight.
>   14 others with the same contradiction already have the id of the household before, through an older rule.
> - 8 heads who come back after a round without them.
> - Households whose head changed. Some of them keep an older link and others have none; that is a question for #2430.
>
> Checks:
> - Every Tanzania table was built before and after. Apart from the 1,300 ids, no row or value changes.
> - Only Tanzania's cached tables rebuild.
> - The counts of clusters that change their number are measured again (`sampling.yml`, `CONTENTS.org`).
>
> It also corrects two sentences of #2447 (39 pairs lost, not 30; the suffix 001 *almost* always means that member 1 of the previous household is there) and tests two
> guards that had no test.
>
> Rule and measurements: `.coder/ledger/2425-tanzania-missing-links.md`. Changed ids: `bench/research/tanzania_missing_links/results/changed_ids.csv`.
