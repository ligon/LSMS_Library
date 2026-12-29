# Tanzania: the household id follows the head (issue 2425, second change)

Branch `sweep/tanzania-missing-links-20261224`, stacked on `sweep/tanzania-panel-repair-20261224` (PR #2447, head fe9f356b1).
Scripts and results: `bench/research/tanzania_missing_links/`. The plan, with its three variants, is this file at 17685c186; the maintainer
approved all three (A, B, C) on 2026-12-24. That was built up to 876b546df. Two more decisions of that day follow, one commit each: the eight households with an unclear head
("Yes on TZA linkage"), and one head of 2019-20 who moved to another household. Numbers here are those with both, unless a commit is named.

**In short.** 960 households had another id than the household their head headed in the round before. Now they have the same, and so have
eight more whose head's sex or age does not fit. In 2019-20 one id follows a head who moved. 1,312 served ids change: 744 in 2012-13, 300 in 2014-15, 268 in 2019-20, none in 2008-09, 2010-11 and 2020-21. The price: 136 pairs of households that share a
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
   years (as in the audit). This comes before a link to an older household. If the number is the same but sex or age is not, the household takes the id only if its
   cover names the household before and somebody else is in both and fits (`others_agree`). That moves exactly the eight of section 4 and nobody else.
2. Every other household follows the household that last held its id.
3. 2019-20 follows 2014-15, as before, but for one household set by name (`MOVED_HEAD`, section 4).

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
| 2010-11 to 2012-13 | 2,904 (15) | 2,893 (1) | 3,635 (0) |
| 2012-13 to 2014-15 | 556 (70) | 502 (0) | 725 (0) |
| over a missed round | 91 (1) | 90 (0) | 8 (0) |
| 2014-15 to 2019-20 | 907 (0) | 907 (0) | 906 (0) |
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
| 2010-11 to 2012-13 | 2,904 (2,889) | 2,893 (2,892) | 3,635 (3,635) |
| 2012-13 to 2014-15 | 556 (486) | 502 (502) | 725 (725) |

No household is in all six rounds: 2020-21 goes on from the 2014-15 Refresh sample, 2019-20 from the Extended one.

**Links given up: 175 pairs of households that share a person and had one id** (`results/links_given_up.csv`: rounds, raw ids, ids, shared persons, sizes,
and the rule and variant that cut them). 39 by change 1 (27 from 2008-09 and 3 from 2010-11 within 2008-15; 9 from 2008-09 to 2019-20), 136 by this change: 106 within
2008-15 (74, 20, 1, 10, 1 by pair of rounds) and 30 to 2019-20. 122 of the 136 follow from variant B, 8 from the four named households, 6 from the head who moved. None of the 39 comes back. The eight of section 4 cut nothing.

**One id, nobody shared, over a round in between:** 106 pairs before, 24 after change 1, 42 now. 20 are new here. In all of them every step shares somebody, and
the steps this change makes share the head too; at another step an older link stays (of `map_08_15`, or into 2019-20), mostly with another head. (The plan said that
every step shares its head. That was wrong.) Example: the head of 09020160030115 in 2008-09 is member 6 of the 2010-11 holder, and gone in 2012-13.

**Ranked ids** (`-sNN`): 564 to 22 in 2012-13, 177 to 9 in 2014-15. Prefixed numbers (`Y3-`): 52 to 15 in 2012-13. One of them goes on as a link: 0701-003 is 0170-001 in 2014-15 and 0170-001-001 in 2019-20, all `Y3-0701-003`.

## 4. The eight with an unclear head, the head who moved, and what is not linked

- **8 households with the same head number but another sex or age are linked**, by decision of the maintainer: 2304-001, 2821-001, 0658-001, 2380-001, 2998-001, 3531-001
  (2012-13), 0546-001, 0643-001 (2014-15). Likely, not certain: three rest on one other person (2380-001, 2998-001, 3531-001), and 3531-001 may have another head (M 67, then
  F 69). Table in `CONTENTS.org`. Until 876b546df they were left out. With them 11 ids change (`results/changed_ids_eight.csv`): 6 in 2012-13, 3 in 2014-15 (0531-001 follows
  2380-001) and 2 in 2019-20 (0531-001-001, 0643-001-001).
- **The rule for them, checked on all 22** households from 2012-13 on whose head has the number of a head before but another sex or age (`common.decided_pairs`, `not_linked.txt`):
  the eight meet it; 14 others had the id already, through `map_08_15`, and 9 of these meet it too. **In five there is nobody else who fits**: 0358-001, 0962-001, 3406-001 and
  3837-001 (the head lived alone before) and 1345-001 (a couple of 73 and 76, then 61 and 64). They rest on the number of the head alone and are as before.
- **8 heads who come back after a missed round**, with another id: 1556-101, 3055-101, 3172-002, 3189-005, 3311-101; 0061-001, 0526-001, 0736-001.
- **Former head still a member, but no longer head, and another id**: 47 households in 2012-13, 14 in 2014-15; 34 and 13 are the original household on their cover.
  (The plan's 41 counted only those with suffix 001 whose cover names a household with another id: 33 and 8.)
- **Original household, new head, no link**: 142 in 2012-13 and 36 in 2014-15. In 3 and 2 nobody was seen in the round before (up to 876b546df they were left out of this count without a word; the review found it). 24 and 7 of the previous line are among the others. The eight do not change these numbers: their head did head a household. But 64 and 7 households do keep a link of
  `map_08_15` although their head changed. The two are treated differently only because of the suffix. That is for issue 2430.
  (`not_linked.py`)
- **One head of 2019-20 is followed by name**, by decision of the maintainer (2026-12-24; found in the review of 876b546df). Person 7962 headed 0502-001 in 2014-15, and every
  household with the id 13010020030145 before that. In 2019-20 he heads 0503-001-001, with the two people of 0503-001, one of them its former head; it was served as 1301002003014503.
  Now it is 13010020030145. 0502-001-002, where the two people he lived with are, gives that id up and has its own number and no link, as a household that gives an id up under rule 2 of `repair_2008_15`.
  1301002003014503 ends in 2014-15: only 0503-001-001 names 0503-001 on its cover, both people of 0503-001 are there, and nobody of the two families is in 2020-21.
  The evidence is read in both rounds (`follow_moved_head`): the head of 0502-001 in `upd4_hh_b`, the same person by household and member number in the 2019-20 key, and head in the 2019-20 roster.
  The other 812 heads of 2019-20 who headed a household in 2014-15 had its id already, and all 2,692 in 2020-21. Two ids change (`results/changed_ids_moved_head.csv`); one of them,
  0503-001-001, was among the 1,311 already, so there are 1,312. Links with somebody shared: two go, one comes. Six more pairs lose a common id they had after change 1.
  (`moved_head_2019_20.py`)

## 5. Checks

Base is change 1 (fe9f356b1), unless said otherwise. "Before the eight" is this branch up to 876b546df; its two crosswalk files are the same from 46bcbce61 on.
- **Lists.** `results/changed_ids.csv` is the final list. `changed_ids_A.csv`, `_B` and `_C` were written by `simulate.py` for the plan, and other scripts read them; `_C`
  has the 1,300 ids without the eight. Their columns of shared persons are superseded: they still say "no common key" for 2019-20.
- **Crosswalk.** The 1,312 changed ids are exactly `results/changed_ids.csv`; the 13 since 876b546df are the 11 of `changed_ids_eight.csv` and then the 2 of `changed_ids_moved_head.csv` (`check_crosswalk.py`), and the generator writes both committed files again. No
  id is served twice in a round.
- **Tables** (every table built cold in private data roots): 27 tables and 4 further calls (`market=`, `basis=`, `units=`). After giving the 1,312 households their new id,
  all 31 are equal: rows, values, columns and types (`results/tables_compared.txt`). Against the build before the eight the same holds with the 11 ids
  (`results/tables_compared_eight.txt`), and from the eight to the head who moved with the 2 ids (`results/tables_compared_moved_head.txt`). The build before the eight is of 46bcbce61; up to 876b546df only `CONTENTS.org`, `sampling.yml` and a docstring in `panel_ids.py` changed under `lsms_library/`.
- **Other ways to read** (fresh process, all 31): second read, `assume_cache_fresh=True`, one-round requests against slices, and `Feature()` give the same ids and rows.
  Before the eight:
  seven tables built by change 1 and then read by this change in the same data root are rebuilt with the new ids, and `LSMS_BUILD_BACKEND=make` gives the same seven frames
  (at b2003ae97).
- **`id_walk`**: 11,436 households renamed, a second pass changes nothing. Every table's ids are those of the covers, except six 2012-13 households of `farm_participation` that are on no cover, as
  before (`outside_cover`). `check_panel_consistency`: the same two warnings as before.
- **Hashes** (each of the three steps against the one before: change 1, 876b546df, the eight, the head who moved; the same counts each time): 28 of 588 table hashes and 168 of 2,495 wave hashes move, all Tanzania's; none of 53 build fingerprints. Control: a newline added to Uganda's
  crosswalk moves Uganda's 34 and 272 and nothing else.
- **`v`**: 762 of 3,635 linked households change `v` into 2012-13 (588 of 2,893), still 82 pairs. Into 2014-15, 69 of 671 (58 of 468), all in the 12 clusters that go back to
  their round 2 id. In 5 of the 12, 9 linked households (8 of them split-offs of 2012-13) keep the round 3 id, so 7 clusters count as renumbered, not 12.
  Into 2019-20 all 848 with `v` in both rounds change it, as before (849), because that round writes it differently.
  `v`, strata and weights of a household do not change.
- **Issue 1497**: the chosen households are the same, but for 0502-001-002 (section 4). Two of its quoted ids follow their 2014-15 household (0106-001 to 0456-003, 0627-001 to 1704023001002008).
- **Issue 2428**: none of its six raw numbers is in the list.
- **Mutants** (`mutants.py`, `results/mutants.txt`): 47 faults put back one at a time, in both rules, the eight, the head who moved, the sources and the JSON; all 47 are caught, 44 of them without
  survey data. Taking the eight links away is caught in the code (`eight: not linked`) and in the JSON (`json: the eight are not linked`), and so is taking away one of them.
  The same goes for the head who moved (`moved: the head of 0502-001 is not followed`, `json: the moved head of 2019-20 is not followed`).
  Two are new after the review: a roster household that is on no cover is left out by `heads_2008_15` and `members_2008_15` (there is none in the released files).
- **Tests**, with data, with both decisions: the 52 files with Tanzania in their name: 1,142 passed, none skipped. 7 files on ids, samples, population, dates and derivations: 859 passed, none
  skipped. 13 older files that build household ids from raw numbers, read `updated_ids` or read Tanzania's
  shocks and plot labour: 781 passed, none skipped.
  `test_sample.py`, with the eight: its Tanzania tests passed; the rest of that file was run before the eight (at b2003ae97), where 16 GhanaAHIES tests skipped, because that `sample` does not
  build in my 12 GB steps (out of memory, also alone). In the review of PR #2447 15 of them ran and passed, and one is a declared skip. This change moves nothing of that country.
  Files that name Tanzania only in passing (about 60) were not run here with data; the CI of a ready PR does that. Of all changed ids, only the test files with Tanzania in their name
  quote any (searched by id; `test_gh970_no_json_make.py` has two such numbers, made up).
  Without data, with the eight: the 300 test files that name Tanzania or read a file of a kind changed here: 8,619 passed, 2,443 skipped, none failed. With both decisions: the 7 files that read these notes and
  crosswalks: 555 passed.
  The whole suite was run before the eight, at b2003ae97: 23,603 passed, 7,510 skipped, 4 expected failures, none failed.
- **Merge**: not merged with development here. `CONTENTS.org` conflicts since dc34b5ec0; the update merge is done after #2450, #2462 and #2447.

**Not checked.** Whether the eight links are right; the files do not say more. `household_residence` (issue 2290) is not on development; its numbers that rest on these ids (section 6 of
the ledger of change 1) have to be measured again when both are there.

## Draft PR body

> **Tanzania: the household id follows the head**
>
> Addresses #2425. Builds on #2447; merge that one first.
>
> In 2012-13 and 2014-15 a household now has the id of the household its head headed in the round before. 2019-20 follows its 2014-15 household, as before, with one exception (below). 960 households had another id.
> Mostly the earlier household was a split-off: 5502018021006807 of 2010-11 is 3923-001 in 2012-13, with the same three people, and was served
> as `55020180210068-s02`.
>
> 1,312 household ids change: 744 in 2012-13, 300 in 2014-15 and 268 in 2019-20. 2008-09, 2010-11 and 2020-21 stay as they are.
>
> **Households that can be followed**
>
> | rounds | before both changes | after #2447 | now |
> |---|---|---|---|
> | 2010-11 to 2012-13 | 2,904 (15 wrong) | 2,893 (1 wrong) | 3,635 |
> | 2012-13 to 2014-15 | 556 (70 wrong) | 502 | 725 |
> | 2008-09 to 2019-20, all five rounds | 411 (11 wrong) | 400 | 403 |
> | 2010-11 to 2019-20, four rounds | 411 (11 wrong) | 400 | 503 |
> | 2012-13 to 2019-20, three rounds | 483 (29 wrong) | 470 | 668 |
> | 2014-15 to 2019-20 | 907 | 907 | 906 |
>
> 2020-21 is not in the last four rows: it goes on from other households of 2014-15 than 2019-20 does.
>
> **Links given up.** Sometimes the head's household and an older one had different ids, and the later household had the older id. Now it has the head's.
> 136 pairs of households that share a person lose their common id this way; #2447 cut 39. All 175 are listed with the shared persons and the reason in
> `bench/research/tanzania_missing_links/results/links_given_up.csv`.
>
> **0771-001.** #2447 kept one link without a common person, for a woman with three grandchildren in 2012-13. That rested on a wrong
> description. She lived alone in 2010-11, as head of 0701008005002403, and now has that id. No link between a household and the next one with its id is left in which
> nobody is shared.
>
> **Eight households whose head has another sex or age.** In 2304-001, 2821-001, 0658-001, 2380-001, 2998-001 and 3531-001 (2012-13) and 0546-001 and 0643-001 (2014-15)
> the head has the person number of the head before, but another sex or an age more than 10 years off. The maintainer decided to link them (2026-12-24): the cover names the
> household before, and 1 to 8 other people are in both and fit. The links are likely, not certain. Three rest on one other person (2380-001, 2998-001, 3531-001), and 3531-001
> may have another head (a man of 67, then a woman of 69). In 0658-001 the wife goes from 27 to 38. The rule moves these eight, three later households that follow them, and no others. 14 more households have the
> same contradiction and had the id already. Nine of them meet the same rule; in five (0358-001, 0962-001, 1345-001, 3406-001, 3837-001) there is nobody else who fits. They stay as they are.
>
> **One head who moved, 2019-20.** Person 7962 headed 0502-001 in 2014-15 and heads 0503-001-001 in 2019-20. The maintainer decided that the id follows him (2026-12-24).
> 0503-001-001 is now 13010020030145, the id he headed, and no longer 1301002003014503. 0502-001-002, where the two people he lived with have a new head, gives that id
> up and has its own number. 1301002003014503 is not used after 2014-15. He is the only such case: the other 812 heads of 2019-20 who headed a household in 2014-15 had its id, and
> all 2,692 in 2020-21. The case is set by name in `panel_ids.py`, with the evidence of both rounds checked at each run; it is no rule for others.
>
> **Not linked**
> - 8 heads who come back after a round without them.
> - Households whose head changed. Some of them keep an older link and others have none; that is a question for #2430.
>
> Checks:
> - Every Tanzania table was built before and after. Apart from the 1,312 ids, no row or value changes.
> - Only Tanzania's cached tables rebuild.
> - Two older tests quote ids and counts that change, and expect the new ones: `test_gh1497_tanzania_original_fallback.py` (0503-001-001 instead of 0502-001-002, 906 links, and ids
>   that follow their 2014-15 household) and `test_sampling.py` (cluster counts).
> - The counts of clusters that change their number are measured again (`sampling.yml`, `CONTENTS.org`).
>
> It also corrects two sentences of #2447 (39 pairs lost, not 30; the suffix 001 *almost* always means that member 1 of the previous household is there) and tests two
> guards that had no test.
>
> Rule and measurements: `.coder/ledger/2425-tanzania-missing-links.md`. Changed ids: `bench/research/tanzania_missing_links/results/changed_ids.csv`.
