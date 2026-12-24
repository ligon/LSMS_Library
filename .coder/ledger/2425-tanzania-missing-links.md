# Tanzania: missing household links (issue 2425, second change). Plan, no library change yet

Branch `sweep/tanzania-missing-links-20261224`, stacked on `sweep/tanzania-panel-repair-20261224` (change 1).
Scripts and results: `bench/research/tanzania_missing_links/`. Everything here is simulated on the crosswalk of change 1.

**In short.** Of the audit's 977 households, 20 are linked by change 1. **Variant A** links 875 more; 1,188 ids change. It is the only variant
that meets both conditions of the task as written (the id follows the head; no right link is lost), and the one I
would build without a further decision. I recommend also **B** (81 more) and **C** (4 named households), but both need a decision: B gives up 100
right links to an older household, and C reverses two answers given for change 1.

## 1. What is missing

A household of 2010-11 or 2012-13 goes on in the next round under the same head and is served under another id. The policy
(issue 2430): the id follows the former head. Example (number = person, * = head):

| round | household | persons | id now | id proposed |
|---|---|---|---|---|
| 2010-11 | 5502018021006807 | 8 16710* 16711 16712 | 5502018021006807 | the same |
| 2012-13 | 3923-001 | 8 16710* 16711 16712 21671 | 55020180210068-s02 | 5502018021006807 |

The usual cause: the earlier household is a split-off, which `map_08_15()` serves under its own number, while its
continuation counts as an original household or gets a new rank (724 of 737 into 2012-13, 181 of 222 into 2014-15).

## 2. The audit's 977 and my earlier 771 and 231

The audit (0076fe927) lists 977 on the crosswalk before change 1. I rebuilt the list from the person file with my own code; it agrees.
`results/head_links.csv` has one row for each, with raw ids and what happens to it.

| | 2012-13 | 2014-15 | 2020-21 | all |
|---|---|---|---|---|
| audit's list | 739 | 237 | 1 | 977 |
| linked by change 1 | 3 | 16 | 1 | 20 |
| still missing: the later household has an id nobody held before (**A**) | 663 | 212 | | 875 |
| still missing: the later household has the id of an older household (**B**) | 72 | 9 | | 81 |
| still missing: 0771-001 (**C**) | 1 | | | 1 |

Three more head links are not in the audit's list, because another household has the id today: 1604-001, 1605-001 and 0414-001
(**C**).

My 771 and 231 counted households with suffix 001 whose cover names a household with another id. The difference:

| | 2012-13 | 2014-15 |
|---|---|---|
| suffix 001 | 771 | 231 |
| less 1604-001, whose id another household has | -1 | |
| less former head is still a member, but no longer head (the policy calls these successors) | -33 | -8 |
| less same head number, but sex or age do not agree | -6 | -2 |
| plus head's household is not a 001, or its cover names another household | +6 | +1 |
| head rule, after change 1 | 737 | 222 |

## 3. The rule

After `repair_2008_15` in `panel_ids.py`, one round after the other (2012-13, then 2014-15):
1. Every household that has the id of an earlier one keeps it. If the earlier one's id changed, it changes too.
2. A household headed by the one head of a household of the round before (same person number, same sex or not recorded, birth year within 10
   years, as in the audit) takes that household's id.
3. 2019-20 follows 2014-15.

This step only passes ids on; it ranks nothing. The build stops if two households of a round would share an id. 2008-09 and 2010-11 do not
change: no head link is missing between them.

**Ranked ids that remain.** `map_08_15()` still gives new split-offs a `-sNN` id. Today 564 households of 2012-13 and 177 of 2014-15 have one;
in A, B and C 26 and 11. Of the 11, 4 have the id of their own 2012-13 household and 7 are first used in 2014-15. No household that
goes on from a ranked one gets a new rank (`more_checks.py`; today up to 8 did).

## 4. Three variants

| | A | A and B | A, B and C |
|---|---|---|---|
| ids that change: 2012-13 | 663 | 735 | 738 |
| 2014-15 | 277 | 296 | 297 |
| 2019-20 | 248 | 264 | 265 |
| 2020-21 | 0 | 0 | 0 |
| all | 1,188 | 1,295 | 1,300 |
| links 2010-11 to 2012-13 (2,893 now) | 3,556 | 3,628 | 3,629 |
| links 2012-13 to 2014-15 (502 now) | 714 | 723 | 723 |
| links over a skipped round (90 now) | 89 | 8 | 8 |
| of all these links, nobody shared | 1 | 1 | 0 |
| pairs of households that share a person and would no longer share an id | 0 | 100 | 106 |

Lists in the format of change 1: `results/changed_ids_A.csv`, `_B.csv` (A and B), `_C.csv` (all). In no variant do two households of a round
share an id. The row "nobody shared" is
about a household and the next one with its id. Over a round in between, 10 pairs in A get the same id without a common person
(6 from 2008-09 to 2012-13, 3 from 2008-09 and 1 from 2010-11 to 2014-15); each step between them shares its head. (A has 89 links over a skipped round because 1487-001 now stands between its two neighbours.)

**A** meets every condition of the task. It is the least that can be built.

**B, for a decision. The two conditions of the task pull apart here:** the id follows the head, and no right link may be lost. In these 81
households the head's own household of the round before has one id, and the later household has the id of an older one:

| round | household | persons | id now and in A | id in B |
|---|---|---|---|---|
| 2008-09 | 01040310010174 | 16462* 16463 16464 16465 16466 16467 16468 | 01040310010174 | the same |
| 2010-11 | 0104031001017402 | 16463* 16465 16466 16467 16468 and 3 more | 0104031001017402 | the same |
| 2012-13 | 0059-001 | 16463* 16466 16467 16468 and 3 more | **01040310010174** | **0104031001017402** |

Today the same household, interviewed three times, has one id in 2008-09 and 2012-13 and another in 2010-11. The head of 2008-09 (16462) is
not in the 2012-13 survey. In B the id of 2010-11 goes on, and 2008-09 ends where its head ends. The cost is the link from 2008-09 to 2012-13,
which is right by persons: 72 of 76 such links, 19 to 2014-15, and 9 from 2010-11 to 2014-15.
In 5 of the 72 the old head was interviewed in another household. In 09020013500018 the two members parted: the head of 2008-09 heads
1556-101 in 2012-13, but his id is on the household of the other, 1556-001.
**Recommendation: B.** It is the maintainer's policy, and the older link joins households with different heads. It needs a yes, because it
breaks the condition "no right link is lost".

**C, for a decision: it reverses two answers given for change 1.** By the head rule and by their covers:
- 1605-001 continues 0902016003011502 (4 persons, its head) and not 09020160030115 (1 person). That id goes to 1604-001, whose head is
  the 2010-11 head.
- 0414-001 continues 1832-005 (its head and all 3 persons). It has 10020140040188 only because the former head of that household has
  joined it.
- 0771-001 continues 0701008005002403, where its head lived alone in 2010-11. When I put this case for change 1, I did not say this.

**Recommendation: C**, all three. `SAME_PEOPLE_NEW_NUMBERS` is then not needed any more, and no link is left that joins households without a
common person.

## 5. Not proposed
- **8 households with the same head number but another sex or an age more than 10 years off** (6 and 2). In four of them nearly everybody else agrees too (2304-001: 9 of 11 persons; 2821-001: 9 of 10;
  0546-001: 4 of 4; 0643-001: 7 of 7), so these are probably age errors. The audit's rule leaves them out. They are in `results/examples.txt`.
- **Households that missed a round.** 8 heads are seen again two rounds later, in a household with another id: 1556-101, 3055-101, 3172-002,
  3189-005 and 3311-101 in 2012-13, 0061-001, 0526-001 and 0736-001 in 2014-15. In A, the ids of 4 of them are on other households; in B,
  of 1. The policy issue still asks what to do about missed rounds.
- **41 households whose former head is still there but no longer head.** Under the policy they are successors with a new id, which is what they
  have.
- Links that exist today although the head changed are not cut here. That is the general policy change (issue 2430).

## 6. 2019-20 and 2020-21
- **2019-20**: 248 ids change in A (264 in B, 265 in C). They follow their 2014-15 household; no link from 2014-15 is added or lost.
- **2020-21**: nothing changes. It continues the 2014-15 Refresh sample, whose households were first interviewed in 2014-15. The one missing link in the
  audit's list, 2450-001-01, came with change 1.

## 7. What else moves (A / B)
- `sampling.yml`, `CONTENTS.org`, `test_sampling.py`: households linked into 2012-13 whose `v` changes, 746 of 3,556 / 761 of 3,628 (now 588 of
  2,893); into 2014-15, 69 of 662 / 69 of 670 (now 58 of 468). `v`, strata and weights of a household do not change.
- Ids quoted in `CONTENTS.org` and the issue 1497 test: 0627-001, 0067-001 and 0106-001 and their continuations. Which
  household is chosen should not change, because that rule is about 2019-20 and 2020-21; to be verified when built.
- None of the six raw numbers in issue 2428's `farm_participation_spine.json` is in any of the three lists.
- The tests of change 1 that pin links, exceptions and counts. If `household_residence` (issue 2290) is on development by then: its counts too.
- All cached Tanzania tables rebuild once more. If both changes go into one release, users rebuild once.
- `tanzania.py` stays as it is (issue 905 digest).

## 8. Not checked
- No table was built. The checks are on ids and persons only.
- 2019-20 persons are not compared with 2012-13 or earlier: that file has no common person number.
