# Tanzania: wrong household links (issue 2425). Plan, no library change yet

Branch `sweep/tanzania-panel-repair-20261224`, base `726350aa9`. Scripts and results:
`bench/research/tanzania_panel_repair/`. Step 1 (plan) only; step 2 waits for the coordinator.
Household ids below are survey numbers or library ids. "Shares n" is n persons by the producer's own
person number (UPI, or the 2019-20 and 2020-21 individual keys).

## 0. What constrains the repair (quoted)

- `Tanzania/_/CONTENTS.org`, "Survey design --- read before touching ANY 2008-15 table": "=UPHI= identifies
  the panel household *as constituted at Round 4*, propagated backwards"; "The relationship is many-to-many,
  and it is *deliberate*"; "Do not re-key other tables as a side effect of unrelated work".
- Same file, the round 3 to round 4 check: "all 35 apparent matches to R4 Refresh use identical native
  household-ID text across rounds but share no UPD4 tracking line. ... This is a check of source support, not a
  new panel-link acceptance rule". So 35 of fault 1 were already known and left alone.
- Same file, issue 114 (WAITING): "The "Proposed fix strategy" below has been implemented, in substance, in
  =map_08_15()=": split-offs keep ids of their own.
- `.claude/skills/tanzania-panel-design.md`: "2019-20 and 2020-21 have zero household overlap. This is correct by
  design"; "`map_08_15()` in `tanzania.py` only links primary households backward; split-offs start as new households."
- Uniform Panel document: r_hhid is "distinguishable only in combination with "round""; "the HHID in post-R1
  rounds is generated using the lowest two-digit roster ID ... of the original member(s) in the household in the
  subsequent round"; suffixes "in the 100's to indicate uncollected data in R2".
- 2014-15 document: "the last three digits of the household identifier will be "001" for all households in the
  "Refresh Panel" as they are part of the new sample."
- 2019-20 document: "the previous round's household identification number is always found in Section A of each
  round." This is what the repair rule rests on.

**The idiosyncrasy that matters.** Rounds 3 and 4 use the same number format and share 1,857 number strings for
unrelated households, and a suffix of 001 does not mean "the original household": it means "holds member 1 of
the household it came from". A split-off that kept its own member 1 has 001 too, so one 2008-09 household can
have several 001 households in a later round. `map_08_15` ranks those by lowest UPHI **afresh in every round**,
so when one of them is missing from the ranking the next takes its rank, and its id. One is missing when it was not
interviewed, or when its line starts after round 1 (2947-001: shares 6 with the 2010-11 holder, not ranked).

### Where documents and data, or two documents, disagree

1. Uniform Panel document: "Household panel sequences must include an origination household". The data have lines
   that start in round 2 (UPHI 6812, 6435). 120 round 3 households numbered 001 have no round 1 line, and
   `map_08_15` leaves them unlinked for that reason.
2. `panel_ids.py`: "The 2008-15 UPD has no household splits (UPHI maps 1:1 per round)". `map_08_15` and the data
   say otherwise (more than 2,000 households in rounds 2 to 4 have a split-off suffix).
3. `tanzania.py` calls 001 "a primary (non-split-off) household". 126 round 3 households numbered 001 are marked
   SPLIT-OFF on the cover, and 121 with another suffix are marked ORIGINAL.
4. The Extended round 4 covers of 0419-001 and 0552-001 still name 1875-105 and 2431-105, which the Uniform
   Panel document corrects to 1877-001 and 2432-006.
5. `sampling.yml` (2014-15): of 556 linked, 521 have `v` and "A further 35 link to refresh IDs", outside the 521.
   `CONTENTS.org`: the 35 are "Among the latter", inside the 521. Not resolved here; settle when recounting.
6. `panel_ids.py` says the split "containing the original head (hh_b06 == 1)" inherits in 2020-21. It never did:
   see 1c.

## 1. What is wrong

Every pair of rounds was compared, not only consecutive ones. The generator replays to the committed
`updated_ids.json` and `panel_ids.json` exactly (`results/replay.txt`).

| consecutive served link | links | share nobody |
|---|---|---|
| 2008-09 to 2010-11 | 3,077 | 0 |
| 2010-11 to 2012-13 | 2,904 | 15 |
| 2012-13 to 2014-15 | 556 | 70 (50 + 20) |
| 2010-11 to 2014-15, not served in 2012-13 | 13 | 1 |
| 2014-15 to 2019-20 | 907 | 0 |
| 2014-15 to 2020-21 | 3,042 | 1 |

**a. Reused numbers: 50.** A 2012-13 household left out of the map keeps its raw number, and an unrelated
2014-15 household has the same number (35 Refresh, 15 Extended). Only rounds 3 and 4 share strings; every other
pair of rounds shares none. The false id carries on: 11 of the 50 into 2019-20 and 32 into 2020-21, so there are
also 32 false links 2012-13 to 2020-21.

**b. Rank slip: 36** (15 + 20 + 1). Every one is a 001 household whose own cover names a different sibling as its
previous household, and it shares persons with that sibling. The untraced one, 2010-11 to 2014-15, is
id 09030010160059: 2014-15 household 0376-001 came from 1627-102, a split-off first met in 2012-13 (shares 3).

**c. 2020-21: 1, new.** `_map_with_head_tracking` looks for the label `HEAD`. The 2020-21 roster spells it `head`,
so the head test never matched in 2020-21 and the first cover row always won. This gives the same household
in all families but one: 2450-001 went to 2446-001-03 (shares 0; its cover names 2450-001 in error, its members and
own number say 2446-001) and not to 2450-001-01 (shares 6).

**Second check, not using the producer's person number**: sex and age from the rounds' own rosters (age moved
on by the gap, two years' tolerance). The 86 consecutive 2008-15 links to cut agree for 24% of persons, the same
as households paired at random (27%); links kept 94%; links the repair makes 91% (cut) and 89% (add).

An average can hide a single right link, so the 18 cut links where two or more persons agree were read one by one
(`results/review_checks.txt`). Eight are reused numbers: the two households are in different regions. In nine, the people
who agree, all but at most one, are known by number as members of the sibling the cover names. One is not explained:

**For a ruling: 0771-001 (2012-13), id 07010080050024.** By person number it shares nobody with the 2010-11 holder
0701008005002401. It is a woman of 49 with three grandchildren, recorded as new members: a boy of 13, a boy of 9, a girl
of 7. The holder had a boy of 11, a boy of 7 and a girl of 4 in 2010-11, in the same cluster, and was not interviewed in
2012-13. They are probably the same children under new numbers. Recommendation: leave this link as it is. It is in both
change lists, marked in the column `for_ruling`; no other row depends on it. No other cut link inside a family has two
or more new members who match (`results/new_members.txt`).

**For a ruling: two links that share one person** ("almost nobody"). Not touched in either variant.
- 1605-001 (2012-13) holds 09020160030115. It shares 1 of 6 with the 2010-11 holder, and its cover names that
  holder's sibling 0902016003011502 (shares 4). All four 2008-09 members live in 1605-001. The 2010-11
  holder's head is in 1604-001 (shares 3).
- 0414-001 (2014-15) holds 10020140040188. It shares 1 of 5 with 1832-001: that household's former head, aged
  84. Its cover names 1832-005 (shares 3). The other three members are in 0415-002, marked ORIGINAL.
Following the head: 09020160030115 would move to 1604-001; 10020140040188 would stay.

## 2. Proposed rule

From 2012-13 on, a household is linked only if it shares a person with the household that last held the id.
A household that fails gives the id up, and:
1. the last holder's own 001 household takes it, if there is one (the present rule's choice among true descendants);
2. the household that gave it up takes the id of its recorded previous household (Section A of its own cover), if
   that household already has a panel id or is linked to it today; otherwise it is served under its own number;
3. a 2012-13 number that an unrelated 2014-15 household also uses is served with a prefix, `Y3-1062-001`;
4. 2019-20 and 2020-21 follow their 2014-15 household, as now;
5. the 2020-21 roster's `head` is read as `HEAD` before the head test. Exactly one family changes.
2008-09 and 2010-11 do not change.

**Two variants.** `cut` is the rule above. `add` drops the condition in step 2: the household always takes its
recorded previous household's id, also where that is a split-off served under its own number.

| households whose id changes | 2012-13 | 2014-15 | 2019-20 | 2020-21 | total |
|---|---|---|---|---|---|
| cut | 67 | 31 | 29 | 2 | 129 |
| add | 66 | 31 | 29 | 2 | 128 |

`cut`, 2012-13: 50 reused numbers, 15 rank slips, 1 rightful holder (2947-001), 1 knock-on (0686-001: the
2014-15 household 0686-001 returns to its own number, which 2012-13 also uses). 2014-15: 21 rank slips, 7
rightful holders, 3 households that follow their 2012-13 household (0228-001, 0296-001, 0802-001).

Every row, with raw id, old and new served id, reason, and persons shared with every other round under both ids:
`results/changed_ids_cut.csv`, `results/changed_ids_add.csv`.

| consecutive links after | now | cut | add |
|---|---|---|---|
| 2010-11 to 2012-13 | 2,904 (15 wrong) | 2,892 | 2,941 |
| 2012-13 to 2014-15 | 556 (70 wrong) | 502 | 514 |
| 2010-11 to 2014-15 | 13 (1 wrong) | 12 | 12 |
| 2014-15 to 2019-20 | 907 | 907 | 907 |
| 2014-15 to 2020-21 | 3,042 (1 wrong) | 3,042 | 3,042 |

Both variants: no consecutive link shares nobody, and no right consecutive link is lost.

**Recommendation: `cut`.** `add` makes 80 new consecutive links and `cut` 19. The other 61 are links to split-offs that
the present rule leaves out for about 1,000 households in the same position (section 4). Those belong in one change, with the policy of issue 2430.
The cost of `cut` is that some of these households are renamed twice if that change comes.

## 3. Collisions, and what cannot be kept

- No two households share an id in any round, in either variant. In every wave the map is one to one, no target
  is also a key, no target is the raw number of a household that keeps it, and every key is a cover household.
  `local_tools.id_walk` renames a frame of every household once, refuses nothing, and a second pass changes nothing.
- **40 right links between rounds that are not consecutive are lost** in both variants
  (`results/right_links_lost_*.csv`): 37 from 2008-09 and 3 from 2010-11. In each, the later household is a
  split-off of the 2008-09 household, and the 2010-11 holder keeps the id. They cannot be kept while 2008-09 and
  2010-11 stay as they are.
- 24 links (cut) or 23 (add) between rounds that are not consecutive share nobody. In all of them each step between
  shares someone: members left one after the other. Three of the 24 are new, 2008-09 to 2012-13: 0686-001, 1120-001
  and 2947-001. Two are new with `add`: 1120-001 and 2947-001.
- Four ids now end although members of the last holder were interviewed, because those members are in a household whose
  suffix is not 001. 08010010030103: 1310-002 (2012-13) and then 0295-001 (2014-15) share 5 with the 2010-11 holder.
  09020013600001: 0332-004 shares 1. 09030200040347: 1663-002 shares 1. 18050140030115: 3007-004 shares 1. The
  present rule does not link these; the first is a true continuation that somebody should decide on.
- Following the head gives no other answer for any household changed here: the head of the last holder is in the
  household that now has the id, or was not interviewed. The two ruling cases are the exceptions.
- 2019-20 and 2020-21: the households that follow the former head into a split-off (7 and 65 in the brief, not counted
  again) still do. Some 2019-20
  ones carry a new id because their 2014-15 household does.

## 4. True links that are missing (not repaired; for a decision)

A 001 household that shares a line with its recorded previous household and has another id:

| | now | after cut | after add |
|---|---|---|---|
| 2010-11 to 2012-13 | 774 | 771 | 722 |
| 2012-13 to 2014-15 | 247 | 231 | 219 |

Linking them all would change 1,354 more ids after `cut` (771 / 309 / 274 in 2012-13 / 2014-15 / 2019-20) or
1,279 after `add`, with no collision and no link that shares nobody.
Also unlinked: households marked ORIGINAL whose suffix is not 001 because member 1 left: 129, 118 and 26 for
2010-11, 2012-13 and 2014-15. The head rule of issue 2430 decides those.

## 5. Worked examples (more in `results/worked_examples.txt`)

**Reused number, 1062-001.**

| round | raw | UPHI | previous household on cover | id now | cut | add |
|---|---|---|---|---|---|---|
| 2010-11 | 0702009028005405 | 1662, 6812 | 07020090280054 | 0702009028005405 | same | same |
| 2012-13 | 1062-001 (head M35) | 6812, 9556 | 0702009028005405, shares 3 | 1062-001 | Y3-1062-001 | 0702009028005405 |
| 2014-15 | 1062-001 (Refresh, head M58) | 11663 | none; shares 0 | 1062-001 | same | same |
| 2020-21 | 1062-001-01 | | 1062-001 | 1062-001 | same | same |

**Rank slip, 07010163570065.** Household 1 is the parents' (UPI 13047, 13048, 13050, 13051), household 2 the
daughter's (13049, with 20725).

| round | raw | UPHI | shares with its previous household | id now | cut and add |
|---|---|---|---|---|---|
| 2008-09 | 07010163570065 | 1380, 1381 | | 07010163570065 | same |
| 2010-11 | 0701016357006501 (1) | 1380 | 4 | 07010163570065 | same |
| 2010-11 | 0701016357006503 (2) | 1381, 6692 | 1 | 0701016357006503 | same |
| 2012-13 | 0879-001 (1) | 1380 | 4 | 07010163570065 | same |
| 2012-13 | 0880-001 (2) | 1381, 6692, 9433, 9434 | 2 | 07010163570065-s02 | same |
| 2014-15 | 0214-001 (2) | 1381, 6692, 9433 | 3 with 0880-001, 0 with 0879-001 | 07010163570065 | 07010163570065-s02 |
| 2019-20 | 0214-001-001 (2) | | 4 | 07010163570065 | 07010163570065-s02 |

Household 1 was not in the 2014-15 sample, so household 2 moved up to rank 1.

**Rank slip in 2012-13, 07010211740071.** The holder in 2010-11 is 0701021174007101. 0936-001 (2012-13) came from
0701021174007103 and shares 0 with the holder. Its id becomes 0936-001 (cut) or 0701021174007103 (add), and 0228-001
(2014-15, shares 6) and 0228-001-005 (2019-20) move with it.

**2020-21.** 2450-001-01: now 2450-001-01, then 2450-001. 2446-001-03: now 2450-001, then 2446-001-03.

## 6. What else moves

- **Where the rule goes**: `panel_ids.py`. `tanzania.py` is pinned whole by the issue 905 digest
  (`tests/test_tanzania_labor_singletons_20261109.py`), so nothing there is edited or pinned again. New inputs, all
  held: `upd4_hh_b.dta`, the round 3 cover, the Extended round 4 cover. The person numbers of `upd4_hh_b.dta` alone give
  the same crosswalk in both variants, and every cover household of the four rounds has roster rows. `panel-ids` is run by hand only.
- **Issue 1497 test**: two rows of `tests/test_gh1497_tanzania_original_fallback.py` quote an id that changes,
  0228-001 and 0627-001 (07010211740071 and 17040230010020-s02). The household chosen does not change, only the
  2014-15 id it inherits. The same two rows are in `CONTENTS.org`, lines 4402 and 4434. Line 3910 there says the round 4
  chain has 636 entries: 626 with `cut`, 638 with `add`.
- **`sampling.yml`, `CONTENTS.org` (2724-2768) and `tests/test_sampling.py` (958-960)**: linked and changed-`v`
  counts. From the raw covers: 2012-13, 2,904 / 591 now, 2,892 / 588 cut, 2,941 / 601 add; 2014-15, 556 / 108 now,
  502 / 58 cut, 514 / 60 add; 2019-20 and 2020-21 do not change. The note on 35 Refresh links goes: none is left.
  The served counts must be taken again through `sample()`.
- **`v`, strata, weights and `panel_weight`** come from each household's own cover, so no household's value changes.
- **PR 2418, PR 2428**: `git merge-tree` against each is clean. None of the six round 3 households named in the
  `_comment` of `farm_participation_spine.json` is affected, by raw number or by served id.
- **`household_residence` branch (691bee3a1)**: it quotes no household id of ours. "32 of the 1,754" and "1,722 of
  the 1,754" should become 31 and 1,723, because 2450-001-01 (found at its original location) gets its 2014-15 id.
  They are in `docs/guide/household-residence.md`, `CONTENTS.org`, `derivations.yml`, `data_info.yml`, the test
  `(1754, 1722)` and both ledgers. Inferred from the cover; that branch was not run.
- No Tanzania code reads the shape of a **served** id. `_is_primary_hhid` reads raw ones.

## 7. Not checked

- No table was built. Rows that collapsed or were dropped because of a wrong id, and every table that reads
  `updated_ids` itself, are step 2.
- The 32 links 2012-13 to 2020-21 have no person key. They are called wrong because their 2014-15 end is a
  Refresh household with no earlier member.
- The prefix `Y3-` is my choice. Any form works that no round uses.

## Draft PR body

> Addresses #2425 (Tanzania).
>
> Some Tanzania household ids joined two different households across rounds. 87 consecutive links shared no
> person: 50 because the 2012-13 and 2014-15 rounds reuse household numbers, 36 because an id passed to a
> split-off of the household that held it, and 1 from a roster label in 2020-21. (Counts, rule and changed ids to be
> filled in after the build.)
