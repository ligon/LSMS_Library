# Prior-Art Ledger: issue 2425, Uganda household links

**State: BUILT. The maintainer approved the repair on 2026-12-24, relayed by the coordinator: the variant of section 12 with both suggestions.**
Sections 5 to 8 describe the first proposal and its alternatives; section 12 is what was built; section 13 answers the audit's 260 households.

**Search tier used:** ripgrep and git (GitNexus not available on this machine).

## §1 Task, restated

`Uganda/_/updated_ids.json` carries a household's id from round to round. It is made by `Uganda/_/panel_ids.py` from the previous-household
column of each cover (`uganda.Waves`). For 2013-14 that column is `GSEC1.HHID_old`, and it often names a household none of whose people live
in the 2013-14 household. This ledger proposes links from person numbers instead. It does not apply the policy of issue 2430.

## §2 Existing machinery

| symbol | path | what it does | use |
|---|---|---|---|
| `panel_ids`, `update_id` | `lsms_library/local_tools.py` | pairs of (household, previous household) to `updated_ids`; the first claimant in row order gets the plain id, later ones `X_1` | reuse, unchanged; accepts a DataFrame |
| `panel_ids_guarding` | same | also avoids suffixes issued in earlier rounds | not needed: no suffix serves two lineages (tested) |
| `_walk_partition`, `id_walk` | same, and Uganda's own `id_walk` in `uganda.py` | one-pass rename | reuse; 0 ids on both sides of any round's map after the repair |
| `Waves` | `Uganda/_/uganda.py` | previous-household columns; `earnings.py` and `enterprise_income.py` iterate over its keys | leave as is; put the new links in `panel_ids.py` |
| person numbers | `GSEC2.PID_Old` (2013-14), `gsec2.pid` (2015-16), `GSEC2.pid_unps` (2018-19) | the evidence | new use |

## §3 Definitions in force

- Household identity by person numbers, "wrong" = shares nobody or almost nobody: the coordinator's common brief.
- Crosswalks are committed sources, regenerated with `make panel-ids`, no Make rule: `CLAUDE.md`, GH #914 / #894.
- `id_walk` renames once: `CLAUDE.md`, GH #1245.

## §4 Cause

A 2013-14 id is `H<family>-04-<NN>`. `HHID_old` equals the NN-th entry of the family's text-sorted list of every household id it had in
2005-06 to 2011-12, for 2,074 of 2,076 households, blanks included (blank exactly when NN is past the end of the list). The two exceptions
are one family (H19212-04-02, -03). So the column was filled by position and holds nothing beyond NN. It cannot be decoded. No digits are
lost, and the roster's copy equals the cover's in all 3,119 households. A family with one earlier id cannot go wrong (0 of 1,394 links);
in families with several ids, 215 links are wrong and 224 right.

The person numbers are right, on four checks that do not use them:

| check | recorded household | household of the people |
|---|---|---|
| sex agrees, relinked households, 775 persons | n/a | 99.9% (99.7% of 8,114 persons where the link was already right) |
| age 0-4 years later, same persons | n/a | 95.8% (96.7%) |
| parish name kept from 2011-12, 131 relinked where the two differ | 8.4% | 43.5% (66.5% for right links) |
| 2013-14 weight against the 2011-12 weight, median distance from the usual log ratio, 146 relinked | 2.005 | 0.717 |

For step B (section 5) the same checks give: sex 100% of 248 persons, age 97.5%; parish code kept, 28 relinked where the two differ, 10.7% for the
recorded household and 64.3% for the household of the people (89.1% for right links). For the missing links: step A sex 99.3% of 134 persons, age
92.5%, parish name kept 50% of 30; step B sex 100% of 272, age 96.6%, parish code kept 80.7% of 57.
These numbers are the independent support. The counts of right and wrong links in section 6 are not independent: they use the same person numbers
that make the new links, so they show that the repair does what it says, not that the person numbers are right. All are printed by `evidence.py`.

## §5 Counts

2013-14: 3,119 households, 1,833 with an old number. Three ways to look a person up in 2011-12 explain the spread of earlier counts:

| lookup | with a person in 2011-12 | nobody from the recorded household | fewer than half |
|---|---|---|---|
| any 2011-12 listing | 1,740 | 180 | 15 |
| first listing in the file (the audit has 193 + 11; I get 9, not 11) | 1,740 | 193 | 9 |
| residence status decides (used here) | 1,740 | 194 | 7 |

The coordinator counted 191 + 5 of 1,732; I did not find what makes 1,732 rather than 1,740. 207 people are listed in two 2011-12 households.

### Rule proposed

A person's home is the household where they were last listed: 2011-12 if there, else the latest earlier round; a present row before a "left"
row. Replace the recorded household only when one other household supplies **strictly more** of the members. A tie, or nobody found, keeps
the recorded link.

### Step A, links into 2013-14

- 1,618 kept, of which 4 with nobody found (H10303-04-01, H12607-04-01, H13203-04-01, H15101-04-01, all in one-id families).
- 215 replaced: 192 with nobody of 2011-12 from the recorded household, 7 with a minority, 14 with nobody in 2011-12 at all but people in an
  earlier round, and 2 where 2011-12 alone would keep the link. Of those 2, H13310-04-04 is clear (1 of 6 people against 4 last seen in
  2009-10, head and spouse among them); H22110-04-01 is weak (1 person against 3 children last seen in 2009-10).
  The other 2 of the 194 are ties once earlier rounds count, and are kept (H11501-04-01, H30605-04-02).
- Strength: 44 rest on a margin of one person. In 27 of them the household holds the former head; the other 17 are listed in
  `results/log_evidence.txt`. Two ties between other households are settled by the head (H04913-04-04, H22004-04-03).
- Of the 93 with nobody in 2011-12, 89 have people in earlier rosters: 75 confirm the recorded link, 14 contradict it.
- 37 of the 215 recorded ids name no 2011-12 household (116 of all recorded ids). They are ids of 2005-06 to 2010-11 from the same sorted list.
- 36 links are missing today: a blank `HHID_old`, but the people of a household nobody else claims. Weak ones: H22102-04-02, H30701-04-04,
  H30511-04-03, H08307-04-02, H31005-04-02, H25903-04-05. A further 232 blank households hold people of a household that another household
  already carries; they keep the ids they have today.
- Strength of the missing links (`results/missing_links.csv`; "earlier household" = the people present in it when last seen). One shared person is enough under
  the rule as simulated.

| | all | hold the former head | hold half or more of the earlier household | either | one shared person or none still present |
|---|---|---|---|---|---|
| step A | 36 | 29 | 29 | 31 | 7 |
| step B | 57 | 51 | 50 | 52 | 11 |

  A household that is neither (5 and 5) is a split-off taking its parent's id, which comes close to the question left to issue 2430. Requiring
  "either" would add 31 + 52 and leave out H04508-04-02, H22102-04-02, H30511-04-03, H30701-04-04, H31005-04-02; H14109-05-02, H15509-05-02,
  H24502-05-02, H26502-05-04, H27106-05-04.
- Counting only people still in the later household: 2013-14 lists nobody as left or dead, so nothing moves; in 2015-16 (803 such people) all 60
  replaced links stand and one more would be added (H30605-05-01).

### Step B, links from 2013-14 into 2015-16 (not in the brief; found by the same lookup)

The 2015-16 round has no previous-household column. The library reads `-05-NN` as `-04-NN`, but split numbers were reassigned. 60 of 2,872
links are wrong (55 share nobody, 5 a minority) and 57 are missing. 433 of the 3,305 numbers do not exist in 2013-14 and are served as
`H..-04-NN` ids that no 2013-14 household had; 138 of those have nobody known and stay so.

### Rounds checked and left alone

2009-10, 2010-11, 2011-12: no link where most people come from elsewhere; nobody known in 3, 5 and 8 households.
2015-16 to 2018-19 (`t0_hhid`): 0 wrong of 2,574 that can be tested; 198 name no 2015-16 household.
2018-19 to 2019-20 (`hhidold`): 0 wrong. These two rounds change only by following their parent.

## §6 Effect, simulated on the covers

The committed `updated_ids.json` is reproduced exactly before anything is changed. "Right" = no other single household of the earlier round held more
of the later household's people.

| | today | A only | A + B, right link first (**proposed**) | A + B, cover order | A + B, most members first |
|---|---|---|---|---|---|
| ids changed 2013-14 / 15-16 / 18-19 / 19-20 | | 251 / 216 / 195 / 185 | **251 / 291 / 258 / 244** | 258 / 294 / 261 / 248 | 257 / 292 / 259 / 246 |
| wrong links between neighbouring rounds | 256 | 61 | **1** | 1 | 1 |
| right links gained, all pairs of rounds | | 1,518 | **2,224** | 2,303 | 2,275 |
| right links lost, all pairs | | 231 | **198** | 251 | 230 |
| of them, neighbouring rounds | | 3 | **3** | 12 | 10 |
| of them, from 2011-12 on, sharing half the earlier household | | 35 | **6** | 8 | 1 |

`results/lost_links.csv` lists every lost link by scenario, with what the earlier household is linked to instead.

- A alone leaves 61 wrong and breaks 35 strong links that today are right only because the two errors cancel. That is the case for doing B.
- The 3 neighbouring links lost (H13310-04-04, H22110-04-01, H06104-04-03) give way to a household supplying more of the people.
- The 6 strong links lost under the proposal: 302300030404 to H1810403 and its two later rounds (5 of 7 people); 220530013070302 to H1310703 and
  2018-19 (3 of 4); 4023000703 to H2540301 (2 of 4). Today they are right by accident. The first two are lost only because a smaller household
  with a right link comes first, and "most members first" saves them. The third is lost under every order.
- "Most members first" loses 7 neighbouring links the proposal keeps. Each shares one or two people, and in each the id goes to the household holding
  four to eight.
- The one wrong link left is 105300330702, 2010-11 to 2011-12.
- `panel_ids.json` was compared too: reproduced exactly today; after the repair the same 9,510 keys, 791 with another value.
- No duplicate ids, no id on both sides of a round's map, no suffix used by two lineages, the 8 suffixed ids of today unchanged.
- Changed ids, one line each with raw id, old and new served id: `bench/research/uganda_panel_repair/results/changed_ids.csv` (1,044 lines; also
  `_step_A_only`, `_cover_order`, `_most_members`).

## §7 Two households descending from one

`results/collisions.csv`. Step A has 30 (24 with a kept link, 6 between two replaced links), step B 9 with a kept link.
The coordinator counted 27; I have not reproduced that number.

- The brief gives two rules, and here they pull apart. "A genuine link keeps its id" puts the household with the right link first
  (proposed). "The one the present rule would choose among the true descendants" is cover order (`update_id` unchanged), which hands the plain
  id to the replaced household in 7 cases of step A (H18104, H18301, H22303, H23607, H25903, H30511, H32205) and 2 of step B (H13107, H30701),
  so nine households whose link is right would become `X_1`. That also breaks "no right link may be lost" (12 neighbouring links, against 3).
- Following the head would answer otherwise than the proposal in 6 of step A: H02601-04-02 (7 of the 8 former members, against 0),
  H18104-04-02 (5 against 1), H18301-04-01 (5, 1), H22303-04-01 (1, 5), H25903-04-03 (6, 1), H30511-04-01 (8, 1); and in 2 of step B:
  H13107-05-03 (4, 1), H30701-05-01 (4, 2). H32205-04-01 has 8 of 10 members but not the head.
- The cost of the proposal: except in H22303, the household that becomes `X_1` is the larger one. Clearest: 302300030404 stays with one
  person and five of the seven become `302300030404_1`.
- H02601-04-01 is a special case. It is one person who had already left 1021002501 by 2011-12; the head, spouse and seven others are H02601-04-02.
  Every rule except "follow the head" or "most members" leaves the plain id with the one who left.

## §8 Decisions wanted

1. Step B: do it with A? (Recommended: yes.)
2. Plain id: right link first (proposed, the letter of the brief), cover order, or most members first? Cover order is the worst on every count
   of loss. Most members first takes the plain id from eight households with a right link (six in step A, two in step B) and avoids `302300030404_1` and the H02601 case.
3. Missing links: all (36 + 57), only those with the former head or half the people (31 + 52, recommended), or none?
4. The 17 replaced links resting on one person who was not the head: replace (proposed), or give the household no earlier id.
5. H22110-04-01: replace (proposed) or keep.

## §9 What else moves (expected before the build; section 14 has the measured counts and replaces the figures here)

- `v`, `Rural`, weights: joined by round and household, so no value changes; rows move with their ids. `panel_weight` of 2013-14 already
  follows the people (section 4).
- Enumeration area: one per family, so no relinked household's area changes (0 of 215). The 2009-10 fill from 2013-14 (`ea_2013_14`) keys on
  the raw `HHID_old`; any household of the family gives the same area. Leave it. Through the repaired links it would name 58 different households.
- `sampling.yml`, 2013-14: 1,717 linked becomes 1,737; none keeps `v` today, and I expect none after (parish against enumeration area), not measured. 2015-16: 2,537 of 2,872 becomes 2,594 of 2,919.
  212 and 316 area pairs stay one to one.
- `CONTENTS.org`: lines 95, 110, 240, 280, 1949 (counts), 7454 (H30701-04-04 is served as another id). `derivations.yml` 464, 493 and
  `categorical_mapping.org` 1683 describe links by raw `HHID_old`: still true as written; say that the column is positional.
- Tests: `test_sampling.py` 963 and 1152 pin 1,717 and will move. `test_gh689_uganda_ea_psu.py` 285 and 306 and `test_gh1459_uganda_early_ea.py` 71
  link on the raw columns and should not. Household 4083000206, named in two tests, becomes a served id in 2015-16 and
  later; both tests read 2011-12 only, so they do not move.
- Farm-only households (`AGSEC1` without `GSEC1`) are not in the crosswalk. Not traced table by table.
- Open branches 2418, 2423, 2424 (c746bd87e), 2428 and `sync/uga365-20261224` merge cleanly today, but only because this branch has nothing
  except new files. The real test comes after the edits. None touches the id files, `panel_ids.py` or `sampling.yml`. All five touch `CONTENTS.org`, so its lines will need care.
  `uga365` and 2424 edit `uganda.py` near `nonfood_expenditures`; the repair does not need `uganda.py`.

## §10 Not checked

- Whether the 138 households of 2015-16 with nobody known include returning households.
- Links that no person number bears on: 4 recorded links into 2013-14 and 9 into 2015-16 (section 13).
- 2018-19 and 2019-20 households that are only on the farm cover (section 13).
- Who takes the plain id where a 2015-16 household splits in 2018-19 or later: file order, as before (issue 2430).

## §12 The variant chosen (coordinator, 2026-12-24)

1. Steps A and B together.
2. Two households descending from one: the plain id goes to the one holding the **former head**; if the head is in neither or not found, to the one with
   the right recorded link, then to the one with most members. **This overrides the brief's "a household whose link is genuine keeps its id"**, because the
   maintainer has said the id must follow the head, and these ids would otherwise change twice. Only collisions this repair touches are treated so.
3. Missing links are added only where the later household holds the former head.
4. A replacement resting on one person who was not the head is dropped: no earlier id, the household keeps its own number (17, step A).
5. H22110-04-01 keeps its recorded link.

"Former head" = the head in the last round the earlier household was listed with someone present. In the later round the head must be present;
marked as left or dead does not count.

| | right link first (section 6) | **chosen variant** | with the two suggestions below |
|---|---|---|---|
| ids changed 2013-14 / 15-16 / 18-19 / 19-20 | 251 / 291 / 258 / 244 | **250 / 281 / 249 / 236** | 252 / 285 / 252 / 239 |
| wrong links between neighbouring rounds (256 today) | 1 | **1** | 1 |
| right links gained, all pairs of rounds | 2,224 | **2,194** | 2,217 |
| right links lost, all pairs | 198 | **226** | 226 |
| of them, neighbouring rounds | 3 | **9** | 9 |
| of them, from 2011-12 on, sharing half the earlier household | 6 | **5** | 5 |
| ids with a suffix, 2013-14 / 15-16 / 18-19 / 19-20 | 30 / 38 / 35 / 32 | **14 / 21 / 22 / 20** | 14 / 16 / 18 / 16 |

Checks on both variants: no id given twice in a round; no id carried by a household that does not descend from its last holder (the same test finds
274 such cases in the ids served today); no id on both sides of a round's map; the 8 suffixed ids of today unchanged.

**Files.** `results/changed_ids_final.csv` (1,016 lines), `collisions_final.csv`, `log_final.txt`; the scenario `final: former head first` in `lost_links.csv`.
The version with the suggestions: the same names with `_suggested`.

- **Collisions:** 14 in step A, 9 in step B. The former head is found in all 23, so the fallback is never used. In 8 the head takes the plain id
  from a right link: H02601-04-01, H18104-04-03, H18301-04-05, H22303-04-02, H25903-04-04, H30511-04-02; H13107-05-04, H30701-05-03.
- **The case that costs most:** 3173001103. The head moved alone (among people known) to H22303-04-01; five of the six stay together in H22303-04-02 and become
  `3173001103_1`, then in every later round. That is 4 of the 5 strong links lost. The fifth is 4023000703 to H2540301, lost under every order.
- **Missing links:** 30 in step A and 50 in step B, against the 29 and 51 expected. H07502-04-06 is new: it holds the head of 3010830020020503, which
  H07502-04-02 (one of the 17) had claimed. H22404-05-02 falls out: the head is on its list but marked "left permanently", and one of three people remains.
- **Left out though they hold half the people:** H03605-04-02 (4 of 5), H10803-04-03 (2 of 4), H28506-05-02 (9 of 10).
- **Dropped 17:** each keeps its own number, and only its own descendants carry that number later. No collision.

### Two suggestions, approved and applied

a. **Point 3, the three left out.** Their former head is in no 2013-14 or 2015-16 household at all, so following the head can never link them, and nobody
   else claims the earlier household. Point 2 falls back on the people when the head is not found; point 3 has no fallback. H28506-05-02 is nine of ten
   people of 4083000206 and would stay cut off from its earlier rounds, as it is today. I would add the three.
b. **Point 4 for step B.** Six replaced links there rest on one person who was not the head (H08409-05-02, H25610-05-02, H25610-05-03, H25706-05-04,
   H28207-05-02, H30701-05-04), the same class as the 17. One of them, H30701-05-04, takes the plain id 4113000601 although the head is in H30701-05-05. I would drop
   the six, and H30701-05-05 then gets the id. They must be served under the raw 2015-16 id (`H0840902`): the form used today (`H08409-04-02`) names a
   2013-14 household they do not come from.

## §13 The audit's 260 households

The panel-link audit (`research/panel-link-audit-20261224` at 0076fe927) lists 260 households whose former head heads the later household but which
get a new id. After the repair **45 remain**. `reconcile.py`; `results/reconciliation_260.csv` has one line for each.

| into | listed | one id after the repair | remain |
|---|---|---|---|
| 2009-10, 2010-11 | 2 | 2 (they already had one id; the audit had set the links aside) | 0 |
| 2013-14 | 162 | 161 | 1 |
| 2015-16 | 53 | 52 | 1 |
| 2018-19 | 43 | 0 | 43 |

- **H13205-04-02 (2013-14)** joins two earlier households, five known people from each. It keeps its right recorded link, 205300170503, whose former head it
  also holds. The head of 2053001705 is there too, and that id has no later holder. Two former heads in one household: a question for issue 2430.
- **H2560903 (2015-16)** holds both people of H25609-04-04, its head included. The link stays with H25609-05-04 because nobody in that household can be looked up,
  and the approved rule keeps a recorded link when nobody is known. See the open suggestion below.
- **The 43 of 2018-19** are on the farm cover `AGSEC1` and in the roster, but not on `GSEC1`, which is all the crosswalk reads. They look like true links:
  `AGSEC1.t0_hhid` names the audit's household for 43 of 43; all 213 of their 281 people who can be found in 2015-16 were in that household;
  its former head heads each of them; nobody else claims any of the 43; sex agrees for 98.9% of 182 people (99.2% for ordinary links) and age is 0 to 5 years later for all 177.
  28 are followed in 2019-20. **Not added: the coordinator asked to see them first.** `results/agsec_only_2018_19.csv` lists them with the 23 other households only on `AGSEC1`,
  66 in all: 58 name a 2015-16 household, 8 do not, and one of the 58 (H2620907) is also claimed on `GSEC1`.
  A caveat: `AGSEC1.t0_hhid` is not followed for `ea` (ruling 2026-11-04) because it differs from `GSEC1.t0_hhid` on 86 of the 3,176 households on both. Those 86 values are short numbers, never a 2015-16 id.

**Open suggestion, not applied.** Nine recorded links into 2015-16 are kept with nobody known (four into 2013-14). In five of the nine the former head is found in another household of
the family: H12905-05-02 (in -05-03), H19504-05-02 (-05-01), H25609-05-04 (-05-03), H26206-05-02 (-05-03), H32104-05-02 (-05-01). Giving the link to the household with the
head would change the approved list, so it is left for a decision. In step A there is no such case.

## §14 What was built, and the checks

**Files.** `panel_ids.py` holds the rule and refuses a release whose counts differ, an id given twice, or an id that is both renamed and a target. It writes
`panel_ids.json`, `updated_ids.json` and `household_links.csv`, one line per household with its evidence. `uganda.Waves` no longer names a column for 2013-14 and 2015-16.
The rule is registered as `Uganda::panel_ids::links-by-person-number`. `make panel-ids` reproduces the three files byte for byte.

**The list.** The built crosswalk changes 252 / 285 / 252 / 239 ids, and the changed ids are exactly `changed_ids_final_suggested.csv` (1,028 lines), in the json and in the served `sample()`.
`panel_ids.json` and `updated_ids.json` equal the simulation of section 12, so its counts of links before and after hold for the build.

**Cold builds, base 48d407485 against this branch** (`compare_builds.py`, `results/log_compare_builds.txt`). 39 calls: every declared Uganda table, the derived tables, and the
other modes of the food tables. After the approved renaming every row and every value is equal in all 39 (5.7 million rows), bit for bit in the 37 that name households; in `nutrition` 0 of 356,655 cells differ. No row was dropped or collapsed, before or after. No table serves an id the crosswalk renames,
including the 13 whose scripts read `updated_ids.json` themselves.

| table | rows | households renamed 2013-14 / 15-16 / 18-19 / 19-20 |
|---|---|---|
| `anthropometry` | 29,553 | 115 / 108 / 246 / 233 |
| `assets` | 116,808 | 250 / 284 / 232 / 218 |
| `cluster_features` | 4,964 | none |
| `crop_disposition` | 998,546 | 178 / 222 / 212 / 191 |
| `crop_production` | 156,351 | 178 / 222 / 212 / 191 |
| `earnings` | 21,719 | 240 / 280 / 249 / 218 |
| `enterprise_income` | 13,935 | 252 / 147 / 50 / 96 |
| `fct` | 15 | none |
| `food_acquired` | 356,836 | 252 / 284 / 252 / 236 |
| `food_expenditures` | 247,730 | 251 / 281 / 249 / 233 |
| `food_prices` | 348,621 | 246 / 279 / 249 / 232 |
| `food_quantities` | 356,752 | 252 / 284 / 252 / 236 |
| `household_characteristics` | 24,364 | 252 / 285 / 252 / 237 |
| `household_geovariables` | 8,541 | none |
| `household_rainfall` | 46,524 | none |
| `household_roster` | 144,704 | 252 / 285 / 252 / 237 |
| `housing` | 24,210 | 252 / 284 / 252 / 237 |
| `income` | 15,375 | 172 / 197 / 126 / 143 |
| `individual_education` | 46,526 | 240 / 270 / 233 / 222 |
| `interview_date` | 24,275 | 252 / 284 / 252 / 238 |
| `labor` | 14,561 | 0 / 0 / 242 / 232 |
| `livestock` | 27,073 | 132 / 147 / 138 / 150 |
| `members_present_last7days` | 15,382 | 251 / 0 / 252 / 237 |
| `months_food_inadequate` | 14,796 | 252 / 284 / 0 / 0 |
| `nonfood_expenditures` | 251,587 | 252 / 284 / 252 / 237 |
| `nutrition` | 23,777 | 246 / 279 / 249 / 232 |
| `people_last7days` | 99,578 | 252 / 285 / 252 / 236 |
| `plantings` | 33,624 | 0 / 0 / 213 / 194 |
| `plot_features` | 43,439 | 185 / 230 / 218 / 197 |
| `plot_inputs` | 149,278 | 183 / 228 / 213 / 194 |
| `plot_labor` | 177,023 | 183 / 228 / 178 / 194 |
| `sample` | 24,561 | 252 / 285 / 252 / 239 |
| `shocks` | 14,557 | 74 / 75 / 106 / 91 |

This is the comparison with 48d407485. At the last merge `nonfood_expenditures` has 249,735 rows (#2424) and `plantings` 166,007 (#2452, #2459; households renamed 183 / 228 / 213 / 194), and there is a new table, `farm_participation` (#2428), with 135,202 rows and all of the renamed households.
A table lists fewer households than 252 / 285 / 252 / 239 where it does not record them all. `cluster_features` has no household; `household_geovariables` and `household_rainfall` stop at 2011-12.

**Other reads**, each against the cold frame, in fresh processes, for the same 39 calls. Warm: equal. `assume_cache_fresh=True`: equal. `Feature()`: the same number of rows and the same ids.
One-wave requests: equal to the slice of the all-wave call, for every table with a round. A one-wave frame leaves out a column that is blank in the whole round (`Derivation` in `household_roster`, `plot_features` and `cluster_features`; the coordinates in `cluster_features` 2019-20). Development does the same, in the same rounds.

**`id_walk`.** On 9 tables read four ways (cold, again, `assume_cache_fresh`, `Feature()`), each round is renamed once when it is built and not again, and no served id is one the map renames (0 of 36 reads).
In `nutrition` the later reads put 23,760 rows in another order; no id changes. `check_panel_consistency`: no failure; the same two warnings as before the repair, with fewer inconsistent endpoints (579 of 9,504 earlier ones, was 631 of 9,510). The served roster has 24,405 households before and after, the same number in each round. Both sides were read through the API from a fresh root.

**Merged with development twice.** At 98642e781 (shared changes that concern frames of several countries) a cold build of all 39 calls equals the build before it, cell for cell.
At 555f16471, which holds #2424, 38 of 39 are again equal and `nonfood_expenditures` differs, as #2424 intends. That table was built on development 555f16471 too: 249,735 rows, equal after the renaming,
checked with an id map made from the two json files instead of from `compare_builds.py`.

**Pinned files.** `tests/fixtures/uganda_baseline.json`: the content hash of 14 of the 17 country files moves, and no shape, column or dtype. A cold build of 48d407485 reproduces all 17 old pins, nutrition under
both CPU kernels. `fct` moves though it holds no household: its food columns come in order of first appearance, and its values are identical.

**Cache keys.** All 34 Uganda table keys and all 272 Uganda wave keys move, and no key of another country (587 tables, 2,489 waves, 53 build and 38 import fingerprints).
Control: one line added to `uganda.py` moves the same 34 and 272.

**Counts that moved in the notes.**

| | before | after |
|---|---|---|
| 2011-12 to 2013-14, linked households in `sample()` (none keeps `v`, a parish against an enumeration area) | 1,738 | 1,758 |
| the same, in both rosters | 1,717 | 1,736 |
| 2013-14 to 2015-16, linked households that keep `v` | 2,537 of 2,872 | 2,591 of 2,913 |
| households with an enumeration area on both sides, 2011-12 to 2013-14 | 1,717, 212 pairs one to one | 1,736, the same 212 pairs |
| the same, 2013-14 to 2015-16 | 2,872, all keep it | 2,913, all keep it |
| households in the roster of all eight rounds | 1,186 | 1,212 |
| `panel_weight` on both sides, 2011-12 to 2013-14 | 1,614 of 1,738 | 1,631 of 1,758 |
| the same, 2013-14 to 2015-16 | 1,817 of 2,872 | 1,842 of 2,913 |

`sampling.yml` has 1,735 for 2011-12 to 2013-14: its count, pinned by `test_sampling.py`, leaves out household 2107100010610, whose 2013-14 cover gives no location. At 2013-14 to 2015-16, 322 of 2,913 change `v` (335 of 2,872 before), over 269 pairs of clusters.
A household keeps its `v` and its weights in every round; only the id beside them changes. No boundary changes its kind in `sampling.yml`.

**Found while building: the 2009-10 `ea` fill.** `Uganda::sample::ea-same-household` (GH #1536) takes 22 of its 514 labels from 2013-14 through `HHID_old`. For 9 of the 22 that is another household of
the family. The value is right all the same, because a family has one enumeration area, and nothing served changed. The notes now say "family". One more 2009-10 household, 208100010910, could take a
label (141) by its repaired link. Neither is changed here.

**Families.** In all 1,816 households of 2013-14 with a recorded and a new link, both are in the same family; the same holds for every 2015-16 household.

**Tests.** `tests/test_gh2425_uganda_panel_links.py`: 27 tests, 8 of them with data, which look every person up again with separate code. Ten mutants, all caught: the old crosswalk put back, the recorded link always kept, a link
dropped when nobody is known, a link on one person, the head not first, people who left counted, a link to a household already carried, the decision on H22110-04-01 dropped, `HHID_old` offered again, one line of the table edited.
The served tests fail on the frames of the old crosswalk, two of three.
At 591476b49, after CI's own Uganda prebuild and through the shard plugin: 426 passed, 5 skips, all declared (new file, pins, tables, derivations, nonfood, enumeration areas, `id_walk`, crosswalk files). With all 17 pinned tables built, the pin file has 67 passed and no skip.
The other Uganda data tests at 618ffd8b8: 480 and 573 passed, no failure, every listed file ran. `test_sampling.py`: 453 passed. Unit tier without credentials: at 591476b49, 1,037 files and 31,245 cases: 23,663 passed, 7,573 skipped, 4 expected failures, 5 failed.
All 5 ran out of a fixed time limit on busy nodes, and none concerns the links: two `git` calls over 10 s (`test_pr_docs_lane.py`), two Mali builds over 75 s, and one cache test over 180 s (`test_country_cache_dependencies.py`, which development fails too, in two cases).
Each passes on this branch when run again. The cache file: 21 passed with the usual limit, and the case that failed takes 90 s here against 126 and 221 s on development 555f16471. The Mali cases take 96 and 111 s here and 106 and 107 s there, and fail there too on a busy node.
The 46 other data test files that mention Uganda, at 6620f053c, and four `test_gh637*` files at the last merge: no failure (three of the 46, 197 tests, in a second run, because the first ran out of memory in them).
Some tests skip when a table is not built. Those for Uganda were run again at the last merge with their tables built, `test_panel_attrition.py` among them, and pass.
Not run: `test_uganda_api_vs_replication.py` (15 tests), which needs a replication package that is not on this machine.
Two larger runs were killed for memory partway and are not counted; what they left out was run again in smaller parts.

**Third merge, development dc34b5ec0.** No Uganda file, no Uganda cache key (30 tables, 240 waves). After CI's Uganda prebuild 859 passed, 5 declared skips; with all 17 pinned tables built, every pin holds (67 passed, no skip).

**Fourth merge, development 76ab97eab (#2411, #2419, #2439, #2442, #2443).** #2443 serves the reported kilogram factors of 2005-06 and 2009-10 in Uganda's `crop_production`. All 39 calls were built cold again (commit 8f03892c8). 37 equal the first build of this branch cell for cell;
the two others are the tables development changed, `crop_production` (#2443) and `nonfood_expenditures` (#2424). Both were built on development 76ab97eab as well and are equal after the renaming, with an id map made from the two `updated_ids.json`:
156,351 rows, 5,129 with a changed id; 249,735 rows, 11,159 with a changed id (`compare_with_development.py`, `results/log_compare_with_development.txt`).

**Fifth merge, development b5cbfe7a4 (#2450, #2452, #2455, #2462).** #2452 serves Uganda's `plantings` from 2009-10 on (137,941 rows, 33,624 before), so it now holds rounds whose ids change. All 39 calls were built cold once more, at 8826c0937. 37 equal the build before this merge cell for cell.
`plantings` equals development's own build after the renaming: 5,426 rows with a changed id. In `plot_inputs` 11 seed rows of 2013-14 have the crop `Watermelon` where they had `790`, as #2452 says; no id moves.
Tests at 8826c0937, with data and every table built: the changed files, the pins and the tests nearest to the merge, 20 files, 1,383 passed, no failure, no skip.

**Last merge, development 1f2ab43e6 (#2428, #2434, #2441, #2459, #2461).** #2428 adds the table `farm_participation` (135,202 rows, every round) and #2459 the 2005-06 round of `plantings` (166,007 rows now). All 39 calls and the new table were built cold at 946cfcdf2.
38 equal the build before this merge cell for cell; `plantings` moved as #2459 intends. `plantings` and `farm_participation` equal development's own builds after the renaming: 5,426 and 5,618 rows with a changed id, and in `farm_participation` 252 / 285 / 252 / 239 households, all of them.
Tests at 946cfcdf2, with data and every table built: 24 files (the changed ones, the pins, the older tests nearest to the merges, and the participation tests, which take household ids from the raw files through `updated_ids`): 1,871 passed, no failure, no skip.

**Older tests that expect an id.** No test, fixture or note names an id that changes, apart from the new test file, on purpose (searched for the old and the raw form of all 1,028). The crosswalk files are the same, line for line, as when the data tests above ran.
The changed test files and the older ones that build household ids or read `updated_ids`, 57 files, ran again at 8f03892c8 with data and with every Uganda table built: 2,343 passed, no failure, no skip. Among them are 20 tests in three files
(`test_gh2126_uganda_unchanged_carry.py`, `test_gh2293_uganda_plantings.py`, `test_uganda_plot_labor_flag.py`) that have no `requires_s3` mark and skip without credentials, so the unit tier does not run them.

## §11 Draft PR body

**Uganda: households are linked across 2013-14 and 2015-16 by the people in them**

Addresses #2425.

**What was wrong.** Uganda's links into 2013-14 used `HHID_old`, and those into 2015-16 used `hh`. When a family has split into several households, `HHID_old` does not say which one a household came from: it follows the order of the list. So a split-off household could be given the main household's id, and the main household a new one. Both columns name the right family.

**What changes.** The link now follows the people. The survey gives each person a number that lasts across rounds.

- A household goes to the earlier household that most of its known people came from.
- One person is not enough to make a link, unless that person was the head.
- If several households come from one, the one with the former head takes the plain id.
- Where nobody in a household can be looked up, the recorded link stays (4 households in 2013-14, 9 in 2015-16).
- One link is kept by decision: H22110-04-01.

| | 2013-14 | 2015-16 | 2018-19 | 2019-20 |
|---|---|---|---|---|
| households whose id changes | 252 | 285 | 252 | 239 |

2018-19 and 2019-20 change only because their links pass through 2015-16. `household_links.csv` lists every link into 2013-14 and 2015-16 with its evidence: the people shared, and where the former head is.

**Effect on the links**

- Links between neighbouring rounds in which no person is shared: 256 before, 1 after (H22110-04-01).
- Ids carried by a household that does not descend from the first holder: 274 before, 0 after.
- Households in the roster of all eight rounds: 1,186 before, 1,212 after.
- Over all pairs of rounds, 2,217 right links are gained and 226 are lost. Of the 226, 9 are between neighbouring rounds. In 191 of them the earlier household is now linked to another household of the split family; 182 of the 226 rest on one person. `lost_links.csv` lists them.

**Effect on the tables**

- Only `i` changes. Cold builds of every Uganda table and the derived tables (39 calls, 5.7 million rows) equal the builds of 48d407485 after the renaming, to the last bit. No row is lost or added.
- `fct` has no household. Its values are the same, but its food columns come in another order, because they follow the order of the households.
- All tables were built again after merging development 1f2ab43e6. Development had changed `crop_production` (#2443), `nonfood_expenditures` (#2424) and `plantings` (#2452, #2459) and added `farm_participation` (#2428); each equals development's own build after the renaming. #2452 also gives 11 seed rows of `plot_inputs` the crop name Watermelon. Nothing else moved.
- A household keeps its weights and its cluster `v` in every round. More of them can now be compared: `panel_weight` is there on both sides for 1,631 households from 2011-12 to 2013-14 (was 1,614), and for 1,842 from 2013-14 to 2015-16 (was 1,817).
- `sampling.yml`: still no linked household keeps `v` into 2013-14, and 88.9% keep it into 2015-16 (was 88.3%). No boundary changes its kind.

**If you have used the old ids,** `changed_ids_final_suggested.csv` gives the old and the new id of each household.

The csv files are in `bench/research/uganda_panel_repair/results/`; `household_links.csv` is in `lsms_library/countries/Uganda/_/`.

**Not in this PR**

- 43 households of 2018-19 still get a new id though they look like true links. They are on the farm cover page but not on the household cover page, which is the one the links read.
- Five of the nine links kept with nobody known have the former head in another household of the family.
- Which household takes the plain id after a split in 2018-19 or later: #2430.

**Checks**

- Warm reads, `assume_cache_fresh` and `Feature()` serve the same ids as a cold build. A request for one round equals that round's part of the full table.
- Cache keys move for all Uganda tables and for no other country, so Uganda rebuilds once.
- `tests/test_gh2425_uganda_panel_links.py` looks each person up again with separate code. Ten deliberate faults were put in, and all were caught.
- `uganda_baseline.json`: 14 content hashes move, among them the pair for `nutrition` (one per kind of processor), which `test_uganda_invariance_hash_variants.py` also holds. No shape, column set or type moves. A build of 48d407485 gives all 17 old hashes.
- No older test expected an old id, so none needed a correction. The tests that build household ids or read `updated_ids` were run with data and every Uganda table built.
- The tests that read Uganda data pass, except `test_uganda_api_vs_replication.py`, which was not run: it needs a replication package that is not on this machine. The unit tests without credentials: 23,663 passed. 5 ran out of time on busy machines and pass when run again or given more time.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

## Scripts

`bench/research/uganda_panel_repair/`: `links.py` (reads, rule, simulation), `plan.py` (scenarios, collisions, changed ids), `evidence.py`, `notes.py`;
logs in `results/`. Run `plan.py` first (it writes the csv files the others read), then `evidence.py`,
`notes.py`, `final.py` and `final.py head+`. `reconcile.py` is section 13. They compare with the crosswalk of 726350aa9, before the repair. Each runs in under a minute; they need PYTHONPATH and LSMS_COUNTRIES_ROOT on this checkout and a private `LSMS_DATA_DIR`.
