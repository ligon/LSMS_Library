# Plan - #2290 `household_residence` for Tanzania

Plan only: no table, script, YAML or test was changed. Base `864f6fc01`, 2026-12-24.
The maintainer adopted the table (ruling 21) and ruling 16 on 2026-12-23 with
"all as recommended". The full text of the latter is "16. ward codes: not now."

This extends the evidence ledger `.coder/ledger/2290-tanzania-residence.md` at commit
`19246c37d` (branch `sweep/tanzania-residence-2290-20261222`, not merged), which covers
2014-15, 2019-20 and 2020-21 in detail. New here: rounds 1 to 3, the released points
already held, the interviewer manual's definitions, and the fit with Malawi's table.
Its main counts were recomputed with separate code and agree.

## 1. In brief

1. Every follow-up round records whether the household is where it was. The question
   differs by round, and each answer is relative to the previous round of that sample.
2. In the last two rounds the fields disagree, so some households must stay unknown.
3. Weather can be matched below the district for more households than the issue
   expects. Released, displaced points exist for 2008-09 to 2012-13 (files we hold) and
   for the 2014-15 Refresh sample. The World Bank also publishes the Refresh points inside
   its harmonised LSMS-ISA file, and we hold a reference copy: they match our cover on all
   3,352 households, one point for each of the 419 clusters.
4. The negative result is narrower than the earlier ledger's. Below the district nothing is
   supported for movers, split-offs, boosters and unknowns in 2019-20 and 2020-21, nor for
   Extended households that moved.
   No table serves Tanzania's points today: a ruling on #449 excluded coordinates.
5. Malawi's `household_residence` is built on `sweep/malawi-baseline-distance-20261224`
   and registers the table. Tanzania adds columns to that entry and goes after it.

## 2. What each round records

One row per household; the household key is unique in every cover.

| round, sample | households | question | compared with |
|---|---|---|---|
| 2008-09 | 3,265 | none | nothing earlier |
| 2010-11 | 3,924 | `hh_a11`: original in same location / original in new location / split-off | 2008-09 |
| 2012-13 | 5,010 | `hh_a10` original / split-off; `hh_a11` same location / local tracking / distance tracking | 2010-11 |
| 2014-15 Extended | 989 | as 2012-13, but the form and label say "in same DWELLING" | 2012-13 |
| 2014-15 Refresh | 3,352 | none: new sample | nothing earlier |
| 2019-20 (Extended) | 1,184 | `hh_a10`, `hh_tracking_status`, `loc_info`; blank status for split-offs | 2014-15 |
| 2020-21 (Refresh, booster) | 4,709 | the same, and `tracking_class` | 2014-15 |

The last two rows list the released fields. Both printed forms still ask question 11
(same dwelling, local tracking, distance tracking). Its answer is absent from the files.

Blanks: 2010-11 has a few (<5) with a blank or an undocumented code 6. `hh_tracking_status` is blank
for 1,818 households in 2020-21, 545 of them boosters. The rest are complete.

The documents define tracking in slightly different ways:
- round 4 interviewer manual, p. 19: local tracking is a move to "a new location that is
  less than an hour away within the same EA";
- 2019-20 guide, p. 9: "within one hour driving distance from the original cluster";
- the 2020-21 status codes say "within or near" the EA.

So a "new location" may be close by, inside the EA or not. In 2012-13, 18 of 406 locally
tracked original households are in another district than in 2010-11 (90 of 132 for
distance tracking; 21 of 3,121 for same location).

`loc_info`. The 2019-20 guide (p. 14) says it "distinguishes whether or not a household was
in the same physical location as the previous round". "NO" means a new address was entered,
"YES" that the household "confirmed they are in the same location". The file's label is
"Was location information verified?". In 2019-20 the 858 originals follow the guide on the
address: "no" always has a new address, "yes" never. But the answer and the tracking status
disagree for 99 of them. In 2020-21 it is "yes" for 1,063 split-offs. So the plan uses both
fields together. The exception for tracked households is described below.

### Where the household lives now, and where it was sampled

- Sampled: `clusterid`, already served as `sample().v`. Movers and split-offs keep it.
- Lives now: region and district are complete in every cover except 2019-20. There a
  current address is entered for 542 households. For the other 642 only the address
  preloaded from 2014-15 exists; the interviewer verified it for all 642, but 31 of
  them are also recorded as found at a *new* location. District is missing for <5 households.
- 2010-11 district is a code whose name the library constructs (CONTENTS.org, #1441).

## 3. What can be established

Rule. The status compares an *original* household with its own previous round. A split-off
is a new household, so the comparison does not apply. Where two or more rows claim the same
previous household as originals, none is decided; a row claims it if `hh_a10` says original,
whatever `tracking_class` says (counting only consistent rows would give 1,759 / 505 / 762
in 2020-21). Conflicting fields are unknown with one exception. The seven tracked
originals in 2020-21 found at a new location with the old address verified are
`new location` because two answers indicate a move. No id, cluster or district match
is ever used as evidence of a move.

| round, sample | same location | new location | unknown | not applicable |
|---|---|---|---|---|
| 2010-11 | 2,699 | 402 | 23 | 800 split-off |
| 2012-13 | 3,111 | 532 | 16 | 1,351 split-off |
| 2014-15 Extended | 614 | 120 | 10 | 245 split-off |
| 2014-15 Refresh | - | - | - | 3,352 no baseline |
| 2019-20 | 611 | 148 | 99 | 326 split-off |
| 2020-21 | 1,754 | 504 | 768 | 1,138 split-off, 545 booster |

- 2019-20 unknown: 68 "original location" with a re-entered address, 31 "new location"
  with a verified address.
- 2020-21 unknown: 468 and 55 of the same two kinds; 187 where `hh_a10` and
  `tracking_class` disagree; 48 tracked but at the original location; and 10
  with no status or repeating an original household.
- 2010-11, 2012-13 and 2014-15 Extended unknown: nearly all repeat an original household;
  a few in 2010-11 have no usable answer.

Repeats: 3,042 of the 3,352 Refresh households were interviewed again in 2020-21, and 907 of
the 989 Extended ones in 2019-20.

What stays unknown for everyone:
- whether the household left and came back between interviews;
- whether a "new location" is a new weather locality;
- residence over two rounds. A chain of "same location" is the user's inference.

### The released distances

- 2010-11, `dist_Y1Y2` (from the 2008-09 location): 0 for 3,497 households, more than 5 km
  for 420, blank for 7, nothing between. 334 households recorded at a *new* location have
  0. So 0 means "under about 5 km", as in Malawi 2019-20, not "did not move".
- 2012-13, `dist_Y1Y3`: also from **2008-09**, while the answer compares with 2010-11.
  Blank for 3,720 of 5,010, including 2,837 of the 3,121 at the same location. It cannot
  share a row with that answer under one `BaselineWave`.

## 4. Weather below the district

"Released" means in a public World Bank file, displaced by the producer.

| round, sample | households | released point | supported by |
|---|---|---|---|
| 2008-09 | 3,265 | 2,990 (409 points) | survey file, held |
| 2010-11 | 3,924 | 3,917 (750) | survey file, held |
| 2012-13 | 5,010 | 4,988 (1,602) | survey file, held |
| 2014-15 Refresh | 3,352 | 3,352 (419) | `npsy4.ea.offset`, not held; same points in the harmonised file |
| 2014-15 Extended | 989 | none of its own | 616 of 618 in the same dwelling can keep their 2012-13 point |
| 2019-20 | 1,184 | none of its own | up to 547 of 611 at the same location, by the World Bank's rule below |
| 2020-21 | 4,709 | none | the 1,754 at the same location can keep their 2014-15 point |

- **Rounds 1 to 3.** The point is a household fact in rounds 2 and 3. In 2010-11 all 2,708
  same-location households with a point share one per cluster, but 58 of 412 movers and 283
  of 795 split-offs have another. A cluster point is wrong for them.
- **The 419 Refresh points: does the key match?** Yes. The file itself (WB 2862,
  `npsy4.ea.offset`) is not held: no sidecar, and `SOURCE.org` says it was left out. The
  World Bank's program `TZA_NPS4_refresh.do` merges it on `clusterid` to the round 4 cover.
  In its output each of our 3,352 households has a point, one per cluster, and no two
  clusters share one. This settles what the earlier ledger could only call very likely.
- **How precise.** Guide, p. 47: 0-2 km urban, 0-5 km rural, up to 10 km for 1% of rural
  clusters, always inside the district. It may cross a ward boundary, so it does not give
  the ward.
- **The World Bank's own rule for later rounds** (`TZA_NPS4.do`, `TZA_NPS5.do`): give an
  Extended household its 2012-13 point unless it was tracked at a distance; in 2019-20 drop
  "new location" and split-offs too. It gives 826 points in 2014-15 and 596 in 2019-20, all
  equal to the 2012-13 point. That includes 87 movers and 123 split-offs in 2014-15. This
  plan would not follow it there: it assumes a place the form did not record.
- **Terms.** They conflict on their face, and I do not interpret them. The 2862 entry has the
  statistics office's conditions: no redistribution without written agreement; aggregate
  reporting only; no links that could identify people. The World Bank's harmonised
  repository, which contains the same 419 points, is marked CC0. Neither mentions derived
  weather.
- **Where the reference copy is**: `/global/scratch/fsa/fc_jevons/ligon/reference/lsms-isa-harmonised/`
  (release v2.0). It is not a library source. Nothing was acquired for this plan.
- **Not to be used**: one 2019-20 module carries undisplaced GPS by mistake. CONTENTS.org
  records that it was reported to the World Bank and is not ingested.

**Documented negative, as things stand.**
- Through the library today, weather cannot be matched below the district in any round,
  because no Tanzania point is served.
- With the released points, it still cannot be for: every household in 2019-20 and 2020-21
  whose residence is new or unknown; split-offs; boosters; and Extended movers.
  For these the current district is the finest supported area.
- Ward codes are no substitute: out by ruling 16, and they do not compare across waves.
- An established household shares its earlier point only as "recorded at the same place at
  both interviews". Weather between the interviews assumes it did not leave and come back.

Rainfall already in the round 1-3 files waits for #2098 (one 2010-11 block under two dates).

## 5. Proposed table

Index `(t, i)`, no `v`, as Malawi registers it. One row per interviewed household in
2010-11, 2012-13, 2014-15, 2019-20 and 2020-21: 3,924 + 5,010 + 4,341 + 1,184 + 4,709 =
**19,168 rows**. 2008-09 has nothing to compare and no rows, as Malawi leaves out 2010-11.

| column | values | status |
|---|---|---|
| `Arm` | `panel` (2010-11, 2012-13), `refresh`, `extended`, `booster` | Malawi's column; three new words |
| `BaselineWave` | the previous round of that sample; blank for 2014-15 Refresh and boosters | Malawi's column |
| `HouseholdStatus` | `original`, `split-off`, `new sample`, `unclear` | new, optional |
| `ResidenceStatus` | `same location`, `new location`, `unknown`, `not applicable` | new, optional |
| `ResidenceBasis` | the recorded answers behind it, closed list below | new, optional |
| `Region`, `District` | where the household lives now, in `cluster_features`' words | new, optional |
| `BaselineDistance` | 2010-11 only: `under 5 km`, `5 km or more`, `unrecorded` | Malawi's column and words |
| `Derivation` | registry key where a value is built from several answers | Malawi's column |

`ResidenceBasis`, in the forms' own words:
`in same location`; `in same dwelling`; `in new location`; `local tracking`;
`distance tracking`; `original location, address verified`; `new location, address re-entered`;
`original location, address re-entered`; `new location, address verified`;
`tracked household, original location`; `tracked household, new location`;
`original and split-off answers conflict`; `several original households`;
`no usable answer`; `split-off household`; `no earlier interview`.

- Source: the Uniform Panel cover for 2010-11 to 2014-15 (one row per household after
  removing lineage repeats), then the 2019-20 and 2020-21 covers. Its answers equal the
  original round 2 and 3 covers on every matched household. It already holds the
  Extended sample and the two corrected round 3 keys that `farm_participation` handles
  for the original files, so none of that code is needed here.
- Checked: after the library's id step, the households equal `sample()`'s exactly in all
  five rounds.
- "Same location" means recorded at the same place at both interviews. The registry note
  must say so, and must say that `new location` can be close by.
- A split-off's recorded tracking answer is not lost: `derivation_inputs` returns it.
- `District` is blank for the 31 households in 2019-20 found at a new location with only
  the old address. The 611 established ones take the verified old address (registry key).
  After review, both region and district are withheld for the 31 and for 58 in 2020-21
  whose address appears to be the old one (see the build ledger).
- A district name can sit under two regions (`Mbozi`): use the pair.

Checked against Malawi's registration (read on its branch; `Feature()` was not run):
- Its comment says "None is a move between two consecutive interviews". Tanzania's status is
  exactly that comparison. Its `BaselineWave` note, "The wave the household's location is
  compared with", does fit. See decision 8.
- Malawi has no `ResidenceStatus` column. The approved note expected `unknown` there.
  Its rows will be blank in `Feature()`, so the column must be optional. Blank then means
  "this country does not say", and `unknown` "the answers do not decide it".
- The design note's `RegionCode` / `DistrictCode` / area vintage are not proposed. The
  codes were renumbered in round 4 and 2019-20, so they do not compare; names do better.
- Malawi's required columns, `Arm` and (in its own scheme) `BaselineDistance`, are met or
  not needed. `BaselineDistance` stays optional in the registry.

Who could fill it next: Uganda 2009-10 (mover / split-off status, and distance from
2005-06) and 2010-11 (its baseline must be settled first); Nigeria 2012-13 and 2015-16
(distance only). This is the design
note's list; I did not open those files. EHCVM panels: not checked.

```python
tza = ll.Country('Tanzania')
r = tza.household_residence(waves=['2020-21'])
r.groupby(['Arm', 'ResidenceStatus']).size()          # counts by sample

# households recorded at the same place in 2014-15 and 2020-21, with their 2014-15 EA
stay = r[r.ResidenceStatus.eq('same location')]
v = tza.sample(waves=['2014-15', '2020-21'])['v'].reset_index()
ea = v[v.t.eq('2014-15')].drop_duplicates('i').set_index('i')['v']
stay = stay.assign(ea_2014=stay.index.get_level_values('i').map(ea))
# a released point per ea_2014 can then be joined from the user's own copy

r_all = tza.household_residence()
r_all.groupby(['t', 'Arm', 'ResidenceStatus']).size()  # repeats by sample and wave

ll.Feature('household_residence')(['Malawi', 'Tanzania'])
```

The join on `i` was tried with today's `sample()`: 1,722 of the 1,754 find their 2014-15 EA,
each the EA of their own round 4 cover. The other 32 are blank, not wrong. There the library's
panel id follows the former head into the split-off (`panel_ids.py`), while the form calls the
household left behind the original. The registry note should say that the status compares the
form's household, not the library's panel id. The build can return the form's previous id through
`derivation_inputs`, which recovers the 32.
[On the ids of #2464 it is 1,723 and 31; see the build ledger.]

## 6. Decisions, each with a recommendation

1. **Which rounds?** All five with a baseline or two samples, not only the three the issue
   names. *Recommend all five*: the 2010-11 and 2012-13 answers are the cleanest.
2. **The strict rule.** 468 households in 2020-21 and 68 in 2019-20 are "original location"
   with a re-entered address. The evidence points both ways. By the 2019-20 guide
   a re-entered address means a new location. But 402 of the 468 have a returning head who reports
   8 or more years in the community. *Recommend unknown*; the basis column lets a user take
   them back in one line.
3. **Split-offs.** `not applicable`, or compare with the household they left?
   *Recommend `not applicable`*, with their own current district served.
4. **Region and district.** *Recommend serving both*, by name. They are the current
   place. The initial comparison found 656 of 4,709 households in 2020-21 in another
   district than their cluster. Withholding old addresses after review gives 655.
5. **The 2010-11 distance.** *Recommend serving it* in Malawi's two bands, and leaving the
   2012-13 one out, because its baseline differs from the row's.
6. **Tanzania's released points, as a separate question.** #449 (2026-12-01) excluded
   coordinates from the geovariables tables. Twelve other countries declare released
   coordinates in `cluster_features`. In Tanzania a cluster point is wrong for movers from
   2010-11 on, so the place would be `household_geovariables`. *Recommend asking it in its
   own issue*, not in this build. Rounds 1 to 3 need no new file.
7. **The 419 Refresh points.** They are the sample the issue asks for first, and the key is now
   shown to match. *Recommend adding the original file (WB 2862) in that same issue*, once
   you have settled which terms govern: the 2862 conditions or the CC0 mark.
8. **The meaning of `BaselineWave`.** *Recommend one column*, "the wave the location is
   compared with", and changing the registry comment: first wave in Malawi, previous
   round in Tanzania. The other choice is a second column for the comparison round.

## 7. Cost, order and tests

- One Tanzania rebuild: every table it declares (30 at this base), whatever the number of
  columns. Registering in `lsms_library/data_info.yml` moved no hash in the earlier probe.
- **Overlap with `farm_participation`** (`sweep/tanzania-participation-20261224`): both edit
  Tanzania's `data_scheme.yml`, `derivations.yml`, `CONTENTS.org` and
  `lsms_library/data_info.yml`. No shared code is needed, because this table reads the Uniform
  Panel cover. Merging them together means one rebuild.
- Order: Malawi's branch first, then this one.
- New code in its own module: `tanzania.py` is digest-pinned.
- Tests: the counts of section 3 per round; `i` equal to `sample()` for the five rounds;
  no `v`; no row decided by an id match; conflicts and repeats stay unknown; no ward,
  village or coordinate column; `cluster_features` and `sample()` unchanged; the
  two-country `Feature()` call.

## 8. What of the issue remains after the build

| request | after the build |
|---|---|
| frame cluster against current area | answered to district |
| tracking class; original, split-off, booster | answered |
| continued residence, unknowns kept | answered |
| ward or other sub-district area | not served (ruling 16) |
| weather below district, Refresh pair | shown to be possible for 1,754 households with public points; not served (decisions 6, 7) |
| Extended sample | possible for stayers by carrying the 2012-13 point; negative for the rest |
| aggregate match and repeat counts by sample and wave | sections 2 to 4 |

So the PR should say "part of #2290", with 6 and 7 moved to their own issue if you agree.

## 9. Not verified

- The original offset file: seen only through the World Bank's harmonised output.
- The actual displacement of any point.
- `Feature()` with both countries, and the fit for Uganda and Nigeria.
- Released points for Extended movers under any other World Bank product.
- The round 3 form's printed wording for `hh_a11`; the words above are the file's labels.
- Whether 2019-20 and 2020-21 district names match `cluster_features`' words everywhere.
- The example calls, except the `sample()` join: the table does not exist yet.
- The rebuild cost, taken from the earlier probe and the hash rules.

## Reproduction

Aggregate-only scripts `m1.py` to `m12.py` with logs:
`/global/scratch/users/ligon/tmp/sue-compute/scripts-tzres/`, run on n0128 at `864f6fc01`.

The 656, the 402, the displacement and the 2862 terms are the earlier ledger's.

## Carried over, unrelated

- #2340 residual (EthiopiaRHS): the food table says `Noug/Suf`, which now holds only noug
  codes; the community price table says `Noug`. No ruling yet.
