# Plan - #2290 `household_residence` for Tanzania

Plan only: no table, script, YAML or test was changed. Base `864f6fc01`, 2026-12-24.
In force: the table is adopted (ruling 21); ward codes are not served now (ruling 16).

This extends the evidence ledger `.coder/ledger/2290-tanzania-residence.md` at commit
`19246c37d` (branch `sweep/tanzania-residence-2290-20261222`, not merged), which covers
2014-15, 2019-20 and 2020-21 in detail. New here: rounds 1 to 3, the released points
already held, the interviewer manual's definitions, and the fit with Malawi's table.
Its main counts were recomputed with separate code and agree.

## 1. In brief

1. Every follow-up round records whether the household is where it was. The question
   differs by round, and each answer is relative to the previous round of that sample.
2. In the last two rounds the fields disagree, so some households must stay unknown.
3. Weather can be matched below the district for 2008-09, 2010-11 and 2012-13 with
   files we already hold: they carry released, displaced points for almost every
   household. No table serves them, because a ruling on #449 excluded coordinates.
4. For the 2014-15 Refresh sample the 419 points are released but not held. For the
   Extended sample from 2014-15 on no point is released: a documented negative.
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

Blanks: 2010-11 has a few (<5) with a blank or an undocumented code 6. `hh_tracking_status` is blank
for 1,818 households in 2020-21, 545 of them boosters. The rest are complete.

What the words mean, from the round 4 interviewer manual (questions 10-12):
- *local tracking*: moved to a new place under an hour away **within the same EA**;
- *distance tracking*: more than an hour away, or found by the distance team.

So "new location" does not mean "left the area". The rule was not always followed: 18 of
406 locally tracked original households in 2012-13 are in another district than in
2010-11 (90 of 132 for distance tracking; 21 of 3,121 for same location).

`loc_info` is not a residence answer, whatever the guides say. Its label is "Was
location information verified?", and in 2020-21 it is "yes" for 1,063 split-offs.

### Where the household lives now, and where it was sampled

- Sampled: `clusterid`, already served as `sample().v`. Movers and split-offs keep it.
- Lives now: region and district are complete in every cover except 2019-20. There a
  current address is entered for 542 households. For the other 642 only the address
  preloaded from 2014-15 exists; the interviewer verified it for all 642, but 31 of
  them are also recorded as found at a *new* location. District is missing for <5 households.
- 2010-11 district is a code whose name the library constructs (CONTENTS.org, #1441).

## 3. What can be established

Rule. The status compares an *original* household with its own previous round. A split-off
is a new household, so the comparison does not apply. Where two or more rows claim to be
the same original household, none is decided. Conflicting fields are unknown. No id,
cluster or district match is ever used as evidence.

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
- 2010-11, 2012-13 and 2014-15 Extended unknown: 21, 16 and 10 repeat an original
  household; the rest of 2010-11's 23 have no usable answer.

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

| round, sample | released point | held | households with a point |
|---|---|---|---|
| 2008-09 | one per EA, 409 | yes | 2,990 of 3,265 |
| 2010-11 | 750 distinct | yes | 3,917 of 3,924 |
| 2012-13 | 1,602 distinct | yes | 4,988 of 5,010 |
| 2014-15 Refresh | one per EA, 419 | **no** | 3,352, if the file joins as expected |
| 2020-21 | none | - | 1,754 could use their 2014-15 EA's point |
| Extended, 2014-15 and 2019-20 | **none released** | - | 0 |

- **Rounds 1-3.** In 2010-11 all 2,708 same-location households with a point share one
  point per cluster. 58 of 412 movers and 283 of 795 split-offs have another. The point is
  therefore a *household* fact in rounds 2 and 3. A cluster point is wrong for movers.
- **The 419 points (WB 2862, `npsy4.ea.offset`).** Not held: no sidecar, and `SOURCE.org`
  says it was left out of the selection. The catalogue lists 419 rows, `clusterid`, ward
  and cluster type, and a modified point. Our cover has 419 clusters of 8 households, and
  the counts by type agree. So the key very probably matches one to one; only the file can
  prove it. The guide (p. 47) gives the displacement: 0-2 km urban, 0-5 km rural, up to
  10 km for 1% of rural clusters, always inside the district. Page 35 names a `y4_hhid`
  key; the catalogue contradicts that.
- **Terms.** NBS conditions in the 2862 entry: no redistribution without written
  agreement; aggregate reporting only; no linking that could identify individuals or
  organisations. They do not mention displaced points or derived weather. This is quoted
  in the earlier ledger, not interpreted.
- **Documented negative.** For the Extended sample in 2014-15 and 2019-20 no point is
  released. Its cluster id does not give the address, and ward codes are out by ruling 16
  (they also do not compare across waves). District is the finest supported level. The
  same holds in 2020-21 for movers, unknowns, split-offs and boosters.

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

- "Same location" means recorded at the same place at both interviews. The registry note
  must say so, and must say that `new location` can be inside the same EA.
- A split-off's recorded tracking answer is not lost: `derivation_inputs` returns it.
- `District` is blank for the 31 households in 2019-20 found at a new location with only
  the old address. The 611 established ones take the verified old address (registry key).
- A district name can sit under two regions (`Mbozi`): use the pair.

Checked against Malawi and `Feature()`:
- Malawi has no `ResidenceStatus` column. The approved note expected `unknown` there.
  Its rows will be blank in `Feature()`, so the column must be optional. Blank then means
  "this country does not say", and `unknown` "the answers do not decide it".
- The design note's `RegionCode` / `DistrictCode` / area vintage are not proposed. The
  codes were renumbered in round 4 and 2019-20, so they do not compare; names do better.
- Malawi's required columns, `Arm` and (in its own scheme) `BaselineDistance`, are met or
  not needed. `BaselineDistance` stays optional in the registry.

Who could fill it next: Uganda 2009-10 (mover / split-off status, and distance from
2005-06) and 2010-11 (its baseline must be settled first); Nigeria 2012-13 and 2015-16
(distance only). Ethiopia releases nothing I know of. EHCVM panels: not checked.

```python
tza = ll.Country('Tanzania')
r = tza.household_residence(waves=['2020-21'])
r.groupby(['Arm', 'ResidenceStatus']).size()          # counts by sample

# households whose 2014-15 EA is still where they live
stay = r[r.ResidenceStatus.eq('same location')]

ll.Feature('household_residence')(['Malawi', 'Tanzania'])
```

## 6. Decisions, each with a recommendation

1. **Which rounds?** All five with a baseline or two samples, not only the three the issue
   names. *Recommend all five*: the 2010-11 and 2012-13 answers are the cleanest.
2. **The strict rule.** 468 households in 2020-21 and 68 in 2019-20 are "original location"
   with a re-entered address. Most look like stayers: 402 of the 468 have a head
   who reports 8 or more years in the community. *Recommend unknown*; the basis
   column lets a user take them back in one line.
3. **Split-offs.** `not applicable`, or compare with the household they left?
   *Recommend `not applicable`*, with their own current district served.
4. **Region and district.** *Recommend serving both*, by name. They are the current
   place, which `cluster_features` is not: 656 of 4,709 households in 2020-21 are in
   another district than their cluster.
5. **The 2010-11 distance.** *Recommend serving it* in Malawi's two bands, and leaving the
   2012-13 one out, because its baseline differs from the row's.
6. **Released points for rounds 1 to 3.** They answer the weather request with files we
   hold. The #449 ruling of 2026-12-01 excluded coordinates; 15 countries now serve
   released ones. *Recommend lifting it for the released, displaced points only*, as
   optional columns of `household_geovariables`, in the same rebuild or a later issue.
7. **The 419 Refresh points.** *Recommend acquiring that one file* if 6 is yes: it adds the
   sample the issue asks for first. If not, the negative result in section 4 stands. The
   terms question (are displaced points redistributable?) is the same as for 6.

## 7. Cost, order and tests

- One Tanzania rebuild: every table it declares (30 at this base), whatever the number of
  columns. Registering in `lsms_library/data_info.yml` moved no hash in the earlier probe.
- **Overlap with `farm_participation`** (`sweep/tanzania-participation-20261224`): both edit
  Tanzania's `data_scheme.yml`, `derivations.yml`, `CONTENTS.org` and
  `lsms_library/data_info.yml`. No shared code. Merging them together means one rebuild.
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
| weather below district, Refresh pair | open: decisions 6 and 7 |
| Extended sample | documented negative below district |
| aggregate match and repeat counts by sample and wave | sections 2 to 4 |

So the PR should say "part of #2290" unless 6 and 7 are both settled.

## 9. Not verified

- The offset file: key, join, actual displacement.
- The round 3 form's printed wording for `hh_a11`; the words above are the file's labels.
- Whether 2019-20 and 2020-21 district names match `cluster_features`' words everywhere.
- The rebuild cost, taken from the earlier probe and the hash rules.

## Reproduction

Aggregate-only scripts `m1.py` to `m7.py` with logs:
`/global/scratch/users/ligon/tmp/sue-compute/scripts-tzres/`, run on n0128 at `864f6fc01`.

The 656, the 402 and the catalogue facts on the offset file are the earlier ledger's.

## Carried over, unrelated

- #2340 residual (EthiopiaRHS): the food table says `Noug/Suf`, which now holds only noug
  codes; the community price table says `Noug`. No ruling yet.
