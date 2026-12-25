# Build - #2290 `household_residence` for Tanzania

Built 2026-12-24 from the plan beside this file (`2290-tanzania-residence-plan.md`), its
recommendations 1, 2, 3, 4, 5 and 8. Decisions 6 and 7 (released points) are not built.
Base: development `7cb0322d0` plus Malawi's branch at `e1daeea66`. No source was acquired.

## Where the build departs from the plan

| plan | build | why |
|---|---|---|
| `District` (now `ResidenceDistrict`) blank for the 31 households of 2019-20 at a new location with the old address verified | `Region` blank too | the only region on file is that same old address |
| 2010-11 `District` named from the code, 13 blank | 29 blank | also blank for the 16 households of clusters 4115002 and 10506001, whose reported code `cluster_features` sets aside (#1441) |
| names "in `cluster_features`' words" | 57 spellings added to Tanzania's `District` table | some households report names absent from the sampled clusters |

The 57 names are title-cased as recorded. No two of the 57 are merged, so spellings
of one district stay apart (`Misenyi`, `Misenye`). `MPIMBWE` joins the existing
`Mpimbwe`. Of the households reporting one of these names, 52 were recorded at
the same location as before (21 in 2012-13 and 31 in 2014-15). Adding the district
rows alone left `cluster_features` identical (2,387 rows, same content hash).
Nine recorded names stayed unmapped in that build, seven that
`cluster_features` also serves raw, and two mojibake forms of Kaskazini A and B
in 2019-20.
`Mjini/Magharibi Unguja` was unmapped in both tables as well.

## Measured on the initial build

Cold, private data root, no blob fetched by hand.

- 19,168 rows; the index equals `sample()`'s in all five waves; every count of the plan's
  section 3 is reproduced. 2008-09 returns 0 rows and no error.
- `BaselineDistance`, 2010-11: 3,497 / 420 / 7 unrecorded. Of the households with 0, 334 are
  recorded at a new location; 7 of those are served `unknown` because two rows claim
  one earlier household, so 327 are `in new location` in the served table.
- `Feature('household_residence')`: 52,735 rows, Malawi 33,567 and Tanzania 19,168. Malawi's
  status, region and district are blank there. It gives the usual population warning.
- The guide's `sample()` join: 1,722 of 1,754 get a 2014-15 cluster.
  `derivation_inputs` returns 4,709 rows for 2020-21, and the form's previous id is in the
  round 4 cover for all 1,754.
- `market='Region'` labels a household by its CLUSTER's region, as for every table.
- Own place against the served cluster's:

| wave | households | other region | other district |
|---|---|---|---|
| 2010-11 | 3,924 | 245 | 446 |
| 2012-13 | 5,010 | 565 | 1,015 |
| 2014-15 | 4,341 | 162 | 301 |
| 2019-20 | 1,184 | 102 | 305 |
| 2020-21 | 4,709 | 351 | 656 |

  A household with no own value or no cluster value is not counted as different. Among
  `same location` households the district still differs for 27 to 290 a wave (measured
  before the 16 blanks above): variant spellings, renamed districts, and clusters whose
  label is not the household's address.

## Checks

- Cold, warm, `assume_cache_fresh`, `LSMS_NO_CACHE`, the make backend and all six strict
  levers give the same frame. A one-wave request is the slice of the full one.
- The columns `derivation_inputs` returns are pinned exactly: ids, answer codes, cluster
  id, region and district, distance. No text field below the district.
- `cluster_features` is the only other Tanzania table with a `District` column.
- Malawi's own text says nothing that the wider `BaselineWave` contradicts. Only the
  registry comment and one test assertion were changed.

## Rebuild

Hashes at `9d79c64d3` (the merge of both bases) against the build:

| | moved | of | new |
|---|---|---|---|
| Tanzania tables | 27 | 27 | 1 |
| Tanzania wave tables | 162 | 162 | 6 |
| other countries, tables and wave tables | 0 | 2,861 | 0 |
| shared build fingerprints | 0 | 52 | 0 |

The plan said 30 tables; the count at this base is 27.

## `ResidenceRegion` and `ResidenceDistrict`

The plan and the first commits called them `Region` and `District`, the names
`cluster_features` uses for the sampled cluster's place. Renamed on 2026-12-24, on the rule
that one name means one thing across tables. The numbers above are unchanged.

- The read path applies a label table only to a column of the table's own name. The country's
  `Region` and `District` tables are therefore applied in the build (`_place_label`).
- Every value equals the frame of `bf676fece`: 19,168 Tanzania rows and the 52,735 rows of
  `Feature()` with Malawi. `cluster_features` is equal too.
- `market='Region'` and `market='District'` add the sampled cluster's place as the index
  level `m`, as in every table, and touch no column. In 2012-13 `m` differs from
  `ResidenceRegion` for 565 of 5,010 households, the count in the table above. It is blank
  for 102 and 111 households, whose cluster has no label. `market='ResidenceRegion'` raises
  a `KeyError` that lists the columns it can use. So `m` is always the cluster and
  `Residence...` always the household, where the old names put two meanings of `Region` in
  one frame.

## The household ids of #2447 and #2464 (merged at 92ee42783)

- Ids that change: 763 in 2012-13, 301 in 2014-15, 269 in 2019-20, 2 in 2020-21, none in
  2010-11. Matched on the form's own number, all 19,168 rows are equal to the build before.
  So every count by status, distance, region and district above still holds.
- The `sample()` join of 2020-21 finds 1,723 of 1,754 (1,722 before). The one that is new is
  2450-001-01, now 2450-001. In the other 31 a split-off has the id the form names.
- `same location` households whose `i` finds the form's household, before and now: 2010-11
  2,616 and 2,616 of 2,699; 2012-13 2,458 and 3,000 of 3,111; 2014-15 412 and 591 of 614;
  2019-20 606 and 605 of 611; 2020-21 1,722 and 1,723 of 1,754.
- `i` finds another household in 2 cases now (24 before), released ids 0069-002 in
  2014-15 and 0503-001-001 in 2019-20. The clusters are the same.

## Address review of 2026-12-25

The 2019-20 and 2020-21 forms both print question 11. The released files omit the
answer, so the build combines the other answers. In 2019-20, 31 original households
were found at a new location with the old address verified and only the preloaded
address on file. Their region and district stay blank. One other household lacks a
district. The 611 originals at the original location with the address verified
still take the preloaded place.

In 2020-21 the released cover shows the following detail by `loc_info`.

| address verified | rows | ward code | EA code | location description |
|---|---|---|---|---|
| yes | 3,628 | 0 | 0 | 0 |
| no | 1,081 | 855 | 816 | 1,079 |

Join the original households found at a new location to their 2014-15 cover on
`y4_hhid`. Count the same region and district names or a pair of names observed
among verified stayers as the same place. Normalise case, spaces and the slash.

| tracking class | verified | rows | in another district | place served |
|---|---|---|---|---|
| 1 (original) | yes | 55 | 0 | blank |
| 1 (original) | no | 491 | 125 | recorded |
| 2 (local) | yes | 3 | 0 | blank |
| 2 (local) | no | 7 | 0 | recorded |
| 3 (distance) | yes | 4 | 4 | recorded |

Treating the verified place in the first and third rows as the old address is an
inference. The key `old-address-withheld` marks 58 households in 2020-21 and 31 in
2019-20. The number of households in 2020-21 with another district than their
cluster falls from 656 to 655. The region count stays 351. Status remains unchanged.
All seven tracked households at a new location with the old address verified count
as `new location` because two answers indicate a move.

The round 2 district check also has a narrower denominator than the initial count.
After the two clusters set aside in #1441, round 2 serves 3,895 district names.
Among the 3,098 round 3 records with `ha_10 = ha_11 = 1` naming one of those
households, 3,077 agree on both region and district codes. The cover names 3,096
distinct round 2 households in those records.

## Mjini/Magharibi Unguja

The `Region` table already maps the spelling without the slash. Adding the uppercase
spelling with a slash brings 2008-09 through 2014-15 into agreement with the later
waves. This changes 118 labels on the existing `cluster_features` table (26, 26, 26,
40 by wave) and hence `m` when `market='Region'`. In `household_residence`, 771
`ResidenceRegion` labels change (224, 242, 305 by wave from 2010-11). The district
names are unaffected.

## Carried over, unrelated

- #2340 residual (EthiopiaRHS): the food table says `Noug/Suf`, which now holds only noug
  codes; the community price table says `Noug`. No ruling yet.
