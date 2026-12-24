# Build - #2290 `household_residence` for Tanzania

Built 2026-12-24 from the plan beside this file (`2290-tanzania-residence-plan.md`), its
recommendations 1, 2, 3, 4, 5 and 8. Decisions 6 and 7 (released points) are not built.
Base: development `7cb0322d0` plus Malawi's branch at `e1daeea66`. No source was acquired.

## Where the build departs from the plan

| plan | build | why |
|---|---|---|
| `District` blank for the 31 households of 2019-20 at a new location with the old address verified | `Region` blank too | the only region on file is that same old address |
| 2010-11 `District` named from the code, 13 blank | 29 blank | also blank for the 16 households of clusters 4115002 and 10506001, whose reported code `cluster_features` sets aside (#1441) |
| names "in `cluster_features`' words" | 57 names added to Tanzania's `District` table | movers and split-offs live in districts no cluster has; without the rows they were served in capitals |

The 57 names are title-cased as recorded. No two are merged, so spellings of one district
stay apart (`Misenyi`, `Misenye`). `cluster_features` is identical before and after
(2,387 rows, same content hash). Nine recorded names stay unmapped: seven that
`cluster_features` also serves raw, and two mojibake forms of Kaskazini A and B
in 2019-20.
`Mjini/Magharibi Unguja` is unmapped in both tables as well.

## Measured on the build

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
- `market='Region'` labels a household by its CLUSTER's region, as for every table: in
  2012-13 that differs from its own `Region` for 565 of 5,010.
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

## A clearer name, proposed and not built

`ResidenceRegion` and `ResidenceDistrict`. They match `ResidenceStatus`, no table uses them,
and they would not collide with `cluster_features` in a join. The country's `Region` and
`District` label tables apply by column name, so the new names would need the mapping
written out.

## Carried over, unrelated

- #2340 residual (EthiopiaRHS): the food table says `Noug/Suf`, which now holds only noug
  codes; the community price table says `Noug`. No ruling yet.
