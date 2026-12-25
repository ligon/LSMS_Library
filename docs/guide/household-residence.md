# Where a household lives (`household_residence`)

A panel household keeps its sampling cluster `v` when it moves, and so does a household
that splits off. `household_residence()` says what the survey recorded about where the
household lives at the interview, one row per household and wave.

```python
import lsms_library as ll

r = ll.Country('Tanzania').household_residence()
r = ll.Feature('household_residence')(['Malawi', 'Tanzania'])
```

| country | what it says | compared with (`BaselineWave`) | waves |
|---|---|---|---|
| Malawi | how far the household lives from its first location, in bands | always 2010-11 | 2013-14, 2016-17, 2019-20 |
| Tanzania | whether it is recorded at the same place, and its current region and district | the previous round of its own sample | 2010-11, 2012-13, 2014-15, 2019-20, 2020-21 |

A blank column means that the country or wave does not say. `unknown` means that the
survey recorded answers and they do not decide the question.

## The household's place and the cluster's place

| columns | describe |
|---|---|
| `ResidenceRegion`, `ResidenceDistrict` of `household_residence` | the place where the **household** lives at this interview |
| `Region`, `District` of `cluster_features` | the **cluster** the household was sampled in |

The two places can differ when a household moves or splits off. The counts for Tanzania
compare labels wherever both the household and cluster have a value.

| wave | households | another region | another district |
|---|---|---|---|
| 2010-11 | 3,924 | 245 | 446 |
| 2012-13 | 5,010 | 565 | 1,015 |
| 2014-15 | 4,341 | 162 | 301 |
| 2019-20 | 1,184 | 102 | 305 |
| 2020-21 | 4,709 | 351 | 655 |

Some of the district differences are two spellings, or an old and a new name, of one
district.

Both household columns are blank for 31 households in 2019-20 and 58 in 2020-21
found at a new location with the old address verified. Only the old address appears
to be available. The key `Tanzania::household_residence::old-address-withheld`
marks these rows. Four other households tracked at a distance in 2020-21 keep their
recorded addresses because each has a different district from 2014-15.

`market='Region'` adds the region of the **cluster** as the index level `m`, in this table
as in every other. To group by where households live, use the column:

```python
r.groupby(['t', 'ResidenceRegion']).size()
```

`market='ResidenceRegion'` raises an error: a market is always a place of the cluster.

Tanzania now uses `Mjini/Magharibi Unguja` in all waves. If joining earlier exports
on region or on `m` from `market='Region'`, update the spelling `MJINI/MAGHARIBI UNGUJA`
in 2008-09 through 2014-15.

## Tanzania's status

`ResidenceStatus` compares an *original* household with its own previous interview.

| value | meaning |
|---|---|
| `same location` | recorded at the same place at both interviews. It does not prove that the household never left in between |
| `new location` | recorded at a new place, which can be close by, even in the same enumeration area |
| `unknown` | the answers disagree, are missing, or several rows claim one earlier household |
| `not applicable` | a split-off household, or one first interviewed in this wave |

`ResidenceBasis` holds the recorded answers. In 2020-21, seven tracked households were
found at a new location with the old address verified. All seven count as `new location`
because both tracking class and location found indicate a move. This includes the three
locally tracked households whose addresses are withheld.

Another 68 households in 2019-20 and 468 in 2020-21 were found at their original
location with a re-entered address. Their status is `unknown`. The 2019-20 Basic
Information Document (p. 14) treats a re-entered address as a new location. In 2020-21,
402 of the 468 have a returning head who reports at least eight years in the community.
To include these two groups in a count of households at the same place, use

```python
same = (r.ResidenceStatus.eq('same location')
        | r.ResidenceBasis.eq('original location, address re-entered'))
```

This increases the counts from 611 to 679 in 2019-20 and from 1,754 to 2,222 in 2020-21.

`Arm` is the sample: `panel` up to 2012-13, then `refresh` (drawn in 2014-15), `extended`
(the part of the old sample that was kept) and `booster` (new in 2020-21).

`BaselineDistance` is filled in 2010-11 only: `under 5 km` or `5 km or more` from the 2008-09
location. The file has nothing between 0 and 5 km, and 334 households recorded at a new
location are `under 5 km`, so that band does not mean that the household stayed.

## The 2014-15 cluster of households that stayed

```python
tza = ll.Country('Tanzania')
r = tza.household_residence(waves=['2020-21'])
stay = r[r.ResidenceStatus.eq('same location')]

v = tza.sample(waves=['2014-15'])['v'].droplevel('t')
stay = stay.assign(cluster_2014=stay.index.get_level_values('i').map(v))
```

1,723 of the 1,754 households get a cluster. The other 31 are blank. The library's panel id
`i` follows the former household head, who in these cases left with the split-off, while the
form calls the household left behind the original. The form's own previous id finds them:

```python
key = 'Tanzania::household_residence::status-from-several-answers'
answers = tza.derivation_inputs(key, wave='2020-21')      # y4_hhid is the 2014-15 id
```

## What it cannot tell you

- Where the household farms.
- The ward. Ward codes are not served.
- Whether the weather at the sampled cluster applies. A household at a `new location`, a
  split-off or an `unknown` can live far from it; its district is the finest area recorded.
