# Where a household lives (`household_residence`)

A household can keep its sampling cluster `v` after moving or splitting off.
The key describes sampling geography for that round. A change in the key
alone cannot establish a move. `household_residence()` gives the location
recorded at the interview, one row per household and wave.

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
| 2012-13 | 5,010 | 565 | 1,001 |
| 2014-15 | 4,341 | 162 | 293 |
| 2019-20 | 1,184 | 102 | 302 |
| 2020-21 | 4,709 | 351 | 655 |

Some of the district differences are two spellings, or an old and a new name, of one
district.

Both household columns are blank for 31 households in 2019-20 and 58 in 2020-21
found at a new location with the old address verified. Only the old address appears
to be available. The key `Tanzania::household_residence::old-address-withheld`
marks these rows. Four other households tracked at a distance in 2020-21 keep their
recorded addresses because each has a different district from 2014-15.

Tanzania now uses `Mjini/Magharibi Unguja` in all waves. If joining earlier exports
on region or on `m` from `market='Region'`, update the spelling `MJINI/MAGHARIBI UNGUJA`
in 2008-09 through 2014-15.

For joins to earlier district exports, use `Chake Chake` for `Chakechake` and
the capitalization `Busokelo`, `Chalinze` and `Mbalali`. In 2019–20 two
spellings of `Kaskazini A` and one of `Kaskazini B` had damaged quotation
marks. The survey codes identify both districts. These display changes
apply to the household and cluster columns and to both district markets.
The sampling clusters and the interviews with missing labels are unchanged.

## Choosing a market in Tanzania

Use the **sampling cluster** to compare households by where they entered the
sample. Use **residence** to group movers and split-offs by where they live
at each interview. On Tanzania household tables, `market=` adds the index
level `m` after `t` and removes `v` from the result. Without `market=` the
table keeps its usual keys.

| `market=` | Label in `m` | Interviews with no label in `sample()` |
|---|---|---:|
| `'Region'` | Sampling cluster's region | 102 |
| `'District'` | Sampling cluster's district | 111 |
| `'ResidenceRegion'` | Region of residence | 89 |
| `'ResidenceDistrict'` | Region and district of residence, as `region / district` | 119 |

For both residence choices, the 3,265 interviews in 2008–09 use the sampled
cluster's names. Tracking began in the next round. From 2010–11 onward the
library looks up the household and wave `(i, t)` in `household_residence()`.
All 102 interviews missing a sampling region have a residence region, while
89 other interviews lack a current address. Of the 22,433 interviews,
22,242 have both regions named. The two labels differ in 1,425 of those.

The `market="ResidenceDistrict"` choice includes the region in **every**
round. The `market="District"` choice retains the sampled district alone.
In 25 cases a district name appears in two regions in the same round,
affecting 975 interviews. The column `ResidenceDistrict` still contains
the district alone.
If either name is missing the market stays blank. These labels describe
reported places and cannot establish where a household bought its food.

The library keeps rows with missing `m` and warns. Use
`groupby(['t', 'm'], dropna=False)` to include them in counts. The
residence choices apply only to households. Cluster and community tables
have no household key to identify whose residence to use.

### Comparing demand inputs

With access to the Tanzania surveys and CFE, run this example from the
repository root. Use the same market for food purchases and demographics.
`prepare_demand_inputs` requires complete keys, so this example explicitly
excludes unnamed markets on **both** sides.

```python
import lsms_library as ll
from lsms_library.demands import prepare_demand_inputs

tz = ll.Country("Tanzania")
for market in ("Region", "ResidenceRegion", "ResidenceDistrict"):
    x = tz.food_expenditures(market=market, basis="purchased")
    d = tz.household_characteristics(market=market)
    x = x.loc[x.index.get_level_values("m").notna()]
    d = d.loc[d.index.get_level_values("m").notna()]
    y, d = prepare_demand_inputs(x, d)
    common = y.index.droplevel("j").unique().intersection(d.index)
    print(market, len(y), len(d), len(common))
```

| Market | Positive food item totals | Demographic interviews | Interviews in both inputs |
|---|---:|---:|---:|
| Region | 250,617 | 22,302 | 21,477 |
| ResidenceRegion | 250,719 | 22,316 | 21,493 |
| ResidenceDistrict | 250,428 | 22,286 | 21,465 |

Switching from sampling region to residence region adds 100 interviews to
the intersection and removes 84. These counts precede estimation. Check
the number of households and goods in each wave and market before fitting,
especially when using districts.

For example, earlier exports split 12 interviews between two spellings of
Kaskazini A in 2019–20. Spelling corrections alone reduced the number of
wave and residence market pairs from 923 to 922 in a purchased-food CFE
fit with `alltm=False` and `min_prop_items=0.10`. The council names and
the write-ins below reduced it further to 899. The same 16,718 interviews
and 45 food items entered each fit. The largest absolute change in a `beta`
coefficient was 0.0000882 for spelling alone and 0.00422 for the subsequent
council and write-in changes.

## Tanzania's district names across waves

A single name can refer to different councils. In the first three rounds
the Arusha district recorded with region 2 and district digit 3 means
**Arusha Urban**. For those 99 interviews, `cluster_features().Rural` gives
75 urban and 24 rural classifications from the selected covers.
`sample().Rural` gives 73 urban and 26 rural classifications from the
household records. Both retain their original values.
In 2014–15 the name Arusha with digit 6
denotes **Arusha Rural**. The mappings use the wave, region, reported
digit and recorded or decoded name together. A missing digit cannot
justify a council assignment.

For residence, keep the two parts of a compound district name together.
The library displays `Mbinga (Nyasa)` for three interviews in 2012–13
and eight in 2014–15. It displays `Ulanga/Mahenge` for two interviews
in 2012–13. Neither compound name selects a single district on the
2018 map. The separate answers `Mbinga` and `Nyasa` stay distinct.

Four 2012–13 spellings are inferred from other interviews with the same
region, district digit and ward code. In Mtwara (region 9, digit 2), two
`NEWARA` answers and one `NGWALA` appear as `Newala`. In Iringa (11, 5), one
`LUDEKIA` appears as `Ludewa`. The survey region stays Iringa even though
the 2018 map places Ludewa in Njombe. Compare `ReportedDistrict` and
`District` in the lookup below to see the original and displayed names.

Keep the 2014–15 answer `Mfindi` separate from `Mufindi`. The earlier
`Mbarali` and later `Mbalali` also retain their survey spellings, even
where the same map candidate is available.

Keep the region with the district, even within a country. Grouping with
`dropna=False` keeps the cluster with a missing name visible.

```python
import lsms_library as ll

x = ll.Feature("cluster_features")(["Tanzania"])
cells = x.groupby(
    ["country", "t", "Region", "District"], observed=True, dropna=False
).size()
assert cells.sum() == len(x) == 2387
named = x[["Region", "District"]].dropna()
parents = named.groupby(["country", "t", "District"], observed=True).Region.nunique()
print(parents[parents > 1])
```

The pooled cluster table has 31 region names. The six waves individually
have 26, 26, 26, 30, 28 and 31. Among complete observations there are
190 district names and 197 region and district pairs. Six names occur
under different regions across rounds. Mbozi also occurs under two in
2020–21 alone, with two clusters under Mbeya and one under Songwe.
These are the reported parents of the sampled clusters. Neither an
unchanged name nor a change of region establishes whether boundaries
moved. Use `household_residence` to study the interview address.

### Matching a dated administrative map

Use `tanzania_admin_lookup` to inspect the survey codes or to join to the
[Tanzania NBS and UN OCHA administrative reference](https://data.humdata.org/dataset/cod-ab-tza)
valid from 19 October 2018. The lookup reads the released survey covers
and a local reference. It returns the same index as the chosen table.
The ordinary tables keep their existing columns.

```python
import lsms_library as ll
from lsms_library.geography import tanzania_admin_lookup

tz = ll.Country("Tanzania")
areas = tanzania_admin_lookup(tz, "cluster_features")
sampled = tz.sample()[["v"]].reset_index().merge(
    areas.reset_index(), how="left", on=["t", "v"], validate="many_to_one"
)
linked = sampled.adm2_pcode.notna()
agreed = linked & sampled.CodesDisagree.eq(False)
print(len(sampled), linked.sum(), agreed.sum())  # 22433, 21525, 21011
print(sampled.MapStatus.value_counts(dropna=False))

homes = tanzania_admin_lookup(tz, "household_residence")
print(len(homes), homes.adm2_pcode.notna().sum())  # 19168, 18156
```

Choose `waves=` as for a Country table. The sample has 102 interviews
without a matching cluster. In 2014–15, 59 have no cluster key. In
2019–20, 43 have keys for 32 clusters absent from the table. In 73
clusters the covers disagree on the numeric pair. `CodesDisagree` flags
them. Where supported, the link follows the selected cover. The 514
interview links excluded by `agreed` are useful only when that choice
is appropriate. The residence table starts in 2010–11. Its 89 withheld
old addresses have neither an address code nor a map link.

| Fields | Interpretation |
|---|---|
| `RegionCode`, `DistrictCode` | Numbers on the survey cover. The first four rounds record a district digit. The last two use a fuller number. Keep the wave and both numbers. |
| `SourceRegion`, `SourceDistrict`, `Preloaded` | Numeric source fields and whether the preloaded 2019–20 address supplied them. |
| `ReportedRegion`, `ReportedDistrict`, `BaseDistrict` | Source labels and the district name before the council aliases. The first two rounds have no written district name. |
| `Region`, `District` | The displayed names for the chosen geography, including residence if requested. |
| `DistrictFromCode`, `DistrictFromClusterId`, `CodeNotTrusted`, `AddressWithheld` | Inspect how an early name was obtained and why some addresses or codes cannot support a link. |
| `MapStatus`, `MapBasis`, `BoundaryNote` | Candidate or reason for withholding, basis for a link and known boundary caveats. |
| `adm2_srcid`, `adm2_pcode`, `adm2_name` | District source identifier, P-code and name on the reference map. The corresponding `adm1_` fields identify its map parent. |

For Arusha Urban the reference source identifier is `TZ0203` and
the P-code is `TZA.002.003`. Read the field your map uses. Padding the
survey numbers can select a different district. Keep a reference
parent separate from the survey region. For 600 sampled interviews the
candidate district has a different parent on this map.

The links identify candidate **areas by name**. They cannot place a
household inside a polygon. Examine `BoundaryNote` even where
`MapStatus` is `candidate`. Historical districts with multiple possible
successors, including Arumeru and Dodoma Rural, remain unlinked. A
blank boundary note provides no evidence of continuity.

Recompute district estimates when replacing an older export. In a
comparison with spelling corrections alone, using the council names
changed 247 optional median-price valuations and one purchase-gap
valuation. All 251,608 reported food expenditures stayed the same.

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
