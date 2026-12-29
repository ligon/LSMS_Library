# Market prices (`market_prices`)

`market_prices()` serves sales-point readings collected independently of
household expenditure and community questionnaires (GH #2297). It keeps
repeated readings and slots with a missing price. To select just the
reported prices, use `p.loc[p["Price"].notna()]`.

```python
import lsms_library as ll

p = ll.Country('Burkina_Faso').market_prices()
pooled = ll.Feature('market_prices')()
```

| country | wave | source | rows | reported prices |
|---|---|---|---:|---:|
| Burkina Faso | 2021-22 | [`ehcvm_prix_bfa2021.dta`](https://microdata.worldbank.org/catalog/6277/data-dictionary/F51?file_name=ehcvm_prix_bfa2021) | 642,810 | 392,209 |
| Mali | 2021-22 | `ehcvm_prix_mli2021.dta` | 175,352 | 175,352 |

## Which price table

| table | what a row is | geography |
|---|---|---|
| `market_prices` | a reading slot at a sales point | region and urban/rural, with finer codes in Burkina Faso |
| `community_prices` | an answer to the community questionnaire | sampled cluster `v` |
| `food_prices` | computed from a household's purchases | household `i` |

Neither price file identifies a sampled cluster. If matching to household
records, decide which items, units, areas and dates are comparable before
summarising prices. A direct join on `Region` and `Rural` can multiply
household rows. The `market=` option requires a household or cluster key.
Country raises an error and Feature omits that country with a warning.

## The table

The index is `(t, Region, Rural, j, u, price_obs)`. `price_obs` names the
file and the row's position in it (`row:<source>:<n>`, from zero). Burkina
Faso appends `/slot:<1–3>`. The recorded fields alone cannot distinguish
all readings. In Mali 422
combinations of region, milieu, date, product, variety, unit, reading and source
occur more than once, 383 of them with different prices. It changes if the
survey releases a new file.

| column | what it holds |
|---|---|
| `Price` | recorded price in nominal local currency, or NA |
| `Quantity` | quantity priced in units `u`, where known |
| `Year`, `Month`, `Week` | calendar year and month, with week of the month in Mali |
| `Reading` | reading number in the week in Mali or slot number 1–3 in Burkina Faso |
| `Variety` | the file's variety code within a `SourceProductCode` |
| `PriceSource` | Mali's `IHPC` (consumer price index) or `EHCVM` (survey), where supplied |
| `Description`, `SourceProductCode` | the price file's product description and code |
| `SourceUnit`, `SourceUnitCode` | the file's own unit label and code |

`j` and `u` use the country's food and unit spellings where a match is
established. Other items keep the file's own wording.

Most food rows still cannot be matched to `food_acquired` on both `j` and `u`. In
Mali 44,913 of 137,048 can, all in `Kg` or `Litre`. `food_acquired` gives most
other units a size, such as `Tas (Petit)`, and this file records none.

`Country('Mali')['2021-22'].market_prices()` names the item level `j`,
as do the country and pooled calls. If you saved a single-wave extract
with the earlier name `i`, rename that level to `j` before combining it
with a new extract. The country call also standardises some unit spellings
(for example `kg` becomes `Kg`). Use `SourceUnit` and `SourceUnitCode` for
the original labels and codes.

`attrs` carries the household survey's population and sampling records, as on
every table of the country. They do not describe how these prices were
collected.

## Converting to another currency or price level

`market_prices(numeraire=...)` — through either `Country` or `Feature` —
converts each observation as of its declared `Year` and `Month` of collection
(`Conversion Dates:` in `lsms_library/data_info.yml`), so December 2021 and
2022 readings within a `2021-22` wave each receive their own collection period's
factor. Market readings have no household identifier, so there is no
household interview lookup. A blank `Year` uses a documented fieldwork
midpoint if available, otherwise 1 January of the wave's first year.
`df.attrs['conversion']['date_sources']`
records how many rows were dated by each source (`row_date`, `fieldwork_midpoint`,
`wave_nominal`, `interview_date`).

For standalone calls to `lsms_library.conversion.convert`, pass
`table='market_prices'` so the declared `Year` and `Month` columns are used.

### Community prices

`community_prices(numeraire=...)` uses the price interview's own date
where available. GhanaLSS reports the year and month in 1987–88 and
1988–89. In 2012–13 the library takes the date from the cluster's price
questionnaire cover and leaves it blank if several covers match.
Ethiopia's 2021–22 dates are converted from the Ethiopian calendar to
Gregorian `Year`, `Month` and `Day`.

Missing components stay blank in the table. For the rate lookup, a
year alone means 1 January and a year and month mean the first day of
that month. A missing year uses the same fallback as `market_prices`.
The rate can predate the interview. For example, the latest available
factor for GhanaLSS prices collected in 1989 is from 1988.

Use `table='community_prices'` with the standalone converter. This
example shows how many readings used each date source.

```python
import lsms_library as ll

prices = ll.Country('GhanaLSS').community_prices(waves=['2012-13'], numeraire='FX')
prices.attrs['conversion']['date_sources']
# {'interview_date': 0, 'row_date': 281730, 'fieldwork_midpoint': 0, 'wave_nominal': 6513}
```

## Before you use Burkina Faso's readings

The library holds the 6277 cross-section, version 01. It has no copy of
the later panel price file from 6224 to compare. From December 2021
through July 2022 each of the 214,270 forms has three slots.

| What the slot contains | Slots |
|---|---:|
| A price, including one recorded zero | 392,209 |
| A weight without a price | 199,351 |
| Only the reading flag | 51,250 |

The [survey guide, p. 24](https://microdata.worldbank.org/catalog/6277/download/100379#page=24)
identifies the weight as the weight of the product. The
[price survey, p. 14](https://microdata.worldbank.org/catalog/6277/download/100379#page=14)
asks for both prices and weights for homogeneous products and only
prices for heterogeneous products. The guide does not say which
series belong to each section or how to interpret the repeated
weights of 1. [ProductType](https://microdata.worldbank.org/catalog/6277/variable/F51/V2117?name=type_prod)
distinguishes food from nonfood. The [instructions to weigh in
kilograms](https://microdata.worldbank.org/catalog/6277/download/100379#page=15)
apply to a separate survey of nonstandard units.

**The unit and scale of `RecordedWeight` are unverified.** Do not divide
`Price` by it or assume it measures kilograms or units `u`. Country and
Wave leave `Quantity` blank. Feature warns as it drops this all-missing
optional column. If Mali also contributes observations, the pooled column
contains missing values for Burkina Faso.

- `ReadingFlag` preserves the recorded `Oui`, `Non` or missing answer.
  There are 22,827 affirmative flags with no recorded price.
- `RegionCode`, `ProvinceCode`, `CommuneCode` and `MarketCode` are
  released codes. Eight market codes occur under both urban and rural
  labels. `CollectionPeriod` identifies a week or a fortnight.
- On 129,662 forms a market and period are present but the unit is
  missing (`u = Unknown`). On the other 84,608 forms a unit is present
  but the market and period are missing. Their weights are all 1 and
  only the first slot ever has a price.
- `SeriesCode` retains leading zeros. Each series identifies a
  `SourceProductCode` and `Variety` pair. The additional `VarietyID` can
  conflate distinct varieties. `ProductType`, `HouseholdProduct` and
  `HouseholdVariety` preserve the price form's labels. Compare foods by
  label before using the codes with household data. Of the 77 food codes,
  36 have a matching label under a different household code even before
  the market spelling corrections. The price form's description of broken
  rice permits either local or imported rice even when the household label
  says imported. Check `Description` before inferring origin.
- Unit code 147 has five different labels, so keep `SourceUnit` alongside
  the code. Only `unite` maps to `Unité`. The other four labels are `m`,
  `annee`, `rouleau` and `tube`.

For example, count reported prices within a series, place and collection
period. Keep missing provinces in the count. The forms with a known market
do not establish a common pricing unit, so this example counts readings
without averaging prices.

```python
p = ll.Country('Burkina_Faso').market_prices()
located = p.loc[p.Price.notna() & p.MarketCode.notna()].reset_index()
keys = ['RegionCode', 'ProvinceCode', 'CommuneCode', 'Rural', 'MarketCode',
        'Year', 'Month', 'CollectionPeriod', 'SeriesCode']
readings = located.groupby(keys, dropna=False).size()
```

## Before you use Mali's prices

- **`Gramme` does not mean a price per gram.** 82,814 rows record a quantity of
  1 gram. For the 37 foods priced both ways, the median ratio of that price to the
  price of a kilogram is 0.88. Of these rows, 3,366 are charcoal and firewood. The library
  serves the unit as recorded and converts nothing. Do not divide by `Quantity`
  in these rows.
- **Most of Kidal's prices repeat Gao's.** Of the rows taken from the price index,
  99% have a Gao row with the same date, item, unit, reading and price.
- **Several products can share one `j`.** Compare prices within a
  `SourceProductCode` and `SourceUnitCode`.
- **Several units can share one `u`.** Meat by the kilogram is `Kg` with or without
  bones, and boneless meat by the heap is `Tas`; `SourceUnit` keeps the difference.
  Two of the file's codes, 6 (rent, 1,906 rows) and 147 (18,470 rows), are both `Unité` even
  in `SourceUnit`, so only `SourceUnitCode` separates them.

Unusual prices are served and reported with a `QuantityImplausibleWarning`:
seven rows in Mali, five water connection fees and two house insurance prices,
all recorded in kilograms.

### How many sugar purchases have a reading in the same area and month?

In Mali’s [2021–22 household form, p. 43](https://microdata.worldbank.org/catalog/6275/download/100365#page=43)
and [its second round](https://microdata.worldbank.org/catalog/6275/download/100366#page=43),
product 134 is *Sucre poudre*. The [price file](https://microdata.worldbank.org/catalog/6275/variable/F48/V1867?name=produitID)
uses the same code. All 247 readings cover one kilogram and a single
variety code. Of these, 236 name IHPC as the source. Eleven leave the source blank.

Select households reporting a one-kilogram purchase
[yesterday](https://microdata.worldbank.org/catalog/6275/variable/F12/V518?name=s07bq06)
with a positive bill. Require the same unit and size for consumption
and the last purchase. The seven-day quantity must remain positive
after subtracting own production and
[other sources](https://microdata.worldbank.org/catalog/6275/variable/F12/V517?name=s07bq05),
including gifts, goods from the household’s business and barter.
This remainder differs from the quantity last bought for 88 of the
109 selected households.

Keep interviews with [three contacts](https://microdata.worldbank.org/catalog/6275/data-dictionary/F1?file_name=s00_me_mli2021)
only when all six start and end times are complete, in order and on
one day. Compare the previous day’s month to the collection month.
Here `strata` in `sample()` combines region and area type. Using its
standard spelling of Ségou retains 12 matches.
This example excludes both Kidal and Gao because their IHPC series
largely overlap. Both regions were surveyed.

Run this locally with authorized access. The household audit and cover
contain individual survey records. Share only the aggregate counts.

```python
import pandas as pd
import lsms_library as ll
from lsms_library.food_audit import last_purchase_screen
from lsms_library.local_tools import format_id

ml = ll.Country("Mali")
w = "2021-22"
food = last_purchase_screen("Mali", waves=[w]).rows
keys = ["vague", "grappe", "menage"]
items = food.loc[
    food.s07bq01.eq(134) & food.s07bq06.eq(1)
    & food.s07bq07a.eq(1) & food.s07bq07b.eq(100) & food.s07bq07c.eq(0)
    & food.same_code & food.valued_876,
    keys,
]

stamps = [f"s00q{q}{suffix}" for q in (23, 24, 25) for suffix in "ab"]
cover = ml[w].sources.read("s00_me_mli2021.dta", columns=keys + stamps)
dates = cover[stamps].apply(pd.to_datetime, format="%Y-%m-%dT%H:%M:%S",
                            errors="coerce")
ordered = dates.diff(axis=1).iloc[:, 1:].ge(pd.Timedelta(0)).all(axis=1)
day = dates.s00q23a.dt.normalize()
ok = dates.notna().all(axis=1) & ordered & day.eq(dates.s00q25b.dt.normalize())
yesterday = day - pd.Timedelta(days=1)
cover = cover.assign(Year=yesterday.dt.year, Month=yesterday.dt.month)
bills = items.merge(cover.loc[ok], on=keys, validate="1:1")

sample = ml.sample(waves=[w]).reset_index()
areas = sample[["v", "Rural", "strata"]].drop_duplicates()
areas = areas.assign(Region=areas.strata.str.rsplit(n=1).str[0])
bills = bills.assign(v=bills.grappe.map(format_id))
bills = bills.merge(areas, on="v", how="left", validate="m:1")
assert bills[["Region", "Rural"]].notna().all().all()
bills = bills[~bills.Region.isin(["Kidal", "Gao"])]

p = ml.market_prices(waves=[w]).reset_index()
quotes = p.loc[
    p.SourceProductCode.eq("134") & p.Variety.eq("1")
    & p.SourceUnitCode.eq("100") & p.Quantity.eq(1)
    & p.PriceSource.eq("IHPC") & p.Price.gt(0)
]
by = ["Region", "Rural", "Year", "Month"]
counts = bills.groupby(by).size().rename("purchases").to_frame()
counts = counts.join(quotes.groupby(by).size().rename("readings"),
                     how="left", validate="1:1")
covered = counts.loc[counts.readings.notna()]
print(covered.purchases.sum(), counts.purchases.sum(), covered.readings.sum())
```

In the held 2021–22 release, 79 of 109 purchases have coverage. They
share 32 readings across 21 combinations of region, urban or rural area,
year and month. Of the 30 gaps, 27 precede the first IHPC readings for
this item, two have readings only from an unspecified source and one
has no reading in that area that month. Using the interview month
would add two spurious matches.

These unweighted matches span December 2021 and April through June
2022. The selection cannot measure national or seasonal coverage.
The area describes where the household lives. The files
do not establish where it bought the sugar or which grade it bought.
