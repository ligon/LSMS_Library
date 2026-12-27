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

**`numeraire=` uses the wave's first year for every reading.** The 2021
factor fits 59,037 prices in Burkina Faso and 16,408 in Mali. It overstates
the 333,172 Burkina Faso prices and 158,944 Mali prices collected in 2022.

| `numeraire=` | 2022 overstatement in Burkina Faso | 2022 overstatement in Mali |
|---|---:|---:|
| `FX` | 12.5% | 12.5% |
| `PPP-2011`, `PPP-2017`, `PPP-2021`, `LCU-real-2017` | 14.3% | 9.6% |
| `USD-real-2017` | 21.5% | 21.5% |

The library gives no warning. To use the factor for each collection year,
leave out `numeraire=` and temporarily put `Year` in place of the wave.

```python
import lsms_library as ll
from lsms_library.conversion import convert

country = 'Burkina_Faso'  # or 'Mali'
p = ll.Country(country).market_prices()
by_year = p.rename_axis(index={'t': 'wave'}).set_index(
    p['Year'].astype(str).rename('t'), append=True)
p['Price_FX'] = convert(by_year, 'FX', country=country)['Price'].to_numpy()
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
