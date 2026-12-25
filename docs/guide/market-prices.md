# Market prices (`market_prices`)

`market_prices()` serves prices recorded at sales points and released with a
household survey, independently of the household and community questionnaires (GH #2297). Each row
is one recorded price. The library averages nothing and removes no repeat.

```python
import lsms_library as ll

p = ll.Country('Mali').market_prices()
p = ll.Feature('market_prices')()
```

| country | wave | source | rows |
|---|---|---|---|
| Mali | 2021-22 | `ehcvm_prix_mli2021.dta` | 175,352 |

The other EHCVM 2021-22 releases hold a file of the same kind. They are not
served yet.

## Which price table

| table | what a row is | geography |
|---|---|---|
| `market_prices` | a price collected at a sales point | region and urban/rural |
| `community_prices` | an answer to the community questionnaire | sampled cluster `v` |
| `food_prices` | computed from a household's purchases | household `i` |

`market_prices` has no cluster, because the file names none. To put a price beside
a household, summarise the prices by `Region` and `Rural` yourself and join
on those two. `market=` cannot be used, as there is no household or cluster to
look a market up for: `Country` raises an error, and `Feature` drops the country
with a warning.

## The table

The index is `(t, Region, Rural, j, u, price_obs)`. `price_obs` names the
file and the row's position in it (`row:<source>:<n>`, from zero). It is
needed because the recorded fields do not identify a price: in Mali 422
combinations of region, milieu, date, product, variety, unit, reading and source
occur more than once, 383 of them with different prices. It changes if the
survey releases a new file.

| column | what it holds |
|---|---|
| `Price` | the recorded price, in local currency |
| `Quantity` | the quantity the price is for, in `u` |
| `Year`, `Month`, `Week` | when it was collected; `Week` is the week of the month |
| `Reading` | the collector's reading number in that week |
| `Variety` | the file's variety code; it means something only within one `SourceProductCode` |
| `PriceSource` | `IHPC` (from the consumer price index), `EHCVM` (the survey's own collection), or NA where the file does not say |
| `Description`, `SourceProductCode` | the file's own product label and code |
| `SourceUnit`, `SourceUnitCode` | the file's own unit label and code |

`j` and `u` use the labels of the country's food tables where the file's codes
match them. Everything else keeps the file's label, including non-food goods,
services and rent.

Most food rows still cannot be matched to `food_acquired` on both `j` and `u`. In
Mali 44,913 of 137,048 can, all in `Kg` or `Litre`. `food_acquired` gives most
other units a size, such as `Tas (Petit)`, and this file records none.

`Country('Mali')['2021-22'].market_prices()` names the item level `j`,
as do the country and pooled calls. If you saved a single-wave extract
with the earlier name `i`, rename that level to `j` before combining it
with a new extract. The country call also standardises some unit spellings
(for example `kg` becomes `Kg`). Use `SourceUnit` and `SourceUnitCode` for
the original labels and codes.

`attrs` carries the household survey's population, sampling and recall records,
as on every table of the country. They do not describe how these prices were
collected. The recall record, for example, is about a question on seven days of
food consumption.

## Converting to another currency or price level

**`numeraire=` uses one factor for the whole wave, that of its first year.** For
Mali 2021-22 that is 2021. It is right for the 16,408 prices of December 2021 and
wrong for the 158,944 (91%) collected in 2022, which come out too high:

| `numeraire=` | 2022 prices too high by |
|---|---|
| `FX` | 12.5% |
| `PPP-2011`, `PPP-2017`, `PPP-2021`, `LCU-real-2017` | 9.6% |
| `USD-real-2017` | 21.5% |

No warning is given. To use the factor of the year each price was collected, leave
out `numeraire=` and put `Year` in the place of the wave:

```python
from lsms_library.conversion import convert

p = ll.Country('Mali').market_prices()
by_year = p.rename_axis(index={'t': 'wave'}).set_index(
    p['Year'].astype(str).rename('t'), append=True)
p['Price_FX'] = convert(by_year, 'FX', country='Mali')['Price'].to_numpy()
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
