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

`Country('Mali')['2021-22'].market_prices()`, the single-wave form, names the
item level `i` instead of `j`. Use `Country('Mali').market_prices()`.

## Before you use Mali's prices

- **`Gramme` does not mean a price per gram.** 82,814 rows record a quantity of
  1 gram at a price close to that of a kilogram of the same food. The library
  serves the unit as recorded and converts nothing. Do not divide by `Quantity`
  in these rows.
- **Most of Kidal's prices repeat Gao's.** Of the rows taken from the price index,
  99% have a Gao row with the same date, item, unit, reading and price.
- **Several products can share one `j`.** Compare prices within a
  `SourceProductCode` and `SourceUnitCode`.

Unusual prices are served and reported with a `QuantityImplausibleWarning`:
seven rows in Mali, a water connection fee recorded in kilograms.
