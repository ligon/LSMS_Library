# Crop input costs (`crop_expenditures`)

`crop_expenditures()` says what a household paid for seed, fertilizer, manure and
sprays, and what the inputs it used were worth, bought or not (GH #2395). It is
calculated from `plot_inputs` each time you ask. Nothing is stored, and
`plot_inputs` stays as it is.

```python
import lsms_library as ll

costs = ll.Country('Mali').crop_expenditures()
```

With `plot_inputs` already in the cache, a whole country takes 7 to 16 seconds, one
round 3 to 4.

**Read this before adding anything up.** Medians and most rows are sound. Totals
and means are not: a few rows with a wrong unit or digit carry much of them.
We read the ten largest values of each of the ten rounds against the household's
payment and its answers per plot. Of the 66 that could be judged, 37 were wrong
or doubtful, most by 5 times or more. The one percent of rows with the largest
values holds 12 to 22% of a round's total. So use medians, or look at the largest
rows yourself.

Rows with something to know about them carry a `Price_note`. Not every note speaks
against the value: some say that the value is the payment, or that there was nothing
to compare a household's own price with. The first line below leaves out every value
with a note, the second only those that a note speaks against:

```python
value = costs.Value[costs.Price_note.isna()]

against = 'replaced|too low|unlike other rounds|few buyers|has no price'
value = costs.Value[~costs.Price_note.str.contains(against, na=False)]
```

| | round | rows with a value, million CFA | first line leaves out | second line leaves out |
|---|---|---|---|---|
| Burkina Faso | 2018-19 | 21,801, 509.2 | 2,099, 52.4 | 1,627, 30.8 |
| | 2021-22 | 11,156, 293.8 | 303, 16.7 | 31, 1.5 |
| Mali | 2014-15 | 5,876, 67.1 | 55, 2.7 | 21, 0.9 |
| | 2017-18 | 27,432, 858.9 | 67, 6.2 | 25, 3.7 |
| | 2018-19 | 10,923, 560.0 | 500, 40.6 | 106, 11.4 |
| | 2021-22 | 11,209, 543.6 | 362, 38.4 | 87, 20.6 |
| Niger | 2018-19 | 13,167, 110.2 | 121, 2.1 | 53, 0.8 |
| | 2021-22 | 10,070, 63.1 | 73, 0.7 | 18, 0.1 |

Niger's two earlier rounds have no such rows. In Burkina Faso 2018-19, 1,529 of the
1,627 are compost carts priced from 8 households.

Do this for values only. Dropping the whole rows would also drop payments: 220 of
the 1,016 million CFA paid in Mali, for the most part purchases without a use in the
same unit.

This does not catch every error. The most useful mark, `plots disagree`, compares a
household's total with its answers per plot. It has already taken the value from 52
rows whose total is too high. Of the 37 above, 11 carry some note and only two carry
that one.

## Which countries and rounds

Burkina Faso, Mali and Niger. Value in million CFA francs, unweighted, of the
households interviewed:

| | round | paid | value of what was used | rows with a use | with a value |
|---|---|---|---|---|---|
| Burkina Faso | 2018-19 | 336.9 | 509.2 | 22,877 | 21,801 |
| | 2021-22 | 219.5 | 293.8 | 12,218 | 11,156 |
| Mali | 2014-15 | 72.6 | 67.1 | 9,604 | 5,876 |
| | 2017-18 | 294.3 | 858.9 | 28,970 | 27,432 |
| | 2018-19 | 334.0 | 560.0 | 12,504 | 10,923 |
| | 2021-22 | 315.6 | 543.6 | 12,401 | 11,209 |
| Niger | 2011-12 | not served | 26.1, seed only | 9,161 | 5,565 |
| | 2014-15 | not served | 17.3, seed only | 8,111 | 5,259 |
| | 2018-19 | 43.2 | 110.2 | 13,401 | 13,167 |
| | 2021-22 | 26.3 | 63.1 | 12,408 | 10,070 |

Any other country raises an error that names these three.

## The household table

One row per household, input, crop, grade and unit. The index is
`(i, t, v, input, j, grade, u)`; `j` is the crop for seed, and
`(not crop-specific)` for everything else. `grade` tells improved seed from other
seed where `plot_inputs` does (Mali 2014-15 and 2017-18).

| column | what it holds |
|---|---|
| `Expenditure` | what was paid, as recorded. Never filled in |
| `Quantity_purchased` | how much was bought, in the unit `u` |
| `Quantity` | how much was used, bought or not, in the unit `u` |
| `Price` | price of one `u` |
| `Value` | what the use was worth, `Quantity` times `Price` |
| `Price_source`, `Price_level`, `Price_households` | where the price comes from, from how near, and how many other households stand behind it |
| `Price_note` | why there is no value, or what to know about it |
| `Derivation` | only where `plot_inputs` had already corrected the payment or a quantity |

* **Do not add `Expenditure` to `Value`.** `Value` covers everything used, the
  purchased part included. A purchase not used yet is in `Expenditure` only.
* A household that bought sacks and used kilograms has two rows, one with the
  payment and one with the use. Sum over `u` before comparing the two.
* In 2018-19 and 2021-22 `Quantity` is the household's own total. The amounts it
  gave per plot are other answers to the same question; they are compared with
  the total, never added. Inputs reported on plots only are left out and counted:
  170 and 250 in Burkina Faso, 416 and 32 in Mali, 68 and 9 in Niger. In Mali
  2014-15 and 2017-18 the survey asks per plot only, and `Quantity` is the sum.
* 4,619 uses in Mali 2014-15 and 11,329 in 2017-18 have no quantity, and no row.

### Where a price comes from

The first step that has an answer:

1. `own`: the household's own payment over its own quantity.
2. `payment_for_use`, seed in Mali 2017-18 only: the survey asks what was paid for
   the seed used, not how much was bought. The payment is the value. For 1,119 of
   these lines the seed came from an institution, and 83 were gifts; a low payment
   may be a subsidised one.
3. `local_median`: the median over at least three other households that bought the
   same thing in the same unit in the same round, in the cluster, else the district,
   the region, the country. Mali has no district.
4. `crop_sales`, seed only: what other households sold that crop for. Where both
   prices exist, seed usually costs about 1.6 times the crop, so **these values are
   about a third too low**. Cotton, vegetables and melons are left out, because what
   is sold is not what is sown. This step gives every value of Niger 2011-12 and
   2014-15, and most seed values of Mali 2014-15 and 2017-18.

`_stated_size` at the end of a source means that the price was carried between
units by the size in their labels (`Sac (50 kg)`, `Kg`). Prices are carried to a
similar or smaller size, never from grams to kilograms or from kilograms to
tonnes: the same number is often recorded in units 1,000 times apart.

### What the notes say

Rows with a use but no value:

| `Price_note` | meaning |
|---|---|
| `quantity implausible`, `use over 100 times the usual` | far beyond what others use |
| `plots disagree, total too high` | the household's total is over 10 times its own plot answers |
| `unit doubtful` | the cluster seems to have written kilograms as sacks (64 of the 65 rows are in Mali 2017-18) |
| `price unlike other rounds` | see manure, below; other rows with this note keep their value |
| `mixed category` | "other fertilizer" and the like, where other households' purchases say too little; only an own purchase prices it |
| `price as high as fertilizer` | compost in kilograms (Mali 2014-15 and 2017-18) and in sacks (2017-18), see below; only an own purchase prices it |
| `unit names nothing` | the unit is missing or "other" |
| `no price in the fit` | only with `metrology=`: the fit has no price for the input in this unit |
| `price only in a smaller unit`, `fewer than 3 other buyers`, `bought only in other units`, `crop sale is not the seed`, `nobody bought it` | no price to be had |

Rows with a value:

| `Price_note` | meaning |
|---|---|
| `own price replaced` | the own price was over 10 times off the local median |
| `own price kept, too high` | likewise too high, but the household used what it bought, so the same wrong unit is on both sides and the value is the payment |
| `own price not checked` | no local median to compare it with, or none to be trusted |
| `plots disagree, value is the payment` | the quantity is probably wrong, the value is what was paid |
| `plots disagree, total too low` | the plot answers are over 10 times the total |
| `few buyers` | compost carts in Burkina Faso 2018-19: a price from 8 households |
| `part of the use has no price` | Mali 2017-18 seed with a payment for some plots only |

A row can carry several, joined by `; `. `no use in this unit` marks a purchase
without a use. `costs.attrs['crop_expenditures']` counts every note, source and
place level per round, with the value behind each note.

### Known weak spots

* **Manure and compost, Mali 2014-15.** Purchases in kilograms put manure at 250
  CFA per kg (26 purchases), 20 times what later rounds say (10, 12 and 7 CFA). Its
  91 rows have no value. Compost in kilograms costs 220 there (26 purchases), about
  what urea, DAP and NPK cost (230, 230 and 238), while a whole cart of compost costs
  500 (16). Some of these purchases are probably fertilizer on the compost line: seven
  are whole 50 kg amounts in the price range of urea, such as 100 kg for 22,000 and
  150 kg for 33,000. So the 21 uses that only other households could price have no
  value (it would have been 9.1 million). Ten more uses belong to households that
  bought compost in kilograms themselves, and keep their own price.
* **Compost, Mali 2017-18.** It is as dear there: 240 per kilogram (5 purchases) and
  11,833 per sack (30), where a sack of urea costs 11,500 (1,354) and a cart of compost 500
  (7). So 120 uses in kilograms and sacks that only other households could price have
  no value (it would have been 17.6 million). Another 26 belong to households that
  bought compost in that unit, and keep their own price.
* **Other organic fertilizer, Mali 2017-18.** The questionnaire means a factory product
  here (Sabunyuma, Orgafer, Profeba). It costs 11,000 a sack (34 purchases), and its 164
  uses priced from others keep their value, 19.3 million.
* **Fertilizer, Mali 2017-18.** Some households outside the marked clusters also
  wrote kilograms as sacks. Nine of the ten largest values look like that; the tenth
  has a payment for all its 150 sacks.
* **Seed, Mali 2014-15.** 81 seed amounts in `plot_inputs` are 9,999.9, which looks like
  a code for "missing" and not like an amount. Most of these uses have no value; 16 rows
  do, 0.03 million CFA together.
* **Herbicide in grams, Mali.** 1,000 CFA per gram in 2021-22 (27 purchases) and 40
  in 2018-19 (28). With two rounds nothing says which is off, so both are only noted.
* **Carts.** In Burkina Faso 2018-19 a cart used and a cart bought are priced as one
  unit, for manure and compost. No document says that they are. Niger's three kinds
  of cart are kept apart.

## One row per purchase

```python
lines = ll.Country('Mali').crop_expenditures(view='purchases')
```

Each recorded purchase line as it stands: `Expenditure`, `Quantity_purchased`, the
unit, `Region`, `District`. `purchase_obs` numbers the lines of a household. `pair`
says whether a price can be formed; only `complete` lines price anything:

```python
bought = lines[lines.pair == 'complete']
price = bought.Expenditure / bought.Quantity_purchased
```

In Mali 2017-18, 193 lines of "other inorganic" fertilizer already add up several
purchases. Nothing in `plot_inputs` marks them.

## Options

* `waves=` returns a slice of the full table; the prices do not change.
* `units='iu'` adds the use in kilograms or litres, where the unit states its size.
* `market=`, `currency=` and `numeraire=` work as on other tables.
* `holdout=` takes household ids, or `{country: ids}`. Their purchases and sales
  then price nothing, themselves included, and no other purchase or sale is judged by
  them. Their rows are still served, and the amounts they used still count where a use
  is compared with what others use. Compare the prices they get with what they paid,
  and you have tested the method. That is how the scores below were made.
* `ll.Feature('crop_expenditures')()` stacks the three countries and takes the same
  options. Where `Country(...)` would raise an error because a country does not serve
  the table, or because a fit used a withheld household, `Feature` only warns and
  leaves that country out. If no country is left, the frame is empty.

### A Metrology fit in place of the local medians

`metrology=` takes a [Metrology fit](metrology.md), or a list with the narrowest
place first. Here the word covers prices as well as sizes:

```python
costs = country.crop_expenditures(metrology=[cluster_fit, region_fit])     # prices
costs = country.crop_expenditures(metrology={'sizes': fit})                # sizes only
costs = country.crop_expenditures(metrology={'prices': fit, 'sizes': fit})
```

The fit takes the place of step 3, or gives a size to units that state none. The
household's own purchase still comes first, and all the rules above still hold.

* The fit must use this table's names; `lsms_library.crop_expenditures.fit_targets`
  writes them. The good is the input, or `Seed: <crop>`; the stage is `farm_input`;
  `domain['market']` is `v`, `District` (labelled `Region|District`), `Region` or
  `country` (labelled with the country's name).
  `bench/research/crop_expenditures/fit.py` fits the purchase view from start to end.
* A fitted price needs three reports. It counts reports, the household's own among
  them, so `Price_households` is missing.
* A fitted size needs ten purchases in the unit and ten in kilograms or litres. Ten is
  our choice, not a finding.
* A fit that has no price for a round leaves many uses without a value, with the note
  `no price in the fit`. A `FitPricesNothingWarning` names the country and the round. A
  fit of one input is no such case: it has prices, though not for the other inputs.
  For several countries, give a list with a fit of each.
* With `holdout=`, a fit that used one of those households is refused.

## How good the prices are

We withheld a fifth of the households at a time and compared the price the table
then gives their purchases with what they paid (averages of four random splits). The
last two columns speak of the priced purchases only, not of all:

| | round | purchases | priced | half within a factor of | more than 10 times off |
|---|---|---|---|---|---|
| Burkina Faso | 2018-19 | 7,689 | 95% | 1.14 | 2.6% |
| | 2021-22 | 5,003 | 95% | 1.20 | 1.1% |
| Mali | 2014-15 | 1,522 | 93% | 1.08 | 9.6% |
| | 2017-18 | 5,053 | 98% | 1.03 | 1.4% |
| | 2018-19 | 5,359 | 96% | 1.14 | 4.9% |
| | 2021-22 | 4,790 | 96% | 1.20 | 3.2% |
| Niger | 2018-19 | 4,557 | 98% | 1.20 | 1.0% |
| | 2021-22 | 3,593 | 98% | 1.20 | 0.4% |

Many of the prices more than 10 times off are recorded payments with a wrong unit or
digit, so the last column says as much about the survey as about the medians. The test
says nothing about inputs that nobody buys, about seed priced by crop sales, or about
wrong quantities.

## See also

`ll.Country('Mali').derivations('crop_expenditures')` lists the rules behind the
numbers and the evidence for each. The rounds' special cases are in
`countries/{Country}/_/crop_expenditures.yml`.
