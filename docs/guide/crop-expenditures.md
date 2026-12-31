# Crop input costs (`crop_expenditures`)

`crop_expenditures()` says what a household paid for seed, fertilizer, manure and
sprays, and what the inputs it used were worth, bought or not (GH #2395). It is
calculated from `plot_inputs` each time you ask. Nothing is stored, and
`plot_inputs` stays as it is.

```python
import lsms_library as ll

costs = ll.Country('Mali').crop_expenditures()
```

Use `ll.Feature('crop_expenditures').countries` to see which countries
supply calculation rules. The table also appears in each of those
countries' `features` and `data_scheme` lists.

To find the rounds with both plot inputs and cluster features, read the
live declarations. This includes the earlier surveys in Mali and Niger.
Calling `ll.coverage()` without arguments reads the last saved assessment.
It covers ten rounds with crop costs, including both earlier rounds in
Mali and Niger. Burkina Faso's 2014 survey lacks the required inputs.

```python
coverage = ll.coverage(refresh='coverage', features=['crop_expenditures'])
rounds = coverage.loc[
    coverage.feature.eq('crop_expenditures') & coverage.coverage.eq('declared'),
    ['country', 'wave'],
]
```

With `plot_inputs` already in the cache, a whole country takes 7 to 16 seconds, one
round 3 to 4.

**Check the largest values before using a sum or mean.** The largest 1% of
priced uses account for 18% to 22% of each round's total. We checked the
ten largest estimates in each of ten rounds against payments, quantities
and prices. Of the 74 we could assess, 42 were wrong or doubtful. A unit
error can dominate the total even when the median is stable. The
[Niger example](#known-weak-spots) shows how to check which estimates
still depend on an uncertain quantity.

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
| Burkina Faso | 2018-19 | 21,810, 509.7 | 2,049, 43.7 | 1,614, 29.8 |
| | 2021-22 | 11,157, 293.8 | 303, 16.7 | 31, 1.5 |
| Mali | 2014-15 | 5,863, 66.0 | 52, 2.5 | 20, 0.9 |
| | 2017-18 | 27,415, 848.8 | 62, 3.7 | 20, 1.1 |
| | 2018-19 | 10,933, 561.4 | 437, 35.7 | 97, 10.5 |
| | 2021-22 | 11,211, 544.0 | 346, 36.6 | 84, 20.2 |
| Niger | 2011-12 | 5,563, 25.7 | 0, 0 | 0, 0 |
| | 2014-15 | 7,863, 79.4 | 231, 5.7 | 52, 3.7 |
| | 2018-19 | 13,167, 110.2 | 121, 2.1 | 53, 0.8 |
| | 2021-22 | 10,070, 63.1 | 73, 0.7 | 18, 0.1 |

In Burkina Faso 2018-19, 1,529 of the 1,614 are compost carts.
Of those, 1,499 draw on eight other households and 30 draw on three.

Apply these exclusions to estimated values alone. In Mali, dropping every
row with a note would also discard 254 million of the 1,034 million CFA
in recorded payments, mostly purchases without a use in the same unit.

This does not catch every error. The most useful mark, `plots disagree`, compares a
household's total with its answers per plot. It withholds 53 values
where the household total is too high. In the original review of large
estimates, 13 of the 42 doubtful values carried a note and only two carried
that particular note.

## Which countries and rounds

Burkina Faso, Mali and Niger. Value in million CFA francs, unweighted, of the
households interviewed:

| | round | paid | value of what was used | rows with a use | with a value |
|---|---|---|---|---|---|
| Burkina Faso | 2018-19 | 336.9 | 509.7 | 22,877 | 21,810 |
| | 2021-22 | 219.5 | 293.8 | 12,218 | 11,157 |
| Mali | 2014-15 | 89.9 | 66.0 | 9,525 | 5,863 |
| | 2017-18 | 294.3 | 848.8 | 28,970 | 27,415 |
| | 2018-19 | 334.0 | 561.4 | 12,504 | 10,933 |
| | 2021-22 | 315.6 | 544.0 | 12,401 | 11,211 |
| Niger | 2011-12 | 36.1 | 25.7, seed only | 9,149 | 5,563 |
| | 2014-15 | 28.7 | 79.4 | 8,111 | 7,863 |
| | 2018-19 | 43.2 | 110.2 | 13,401 | 13,167 |
| | 2021-22 | 26.3 | 63.1 | 12,408 | 10,070 |

Any other country raises an error that names these three.

In Niger 2011–12, district prices now group sales by the 35 departments on
the first household cover. The former grouping used the 25 sampling strata.
This changes the estimated value of 934 seed uses across 711 households,
from 25,962,303 to 25,661,146 CFA across all 5,563 valued uses. The 3,370
purchase rows still record 36,071,855 CFA in payments.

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

### Reading a corrected input

For the 2018-19 and 2021-22 EHCVM rounds, some households appear to have
counted fertilizer sacks in a field labelled kilograms. The corrected row
uses 50 kg per sack. In other cases the recorded number is plausible but
the unit label conflicts with the plot reports or the price. The
`Derivation` keys on `plot_inputs` distinguish the use, purchase and
payment decisions. A single row can have more than one key.

```python
mali = ll.Country('Mali')
raw = mali.derivation_inputs('::plot_inputs::purchase-in-50kg-sacks')
```

These adjustments change estimated values. Every reported payment in
the Burkina Faso and Mali tables stays the same. Two unusually priced
Mali purchases, one of DAP and one of urea, remain in the accounts but
cannot supply a price to another household.

In Mali 2017-18, eight clusters had at least three eligible mineral
fertilizer purchases recorded in sacks, all below a tenth of the
product's median sack price. For 98 purchases, the price on the total
and each contributing line supports a kilogram unit. Each purchase can
price only the buyer's own use. The unit warning still counts the
original sacks to preserve the checks on manure and other organic inputs.

Of 303 plot answers in sacks in those clusters, 164 have a supporting
purchase under both product classifications, at least 25 reported
across plots for that input and plausible doses as kilograms. The
other 139 retain their amounts with unit `Unknown`. To review the original entries,
call `mali.derivation_inputs()` with `Mali::plot_inputs::purchase-sac-as-kilogram`,
`Mali::plot_inputs::use-sac-as-kilogram` or `Mali::plot_inputs::use-sac-withheld`.

The purchase table distinguishes `Complexe céréale` and `Complexe coton`
in 2017-18. In 2014-15 both names were cut short in the survey file,
so they share one label. Neither plot questionnaire has a separate
Complexe slot. For `Other inorganic` on plots, the price calculation
now draws only on purchases still in that category. Holding out each
buyer gives prices for 41 purchases in 2014-15 and 60 in 2017-18.
The median absolute log errors are 0.095 and 0.059. Both rounds meet
the rule for using other households' prices.

Separating these products reduces the estimated cost of use by
1.01 million CFA on 69 uses in 2014-15 and 8.74 million on 280 uses
in 2017-18. The number of uses with a value stays the same.

With the products separate in both calculations, the 2017-18 sack
correction reduces estimated costs from 849.5 to 848.8 million CFA.
Seven purchases move to a different row from the use, while five
others come to share a row with it. All 294.3 million in payments
stay intact.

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
   is sold is not what is sown. This step supplies all 5,563 values for
   Niger 2011-12, nine in Niger 2014-15 and most seed values in Mali
   2014-15 and 2017-18.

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
| `unit doubtful` | the cluster seems to have written kilograms as sacks (18 uses in Mali 2017-18, all manure or other organic fertilizer) |
| `price unlike other rounds` | see manure, below; other rows with this note keep their value |
| `mixed category` | "other fertilizer" and the like, where other households' purchases say too little; only an own purchase prices it |
| `price as high as fertilizer` | compost in kilograms (Mali 2014-15 and 2017-18) and in sacks (2017-18), see below; only an own purchase prices it |
| `purchase unit uncertain` | in Niger 2014-15, other households' gram purchases cannot price this seed and no other source supplies a price |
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

**Seed in grams, Niger 2014-15.** Purchases of onion or cowpea seed
recorded in grams can price only the buyer's own use. The rule applies
even within a cluster. All payments and quantities remain as reported.

* Four onion seed purchases of one or three grams imply 15,000 CFA per
  gram. Applying that price to 500 grams would give 7.5 million CFA.
  One household paid 700 CFA for all 500 grams, so its `Value` is 700.
  Two other uses (500 grams and one gram) lack a reliable price.
* The 35 cowpea purchases in grams have a median price of 1,000 CFA
  per gram. The 36 purchases in kilograms have a median of 500 CFA
  per kilogram. For 29 uses in grams the buyer supplies the price.
  For 41 others the table converts prices from kilograms. Those estimates
  total only 372.30 CFA. The form cannot tell us whether the households
  really used such small quantities.

To test sensitivity to the 41 conversions, set aside just those values.
The reported payments and the buyers' own estimates stay in the table.

```python
niger = ll.Country('Niger').crop_expenditures(waves=['2014-15']).reset_index()
check = (
    niger.input.eq('Seed') & niger.u.eq('Gramme')
    & niger.j.eq('Niébé/Haricots secs')
    & niger.Price_source.eq('local_median_stated_size').fillna(False)
    & niger.Value.notna()
)
value_for_comparison = niger.Value.mask(check)
```

**Other comparisons across Niger rounds.** The 2014-15 and 2021-22
medians per kilogram differ more than tenfold for fungicide and sesame
seed. Only two rounds have enough observations. We retain the values and
flag estimates that use these medians through a stated size.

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
  11,833 per sack (30), where a sack of urea costs 11,500 (1,321 after the
  2017-18 unit correction, 1,354 as recorded) and a cart of compost 500
  (7). So 120 uses in kilograms and sacks that only other households could price have
  no value (it would have been 17.6 million). Another 26 belong to households that
  bought compost in that unit, and keep their own price.
* **Other organic fertilizer, Mali 2017-18.** The questionnaire means a factory product
  here (Sabunyuma, Orgafer, Profeba). It costs 11,000 a sack (34 purchases), and its 164
  uses priced from others keep their value, 19.3 million.
* **Fertilizer, Mali 2017-18.** Fifty-seven more purchases have unusually low
  sack prices, including one in the eight clusters. Evidence for changing
  their units is insufficient. In the original review, nine of the ten
  largest estimates suggested kilograms entered as sacks.
* **Seed, Mali 2014-15.** The survey reports how much seed the household used
  on a plot and how much it spent on seed. It gives no quantity bought. The
  3,373 positive payments add 17.3 million CFA to `Expenditure`. They cannot
  establish a unit price. The 81 seed amounts coded 9,999.9 are missing.
  Their plot rows remain in `plot_inputs`.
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

A purchase whose input label the survey file has lost (`Input_code_compromised` in
`plot_inputs`, so far only Côte d'Ivoire 2021-22, which has no rules here yet) is
kept with `pair` `input_code_compromised`. It prices nothing and gets no price.

Niger 2011-12 has 3,370 purchase lines. The questionnaire lacks a
purchase unit, so none yields a price. Treating 14 reports of 99 units
used as unknown lowers the estimated value of use by 153,600 CFA. Payments
stay unchanged. One of the 14 reports, 99 tiya of millet seed in the
rainy season, could be genuine. Counting it would restore an estimated
39,600 CFA and bring the value of use to 26,001,903 CFA. The household
reported no purchase of this seed. Recover the original answers with
`ll.Country('Niger').derivation_inputs('Niger::plot_inputs::quantity-used-99-unknown')`.

Niger 2014-15 records the unit
separately from the payment. Of 2,872 lines, 2,854 have a positive amount,
quantity and usable unit. These yield 2,842 distinct household purchase
keys after combining lines in the same unit.

In Mali 2017-18, a farm row can combine several purchases in the same
input category. For purchases inferred as kilograms, the individual Q7B lines are
available via `mali.derivation_inputs('Mali::plot_inputs::purchase-sac-as-kilogram')`.
The inference key indicates a unit decision, independent of the number of lines.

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
* For Niger 2014-15, refit without the onion and cowpea seed purchases
  in grams. A shared price per kilogram lets them affect prices and sizes
  in other units. The example excludes those purchases and keeps repeated
  lines distinct. A fit that lists them in its training data, or leaves
  their training status unknown, raises `CropExpendituresError`. The
  table also checks the catalogue for purchases in either gram unit,
  even if the fit omits the reports. Direct fitted prices for those two
  units are always excluded.
* A fitted price needs three reports. It counts reports, the household's own among
  them, so `Price_households` is missing.
* A fitted size needs ten purchases in the unit and ten in kilograms or litres. Ten is
  our choice, not a finding.
* A `FitPricesNothingWarning` names a round when payments are positive, the
  fit matches no row and at least one use has no value because the fit lacks a
  price. The match count includes purchases without a use and is taken before
  price checks. Niger 2011-12 has payments but no purchase unit to train a fit on.
  For several countries, give a list with a fit for each country.
* With `holdout=`, a fit that used one of those households is refused.

## How good the prices are

We withheld a fifth of the households at a time and compared the price the table
then gives their purchases with what they paid (averages of four random splits). Both
error measures use priced purchases only.

| | round | purchases | priced | half within a factor of | more than 10 times off |
|---|---|---|---|---|---|
| Burkina Faso | 2018-19 | 7,689 | 95% | 1.14 | 1.9% |
| | 2021-22 | 5,003 | 95% | 1.20 | 1.1% |
| Mali | 2014-15 | 1,528 | 92% | 1.08 | 9.5% |
| | 2017-18 | 5,241 | 98% | 1.03 | 1.3% |
| | 2018-19 | 5,359 | 96% | 1.14 | 3.7% |
| | 2021-22 | 4,790 | 96% | 1.20 | 2.8% |
| Niger | 2014-15 | 2,842 | 94% | 1.25 | 4.4% |
| | 2018-19 | 4,557 | 98% | 1.20 | 1.1% |
| | 2021-22 | 3,593 | 98% | 1.20 | 0.4% |

These are averages of four five-way household splits from
`bench/research/crop_expenditures/hidden.py`. Niger 2011-12 has no
complete purchase against which to score an estimate.

The Mali figures include the separate Complexe products. The earlier
27 December 2026 comparison pooled these products. In that comparison,
the 2017-18 unit correction moved the factor from 1.02 to 1.03 and the
share more than ten times off from 1.4% to 1.3%. Both versions priced 98%
of purchases after rounding.

Repeating the same four splits after the EHCVM unit corrections
reduced the share more than ten times off from 2.6% to 1.9% in Burkina
Faso 2018-19, from 5.0% to 3.7% in Mali 2018-19 and from 3.2% to 2.8%
in Mali 2021-22. The comparison uses the corrected units on both sides,
so it cannot establish the true size of a sack.

In Niger 2014-15 the share more than ten times off rose from 3.3% to
4.4% when we excluded the two [gram prices](#known-weak-spots). The
median error factor stayed at 1.25. The withheld purchases themselves
include the doubtful reports in grams.

Many of the prices more than 10 times off are recorded payments with a wrong unit or
digit, so the last column says as much about the survey as about the medians. The test
says nothing about inputs that nobody buys, about seed priced by crop sales, or about
wrong quantities.

## See also

`ll.Country('Mali').derivations('crop_expenditures')` lists the rules behind the
numbers and the evidence for each. The rounds' special cases are in
`countries/{Country}/_/crop_expenditures.yml`.
