# When should HCD supply a missing food conversion?

Keep the current price-ratio default for now. Give applications a choice
of estimator. The survey's own weight schedule performed best in Niger.
When conversions are missing, the most promising change is to **retain the
food-specific purchase ratio and try HCD before borrowing a package weight
across foods**. This reduced median absolute log error for a whole Tiya
from 0.540 to 0.378 over 198 food and area combinations. The improvement
in mean error was smaller, from 0.623 to 0.604. The 90th percentile
increased from 1.429 to 1.445. This order was suggested by the Niger
results and needs another independent test.

For **local prices**, the choice depends on geography. In EthiopiaRHS,
pooling prices within each wave helped even with the old conversions.
Joint spatial HCD did better still. In Niger, pooling prices added
little once units were fixed.

## What is compared

The [driver](metrology_inference.py) uses the same eligible purchases
for each food, with survey kg removed **before** estimation. There are
no crop sales, imputed quantities from the evaluation sample or market
quotes in training. Hold out whole households across waves wherever
households supply the validation targets. Each estimator sees the
current round's purchases when estimating current prices. Nothing
here forecasts a future price.

* **Ratio** uses the live IU ladder on purchases. Its item arm compares the median
  bill per native unit to the median price per kg of the same food
  in the same wave. It takes the median over qualifying waves. When
  that fails, its unit arm can borrow across foods. In Niger and
  EthiopiaRHS the headline comparison uses the wider survey purchase
  pool (`wide` in the output). A sensitivity restricts it to the
  products in the comparison (`ratio`). In Uganda the main comparison
  restricts both methods to compatible crops and packages. Non-purchase
  arms have no training observations in this experiment.
* **HCD** estimates the log bill per unit as a local log price plus
  a log equivalent for that package of that food. A stated mass is a
  fixed offset. Unit effects can persist across waves, with penalized
  deviations for places and periods. Each market and wave gets a
  free price. **Spatial HCD** also penalizes geographic deviations of
  prices, separately within each wave. Prices never share an intercept
  across waves. These are the public fits, including their identification
  checks.
* **Ordered** first uses `item_unit` or `item_unit_tight`, then HCD,
  then the remaining ratio estimates. The driver also tries spatial
  HCD in this position in Uganda. Direct evidence retains priority
  in every live policy. See the [reader examples](../../docs/guide/metrology.md#choose-a-back-up-estimator).

For a positive estimate and reference let
$e = \log(\widehat{x}/x)$. The primary score is the median of $|e|$
(MedAE). MAE is the mean of $|e|$, signed is the median of $e$, MAD
is the median of $|e-\operatorname{median}(e)|$ and P90 is the 90th
percentile of $|e|$. Exponentiating MedAE gives a typical multiplicative
error factor. For example, 0.378 corresponds to a factor of 1.46.
A constant bias can have zero MAD. The denominators and matched scores
matter as much as that measure of dispersion.

## Niger's market weighings

The 2021–22 market file supplies 7,293 positive first lots in the
198 matched cells. Each reference is a median by food, region and
urban or rural setting. Use the unqualified market Tiya as a whole
measure and require an actual whole Tiya purchase in the cell. Only
28 foods have these matches. A price per kg is computed for each
lot before taking its median. Its scale therefore shares the same
weighing error as the mass comparison. These are two outcomes from
one source.

These results use the revised household links from #2500. The links
change which purchases stay together when tuning the model. Repeating
the comparison with the old links gives the same purchase counts, the
same 198 reference cells and the same median absolute log errors for
kilograms per Tiya under the survey schedule, the ratio and the ordered
policy. Some HCD estimates change.

The comparison of 33 products starts with 81,051 purchases in 2018–19
and 2021–22. The donor rule removes 6,294. There are 5,522 eligible
whole Tiya reports behind the matched targets. The broader purchase
pool has 148,223 reports on 170 foods. Both pools use the two EHCVM
waves. The 2011–12 and 2014–15 ECVMA questionnaires use two recall
visits and different package labels, including `Tiya` where EHCVM
uses `Tiya (Entier)`. HCD estimates each product separately. The wider
pool changes the broad ratio estimate for one Tiya from 1.25 to 1.33 kg.

**All 5,522 reports have survey kg.** This is a test of what happens
if they are missing. After fitting, we restored the survey's own
conversion for a separate comparison with the market lots. Dividing
the reported total by the native quantity recovers a single weight
per food across these areas. It comes from the national unit-weight
table, so these are 28 food weights applied across 198 cells.
The agreement supports keeping the schedule first. It cannot establish
whether one household's container was unusually large or small.

### Kilograms per Tiya

| Method | Scored cells | MedAE | MAE | Signed | MAD | P90 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Ratio, common | 131 | 0.484 | 0.443 | −0.261 | 0.335 | 0.799 |
| HCD | 131 | 0.364 | 0.481 | −0.044 | 0.372 | 1.019 |
| Spatial HCD | 131 | 0.379 | 0.503 | −0.078 | 0.354 | 1.134 |
| Ordered, common | 131 | 0.289 | 0.415 | −0.059 | 0.300 | 0.923 |
| Supplied schedule, all | 198 | 0.159 | 0.239 | −0.032 | 0.148 | 0.547 |
| Ratio, all | 198 | 0.540 | 0.623 | −0.091 | 0.483 | 1.429 |
| HCD first, ratio on gaps | 198 | 0.462 | 0.648 | 0.128 | 0.492 | 1.445 |
| Ordered, all | 198 | 0.378 | 0.604 | 0.049 | 0.404 | 1.445 |

The reason for the order is visible in the **source of the ratio**.

| Available evidence | Cells | Ratio MedAE | HCD MedAE |
| --- | ---: | ---: | ---: |
| Food-specific purchase estimate | 59 | 0.166 | 0.328 |
| Only the cross-food ratio, HCD identified | 72 | 0.602 | 0.439 |
| Only the cross-food ratio, HCD unavailable | 67 | 0.981 | — |

On the middle row the ratio has a signed error of −0.540 but a MAD
of just 0.115. MAD alone would reward a reliably biased conversion.
The 67 additional answers from borrowing across foods have a typical
error factor of 2.67. An application that values a conservative
estimate can stop before this last step and disclose its missing cells.
In the live API this means selecting `inference=["item_unit", hcd]`
with a configured HCD function.

Giving each of the 17 foods on common support one vote changes the
ranking. Averaging their individual MedAEs gives 0.349 for the ratio,
0.407 for HCD and 0.323 for the ordered policy. Dropping one food at
a time, with the fits held fixed, reduces the ordered policy's median
error relative to the ratio by 0.099 to 0.206 over the remaining
full sample. Restricting market lots to `releve1 = oui` leaves 190
cells. Ratio and ordered MedAE are 0.572 and 0.409. The narrower
33-product pool gives 0.589 and 0.387 over the original 198 cells.
These sensitivity checks are descriptive.

## Prices at the same geography

For each candidate conversion $k_r$ first compute the geometric mean
of $V_r/(Q_r k_r)$ across convertible purchases of that food in the
same market and period. The ratio ladder alone supplies no price
catalogue. The driver verifies that HCD's free price reproduces this
mean. It then applies the **same** within-period geographic regression
to both sets of adjusted unit values. Holding spatial HCD's fitted unit
effects fixed and repeating its price regression on all its buyers also
reproduces the joint prices.

These MedAEs use exactly the same buyers for all columns, with 131
matched Niger cells and 126 Ethiopian district quotes.

| Conversion supplying the offset | Niger free | Niger pooled | EthiopiaRHS free | EthiopiaRHS pooled |
| --- | ---: | ---: | ---: | ---: |
| Ratio | 0.503 | 0.502 | 0.189 | 0.165 |
| HCD with free prices | 0.398 | 0.399 | 0.223 | 0.198 |
| Spatial HCD | 0.427 | 0.426 | 0.197 | 0.147 |
| Ordered | 0.286 | 0.286 | 0.185 | 0.168 |

In Niger the price advantage is weaker outside common support. Across
198 targets the ordered policy brings free-price MedAE from 0.542
to 0.503, with MAE from 0.609 to 0.592. Omitting one food at a time
can reverse the median gain. The price P90 increases from 1.233 to
1.385. On the 131 common cells HCD reduces the signed median from
0.21791 to 0.01650 while increasing MAE from 0.529 to 0.556.

For EthiopiaRHS use ten foods outside the maize pilot in 1994a,
1994b, 1995 and 1997. There are 16,244 matched purchases. For scoring
the 1997 round count each of the 150 woreda and food quotes once.
Average log prices across common villages within a woreda. With
their own available buyers, the ratio and spatial HCD both reach
132 quotes. Their MedAEs are 0.205 and 0.151 and their MAEs are
0.359 and 0.259. Free HCD reaches 126.

To distinguish getting the national price right from measuring
**differences across markets**, center errors within each food and
wave on common support. Compare squared error with a price constant
across places. In EthiopiaRHS, spatial HCD reduces this error by
8.3%, while the ratio increases it by 21.6% and free HCD by 86.5%.
In Niger, spatial HCD reduces squared error by 3.3% and the ratio by
3.9%. Free HCD increases it by 2.8%. The ordered policy reduces it
by 7.9% in Niger and increases it by 18.5% in EthiopiaRHS.

## What earlier waves buy

Refit without **any** earlier rounds, including during tuning. The
first two columns give the number of answers. The error columns use
only targets covered in both fits for that row. Comparing these numbers
across rows would change the set of targets.

| Target and model | Latest only | Panel | Latest MedAE | Panel MedAE | Latest MAE | Panel MAE |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Niger kg, ratio | 198 | 198 | 0.506 | 0.540 | 0.624 | 0.623 |
| Niger kg, HCD | 120 | 131 | 0.296 | 0.356 | 0.530 | 0.484 |
| Niger kg, ordered | 198 | 198 | 0.430 | 0.378 | 0.711 | 0.604 |
| Niger price, ratio | 198 | 198 | 0.536 | 0.542 | 0.638 | 0.609 |
| Niger price, HCD | 120 | 131 | 0.317 | 0.311 | 0.555 | 0.498 |
| EthiopiaRHS price, ratio | 132 | 132 | 0.224 | 0.205 | 0.382 | 0.359 |
| EthiopiaRHS price, HCD | 112 | 126 | 0.214 | 0.182 | 0.312 | 0.287 |
| EthiopiaRHS price, spatial HCD | 123 | 132 | 0.155 | 0.139 | 0.233 | 0.217 |

Both estimators already borrow across waves. HCD can also pool
product-specific information over the connected markets even when
the country ratio falls back to a generic unit. Earlier waves expand
its reach. For Niger weights the HCD median gets worse on common
support, even as the mean improves and P90 falls from 1.253 to
1.035. Repeated households define validation groups. This exercise
does not identify a separate gain from household fixed effects.

## A transfer check in Uganda

Predict screened reported kg per package for a compatible harvested
crop and form using **food purchases alone**. Use seven UNPS waves
from 2009–10 through 2019–20. The [Uganda study](metrology_uganda.md)
defines the product matches. Exclude the four vessels that explicitly
state litres. Keep one log reference per household, wave, location,
food and package. Of 10,643 targets from 2,099 households across seven
crops, **10,429 are matoke**. Cassava contributes 121 and sweet potatoes
87. Six observations cover the other four crops. These are screened
farmer reports. Both reporting errors and differences between consumer
packages and harvested products can affect this comparison.

Of 14,693 eligible food purchases across ten products, 14,523 have the
market information needed for the test. The market identifier includes
wave, region, district and cluster because a cluster code can change
meaning. For each of five folds remove the target households' purchases
from all waves. Request one native unit at each held-out target without
supplying its bill or crop quantity.

| Policy | Matched targets | Ratio MedAE | Policy MedAE | Ratio MAE | Policy MAE |
| --- | ---: | ---: | ---: | ---: | ---: |
| HCD | 5,288 | 1.000 | 0.364 | 0.994 | 0.410 |
| Spatial HCD | 10,596 | 1.030 | 0.472 | 1.008 | 0.539 |
| Ordered with free HCD | 10,643 | 1.030 | 0.633 | 1.013 | 0.723 |
| Ordered with spatial HCD | 10,643 | 1.030 | 0.473 | 1.013 | 0.546 |

Free HCD requires an identified local price. Spatial HCD can use
another market's purchases in the same period. The first two rows
therefore test different samples. Spatial HCD's median signed error
is −0.400, still a substantial understatement. Its MedAE is lower than
the ratio's for cassava, matoke and sweet potatoes. The only other
crop on spatial HCD's support, maize, has a single target.

Every target uses the **cross-food** arm of the ratio. Consequently
the ordered policies here take HCD wherever possible and use the
ratio on the remaining 5,355 or 47 targets. This supports replacing
the generic ratio where HCD is available. The priority of an
item-specific estimate still needs separate validation.

Expanding the ratio to 89,872 additional purchases of 59 other
foods before household exclusions raises MedAE from 1.030 to 1.646
over the same 10,643 targets. The permissible units, waves, geographic
screen and holdouts stay fixed. Greater coverage of a package label
across foods can change its implied weight substantially.

## Reproduce

Run the following in the checkout with authorized survey access and
a private data root. Keep logs private. Survey warnings can include
report identifiers. The driver only prints aggregates itself.

```sh
PYTHONPATH=. python -m bench.research.metrology_inference EthiopiaRHS Niger Uganda
```

Use one country name to run that study alone. The comparison uses
the [earlier purchase panels and market matches](metrology_race.md)
and the [spatial-price designs](metrology_prices.md). Unit penalties
come from the ERHS pilot grid or its two-level Niger version. Five
household folds select by median absolute log error on metric
purchases, with the stable national size first. Price pooling uses
fixed penalties of 0.5 and 4 for region and area in Niger and 0.5,
4 and 8 for region, district and village elsewhere. There is no
sharing of prices across periods. These settings reuse earlier work
on these surveys. The ordered rule still needs a prospective check
on a new instrument.

See the [prior-art ledger](../../.coder/ledger/metrology-inference.md)
for source restrictions and the distinction between estimates and
physical evidence.

## Survey sources

* Institut National de la Statistique, Gouvernement du Niger.
  *Enquête Harmonisée sur les Conditions de Vie des Ménages*,
  [2018–2019, NER_2018_EHCVM_v02_M](https://microdata.worldbank.org/index.php/catalog/4296)
  and [2021–2022, NER_2021_EHCVM-2_v01_M](https://microdata.worldbank.org/index.php/catalog/6276).
* International Food Policy Research Institute, Addis Ababa University
  and the Centre for the Study of African Economies.
  [Ethiopian Rural Household Surveys, 1989–2009](https://doi.org/10.7910/DVN/T8G8IV).
* Uganda Bureau of Statistics with support from the World Bank Living
  Standards Measurement Study. [Uganda National Panel Survey](../../lsms_library/countries/Uganda/_/CONTENTS.org),
  seven rounds from 2009–10 through 2019–20.

Accessed through the library's local survey cache on 26 December 2026.
Original download dates were unavailable. The analysis and
interpretation are the authors' responsibility.
