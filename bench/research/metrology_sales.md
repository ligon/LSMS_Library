# Can producer sales improve local prices and physical quantities?

**In Niger, the most useful information from sales is the scale of a
local measure.** Sales in sacks of stated capacity and in tiyas give us
a way to price a tiya in kg equivalents. If buyers and sellers use
comparable tiyas, prices in other places and rounds can
benefit. Treating producer receipts as a substitute for a missing local
purchase price worked less well.

Across 60 common product–area observations in 2021–22, adding sales with
a constant log gap reduced median absolute log error from **0.198 to
0.114** for price per kg and **0.239 to 0.142** for kg per whole tiya.
Both specifications here use one national size per product and unit,
stable across rounds. Prices remain free by product, area and round.
The evidence for local variation in package sizes is weak in this sample.

## What was estimated

For each matched product and form, let $z_r=1$ for a producer sale and
$z_r=0$ for a purchase. The count $q_r$ and value $V_r$ must describe
the same transaction. The [joint HCD model](../../docs/guide/metrology.md#using-producer-sales-with-hcd)
is

$$
\log(V_r/q_r) = \pi_{mt} + \gamma_{umt} + z_r\,\delta_{mt} + \varepsilon_r.
$$

$\pi_{mt}$ is the log retail price per kg. A stated size enters as a
known log offset. Other unit terms estimate price equivalents. A negative
$\delta$ means a lower producer unit value. These are **producer
sales**. The producer may sell in a market. Processing, quality, quantity
discounts, timing and transport can all affect the coefficient.

We compare purchases alone with three uses of sales.

* **Separate prices** share package effects and let the two stages have
  independent local prices. A seller can inform a package size even
  when there is no reason to expect a stable margin.
* **Constant gap** estimates one producer coefficient per product here.
  A common unit or a cycle of unit comparisons identifies the coefficient
  after absorption of local price effects. If a sale-only package can
  absorb the entire coefficient, the fit reverts to separate prices.
* **Varying gap** adds persistent region and area effects and a national
  round effect. Each has penalty one with sum restrictions on observed
  support. Only cells containing both stages support these deviations.

The **tuned** versions use the [earlier comparison's](metrology_race.md)
eight unit penalty pairs. Five inner folds hold out buyer households and
their sales across rounds. The objective is median absolute log error on
stated-size purchases. The **stable** versions set both unit penalties to
`None`, suppressing deviations. External checks never choose penalties.
The choice to highlight stable units after inspecting the comparisons
is exploratory.

## Two rounds of Niger EHCVM

Use `food_acquired`, `crop_production` and `cluster_features` in
2018–19 and 2021–22. Market is region by urban/rural residence, the
finest common geography for the later market lots. Use wave for period.
Residence and recall period are proxies for transaction location and
date. Follow the [Niger survey notes](../../lsms_library/countries/Niger/_/CONTENTS.org)
on the distinct sale unit, repeated sale records and unit weights.

* Of 11,887 positive purchase pairs in the five products, 540 failed
  the library's donor provenance screen for reconstructed purchases.
  All fits use the same remaining **11,347 purchases**. Only 19 have a
  stated mass. Most purchases inform price per local measure directly.
* Of 3,565 positive sales, 2,806 had agreeing harvest and sold units.
  Keep the four supported unit labels below, complete keys, matching
  shelled forms and, in 2018–19, the original answer `Grain` on both
  sides. The harmonized state can include other processing. Keep
  **1,401 sales**, counting each sale once even for crops on several plots.
* Use `Value_sold / Quantity_sold` in `Unit_sold`. The sale labels are
  Tiya (1,178), Kg (10), Sac de 50 kg (73) and Sac de 100 kg (140).
  Map Tiya to the whole household tiya. This is an assumption. Half and
  quarter tiyas keep separate coefficients. No survey kg totals or market
  observations enter the regression.

| Product | Purchases | Sales | Labeled sacks | Stable log gap |
| --- | ---: | ---: | ---: | ---: |
| Maize grain | 2,289 | 2 | 1 | 0.397 |
| Millet | 4,000 | 72 | 39 | −0.443 |
| Cowpeas / dry beans | 3,096 | 994 | 85 | −0.356 |
| Sorghum | 1,135 | 32 | 14 | −0.389 |
| Sesame | 827 | 301 | 74 | −0.022 |

Two maize sales cannot establish a typical margin. In the tuned joint
fit the number of scorable metric purchases for the five products in
this order was 2, 1, 15, 1 and 0. A single observation can select the
whole pattern of geographic and temporal variation.

## Later round against 2,661 weighed market lots

In `ehcvm_prix_ner2021.dta`, retain a whole-tiya lot when its first
quote has positive price and gram weight. Use the
[earlier matching rules](metrology_race.py).
Take the median of lot prices per kg, the median weight in kg and the
median price per tiya separately by product and area. Require a whole-tiya
purchase there. Price per kg and weight come from the same lots, so their
errors can move together.

Errors are log prediction minus log reference. **MedAE** is median
absolute error. **MAD** is median absolute deviation about the median
error. Each product–area counts once. The table uses the 60 observations
all methods support, 15 per product for maize, millet, cowpeas and sorghum.
The last column removes the mean log error for each product before
scoring, isolating differences in price between areas.

| Package sizes | Sales | Price MedAE | Price MAD | Weight MedAE | Weight MAD | Within-product price MedAE |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Tuned | None | .212 | .283 | .253 | .347 | .059 |
| Tuned | Separate | .290 | .261 | .275 | .310 | .089 |
| Tuned | Constant | .149 | .141 | .154 | .169 | .113 |
| Tuned | Varying | .232 | .200 | .244 | .210 | .077 |
| Stable | None | .198 | .249 | .239 | .261 | .061 |
| Stable | Separate | .211 | .264 | .240 | .257 | .061 |
| Stable | Constant | **.114** | .106 | **.142** | .106 | .060 |
| Stable | Varying | .210 | .130 | .249 | .171 | .059 |

With stable sizes, mean absolute log error falls from .335 to .143 for
price and .358 to .156 for weight. Median signed price error moves from
+.056 to +.008. Keeping the joint sizes and recomputing the retail
intercept on buyers alone gives price MedAE .116. The gain survives
removing sales from this last step.

| Product | Price, buyers | Price, constant gap | Weight, buyers | Weight, constant gap |
| --- | ---: | ---: | ---: | ---: |
| Maize grain | .292 | .292 | .265 | .265 |
| Millet | .786 | .092 | .865 | .170 |
| Cowpeas / dry beans | .095 | .108 | .085 | .040 |
| Sorghum | .139 | .053 | .195 | .088 |

These are stable-size MedAEs. Dropping any one product from scoring
leaves a price improvement of .029 to .172 and a weight improvement of
.066 to .123. Dropping any one region leaves both improvements positive.
These checks hold the estimates fixed. The 60 observations share four
sets of product coefficients and do not provide 60 independent experiments.

**Coverage matters.** Local CD and CD with units stable only over time
each cover 7 of 62 targets. On those seven, local CD and the stable
constant-gap model score .269 and .130 for price and .263 and .145
for weight. National CD reproduces the 60 purchase-only stable estimates.
Sales extend coverage to two sesame areas, but their constant-gap price
MedAE is **1.009** and weight MedAE is .328. On all 62 native price
targets, including sesame, price per tiya MedAE moves from .070 to .064.

## What supplies the scale?

The main sources of information are the 213 sales in nominal 50 and
100 kg sacks and the common tiya label across surveys. The table holds
the unit specification fixed and shows MedAE on the same 60 targets.

| Stable sizes | Price per kg | Kg per tiya |
| --- | ---: | ---: |
| Purchases alone | .198 | .239 |
| Constant gap, all screened sales | .114 | .142 |
| Remove the 213 sack sales | .184 | .237 |
| Keep sack sales only when the survey total agrees | .111 | .142 |
| Treat the crop tiya as a distinct unit | .199 | .236 |
| Constant gap, 2021–22 alone | .164 | .189 |

The agreement screen retains 154 of 213 sacks, including 52 of 53
millet and sorghum sacks. A survey total can itself be a conversion from
the label. Use it here only for sensitivity. With tuned sizes, retaining
only market lots flagged `releve1 == "oui"` gives .228 and .250 for
purchases and .151 and .171 for the constant gap.

## What does the earlier round contribute?

The later-round estimates above benefit from earlier observations about
packages and the gap. Information also flows back. In 2018–19 alone
there are no supported retail kg prices or tiya weights on the earlier
targets. With stable sizes the two-round fit can recover earlier **local**
prices using reported bills in that round.

| 2018–19 reference | Available | Buyers supported | Constant gap supported | Buyers MedAE | Constant gap MedAE |
| --- | ---: | ---: | ---: | ---: | ---: |
| Direct community price per kg | 10 | 10 | 10 | .723 | .698 |
| Community price per whole tiya | 57 | 54 | 55 | .063 | .063 |
| Survey kg per whole tiya | 72 | 57 | 69 | .337 | .197 |
| Community tiya price divided by survey kg per tiya | 53 | 51 | 52 | .450 | .227 |

The two error columns use common support. For `community_prices` take
the median of the price slots per cluster, then the median across
clusters in the area, by product and unit. Direct kg quotes come from
only 45 clusters, 43 for cowpeas, one each for maize and sorghum. Both
models substantially underpredict them. The last row is a constructed
reference. Its improvement partly reflects the weight comparison above
it. The price and the weight describe different lots. Use the
2018 entries of `ehcvm_nsu_ner2021.dta`, matching exact product labels
and whole tiya within stratum. As in the library, use `mu` in grams.
These weights stay out of estimation.

## Predicting new bills and missing local prices

**Households.** In five outer folds remove each buyer household's
purchases and sales across both rounds before tuning and fitting. Count
a household by its supplied `i` throughout. Evaluate a bill at its
reported count. With tuned sizes, 11,314 of 11,328 local-unit purchases
have common predictions. Only 15 of 19 stated-mass purchases have
common predictions.

| Sizes | Held-out target | Buyers | Separate | Constant | Varying |
| --- | --- | ---: | ---: | ---: | ---: |
| Tuned | Local-unit bill | .07585 | .07463 | .07576 | .07610 |
| Stable | Local-unit bill | .07993 | .07973 | .07945 | .08043 |
| Tuned | Stated-mass bill | .11271 | .12059 | .11198 | .11368 |
| Stable | Stated-mass bill | .12142 | .18190 | .18936 | .18475 |

Local-unit bills mostly check the product of price and size. Those
components can be wrong in opposite directions. For the 15 stated-mass
bills the stable constant-gap fit does worse than purchases alone.
The market results give little reason to replace a directly observed
purchase bill with a fitted value.

**Missing cluster prices.** Take 2021–22 cowpeas in whole tiyas only.
Hold out all buyers in a fifth of the clusters at a time. Exclude those
households' sales too. Other local producers may supply prices. This
experiment has no kg anchor. Score the mean log purchase price per
tiya in each test cluster. Of 226 buyer clusters, 69 have independent
local sellers. On these 69, the first split gives the following results.

| Price per whole tiya | MedAE | Mean absolute error | Median signed error |
| --- | ---: | ---: | ---: |
| Raw producer sales | .417 | .442 | −.417 |
| Constant gap | .192 | .218 | +.005 |
| Varying gap | .191 | .221 | +.001 |
| Regional mean of log purchase prices | .110 | .131 | −.010 |
| Regional mean blended with adjusted local sales | .100 | .122 | +.002 |

The blend is an exploratory prediction check. Estimate the slope of
cluster mean log purchase price on cluster mean log sale price within
regions using training clusters that have both. Restrict the slope to
[0, 1] and use it as the weight on the adjusted local sale prediction
in logs. Across five splits the median fold weight is .227. The blend
beats the regional mean on mean absolute error in five splits and MedAE
in four. These reuse the same clusters. This check gives a reason to
test partial pooling of local prices separately. It does not justify
a general replacement rule.

For a survey that also reports farmgate valuations in its food module,
the [Uganda comparison](metrology_uganda.md) tests whether those
valuations and actual sales can share one coefficient.

## Reproduce

From the checkout with authorized survey access run
`PYTHONPATH=. python bench/research/metrology_sales.py`.
The [script](metrology_sales.py) prints aggregates, penalty choices,
coverage and paired errors. It uses seeds 2026–2030 for the cluster
splits and 2026 for the household split. The [estimator tests](../../tests/test_metrology_sales.py)
and [comparison tests](../../tests/test_metrology_sales_comparison.py)
use fictional data. Keep logs private because library warnings can
identify individual reports. No survey conversions or library defaults change.
