# Do Ugandan farmgate valuations measure producer sale prices?

**Give each source its own coefficient.** For dry beans the food questionnaire's
farmgate valuation is about a third above the price realized on crop sales.
For matoke the two agree on average. Even the *same household*, reporting
the same food in the same unit and wave, typically values beans 20% above
its sales price. Pooling conceals that difference.

For **local retail prices** start with other buyers in the region in
the same wave. Local information can refine that prediction. For **physical quantities**
start with reported conversions for the same product, form, unit, region
and wave. The best predictors of physical mass and relative market value
can differ.

## The regression and the restriction

For each food and physical form separately, fit

$$
y_r = \pi_{mt} + \gamma_{umt} + \delta S_r + \phi F_r + \varepsilon_r.
$$

Each $r$ is a household report, $m$ the household's location (survey $v$),
$t$ the wave, and $u$ the reported package. Prices $\pi_{mt}$ are free
log retail prices per kg in UGX for **observed** location–wave pairs.
$y_r$ is the log price per native unit. There are three ways to observe it.

| Role | Observation | $S_r$ | $F_r$ |
| --- | --- | ---: | ---: |
| B, purchased food | `Expenditure / Quantity` | 0 | 0 |
| S, producer sale | `Value_sold / Quantity_sold` | 1 | 0 |
| F, food valuation | `Price` where `s='produced'` | 0 | 1 |

A sale may take place away from the farm. The producer reports cover
different lots and reference periods. Quality, season, location and
quantity discounts could all contribute to the gaps. They cannot
identify a transport margin or the effect of selling at the farm gate.

Start with a national $\gamma_u$ stable across waves. Pooling imposes
$\delta=\phi$. Separate coefficients identify the valuation-to-sale ratio
$\exp(\phi-\delta)$ wherever that contrast has support. A check lets
both gaps vary by wave. A second check adds region, wave and region-by-wave
unit deviations using [HCD](../../docs/guide/metrology.md), sum restrictions
on observed training support and penalty one on each deviation.

Frisch–Waugh–Lovell projects the dependent variable **and** the unit and
source indicators off local prices. A singular value decomposition checks
which unpenalized contrasts are identified.
A native price or a gap can be identified when the kg equivalent is not.
No missing location–wave pair receives an invented price. A national unit
effect can connect observed markets across waves without a stable village ID.

## Are the gaps equal?

The first three columns use all eligible observations. The approximate
95% intervals use the subset with a known design enumeration area (EA),
cluster the regression scores by EA across waves and use a normal critical
value. These are descriptive, unweighted intervals, without a multiple
comparison adjustment. The last column counts direct pairs with identical
household, wave, location, food and unit. Those pairs require no kg assumption.

| Food | S/B | F/B | F/S | EA interval for F/S | Same-household pairs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Beans, dry | 0.660 | 0.881 | 1.334 | 1.287–1.383 | 334 |
| Maize, grain | 0.610 | 0.793 | 1.300 | 1.115–1.523 | 11 |
| Millet | 0.722 | 0.943 | 1.306 | 1.137–1.504 | 29 |
| Sorghum | 0.646 | 0.945 | 1.464 | 1.327–1.600 | 25 |
| Sim Sim | 0.764 | 0.914 | 1.196 | 1.001–1.429 | 2 |
| Ground Nuts, in shell | 0.923 | 1.050 | 1.137 | 0.838–1.575 | 2 |
| Matoke | 0.901 | 0.895 | 0.994 | 0.966–1.026 | 1,158 |
| Cassava, fresh | 0.945 | 0.991 | 1.049 | 0.964–1.149 | 7 |
| Irish Potatoes | 0.882 | 0.938 | 1.063 | 0.986–1.152 | 19 |
| Sweet Potatoes, fresh | 0.915 | 1.008 | 1.101 | 1.028–1.175 | 24 |

The median F/S over all 1,611 household pairs is 1.00. Matoke contributes
72% of those pairs. Its median is 1.00 and the bean median is 1.20. Among
569 location–wave–food–unit cells with **all three sources**, median F/S
is 1.111. These samples and weights differ from the regression's.
For beans the fitted ratio is 1.341 using only kg reports, 1.252 dropping
2015–16 and 1.359 using district prices.

## Can we predict purchases?

Five folds hold out each panel household across all waves, products and
roles, including its conversion reports. The table uses seed 2026.
Errors are log prediction minus log observation. MedAE is median absolute
error, while MAD measures dispersion around the median signed error.
Every comparison in a row uses the same held-out observations.

| Held-out target | Paired N | Pooled MedAE | Separate MedAE | Pooled MAD | Separate MAD |
| --- | ---: | ---: | ---: | ---: | ---: |
| Purchase per kg | 4,200 | 0.178 | 0.172 | 0.173 | 0.167 |
| Of which purchases alone cannot price | 563 | 0.279 | 0.240 | 0.268 | 0.247 |
| Purchase in a local package | 9,227 | 0.281 | 0.279 | 0.281 | 0.279 |
| Producer sale | 12,224 | 0.284 | 0.280 | 0.284 | 0.277 |
| Farmgate valuation | 22,236 | 0.286 | 0.283 | 0.285 | 0.283 |

Of 5,639 kg purchases, purchases alone price 3,637, B+S price 3,901,
B+F price 4,146 and all three price 4,200. B+F reaches **509 of the 563**
additional purchases. Among the original 3,637 the MedAE is 0.155 with
purchases alone, 0.158 with B+F, 0.168 pooled and 0.162 separate.
The principal gain over purchases alone is coverage. There is still no
prediction for 1,439 kg purchases.

On the 4,200, allowing wave-specific gaps gives 0.171. Regional and
temporal unit deviations with separate constant gaps give 0.171.
Using B+F wherever identified and the three-source separate fit elsewhere
gives **0.168**. This exploratory rule has slightly lower MedAE than the
three-source separate fit on each of five household assignments (seeds
2026–30). Its advantage is small. The same assignments favor separate
over pooled gaps even excluding beans, which account for 3,272 of the
4,200. With district prices the comparison is 0.162 versus 0.168 on 5,378.
Holding out whole design EAs leaves only 542 predictable kg purchases
and practically ties the two at 0.182 versus 0.183. The local price
intercepts limit what the model can do in an entirely new place.

## Do local reports add information beyond regional prices?

The 563 extra predictions above are gains over a model with unrestricted
local prices. A regional benchmark can already price **556 of them**.
Use $R$, the median log price of other households' kg purchases in the
same region, wave and food, and $L$, the local B+F fit with the separate
three-source fit as fallback. Test

$$
\hat\pi = R + w(L-R),\qquad 0\leq w\leq 1.
$$

Inside each outer training set, hold out each of its remaining four
folds to obtain out-of-fold predictions for choosing $w$. Minimize
**mean absolute log error** across foods, separately according to whether
purchases alone support a local price. This gives the weighted median
of $(y-R)/(L-R)$, with weights $|L-R|$, clipped to the unit interval.
When only one forecast exists, use it. Each outer test household stays
out of every step. Average local weights were 0.187 with buyer support
and 0.242 without it in the first split.

| Price per kg on 4,187 paired purchases | MedAE | Mean absolute error | MAD |
| --- | ---: | ---: | ---: |
| Regional median | 0.163 | 0.203 | 0.163 |
| Regional mean of log prices | 0.150 | 0.212 | 0.151 |
| Local B+F with fallback | 0.168 | 0.239 | 0.168 |
| Equal weights on regional median and local | 0.147 | 0.206 | 0.146 |
| Weight learned on training households | 0.149 | 0.202 | 0.151 |

Across the five assignments the fold-average local weights range from
0.146 to 0.222 with buyer support and 0.155 to 0.251 without it.
On each assignment's common sample the learned combination reduces
mean absolute error relative to both regional benchmarks. Its median
absolute error is very close to the regional log mean's. The repeated
splits share the same households.

With no buyer-only local price the regional median scores 0.182 MedAE
on the 556 paired purchases, the separate three-source fit 0.240 and
the learned combination 0.188. On mean absolute error the same three
score 0.270, 0.344 and 0.266. There is little reason to give adjusted
producer reports the full weight of a missing retail price.

The regional benchmark covers 5,615 of 5,639 kg purchases. Adding the
local signal and using whichever forecast exists covers 5,628. On
the 5,615 the regional log mean gives 0.156 MedAE and 0.224 mean absolute
error. The learned combination gives 0.159 and 0.214. Using B+F as
the sole local signal covers 5,627 and also gives 0.159 and 0.214.
The rankings depend on the loss. These exploratory comparisons support
testing partial pooling of prices **within wave** and give little evidence
for a large incremental retail price gain from actual sales.

The [geographic price comparison](metrology_prices.md) tests that
proposal, including a separate evaluation on Ethiopian market quotes.

## Can we recover physical quantities?

Use the survey's reported harvest kg per package (K) as a separate target.
Multiplying by a fixed native count gives the same log error for quantity.
These are respondent or enumerator conversions. Independent weighings
would be a stronger test. The price-only estimates are economic equivalents.

The calibration experiment adds a second equation,
$\log K_r=\gamma_{umt}+\nu_r$, with unit weight per training report and
**no price intercept**. The last three rows below use only other
households' median log K for the same food, form and package. All errors
are paired over 19,081 of 19,343 held-out reports.

| Information used | Supported | MedAE | MAD | Mean absolute error |
| --- | ---: | ---: | ---: | ---: |
| Separate gaps, stable units | 19,284 | 0.191 | 0.190 | 0.299 |
| Separate gaps, varying units | 19,284 | 0.339 | 0.342 | 0.451 |
| Stable units plus K | 19,339 | 0.178 | 0.167 | 0.255 |
| Varying units plus K | 19,339 | 0.144 | 0.145 | 0.217 |
| National K median | 19,334 | 0.168 | 0.168 | 0.244 |
| Regional K median | 19,211 | 0.126 | 0.126 | 0.211 |
| Region and wave K median | 19,114 | **0.115** | **0.115** | **0.197** |

That last median still gives 0.117 holding out whole design EAs.
Forcing it into the price regression wherever available raises MedAE
on local-package purchases from 0.279 to 0.313. This is a reason to
keep the two measurement tasks distinct.

**Matoke illustrates weak identification of the scale.** There are no
plain kg purchases and only four plain kg sale observations. Including
nominal sacks and baskets supplies 27 mass anchors across sources.
Removing those nominal sizes moves the median price-implied mass of
a medium bunch from 14.89 to 1.91 kg. With regional and temporal unit
effects and K in training the corresponding estimates are 11.91 and
11.89 kg. The median reported rate on those paired targets is 13.42 kg.

## Sample and reproduction

The seven UNPS waves from 2009–10 to 2019–20 yield 5,101 panel
households. We fix this window explicitly. The earlier 2005–06 UNHS
records now served by the library report harvests at farm level.
Keep one mean log report per household, wave, location,
source, food and unit. There are 18,014 purchases, 14,912 sales, 25,757
food valuations and 19,343 reported conversions. The food valuation
agrees with own value divided by quantity on 25,399 of 25,754 comparable
records at relative tolerance $10^{-6}$. Count it once.

Use the [Uganda mappings](../../lsms_library/countries/Uganda/_/categorical_mapping.org)
for the ten matches above. Among 31,891 positive crop sale records,
3,275 lack a known unit on one side and another 1,105 have conflicting
harvest and sale units. Require agreement on both unit and state,
the specified product form and a listed package. This leaves 19,170
records before averaging. The release lacks sold condition in 2011–12,
so other sources can contribute in that wave while sales cannot.
Retain the library's 2015–16 value correction. See the
[survey notes](../../lsms_library/countries/Uganda/_/CONTENTS.org)
on issues 824, 829, 833, 849, 1755 and 2014.

Plain kg and nominal mass packages have fixed log offsets. Named
vessels have unknown crop-specific mass even when capacity in litres is
specified. No litre-to-kg equality is assumed. Screen reported K with
the library's reported-factor rules. Exclude stated mass packages from
the K benchmark. Keep $v$ within wave and use the household's own district
for the coarser check. The EA check uses known design EAs only.

Run [the comparison](metrology_uganda.py) from the checkout with authorized
survey access. Keep the log private because library warnings can name
households. The study changes no public estimator or data defaults.

~~~sh
umask 077
PYTHONPATH=. LSMS_BUILD_WORKERS=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
  python bench/research/metrology_uganda.py
~~~
