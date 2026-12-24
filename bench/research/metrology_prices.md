# How much local price variation can the data support?

**Pool prices geographically within a round. Give each round a free
price level.** The clearest gain is over fitting a separate intercept
in every market. The harder test is whether the local estimates beat
a single national price or a regional price for the same food and round.

* In Ethiopia, earlier **market quotes** favored much stronger pooling
  than earlier **household purchases** did. The former choice reduced
  1997 mean absolute error more. With HCD's unit specifications fixed,
  pooling prices reduced median absolute log error from 0.181 to 0.116.
  Estimates of district differences are sensitive to how we handle units.
* In Uganda, a buyer-only hierarchy could price every held-out kg
  purchase. The prior combination of a regional median and a local fit
  was hard to beat on mean absolute error. Adding sales or own-production
  valuations did little for retail prices.
* The joint model improved predictions of local-package bills. For kg
  per package, other households' reported conversions were much more
  informative than relative prices.
* In Niger, sharing package effects with producer sales contributed more
  to price and weight accuracy than changing the price penalties did.

The [public hierarchical Capéau–Dercon estimator](../../docs/guide/metrology.md#pooling-prices-within-periods)
(HCD) now accepts `price_penalties`. The [comparison](metrology_prices.py)
checks the public estimates against the separate research implementation.
HCD retains unrestricted local prices by default.

## Regression

For one food and form, let $r$ index reports, $u$ the reported unit,
$t$ the wave, and $g,d,v$ the nested region, district and location.
Fit the equations jointly,

$$
\begin{aligned}
\log(V_r/q_r)-o_u &=
 \underbrace{\alpha_t+a_{gt}+b_{gdt}+c_{gdvt}}_{\pi_{gdvt}}
 +\gamma_{ugdvt}+\delta S_r+\phi F_r+\epsilon_r,\\
\min\quad &\sum_r \epsilon_r^2
 +\lambda_R\sum a^2+\lambda_D\sum b^2+\lambda_V\sum c^2
 +P_\gamma .
\end{aligned}
$$

Each $a$ sums to zero over regions in the wave. Each $b$ sums to zero
over districts in the same region and wave. Each $c$ sums to zero
over locations in the same district and wave. These are **unweighted
sums over observed training children**. A singleton has zero deviation.
The country intercept is an unpenalized model level. Unequal sample sizes
mean it need not equal the raw national mean log price.

The purchase is the reference. Uganda also permits separate indicators
for a producer sale ($S$) and a food module valuation of own production
($F$). For $F$, use the reported log price directly. The [Uganda
study](metrology_uganda.md) defines the denominators, products and
processing restrictions. For stated mass units $o_u$ is log kg per
unit and $\gamma=0$. Otherwise $o_u=0$ and the basic fit estimates one
national log equivalent $\gamma_u$ shared across waves. A second fit adds
unit deviations by region, wave and their interaction, with HCD's observed
support restrictions and penalty one on each deviation. The direct
comparison with HCD also allows finer persistent and time-varying
unit effects, as selected from its [original grid](metrology_panel.py).
$P_\gamma$ is the corresponding weighted sum of squared deviations.

There is **no intertemporal price restriction**. Multiplying every price
in one wave by 37 adds $\log(37)$ to that wave's identified log prices
and leaves the other waves' prices and identified unit effects unchanged.
Units and source gaps may link waves. A new location borrows its trained
ancestors' price. A food with no price evidence anywhere in the wave
gets no price. A singular value decomposition checks estimability of
each requested contrast in the unpenalized design. A native package
can have an estimated bill even when the kg scale is unidentified.
A prediction using a parent price is conditional on that pooling model.

### Why the projection changes

Absorbing all market and wave pairs would remove the very variation we
want to regularize. In Frisch–Waugh–Lovell terms one can project the
response **and every regressor** off the free wave indicators and then
solve the constrained regression. The implementation keeps the few free
indicators explicit in the simultaneous solve to avoid filling a sparse
matrix with nonzeros. The result is algebraically equivalent. Each wave
gets its own set of spatial restrictions. No empty cells are inserted.
Scaling whole sibling groups by $1/\sqrt{\lambda}$ lets the existing
unit-penalty solver enforce the same zero sums.

## What was selected

Use the same eight price specifications for every comparison. Entries
are $(\lambda_R,\lambda_D,\lambda_V)$, in units of report-level squared
log error. A dash omits the level entirely.

| Candidate | Region | District | Location |
|---|---:|---:|---:|
| Country | — | — | — |
| Region | 0.5 | — | — |
| District 4 | 0.5 | 4 | — |
| District 32 | 0.5 | 32 | — |
| Local 1 | 0.5 | 4 | 1 |
| Local 8 | 0.5 | 4 | 8 |
| Local 32 | 0.5 | 32 | 32 |
| Local 128 | 8 | 32 | 128 |

All fits are by food. Select a common penalty vector across foods by
**mean absolute log error** (MAE) on matched validation targets.
For $e=\log(\mathrm{prediction}/\mathrm{observation})$, MedAE is
$\operatorname{median}|e|$. Raw MAD is
$\operatorname{median}|e-\operatorname{median}e|$ and ignores constant
bias. Count support separately. Each comparison scores identical targets.

## Ethiopia — district market prices

Use the ten [ERHS matches](metrology_race.md) from the previous study,
excluding the maize pilot. The first three rounds (1994a, 1994b, 1995)
supply 11,909 purchases from 1,476 households. The fourth round (1997)
has 4,193 purchases from 1,400 households. Use the [survey's
geography](../../lsms_library/countries/EthiopiaRHS/_/CONTENTS.org),
region, woreda and village. The separate
[community price file](../../lsms_library/countries/EthiopiaRHS/_/community_prices.py)
reports **one price per woreda, good and round**. Its copies on village
rows are a convenience for joining. Compare the geometric mean over
the same supported villages and count each district quote once.

### How much to pool

The 1997 quotes enter only the evaluation. Use 1997 purchases to estimate
current prices. The exercise asks how to estimate prices in a survey that
has household reports, even if its dedicated price module is unavailable.

* **Household selection** holds out households across the first three
  rounds in five folds, scoring purchases in stated weights (kg, g and
  100 kg, converted to price per kg). With national unit equivalents,
  MAE selected District 4. MedAE selected Local 8.
* **Quote selection** compares the same grid to 450 earlier district
  quotes. MAE selected Local 128. This is the strongest finite penalty
  in this grid. The data give limited information on the exact optimum.
  The same choice emerges when allowing HCD's selected unit effects.
  The earlier quotes choose penalties only. No quote enters a price
  or unit equation.

The initial exercise used national package sizes. On 370 earlier
district quotes shared with HCD, MedAE was 0.263 for HCD, 0.199
for District 4 and 0.187 for a national price. On 65 district–food–rounds
with **no purchase** of that food, District 4 reduced MedAE from
0.295 to 0.242 relative to the national price, but increased MAE from
0.340 to 0.357. This motivated the separate 1997 check.

### Change the price specification alone

Keep the unit penalties chosen by public HCD for each good, including
any persistent village effects and geographic interactions with time.
The public supplier chooses these by validation MedAE on purchases.
Refit **coefficients** jointly under each price specification. With free
prices this reproduces all 596 HCD village–food–round prices supported
over four rounds, with a maximum absolute log difference below
$2\times 10^{-11}$. The 1997 comparison has 150 district quotes.
Kale has no eligible purchase anywhere in that round, leaving 135
potential targets. The table scores the 117 covered by HCD.

| Price specification | Covered | MedAE | MAE | Signed median | MAD | 90th percentile absolute |
|---|---:|---:|---:|---:|---:|---:|
| Free local prices, default HCD | 117 | 0.181 | 0.316 | −0.038 | 0.190 | 0.747 |
| One national price per food and round | 135 | 0.147 | 0.213 | 0.023 | 0.139 | 0.466 |
| District 4, household selection | 135 | 0.121 | 0.203 | −0.017 | 0.120 | 0.498 |
| Local 128, quote selection | 135 | **0.116** | **0.197** | 0.013 | 0.126 | 0.489 |

Local 128 beats HCD on MedAE for 8 of 9 goods and 13 of 15 districts.
Omitting one good at a time gives a difference from HCD between
−0.077 and −0.048. Omitting one district gives −0.079 to −0.040.
These are sensitivities with predictions held fixed. The same exercise
against the national price gives −0.041 to −0.022 and −0.042 to −0.015.

On the **18 additional district–good pairs**, there is little advantage
over a national price (MAE 0.193 versus 0.192). Over all 135, District 4
has lower MedAE than Local 128 (0.122 versus 0.134), while Local 128 has
lower MAE (0.196 versus 0.202). The national price gives 0.156 and 0.210.

### How much of the spatial signal survives?

The table above mixes national price levels and geographic differences.
For each good and round subtract the mean log error across the same
districts. This is equivalent to comparing predicted and observed
**deviations from their respective national log means**. With these
centered errors $\tilde e$, report

$$
G=1-\frac{\sum \tilde e_{\mathrm{model}}^2}
             {\sum \tilde e_{\mathrm{national}}^2}.
$$

A price constant across districts has $G=0$. Negative values indicate
that ignoring geographic differences would reduce squared error.
On the 117 matched quotes $G$ is −142% for default HCD, 2.4% for
District 4 and 8.1% for Local 128. On all 135, Local 128 gives **6.8%**.
This last gain ranges from −1.6% to 10.5% when omitting a good and
from −9.0% to 12.3% when omitting a district. The improvement in price
levels is more convincing than the recovery of spatial dispersion.

### Selecting penalties through the public API

We requested 720 village–food–round prices using `price_targets`. Each
pooled specification supported 702, including 90 with no local bill.
The 18 unsupported targets are all kale in 1997. The public estimates
at the selected penalties agree with the corresponding research fits
within $10^{-8}$ in logs, including the same missing estimates.

The earlier household choice of District 4 was one choice across goods
on earlier rounds. Here we also let each good choose its own schedule
by five-fold validation on purchases from the four rounds. Select
unit penalties by MedAE with free prices, repeating that selection
on each price fold's training groups. For prices minimize MAE on
individual metric purchases or on masked cells. The latter removes all
metric buyers in a cell and their other purchases from the fold. One
good lacks scorable masked cells and uses the first schedule, national
prices. The 1997 market quotes enter evaluation only.

| Selection rule | MedAE, 117 matched | MAE, 117 | MedAE, all 135 | MAE, 135 | $G$, 135 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Earlier quotes, Local 128 | 0.116 | 0.197 | 0.134 | 0.196 | 6.8% |
| Individual purchases, `metric_prices` | 0.119 | 0.206 | 0.129 | 0.204 | 1.2% |
| Masked cells, `masked_prices` | 0.139 | 0.201 | 0.143 | 0.197 | 12.3% |

The best rule for **price levels** depends on the loss. Masking
whole cells looks more promising for **differences across districts**.
Its gain $G$ on the 135 quotes ranges from 6.0% to 14.3% when dropping
one good and from −4.9% to 21.5% when dropping one district. We hold
predictions fixed in these calculations. This is a sensitivity check
after inspecting the 1997 results. A further round would be valuable.

### Do the local packages help?

Compare the same strong price penalty with HCD's chosen units and
with only purchases in stated weights. Both models can use information
outside the district. Score each of the 135 supported district quotes
once, including every village there in both predictions.

| Local purchase evidence | N | All units MedAE | Stated only MedAE | All units MAE | Stated only MAE |
|---|---:|---:|---:|---:|---:|
| At least one stated weight | 85 | 0.099 | 0.099 | 0.183 | 0.185 |
| Only local packages | 38 | 0.153 | 0.170 | 0.228 | 0.237 |
| No purchase of that food | 12 | 0.174 | 0.138 | 0.188 | 0.164 |

In the 38 package-only cells the difference in MedAE ranges from
−0.021 to +0.002 when omitting one food. This is suggestive. Adding
native reports also changes the fitted prices of the parent areas, so
this comparison cannot isolate the effect of one additional local report.

### What the panel adds

Here are the results for all 135 targets. Each row uses the same unit
specification for the national and Local 128 price fits. The first row
was the initial forward check. The comparisons changing unit
specifications are exploratory follow-ups on the same 1997 quotes.

| Unit specification | National MedAE | Local 128 MedAE | National MAE | Local 128 MAE | Local 128 $G$ |
|---|---:|---:|---:|---:|---:|
| National units, all four rounds | 0.161 | 0.148 | 0.212 | 0.209 | −0.2% |
| National units, 1997 alone | 0.132 | 0.149 | 0.211 | 0.210 | −1.2% |
| HCD unit penalties selected on all four rounds | 0.156 | 0.134 | 0.210 | 0.196 | 6.8% |
| HCD unit penalties selected on earlier rounds only | 0.138 | 0.119 | 0.209 | 0.197 | 4.8% |
| Region, wave and interaction for units | 0.139 | 0.147 | 0.211 | 0.197 | 11.2% |
| Stated weights only | 0.132 | 0.123 | 0.211 | 0.198 | 6.0% |

Past observations are useful here for learning **how much** to pool.
With both penalty schedules fixed using the first three rounds only,
we still refit coefficients with all four rounds of purchases. This
gives 0.119 MedAE and 0.197 MAE. With a single national equivalent per
unit, simply adding more rounds changes Local 128's MedAE by less than
0.001. The stated-weight comparison improves on its own national
benchmark in every leave-one-good and leave-one-district check of MedAE,
although the 90th percentile rises from 0.484 to 0.507. A district quote
is a stronger price check than another buyer's bill, but is still a
different target from a transaction in a particular village.

## Uganda — purchases, sales and physical quantities

Follow the [Uganda sample and processing rules](metrology_uganda.md).
Require complete geography. There are 183 location–wave codes that
appear in multiple districts. Use the full within-wave path for every
method, including free local prices. This leaves 77,426 of 78,026
reports, from 5,008 households in seven waves. The change in geography
and the folds explains why counts differ from the earlier comparison.

Five outer folds hold out each household across all waves, foods and
sources. When validating a penalty on another fold, remove both folds
from estimation. The same two-fold exclusion works in either direction.
Each report has unit weight. The primary fits exclude all reported kg
factors. This comparison targets a buyer's own log price, which can
also reflect timing, quality and discounts.

### What is gained over local prices?

With identical buyer reports and national unit effects, the free local
model can price **3,486 of 5,579** held-out kg purchases in the first
split. The hierarchy can price **all 5,579**. On the 3,486 paired
purchases MedAE falls from 0.154 to 0.138, MAE from 0.221 to 0.192
and raw MAD from 0.154 to 0.136. The signed median moves from zero
to −0.024. The table below uses the larger sample with regional
benchmarks, so these error rates change.

| Method on 5,554 common purchases | Covered | MedAE | MAE | MAD |
|---|---:|---:|---:|---:|
| Regional median of log kg purchases | 5,554 | 0.182 | 0.216 | 0.182 |
| Regional mean of log kg purchases | 5,554 | 0.156 | 0.223 | 0.159 |
| Prior calibrated combination | 5,566 | 0.158 | **0.214** | 0.158 |
| Buyers, country price per wave | 5,579 | 0.163 | 0.238 | 0.170 |
| Buyers, through region | 5,579 | 0.155 | 0.229 | 0.165 |
| Buyers, through district (District 4) | 5,579 | 0.154 | 0.221 | 0.156 |
| Buyers, selected hierarchy | 5,579 | **0.152** | 0.220 | 0.153 |
| Same hierarchy, one robust reweighting | 5,579 | 0.152 | 0.218 | 0.151 |
| Selected hierarchy, plain kg purchases only | 5,577 | 0.152 | 0.216 | 0.150 |
| Add food valuations to all buyers | 5,579 | 0.160 | 0.224 | 0.156 |
| Add food valuations and sales with separate gaps | 5,579 | 0.160 | 0.227 | 0.156 |
| Same three sources with varying unit effects | 5,579 | 0.159 | 0.223 | 0.155 |

The prior combination learns the weight on a local purchase and
food-valuation fit relative to the regional median. It uses the
separate three-source model where needed. The robust sensitivity takes
one Huber step in each selected buyer model, using its training residuals
and a cutoff of 1.345 times the normal-scaled residual MAD. Near-zero
scales leave the fit unchanged. Selecting the buyer hierarchy by MedAE
instead of MAE gives 0.154 MedAE and 0.225 MAE in this split.

* Across five household assignments (seeds 2026–30), MAE selected
  Local 8 in every outer fold for the buyer fit. Its MedAE ranges from
  0.152 to 0.153 and MAE from 0.218 to 0.220. The prior combination
  gives 0.158–0.161 and 0.211–0.214 respectively. These splits reuse
  households.
* Beans account for 3,850 of the kg targets. On 1,704 paired non-bean
  purchases in the first split, the prior combination has MedAE 0.258
  and MAE 0.322. The buyer hierarchy gives 0.263 and 0.333.
* In 1,542 targets there is **no price report of any source** in the
  local food–wave cell in training. On 1,529 shared targets the regional
  log mean, buyer hierarchy and three-source hierarchy have MedAE
  0.174, 0.181 and 0.194 respectively. Coverage alone can exaggerate
  the value of adding sources.
* Holding out whole design enumeration areas (EAs), among households
  with known EAs, selected Local 128 for buyers in four of five folds.
  Among 5,442 shared purchases the regional log mean gives 0.154
  MedAE and the buyer hierarchy 0.157. The regional median's MAE is
  0.217, compared with 0.228 for the buyer hierarchy.

### A price equivalent can be a poor weight

With separate source gaps and varying unit effects, pooling prices
raises coverage of purchases in nonstandard packages from 8,890 to
11,839 of 11,842. On the 8,890 shared reports it reduces log bill
MedAE from 0.266 to 0.228 and MAE from 0.357 to 0.305.

For physical validation, hold out reported harvest kg per package $K$.
This also scores total kg for a fixed native count. In the separate
calibration rows only, add $\log K_r=\gamma_{ugdvt}+\nu_r$ on training
households, with **no price or source terms**. The direct median uses
only other households' reported conversions for that food, form, unit,
region and wave.

| Method on 18,995 shared conversion reports | Covered of 19,161 | MedAE | MAE |
|---|---:|---:|---:|
| Free prices, national units | 19,102 | 0.212 | 0.301 |
| Pooled prices, national units | 19,106 | 0.216 | 0.318 |
| Free prices, varying units | 19,102 | 0.334 | 0.444 |
| Pooled prices, varying units | 19,106 | 0.328 | 0.441 |
| Free prices, varying units plus K | 19,155 | 0.145 | 0.216 |
| Pooled prices, varying units plus K | 19,155 | 0.145 | 0.218 |
| Regional and wave median log K | 19,025 | **0.113** | **0.197** |

Reported factors are a proxy for mass. Direct weighings would provide
a stronger physical check. These results give little reason to promote
a better price prediction into a physical conversion rate.

## Niger — is the change in price specification useful for weights?

Use the [five-product sample and matching rules](metrology_sales.md)
from the producer-sales comparison. Keep one stable national effect
per native unit and product. Compare purchases alone to a joint fit
with a constant producer log gap per product. Each model fits new
coefficients at each set of price penalties.

Use the earlier round alone to compare geographic penalties before
checking the 2021–22 market lots. Neither regression identifies a kg
price on the 2018–19 targets alone. Both identify prices **per whole
tiya**. Match to independent earlier community quotes at that native
unit. Retain the first two levels of the Ethiopian grid, here region
and region by urban/rural residence, and drop duplicate schedules.
Request all 57 quoted product and area pairs via `price_targets`, passing only
the labels and geography. Minimizing MAE selects `(8., 32.)` for
purchases and `(.5, 4.)` for the joint fit. The precise choice is
fragile. Restricting the comparison to areas with a household report
of that product selects `(.5, 4.)` in both cases, on 54 and 55 quotes
respectively. With purchases alone, the MAEs on those 54 quotes are
0.11277 and 0.11229. On all 57 they are 0.12005 and 0.12170.

The table gives median absolute log errors on the same 60 later
product–area targets for prices and weight equivalents, using both
rounds for estimation. The weighed market lots stay outside the fit.
Of the 62 targets, purchases alone supported 60 and the joint estimates
supported 62. The comparison relies on crop tiyas matching the whole
household measure.

| Source | Price penalties | Price per kg | Kg per whole tiya |
| --- | --- | ---: | ---: |
| Purchases | Free | 0.198 | 0.239 |
| Purchases | Earlier quotes | 0.195 | 0.235 |
| Purchases and sales | Free | 0.114 | 0.142 |
| Purchases and sales | Earlier quotes | 0.114 | 0.138 |
| Purchases and sales | National prices | 0.115 | 0.125 |
| Purchases and sales | Per-product purchase MedAE | 0.110 | 0.139 |

Only 19 of the 11,347 purchases have a stated mass. Per-product
validation can turn on a single metric purchase. Most of the gain on
these targets comes from including producer sales. The differences
between free and historically calibrated prices are small. A price
equivalent remains an economic measure even if its prediction of
weight improves.

## Implications and reproduction

For local prices, benchmark a joint price hierarchy against at least a
country–wave price and a simple regional estimate. Tune on the intended
price instrument when a prior round has one. Preserve coverage indicators
that distinguish local evidence from borrowing. For physical quantities,
prefer direct conversions where available and evaluate the price-implied
equivalents separately. The results come from three panels with different
evaluation targets. They do not establish a universal penalty schedule.

Run from the checkout with authorized survey access. Choose a study
below. Omitting the study runs ERHS and Uganda. Keep the log private because survey
warnings can include report identifiers. The study prints aggregate
diagnostics and saves no household outputs.

~~~sh
umask 077
export PYTHONPATH="$PWD" LSMS_BUILD_WORKERS=1
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
python bench/research/metrology_prices.py erhs
python bench/research/metrology_prices.py niger
python bench/research/metrology_prices.py uganda
~~~
