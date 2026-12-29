# Do pooled units improve local prices and physical quantities?

**Pooling helps most with coverage.** In the Ethiopian Rural Household
Survey, Hierarchical Capéau–Dercon (HCD) prices 370 of 385 district–good–rounds
with purchases, compared with 227 for local Capéau–Dercon (CD). Where both
work, HCD improves agreement with district quotes but has
little effect on the typical error for a new buyer. In Niger it gets
closer to market weights on the small overlap. A simpler CD specification
with one national size per good and unit is a strong competitor,
particularly outside the reach of local CD.

## What competed

For a given good, the library fits [Capéau and Dercon's equation (8)](https://doi.org/10.1093/jae/eji028)
to each purchase report $r$,

$$
\log(V_r/q_r) = \pi_{m_r t_r} + \gamma_{u_r m_r t_r} + \varepsilon_r.
$$

Every method estimates a free log price $\pi$ in each observed market
and round. A known size contributes its log as a fixed offset. Only the
treatment of unknown units changes.

The [follow-up comparison](metrology_prices.md) holds the unit
specification fixed and varies how much prices can differ across
markets within a round. It reserves the 1997 ERHS quotes for evaluation.

| Method | How much of a log unit equivalent is shared? |
|---|---|
| Local CD, library default | None across markets or rounds |
| Market CD | One coefficient per market, shared across rounds |
| National CD | One coefficient per country, shared across markets and rounds |
| HCD | National level plus penalized local and time deviations, including interactions |

The hierarchy uses the [constrained regression](../../docs/guide/metrology.md#pooling-units-on-an-unbalanced-panel)
with observed support. The tuning criterion is median absolute log error on
metric purchases with households held out across rounds, in five inner
folds. If there are no scorable validation reports, selection defaults to
national pooling. This choice cannot anchor a disconnected component.
The external reference files never enter the regressions or tuning.
The panel shares information about **sizes**. No household effects or
smoothness restrictions on local prices were added.

For error $e=\log(\text{estimate}/\text{reference})$, **MedAE** is
$\operatorname{median}|e|$, **MAE** is $\operatorname{mean}|e|$, and
**MAD** is $\operatorname{median}|e-\operatorname{median}(e)|$.
A positive median error means overestimation. MAD measures dispersion
around that median and can be zero under constant bias. Each row below
counts all available estimates for that method. Within each comparison
the error statistics use exactly the same targets, with no penalty
assigned to an unsupported estimate. The samples are descriptive.
Omitting an evaluation region holds the fitted predictions fixed.

## Ethiopia — prices

[ERHS, IFPRI / Addis Ababa University / CSAE](https://doi.org/10.7910/DVN/T8G8IV).
The development example was maize. Here we use ten other non-liquid
goods with matching household and district labels in 1994a, 1994b and
1995. These are barley, chick peas, coffee, cow peas, horse beans, kale,
salt, sorghum, sugar and wheat. We use 11,909 positive matched purchase
reports from 1,476 households in 18 villages. We omit missing keys,
currency and volume units, undecoded units and the disputed 1994a labels
listed in [the survey notes](../../lsms_library/countries/EthiopiaRHS/_/CONTENTS.org).
Some local names and the food crosswalk remain uncertain.

### District quotes

The early-round file `price1234_rev.tab` is at the woreda (district)
level. The [country loader](../../lsms_library/countries/EthiopiaRHS/_/community_prices.py)
copies a district quote to each matching village. We take the geometric
mean of fitted village prices over the **same villages** for all methods
with support there, then score the quote once. Village prices can genuinely
differ from the district quote.

There are 450 distinct district quotes across the ten goods. Of these,
385 have a matching purchase in at least one village. The fits use the
region → woreda → village hierarchy and cover 292, 358, 449 and 449 of
464 observed village–good–rounds respectively.

| Method | District quotes covered | Paired | MedAE | MAE | Median error | MAD | 90th pct. absolute |
|---|---:|---:|---:|---:|---:|---:|---:|
| Local CD | 227 | 227 | .213 | .335 | .019 | .201 | .782 |
| Market CD | 288 | 227 | .199 | .296 | .018 | .189 | .676 |
| National CD | 370 | 227 | .186 | .256 | .029 | .192 | .541 |
| HCD | 370 | 227 | .200 | .293 | .018 | .201 | .638 |

The hierarchy beats local CD on MedAE in 10 of 15 districts. Omitting
one district at a time moves the difference (hierarchy minus local CD)
from −.021 to +.002. The result is sensitive to the district mix.

On the **143 additional quotes** beyond local CD, national CD has MedAE
.390 and the hierarchy .485. Comparing the two broadest models alone,
using all their shared villages on all **370** quotes, the MedAEs are
.263 and .263. National CD has lower MAE (.384 versus .416).

### New buyers

We held out one fifth of households at a time, removing all their
reports across goods and rounds before selecting penalties or estimating.
Each purchase receives at most one prediction per split. The target is
the buyer's own expenditure per kg. It includes quality differences,
discounts and reporting error. This is a different target from a district
quote, and buyers of salt, coffee and sugar account for 2,878 of the
3,537 shared predictions in the first split.

| Method | Covered of 3,634 metric reports | Paired | MedAE | MAE | Median error | MAD | 90th pct. absolute |
|---|---:|---:|---:|---:|---:|---:|---:|
| Local CD | 3,537 | 3,537 | .09697 | .19889 | −.00134 | .09665 | .43581 |
| Market CD | 3,584 | 3,537 | .10578 | .20010 | −.00627 | .10378 | .43941 |
| National CD | 3,615 | 3,537 | .10972 | .20978 | .00073 | .10944 | .48019 |
| HCD | 3,615 | 3,537 | .09753 | .19776 | −.00406 | .09730 | .41939 |

- With one local metric training report (104 predictions), MedAE goes
  from .156 to .179 and MAE from .331 to .322 for local CD and the hierarchy.
  With two or more (3,433 predictions), the MedAEs are .0959 and .0962.
- Without a local metric buyer in training, the two broadest models reach
  78 more purchases. MedAE is .388 for national CD and .271 for the hierarchy.
- On the separate 7,899 shared native package bills, MedAE is .115 for
  local CD and .117 for the hierarchy. Predicting a bill tests the product
  of price and unit size. Errors in its two factors can cancel.

The five seeds reuse households. These are split sensitivity checks.

| Outer seed | Paired metric reports | Local CD MedAE | HCD MedAE | Local CD MAE | HCD MAE |
|---|---:|---:|---:|---:|---:|
| 2026 | 3,537 | .09697 | .09753 | .19889 | .19776 |
| 2027 | 3,543 | .09649 | .09994 | .19952 | .20018 |
| 2028 | 3,539 | .09677 | .09697 | .19835 | .19766 |
| 2029 | 3,537 | .09748 | .09917 | .19869 | .19867 |
| 2030 | 3,544 | .09547 | .09540 | .19664 | .19701 |

### Access through the library

```python
import lsms_library as ll

prices = ll.Feature("community_prices")(
    ["EthiopiaRHS"], waves=["1994a", "1994b", "1995"]
)
```

This returns 918 per-kg rows for all foods in the three rounds, with
`Price` indexed by `country, t, v, j, u, variety, visit, obs, currency`.
The equivalent `Country("EthiopiaRHS").community_prices(...)` has the
same 918 prices indexed by `t, v, j, u`. Without a wave filter the
feature serves 2,691 rows across 1994a, 1994b, 1995, 1997, 2004 and 2009.
The last two rounds use different price instruments.

## Niger — market weights and prices

The [producer-sale comparison](metrology_sales.md) repeats this check
on a common sample that excludes reconstructed bills. It also tests what
the later round adds to estimates for earlier markets.

In the 2018–19 and 2021–22 EHCVM household panel, the ratio of
expenditure to quantity is the last purchase unit value when the unit
and size match the consumption report. We keep the native unit and omit
`Quantity_kg` and all survey conversion factors from fitting and selection.
Of 79,489 matched purchases in 28 goods, the library's purchase screen
excludes 6,294 2018–19 bills reconstructed from other households' prices.
Every method uses the same 73,195 purchases, including all 49,634 from
2021–22. Markets are region × urban or rural because the 2021–22 market
file has no village identifier.
Geography in the hierarchy is country → region → market.

The separate `ehcvm_prix_ner2021.dta` file gives prices and weights.
Following the library's [market-weight test](../../tests/test_ehcvm_unit_weights.py),
we use positive first-slot gram weights for lots labeled tiya. We require
a positive corresponding price. We interpret a market tiya as a whole
measure (`Tiya (Entier)` in the household questionnaire). No nearest-size
matching uses the weight. We map products through the 2021 household
codebook and remove mismatched product forms. The earlier year has its
own product codes.

Of 223 product–area cells with household reports of a whole tiya among
the candidate goods, 198 match market lots. These contain 5,522 reported
purchases in that unit and 7,293 first-slot market records. Each cell
gets one target, the median kg per tiya or the median lot-level price
per kg. Both targets use the same market lots. The inferred equivalent
can reflect quality and discounts. A market weight describes a different lot. Its relevance depends on
whether the household and vendor used comparable containers.

| Method | Covered of 198 | Paired | Weight MedAE | Weight MAE | Weight median error | Weight MAD | Price MedAE | Price MAE |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Local CD | 28 | 28 | .259 | .455 | .043 | .272 | .242 | .464 |
| Market CD | 34 | 28 | .253 | .403 | −.050 | .256 | .222 | .406 |
| National CD | 131 | 28 | .350 | .391 | −.236 | .283 | .181 | .345 |
| HCD | 131 | 28 | .242 | .362 | .045 | .230 | .217 | .380 |

Only 13 of 28 goods provided scorable inner validation prices. The
remaining 15 triggered the national fallback. Having a single metric
purchase can fix a scale while leaving no way to cross-validate it.

- The 28 shared cells cover seven regions and 13 goods. Hierarchical
  weight MedAE is lower than local CD's in all seven regions. Omitting
  one region from scoring changes the difference from −.070 to −.009.
- In a sensitivity check, retaining only market records marked
  `releve1 = oui` leaves 25 shared cells. Weight MedAE is .263 for
  local CD and .254 for the hierarchy. Price MedAE is .213 and .186.
- On the **103 additional cells** that local CD misses, national
  pooling is better than the hierarchy for both weight (.314 versus
  .354) and price (.364 versus .420) MedAE. On all 131 cells reached
  by both, the weight MedAEs are .317 and .346, respectively.

### Other units

As a separate check, we compared inferred equivalents with the
2021–22 national unit-weight schedule behind `Quantity_kg` for the same
goods. This reference is constant across markets. We use one comparison
per product and unit, averaging predictions geometrically over the same
areas. One folded label with different implied factors was excluded.
The national schedule cannot validate geographic variation.

| Method | Covered of 285 units | Paired | MedAE | MAE | MAD |
|---|---:|---:|---:|---:|---:|
| Local CD | 90 | 90 | .285 | .486 | .274 |
| Market CD | 113 | 90 | .250 | .427 | .263 |
| National CD | 156 | 90 | .312 | .403 | .310 |
| HCD | 156 | 90 | .261 | .418 | .275 |

## What do the other rounds contribute?

The separate-round fit removes all other rounds before both tuning and
estimation. This check compares each model on the same targets as its
panel counterpart. For Ethiopia we fit each of the three rounds in
isolation. For Niger we predict 2021–22 with and without 2018–19.
Price effects remain unrestricted in both cases.

| Target | Scored in both | Coverage, separate → panel | HCD MedAE | HCD 90th pct. absolute | National CD MedAE |
|---|---:|---:|---:|---:|---:|
| Ethiopian district price | 336 | 336 → 370 | .257 → .249 | .932 → .857 | .271 → .246 |
| Niger tiya weight | 120 | 120 → 131 | .319 → .305 | 1.253 → .936 | .270 → .303 |
| Niger price per kg | 120 | 120 → 131 | .329 → .300 | 1.496 → .910 | .291 → .294 |

**Decision.** Retain local CD as a benchmark and the pooled estimators
as options. The earlier rounds supply useful information, particularly
for large errors and coverage. The case for extra geographic flexibility
depends on the target. A next test should choose pooling by predicting
entire markets' missing metric prices and evaluate that rule on fresh
goods or surveys. Including the local CD option in selection requires
separate accounting for the targets it cannot price.

## Reproduce

Run from a checkout with survey access. Each command prints aggregate
results. The [script](metrology_race.py) contains the penalty candidates,
outer seeds and matching rules, with the original ERHS settings imported
from [the pilot](metrology_panel.py).

```sh
PYTHONPATH=. python bench/research/metrology_race.py --survey erhs
PYTHONPATH=. python bench/research/metrology_race.py --survey niger
```

Niger data are from the Institut National de la Statistique, Gouvernement
du Niger, *Enquête Harmonisée sur les Conditions de Vie des Ménages*,
[2018–2019, NER_2018_EHCVM_v02_M](https://microdata.worldbank.org/index.php/catalog/4296)
and [2021–2022, NER_2021_EHCVM-2_v01_M](https://microdata.worldbank.org/index.php/catalog/6276).
Accessed from the library's local survey cache on 21 December 2026.
Original download dates were unavailable. The analysis and interpretation
are the authors' responsibility. See also the [Niger survey notes](../../lsms_library/countries/Niger/_/CONTENTS.org).
