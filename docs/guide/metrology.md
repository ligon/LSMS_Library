# Prices and international units

Use `units="iu"` for quantities in kilograms and litres. Start with the
reports to see exactly which conversions went into a total.

```python
import lsms_library as ll

uga = ll.Country("Uganda")
reports = uga.food_acquired(units="iu")
amounts = uga.food_quantities(units="iu")
print(reports[["Quantity", "Quantity_iu", "iu", "Quantity_iu_se", "iu_source"]].head())
print(amounts.attrs["iu_coverage"]["by_source"])
```

`food_acquired` keeps the original index including `u`, all reported fields
and individual visits. `food_quantities` adds up converted amounts in the
usual `Quantity` column, with separate `u="kg"` and `u="L"` rows. It keeps
acquisition sources `s` separate and combines visits within a round. Each
total covers only the reports that could be converted. An observed zero
can contribute zero. A group without any conversion has no total.

Check `amounts.attrs["iu_coverage"]` for `rows`, `converted`, `unresolved`,
`by_source` and `by_wave`. A [Feature](feature.md) puts this record under
each country name. For a line with no conversion, `Quantity_iu`, `iu` and
`Quantity_iu_se` are missing. To see the foods most affected, group those
lines by food and original unit.

```python
missing = reports[reports.Quantity_iu.isna()]
print(missing.groupby(level=["j", "u"], dropna=False).size().nlargest(10))
```

## Where the numbers come from

The default uses the live food ladder. You can also request it explicitly
with `metrology=ll.Metrology.ladder()`. A wave selection uses the same
country evidence as the full read. The service adds columns after reading
the survey, leaving the stored data and the existing `"kgs"` and `"units"`
options unchanged.

| `iu_source` | Meaning |
| --- | --- |
| `exact` | Conversion as coded, including an explicit size such as a 500 g packet. The code itself could be wrong. |
| `survey_kg` | The acquisition table already has a kg total on this line. It can include a country-specific conversion. |
| `declared` | A country declaration supplies the mass of one unit. |
| `weighed` | The selected fit supplies a physical conversion based on weighings. |
| `borrowed` | A published weight from another survey round. The source wave appears in `iu_rung`. |
| `price_equivalent` | An amount with the same estimated value at the reference price. A premium for quality or a discount can change it. |
| `unsupported` | No usable conversion on this line under the selected policy. |

`iu_rung` gives the specific source in the ladder or the status from the
fit. A stated metric mass takes priority over a conflicting `Quantity_kg`.
Both values remain visible and `iu_rung` records `metric_vs_survey_kg`.
The comparison tolerates relative rounding differences up to one part per
million. A stated volume stays in litres even when a kg total is available.
The IU view cannot reconstruct a volume if a country loader already
converted it to mass.

A label such as “1 kg or more” describes a bound. The reader excludes
recognized bounds, ranges and partial packages from exact conversions
and from the regression. A separate survey weight can still supply the
line's mass.

Set `allow_inferred=False` to omit price equivalents and any borrowing
requested on the live ladder. Country declarations and survey kg totals
can still depend on earlier estimates. To restrict a
calculation to a particular kind of evidence, filter `iu_source` on the
individual reports first.

The live totals also accept `period=` to change their recall window.
The visit shortfall diagnostic uses converted amounts. It reports
`not-measured` if missing conversions can hide a visit or a wave mixes
kilograms and litres. The totals themselves stay separate by unit.

```python
physical = uga.food_quantities(units="iu", allow_inferred=False)
by_country = ll.Feature("food_quantities")(["Uganda"], units="iu")
print(by_country.attrs["iu_coverage"]["Uganda"]["unresolved"])
```

## Choose a back-up estimator

Use `Metrology.ladder(inference=...)` to change how the live reader fills
gaps. Definitions, usable survey totals and country declarations keep
priority. `allow_inferred=False` skips every back-up, including any user
function. The choice affects `food_acquired` and `food_quantities`
with `units="iu"`. It leaves saved fits and the `"kgs"` reader alone.

| Choice | What fills a gap |
| --- | --- |
| `"median_price_ratio"` | The current default. The full food price ladder includes estimates specific to a food, estimates across foods and the disclosed non-purchase fallbacks. |
| `"item_unit"` | Only the food-specific purchase ratios, including the small-sample `item_unit_tight` rule. |
| `"published"` | A compatible regional weight from another round where the surveys have a documented match. |
| A function | Its estimates on the supplied country reports. |
| A list or tuple | The first available estimate for each report, in the given order. |
| `None` | No back-up. |

For example, try food-specific purchase ratios first, HCD second and
the remaining price ratios last. These penalties illustrate a choice
for a village market. Choose a stable market identifier and penalties
appropriate to the survey. A village code can change meaning over time.

```python
from functools import partial

hcd = partial(ll.Metrology.hierarchical_capeau_dercon,
              market="v", penalties=[(1., 4.)],
              price_penalties=(8.,))
policy = ll.Metrology.ladder(inference=["item_unit", hcd, "median_price_ratio"])

erhs = ll.Country("EthiopiaRHS")
with policy.as_default():
    rows = erhs.food_acquired(waves=["1997"], units="iu")
    totals = erhs.food_quantities(waves=["1997"], units="iu")
print(rows.iu_rung.value_counts())
```

Leave `unit` unset when the original reports include both mass and volume.
The live ladder keeps stated litres separate and calls the estimator only
on reports eligible for a mass estimate. If you fit HCD directly to the
original reports, a fixed `unit="kg"` conflicts with a stated litre.
The [dimension rule](#fit-prices-and-unit-equivalents) describes how a
direct fit handles local packages.

The ladder uses all eligible evidence when fitting CD or HCD. When given
the built-in function or a `partial` as above, it keeps conversions for
the units in each market’s reports, including unpriced and held-out ones.
Calling the fitter directly or inside your own function gives you the
full catalogue, including predictions for packages seen elsewhere. With
many markets and package types the full catalogue can require several
gigabytes of memory even before saving.

The block sets the default in the current Python context for both
`Country` and `Feature`. Leaving the block restores the previous choice.
An explicit `metrology=policy` on a country or `provider=policy` on a
Feature takes precedence. To select the original policy inside the
block use `metrology=ll.Metrology.ladder()`.

### Borrow a published weight

A bunch of onions in Malawi in 2004–05 gets 0.067 kg from the default
ratio across foods. If you expect bunch sizes to carry across rounds,
try the 2010–11 regional schedule first. It gives 0.25 kg in the North,
0.31 in Central and 0.29 in Southern.

```python
mw = ll.Country("Malawi")
policy = ll.Metrology.ladder(inference=["published", "median_price_ratio"])
rows = mw.food_acquired(waves=["2004-05"], units="iu", metrology=policy)
borrowed = rows.loc[rows.iu_source == "borrowed"]
print(borrowed.iu_rung.value_counts())  # published/2010-11
```

To give the food's own purchase ratio priority, use
`["item_unit", "published", "median_price_ratio"]` instead. Either
order leaves the survey's `Quantity_kg` and `Derivation` intact.
Borrowing supplies no standard error. It assumes stability across
rounds, which cannot be checked directly in 2004–05.

The current match covers Malawi 2004–05 only. It requires the same
food, region and unsized unit (Bunch, Piece, Heap, Cup, Tin or Basin)
in the IHS3 table. Other cases pass to the next estimator. The
[comparison of published weights and price ratios](https://github.com/ligon/LSMS_Library/blob/development/bench/research/published_food_weights.md)
explains why matching labels alone can be misleading.

### Supply an estimator

A user function receives a copy of the eligible reports across waves.
It can return a `Metrology` fit on those reports or a Series of positive
kg equivalents per **one** native unit, on the exact index it received.
Leave missing estimates as missing so another estimator can try.
For example, a single policy can select a different model by country.

```python
import pandas as pd

def local_model(food):
    if food.attrs["country"] == "EthiopiaRHS":
        return hcd(food)
    return pd.Series(float("nan"), index=food.index)

by_survey = ll.Metrology.ladder(inference=[local_model, "median_price_ratio"])
amounts = by_survey.feature("food_quantities")(["EthiopiaRHS"], units="iu")
```

Every function sees the same original evidence, including exact sizes
and unpriced requests. Earlier guesses never become new observations.
The live reader excludes unusable counts, ambiguous or missing units,
volumes, conflicting weights, country vetoes and incomplete index keys
from functions. An “other, specify” unit can describe different containers
on different reports. The reader keeps that report’s own weight but
excludes the unit from price inference. The built-in ratio can still
serve a report with a missing village. The reader preserves the original
rows throughout.
Use `iu_rung` to identify a particular estimate. A price equivalent can
differ from physical mass because of quality or a bulk discount.

These calls fit anew. For repeated analysis on fixed evidence, use a
saved fit as described below. The paired comparison in
`bench/research/metrology_inference.md` covers the existing ratios,
HCD and the proposed order of back-ups.

## Fit prices and unit equivalents

A `Metrology` result fixes the evidence, the estimates and any attached
reports. Supply native acquisition reports **before** converting or
aggregating. Keep the complete, unique report index, including a visit or
line identifier if needed. Use the original survey currency. You can
choose the input sample before fitting.

For repeated visits, start with `ll.Country("Niger").food_acquired()`
so the `visit` key stays with each report. The default cross-country
`Feature("food_acquired")` can sum quantities and payments independently
when it drops that key. A quantity from one visit and a payment from
another can then appear to be a single purchase. Even a unique index
on those sums cannot recover the original pairs. Use the native records
for a new fit and the bound Feature below to retrieve fitted results.

```python
native = uga.food_acquired()
beans = native[native.index.get_level_values("j") == "Beans (dry)"]
cd = ll.Metrology.capeau_dercon(beans, market="country")
prices = cd.prices()
conversions = cd.conversions()
print(prices[["t", "unit", "price", "price_se_log", "price_n", "price_anchor_n"]].head())

lines = uga.food_acquired(units="iu", metrology=cd)
totals = uga.food_quantities(units="iu", metrology=cd)
same_totals = ll.Feature("food_quantities", provider=cd)(["Uganda"], units="iu")
same_lines = cd.feature("food_acquired")(["Uganda"], units="iu")
```

These calls return only the reports attached to `cd`, here the beans
sample. They do not read other foods, join to a newer survey or refit
after filtering by country or wave. Both views select wave labels from
the saved reports, so an absent wave returns an empty slice. The country
view uses the country's index order. A bound Feature keeps the fit's
country and report keys.
Use `currency="column"` for a currency column on the report view.

The Capéau–Dercon (CD) estimator follows equation (8) of
[Capéau and Dercon (2006)](https://doi.org/10.1093/jae/eji028).
It regresses the log bill less the log count on a local log price and a
log conversion for the native unit. Stated units enter with fixed
conversions. Exponentiating gives geometric prices and equivalents. The
model assumes a common price per standard unit within each cell, without
quantity or quality adjustments. It uses positive matched `Expenditure`
and `Quantity` on `s="purchased"` lines. Check the source conventions before
admitting purchases. For example, a survey's `Price` field may already be
computed from the same bill and quantity.

By default a purchase that is not the household's own price evidence is
kept out of both the fit and the validation checks (GH #2016). The test is
the donor rule of the purchase-gap rung of `food_expenditures(valuation=...)`
(GH #2147), both halves of it:

- a `Derivation` key whose class in `transformations.PURCHASE_GAP_DONOR_CLASSES`
  is `estimated-from-others`, `suspect-lot` or `withheld`. In Niger 2018-19 the
  suspect lot `computed-last-purchase-quantity` marks 15,014 purchases, a
  superset of the 12,227 revalued at other households' local median (#1708);
- a `Quantity` that Site Q flags in either tail
  (`quantity_audit.implausible_quantities` on `food_acquired`, the predicate the
  rung calls), judged within each country on every report you pass, whatever its
  source `s`, held-out reports included.

A frame without a `Derivation` column can only meet the second half. A
flagged row stays in the attached reports with `evaluation="unknown"`, and
`fit.manifest["options"]["provenance"]` counts these purchases, by
`Derivation` key and by Site Q tail: all of them, those removed from the
eligible set and those kept from validation. A fit whose reports hold none
has no `provenance` entry.

The two sides are governed separately. Passing `eligible=` replaces the rule
for training only, and the record counts the flagged purchases your mask
admits (`admitted_by_eligible`); a narrowing mask therefore keeps the rule
for validation as it stands. `validate_non_donors=True` admits the flagged
held-out purchases as validation targets (`validation_targets`). Passing
both, `eligible=pd.Series(True, index=food.index)` and
`validate_non_donors=True`, fits and checks as before GH #2016; only the
fit ID differs, because the manifest carries the record.

- The native index needs `t, i, j, u, s` and the chosen market level.
  Supply `country=` when absent from the index and frame metadata.
  Currency comes from the report or the country's wave, or pass
  `currency=` explicitly. All labels for units and targets are strings.
- `market=` names an index level. The default uses `m` if present, then
  `v`. The example deliberately uses a single national market per round.
  The default period is the wave `t`. Give periods unique names across
  rounds. `period=` here identifies a price cell, distinct from the recall
  window option on country tables.
- `form=` defaults to `"as_reported"` and `stage=` to `"retail"`. Supply
  separate stage labels for observed wholesale and retail transactions.
  The two stages have distinct price and conversion parameters for
  each good. The estimator does not classify a large purchase as wholesale.
- Exact package sizes retain their own dimension. With `unit=None`, a
  local package takes the dimension of the eligible stated-size purchases
  of that good, form and stage in its country only when they agree. With
  mixed or absent evidence its target stays missing. Specify `unit="kg"`,
  `unit="L"` or a per-report target Series if you have further information.
  A kilogram target on a stated litre is an error, so a constant `"kg"`
  raises `Incompatible dimensions` for any good with a report in a stated
  litre size, bought or not. In Burkina Faso 2014 that is 19 of the 58
  goods in visit 1: liquids such as Autres huiles and Lait frais, but also
  Riz, Maïs, Sorgho, Sucre en poudre and Pomme de terre, which was never
  bought in litres (one own-produced `Quart-Litre` report is enough). For
  such a good, pass a Series that gives each stated label its own
  dimension (`"L"` for `Demi-Litre`) and your chosen dimension to the
  other reports.
- A package effect is local by default. For example,
  `scopes={"basket": "market"}` shares that package over time within a
  market. `"wave"` shares across places within a period. `"country"` shares
  across both. Use stable market and unit identifiers when pooling.
  Prices remain local. Countries, goods, forms, stages, standard units and
  currencies are fitted separately. Check the support before widening a
  scope. Automatic selection of pooling and international mappings are
  outside this estimator.
- For large models the solver groups identical regressors before fitting.
  A connected component is limited to four million entries in its grouped
  design matrix. The catalogue also lists the supporting places and periods
  for each estimate. Fitting one good at a time can save memory. To keep
  the same evidence, expand holdout flags to whole households or dependency
  groups **before** splitting by good. For example, if a bean purchase
  flags a household for holdout, its rice purchases must also be held out.
  If a single component is too large, narrowing the scope or using fewer
  periods and markets changes the evidence used in the fit.
- `unit`, `currency`, `period`, `stage` and `form` also accept a Series
  with the exact input index and order. Use aligned boolean Series for
  `eligible` and `holdout`. A held-out row excludes its whole household
  across rounds and goods in that country. Supply globally unique
  dependency labels in an aligned `groups` Series for a different grouping.

Inspect `price_status` and `factor_status`. A component without any
connection to a standard unit is `unanchored`. It may still identify a
native price. The conversion table separates a physical `factor` from a
`price_equivalent`. A local example can have very little evidence even
when a shared factor is precisely estimated. `price_n`, `factor_n` and
`native_n` count immediate support, and `_places` and `_periods` describe
its reach.

Only purchases in a stated metric size, such as kg, g or a 500 g packet,
tie a connected component to the standard unit. `price_anchor_n` counts
them for the component behind a price, and `factor_anchor_n` for the
component behind a price equivalent. An equivalent with
`factor_anchor_n` of 1 rests on a single metric purchase, however many
reports of the package there are and however small its standard error.
The counts exclude held-out and other ineligible reports, and they count
reports in the fit's standard unit only. The two differ when a shared
package effect is paired with a price from another component. A stated
size has no anchor count, and an `unanchored` or `unsupported` estimate
has zero. Results supplied without these counts show them as missing,
except for a request that matches no catalogue cell: like every count, that
reads 0.

### Pooling units on an unbalanced panel

**Hierarchical Capéau–Dercon (HCD)** extends CD by partially pooling
unit equivalents across nested places and periods. By default each
observed market and period has its own free price. For sparse purchases
you can also [pool prices within periods](#pooling-prices-within-periods).
Fit HCD with
`Metrology.hierarchical_capeau_dercon` where a native label can plausibly
refer to a comparable package across places and rounds. A catch-all label
such as "Other" is a poor candidate.

HCD applies the same purchase checks as CD. If you use `eligible=` to
admit a flagged purchase, it can train the model. It stays out of the
tuning scores and the final holdout checks unless you also pass
`validate_non_donors=True`. Tuning drops every training report from each
household being scored, including any flagged reports.

For example, with access to the Ethiopian Rural Household Survey, run
this from the checkout. The example helper selects maize purchases and
joins the region and district (woreda) of each village from
`cluster_features`.

```python
import lsms_library as ll
from bench.research.metrology_panel import purchases

food = purchases()
hcd = ll.Metrology.hierarchical_capeau_dercon(
    food, country="EthiopiaRHS", currency="ETB", unit="kg", market="v",
    hierarchy=["Region", "District"],
    penalties=[
        (None, None),                       # one stable size per unit
        ((0.5, 0.5, None), None),           # stable through district
        ((0.5, 1, 2), (1, 2, 4, 8)),        # village effects and time variation
    ],
    criterion="metric_prices", loss="medae", folds=5,
)
print(hcd.manifest["options"]["selection"])
print(hcd.prices()[["market", "period", "price", "price_n", "price_anchor_n"]])
```

Supply intermediate index levels or columns in geographic order. A
district label can repeat under different regions. The market ID must
identify one stable path within country. With `hierarchy=()` the path runs
directly from country to market. By default each country, good, form,
stage, standard unit and currency has its own fit and penalty choice.

For purchase line `r` in market `m` and period `t`, the regression is

```text
log(V_r / q_r) = price_mt + size_umt + error_r
size_umt = sum over nodes g on the path to m of (gamma_ug + delta_ugt)
```

Here `price_mt` is a log price. For a stated metric size substitute its
known log conversion for the entire size term. For each other native unit
`u`, the country intercept is free. Its persistent geographic increments
`gamma` sum to zero among siblings. Each node's period deviations `delta`
sum to zero over time. At each period the deviations also sum to zero
among siblings. Each sum gives equal weight to the nodes or periods
observed **for that unit in training**. A parent's time effect can still
move a child's prediction in a round where its own deviation is zero.

Gaps matter. If two villages report the unit over two rounds with one
pair missing, the three observed pairs support no independent village
by round interaction. A complete rectangle allows one. More generally,
the interactions follow cycles in the graph of siblings and periods.
Disconnected observations can leave persistent differences and common
time changes confounded. Their decomposition then depends on shrinkage.
With free prices and purchases alone, a price cell needs an admitted purchase.

The fit minimizes the sum of squared log errors over reports plus ridge
penalties on the increments. A penalty pair gives the persistent penalties
below country, then the time penalties **including** country. Use a
positive number to repeat a penalty at all relevant levels, a sequence
for separate strengths, or `None` to set an increment to zero. Larger
penalties pull deviations closer to zero. A single pair fixes the model.
All packages in a block use the same penalties with separate coefficients.
If place and time effects are confounded, a positive penalty very close
to zero may be too small to resolve the split numerically. In that case
the solver can raise `ArithmeticError`. Increase the small penalties or
omit the affected deviations.

For free prices, the Frisch–Waugh–Lovell projection removes the observed price indicators
from both the log outcome and the unit design. With one indicator per
observed market-period this is exactly within-cell centering, weighted
by report counts after grouping identical purchases. A single-unit cell
contributes no direct size contrast. Recover its price from the mean log
unit value less the fitted log size when there is a link to a metric
purchase elsewhere. Changing every bill in a cell by a common factor
scales only that price. No balanced panel or two-way demeaning is needed.

#### Choosing how much to pool

Several pairs request cross-validation. First set aside any outer
`holdout` groups for independent checks. The inner folds rebuild support,
constraints and anchors on their training rows. Folds use reports with
resolved targets. With `unit=None`, each refit repeats the dimension
vote after excluding the held households. Purchases alone can supply
the dimension across currencies. Joint fits vote across both stages
within a currency. A basket
loses its kg assignment when the only stated weight leaves. Conversely,
when the only litre report leaves and weights remain, a basket that
was ambiguous can train that fold. It stays unresolved in the final
fit. When present, `manifest["options"]["tuning_only"]` counts distinct
reports used only in refits. Their bills enter the evidence ID, while
`observations` counts only final training reports. Supply `unit`
explicitly if the dimension is known independently.

Select a target based on where you need predictions.

| `criterion` | Validation errors |
| --- | --- |
| `metric_prices` (default) | Hold out households across rounds. Score one log price error per supported stated-size purchase. |
| `masked_prices` | Split observed cells with metric purchases into folds. Exclude **all** groups reporting metric purchases in those cells, including their other transactions. Score one prediction per supported cell against the geometric mean of its hidden metric prices. |
| `unit_contrasts` | Hold out households. Center log errors within a cell among units sharing a scale. At least two unit types are needed. Metric sizes count as one type after their offsets. |
| `physical_quantities` | Hold out households. Compare the implied total for each measured nonstandard purchase with its independent kg or L total. |

For the last criterion supply `validation_quantities` as a Series with
the exact index and order of `food`. Use positive measured **totals** in
the specified standard unit and missing values elsewhere. A report of
three baskets weighing six kg needs a value of six. The score compares
the fitted log kg per basket to `log(6 / 3)`. Only otherwise admissible
purchase reports qualify. The model uses those weights for selection
only. It never fills in validation weights from `Quantity_kg`.

The physical score can cover more reports than the catalogue. Suppose
one market identifies a bag as equivalent to 3 kg. In a held-out market
the model can compare its prediction of 6 kg for two bags with an
independent weighing. Publishing a price equivalent requires both a
local price per kg and a price per bag. If either is missing, the
report's `equivalent_quantity` stays missing. When available, this
inferred total stays separate from `physical_quantity`. Reserve an
outer holdout to assess coverage and accuracy of the final fit,
including any price pooling.

Errors are log prediction minus log observation. With `loss="mae"`
(default), minimize their mean absolute value. Use `"medae"` for the
median absolute error, `"mse"` for the mean square or `"mad"` for the
unscaled median absolute deviation about the median error. MAD measures
spread and can vanish under constant bias. Read `median_error` alongside
it. Changing the validation loss leaves the underlying squared-error
regression in place.

`selection` records the zero-based candidate index, reason, actual folds,
number of scored reports and errors, and scores in candidate order.
With a single checkable group or price cell, the fit attempts one
holdout using any remaining training observations. Treat a choice based
on so little evidence with caution. For unit contrasts, two packages in
the same connected component can be compared even without a metric
anchor. Each such component is centered separately. This identifies
relative values and leaves the absolute kg or litre scale unknown.

The first candidate wins numerical ties and is used if no predictions
can be scored. The final fit uses all eligible training purchases.
Place and time increments absent from training contribute zero to a
new target. Check `native_n` for direct purchases of that unit in the
cell. Here `factor_n` counts that unit throughout the block and
`price_anchor_n` counts metric purchases throughout the component.
Neither guarantees local metric support.

Run `PYTHONPATH=. python bench/research/metrology_panel.py` to compare
held-out prices, native bills and recovery of a masked 100 kg code.
Inferred equivalents can reflect quality and discounts. A test against
a coded size still needs independent weighings to establish actual mass.

For a comparison beyond the maize example, see
`bench/research/metrology_race.md`. Run
`PYTHONPATH=. python bench/research/metrology_race.py --survey erhs`
for district prices and held-out purchases, or choose `--survey niger`
for prices and market weights. The script reports coverage separately
from accuracy on common targets.

### Pooling prices within periods

With `price_penalties`, the log price for a village in a given period is

```text
price_mt = national_t + region[g(m), t] + district[d(m), t] + village[m, t]
```

Here `g(m)` and `d(m)` identify the region and district containing
market `m`. The national intercept is unrestricted in each period. Each subsequent
increment sums to zero across siblings observed in that period's training
reports. Paths include all ancestors, so the same district name can occur
in different regions. The fit includes those price columns alongside
unit effects in the constrained regression. A common proportional shift
in all bills in one period moves that period's price intercept alone at
fixed penalties. Earlier rounds can inform unit equivalents and penalty
choices. They cannot supply a missing period's price.

The following extends the maize example. A fit includes all complete
cells in the input, including unpriced or held-out reports. Use
`price_targets` to request additional cells such as villages that report
no maize. No placeholder purchase is needed.

```python
from bench.research.metrology_panel import GRID, LEVELS, WAVES

villages = ll.Country("EthiopiaRHS").cluster_features(waves=WAVES)[LEVELS]
targets = villages.reset_index().rename(columns={"v": "market"})
targets = targets.assign(
    country="EthiopiaRHS", period=targets.t, good="Maize", form="as_reported",
    stage="retail", unit="kg", currency="ETB", lot=1.,
)
pooled = ll.Metrology.hierarchical_capeau_dercon(
    food, country="EthiopiaRHS", currency="ETB", unit="kg", market="v",
    hierarchy=LEVELS, penalties=GRID, loss="medae",
    price_penalties=[(None, None, None), (.5, 4., None), (8., 32., 128.)],
    price_criterion="metric_prices", price_loss="mae", price_targets=targets,
)
choice = pooled.manifest["options"]["selection"][0]
print(choice["price_selection"])
prices = pooled.prices(targets.drop(columns=LEVELS))
print(prices[["price", "price_status", "price_n", "price_anchor_n"]])
```

One vector fixes a schedule, for instance `price_penalties=(8., 32., 128.)`.
Use a scalar to repeat a penalty below country. In a vector, `None`
omits an increment. The first candidate above estimates a single
national price per period. Omitting `price_penalties` altogether retains
free local prices. These values illustrate the Ethiopian survey design.

A list of vectors tunes a schedule per block. Unit penalties are first
selected with free prices. For each price fold, HCD repeats that selection
using only the fold's training groups and compares the price schedules
on the same held-out purchases. Use `price_criterion="metric_prices"`
for individual metric purchases or `"masked_prices"` for whole cells.
`price_loss` defaults to `loss`. The first schedule wins ties and is the
fallback without scorable prices. `price_selection` records the decision,
scores and the inner `unit_choices`. The final regression re-estimates
all coefficients jointly at the selected penalties.

For independent market-price surveys, you can also compare fixed
schedules against **earlier** quotes and freeze one before evaluating a
later round. Match the instrument's geography and count each quote once.
The Ethiopia and Niger comparisons are in `bench/research/metrology_prices.md`.

An unseen branch takes its fitted ancestors' price. An estimated price
with `price_n == 0` has no direct local report at that stage. A positive
`price_anchor_n` counts the metric reports that identify the scale across
the connected price and package effects. An observed period with no path
to a metric size remains `unanchored`. An entirely unobserved period is
`unsupported`. Neither receives a kg or litre price.

### Using producer sales with HCD

A producer may sell at a market, to a trader or at the farm. Use a
farmgate interpretation only if the survey establishes the venue.
For a matched good and form let `z_r` be one for a sale and zero for a
retail purchase. The joint regression is

```text
log(V_r / q_r) = retail_price_mt + size_umt + z_r * gap_mt + error_r
```

All three terms on the right are in logs. On the sale side use
`Value_sold / Quantity_sold` per `Unit_sold`. If that label is absent,
review the harvest label the sale role uses as a fallback. Leave the
crosswalk unit missing if that package is doubtful. Identify the sold form explicitly.
A bag of paddy and a bag of milled rice need separate targets.

The following fictional example has purchases in A and B, and sales in
A and C. Suppose the producer baskets match the baskets bought at retail.

```python
import pandas as pd
import lsms_library as ll

food = pd.DataFrame({
    "t": "first", "v": ["A", "B"], "i": ["a", "b"], "j": "rice",
    "u": "basket", "s": "purchased", "Quantity": 1, "Expenditure": [90, 60],
}).set_index(["t", "i", "v", "j", "u", "s"])
sales = pd.DataFrame({
    "t": "first", "v": ["A", "A", "C"], "i": ["c", "d", "e"],
    "crop": "rice", "Unit_sold": ["kg", "local basket", "kg"],
    "Quantity_sold": 1, "Value_sold": [10, 30, 40],
}).set_index(["t", "i", "v", "crop"])
targets = pd.DataFrame({
    "good": "rice", "form": "as_reported",
    "u": sales.Unit_sold.replace({"local basket": "basket"}),
}, index=sales.index)

joint = ll.Metrology.hierarchical_capeau_dercon(
    food, country="Example", currency="XTS", market="v",
    sales=sales, sale_targets=targets, sale_gap="constant",
    penalties=[(None, None)],
)
print(joint.prices()[["market", "stage", "price", "price_n"]])
print(joint.manifest["options"]["selection"][0]["gap"])
```

In A a basket sells for three times the producer price per kg. This
gives a **price equivalent** of 3 kg per basket. Retail prices per kg
are 30 in A and 20 in B. The same basket brings 30 from a producer sale
and costs 90 at retail in A. The estimated log gap is `log(30/90)`.
Applying the multiplier `exp(-gap)` to the producer price of 40 in C
gives a predicted retail price of 120. Its `price_n` is zero. The model
has no retail bill in C.

Choose the restriction on the price gap separately from the unit penalties.

| `sale_gap` with sales | Assumption |
| --- | --- |
| `"separate"` (default) | Fit independent price terms for the two stages and share matched unit effects. In the example only the producer price is available in C. |
| `"constant"` | Fit one unrestricted producer coefficient per country, good, form, currency and standard unit. |
| A pair such as `(1., (1., None))` with `hierarchy=()` | Add penalized market and national period deviations to the common coefficient. Use the same penalty order and sum restrictions as for unit effects. |

With free prices, only cells with both stages can inform the gap after
removing price intercepts. A stated size on each side, a common package, or a cycle of
comparisons across markets can identify it. If sellers always use a
different unknown sack, its size may absorb the whole gap. The fit checks
this before applying penalties, including inside each fold. An
unidentified gap gives separate prices. A gap can be identified even
when a component lacks a metric anchor. Such a component can support
native prices but still has no kg price or kg equivalent.

The constant and varying specifications predict a missing stage from
the observed stage and the supported gap terms. With `price_penalties`
the same overlap and rank check applies before pooling. Once that check
passes, all sales enter the joint regression with a gap term, including
sales in places with no purchases. Separate prices use separate geographic
effects for each stage. The gap can include quality, season,
lot size and selling costs. Review whether sale dates and locations
correspond to purchase markets. The [API](../api/metrology.md#adding-producer-sales)
describes the required mapping. For the two-round Niger comparison run
`PYTHONPATH=. python bench/research/metrology_sales.py` with survey access.
See `bench/research/metrology_sales.md` for the separate checks on prices,
weighed lots and household bills.

### Uncertainty and validation

`price_se_log`, `native_price_se_log`, `factor_se_log` and
`equivalent_se_log` are standard errors in log units. The hierarchical
fit leaves estimated standard errors and covariance missing. Exact sizes
retain zero conditional uncertainty. For the original regression
they assume independent errors with constant variance within a connected
component. They are missing without residual degrees of freedom. They
condition on the reported codes and model assumptions. They do not
measure the probability of a coding error. Nor do they show how many
metric purchases fix the scale, so read `factor_anchor_n` beside
`equivalent_se_log`.

`Quantity_iu_se` is in kg or L. With a fixed reported count, the delta
method multiplies the converted amount by the relevant log standard
error. A definition has zero uncertainty conditional on the code. A
missing standard error means uncertainty was unavailable. Reports can
share an estimated conversion, so the totals have no automatic standard
error.

```python
checks = cd.measurements("food_acquired", role="acquisition")
print(checks[["quantity_as_coded", "physical_quantity", "equivalent_quantity",
              "evaluation", "check_status", "check_ratio"]].head())
```

`check_ratio` is the observed bill divided by the prediction for its
native count. A value near 0.001 can flag a tonne recorded where the
respondent used kilograms. Only a supported positive held-out or external
bill receives a ratio. The example above fits all eligible purchases, so
its in-sample bills have no ratio. No check silently changes a report.

### Crop sales

`Metrology.capeau_dercon_sales` fits the same equation to crop sales. Pass
the native `crop_production` frame. Each row recording a sale (a positive
`Quantity_sold` or `Value_sold`) is one report of the
`("crop_production", "sale")` role: its `Quantity_sold` in its own
`Unit_sold`, its `Value_sold`, and its `Condition_sold` as the form. The good
is the crop and the stage is `"farmgate"`. No harvest field enters the fit
but one: a sale with no `Unit_sold` takes its row's harvest unit `u`, where
that names a unit. The report's `u_source` column says which rows did
(`"harvest-record"`, else `"recorded"`; missing where neither names a unit),
and `manifest["options"]["unit_source"]` counts them. A row recording no
sale, a 0 sold for 0 included, is not a report. A sale whose index has a
missing value cannot be linked back to its row: it is left out and counted
in `manifest["options"]["incomplete_keys"]`.

Keep `Sale_gate` and `Sale_coverage` on Malawi's crop table. A sale with
a missing quantity or receipt still appears in the report if the other
amount is positive and the key is complete. Even two positive totals
can come from different lines. For example, a quantity beside a zero
receipt and a receipt beside a zero quantity give `unmatched` coverage.
Each `complete` line records a positive pair or two zeros.
Both the sale-only and joint fits require
positive amounts, `Sale_gate="yes"` and `Sale_coverage="complete"` before
using a Malawi sale for training or a validation ratio. The same check
applies to another provider that supplies either diagnostic on any row.
Empty columns inherited from another country in a pooled table do not
change an unrelated provider's eligibility.

```python
crop = ll.Country("Malawi").crop_production()
sales = ll.Metrology.capeau_dercon_sales(crop, country="Malawi")
per_unit = sales.conversions()[["t", "good", "form", "u", "native_price",
                                "native_status", "factor_status"]]
checks = sales.measurements("crop_production", role="sale")
```

A sale price can look reasonable even when the harvest weight conflicts
with the mass printed on its unit. For example, a farmer can sell by the
sack and report the harvest in grams. To see both measurements on each
sale, supply the harvest factors you used for production.

```python
from lsms_library.transformations import harvest_kg_factors

factors = harvest_kg_factors(crop)
hh = crop.index.to_frame()["i"]
validation = ll.Metrology.capeau_dercon_sales(
    crop, country="Malawi", holdout=hh.isin(hh.unique()[::5]))
detail = validation.measurements("crop_production", role="sale", harvest_factors=factors)
held_out = detail.loc[detail.check_status.eq("compared"), [
    "native_price", "check_ratio", "harvest_KgFactorSource",
    "harvest_kg_per_unit", "harvest_kg_label", "harvest_kg_label_ratio",
    "harvest_kg_used_off_label", "harvest_kg_reported_refused",
    "harvest_kg_reported_refused_reason",
]]
```

Use the same crop table and conversion options as for the harvest. The
full index identifies a sale, including `country` on pooled frames. The
order of rows and index levels can differ. Supply one row per key, covering
every selected sale. Unsold harvests can stay in the frame.

`harvest_kg_label_ratio` divides the factor used by the stated mass.
`harvest_kg_used_off_label` flags ratios below 0.1 or above 10. An ordinary
kilogram at 1 kg per unit gives `False`. A volume or a sack with no stated
size leaves the comparison missing. When the survey supplies a total,
`harvest_kg_survey_off_label` carries the separate check of its implied
factor, provided that check used the printed mass. A refused factor of
100 kg per gram can appear beside a replacement of 0.001 kg per gram.
The refusal explains why the replacement now agrees with the label.

These columns describe the harvest on the same survey line. They leave
the fit, sale prices and validation ratios unchanged. Supply the factors
again when reading a saved fit. Here the example withholds every fifth
household and displays only the sales that can be compared.

A sale unit that states no size takes the dimension of most of the crop's
sales that do state one, within its form and stage. On an exact tie it takes
neither and fits nothing; `manifest["options"]["dimension_ties"]` counts
those cells and sales. A sale that states a size keeps its own dimension, so
a few sales in litres beside many in kilograms are priced per litre and
never converted to mass. (Purchases keep the stricter rule: a unit gets a
dimension only when all sized purchases agree.) A crop that no sale reports
in a stated mass still gets a price per reported unit (`native_price`). Its
price per kilogram and its unit factors stay `unanchored`. A sale with no
unit at all stays in the report and enters no fit (`without_unit`).
`holdout` and `groups` work as for purchases. Holding out any row of a
household, a harvest row included, withholds every one of its sales, and a
held-out sale casts no vote on its cell's dimension.
`manifest["options"]` counts the admitted sales (`observations`) and their
distinct `sellers`.

For sales that pass the amount and coverage checks, the donor rule uses
the purchase rule's `Derivation` classes. By default, `suspect-lot`,
`estimated-from-others` and `withheld` sales neither train the model nor
receive validation ratios. This includes Malawi sales where other
households' prices overrule the seller's shelled or unshelled answer.
The keys `contradiction-price-harvest` and `sale-basis-from-price-overrule`
belong to `suspect-lot` in `_fit_sales.SALE_DONOR_CLASSES`.

`eligible=` replaces the provenance rule for training only.
`validate_non_donors=True` allows flagged held-out sales to serve as
validation targets. Neither switch waives the coverage requirement.
Even an all-true training mask leaves sales with insufficient evidence
out of the fit. For the sale-only fit above, read
`sales.manifest["options"]["observations"]` for the actual training count.
The purchase rule's Site Q outlier screen does not apply to sales.

`manifest["options"]["provenance"]` counts every keyed sale
(`sales_by_key`) and the flagged ones (`nondonor_by_key`). Its `applied`
says only whether the rule governed training, so it is false whenever you
pass `eligible=`. The per-key counts include reports with missing evidence.
Of the flagged sales that pass the evidence check, `admitted_by_eligible`
counts the training candidates your mask admits. For held-out sales,
`excluded_from_validation` counts those excluded by default. With
`validate_non_donors=True`, `validation_targets` counts those admitted
for a possible comparison.

For a [supplier report](../api/metrology.md) or a saved catalogue,
`measurements` preserves the supplier's `evaluation` and recorded amounts.
Even a query for one wave checks for the provider's diagnostics across
the attached reports. When an external or held-out sale lacks the
required evidence, it gets `check_status="unknown"` and no `check_ratio`.
Reading a catalogue cannot remove sales from an earlier fit. Refit older
Malawi models from the current crop table.

A sale that is the seller's own answer can still pair a quantity and a value
from different windows. Two registered keys mark such sales, and both train
the fit: `Mali::crop_production::tree-sale-window` (2014-15 and 2017-18
tree crops, mostly mango, cashew and orange: 331 sales, 321 in the fit,
89.5% of those crops' sales) and
`Niger::crop_production::dry-season-sale-window` (2011-12: 438 sales, 418
in the fit, 8.9%). Leaving them out costs Mali the price in 414 of the 502
cells of those crops (the other 88 do not move), and Niger 509 of 2,992;
most of Niger's other cells do not move (10th to 90th percentile of the
ratio 1.0), and the extremes are 0.13 and 7.8 times. To leave them out, pass
`eligible=` without them; neither country has a flagged sale, so nothing
else changes.

## Compare methods and save a fit

Run `PYTHONPATH=. python examples/metrology.py` from the checkout for a
complete example using fictional purchases. It fits local and time-stable
baskets, holds out a suspect tonne, and uses `Metrology.from_tables`
to supply independent quotes and weighings. The methods agree on a
price of 500 per basket. The weighing gives 4 kg. Dividing by the
estimated price of 100 per kg gives a 5 kg economic equivalent.
The [supplier reference](../api/metrology.md) lists the catalogue,
manifest and report fields for a new method.

`cd.feature("prices")()`, `cd.feature("conversions")()` and
`cd.feature("measurements")(table="food_acquired", role="acquisition")`
provide indexed views. For lookups pass a DataFrame with the columns
in `lsms_library.metrology.PRICE_KEY` or `UNIT_KEY` and a unique request
index. Each row specifies country, round, period, market, good, form,
stage, standard unit and currency. Prices also require a positive
standard-unit lot. Conversions require the native unit `u`. Missing
keys and unsupported requests stay visible. `Metrology.compare` stacks
the same request rows by `fit_id` and rejects incompatible target domains.

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from lsms_library.metrology import PRICE_KEY

households = beans.index.to_frame()["i"]
held = households.isin(households.unique()[::5])
checked = ll.Metrology.capeau_dercon(beans, market="country", holdout=held)
validated = checked.measurements("food_acquired", role="acquisition")
print(validated.check_ratio.dropna().describe())
targets = cd.prices()[PRICE_KEY]
comparison = ll.Metrology.compare([cd, checked], "prices", targets)

with TemporaryDirectory() as directory:
    path = Path(directory) / "beans.json"
    cd.save(path)
    available = ll.Metrology.catalog(directory)
    reopened = ll.Metrology.open(path, expected_id=cd.fit_id)
    assert reopened.fit_id == cd.fit_id
```

Use a dedicated private directory for saved results. **Saved files include
the attached survey records and identifiers.** Saving creates a new
private file and refuses to overwrite one. The fit ID covers the complete
content. Record it with the analysis to identify the exact result used.

For large panels, the live ladder shares each list of contributing markets
and periods in memory. A saved version 1 file spells out those lists on
every price and conversion. With thousands of markets the file can run to
many gigabytes. Allow space for the full file on disk and extra memory to
reopen it. A live ladder read does not save a fit or compute its ID.
