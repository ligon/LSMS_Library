# Metrology

The [guide to prices and international units](../guide/metrology.md)
covers the live ladder, the two food views and two price estimators.
Both default to a separate price in each observed market and period.
HCD can also pool prices within periods and include producer sales.

| Specification | `Metrology` method and saved `method` identifier | Unit equivalents |
| --- | --- | --- |
| Capéau–Dercon (CD) | `capeau_dercon` | Local by default, with optional fixed sharing scopes |
| Hierarchical Capéau–Dercon (HCD) | `hierarchical_capeau_dercon` | Partial pooling across nested places and periods |

To compare saved results, pass the same target DataFrame to each fit
or call `Metrology.compare`.

## Live food inference

`Metrology.ladder(inference="median_price_ratio")` constructs a live
provider. See [choosing a back-up estimator](../guide/metrology.md#choose-a-back-up-estimator)
for the selectors and examples. Its `as_default()` context manager
supports nesting. Passing a provider explicitly overrides the context.
A pinned `Metrology` result always serves its own reports.

`ladder.apply(food, *, country=None, unit_kg=None, no_kg=None, serve_waves=None, allow_inferred=True)`
annotates an in-memory native frame for one country. It uses the supplied
waves for estimation and slices by `serve_waves` afterward. If `t`
or `u` is a column, the ladder moves it into the index for estimation
and returns the reports with their original columns and index. Pass any
country declarations and vetoes with the frame. The Country and Feature
interfaces supply them automatically. The country name defaults to
`food.attrs["country"]` when present. For a pooled frame with a
`country` column or index level, use the Feature provider instead.

The optional `"published"` step uses an explicitly matched schedule
for positive counts. The [current match](../guide/metrology.md#borrow-a-published-weight)
uses Malawi's 2010–11 table for 2004–05. Country and Feature reads
look up the household's `Region` in `sample` for the target wave.
For a standalone frame, include `Region` as a column or index level,
or pass the `Country` object as `country=` for the sample lookup.
Missing geography leaves a gap. The returned `iu_source` is `borrowed`,
`iu_rung` is `published/2010-11` and `Quantity_iu_se` is missing.
The reader never adds a borrowed weight to an estimator's inputs.
`allow_inferred=False` disables this step along with all other back-ups.

A callable takes one DataFrame. It receives the usable mass reports
with their original keys, columns for any supplied hierarchy and
screened amounts. Currency in an index moves to a column. Repeated
keys get a temporary positional level. A returned Series must keep
the exact index and order and provide positive finite kg per unit or
missing values. The reader multiplies the factor by the count.
A returned fit must contain the same `food_acquired` acquisition rows,
including their original columns and values. If a bill or a field that
determines donor eligibility disappears, fit the model again.
The reader uses its kg `price_equivalent` and propagates any
`equivalent_se_log` to the amount. Direct Series predictions have
unknown uncertainty. Both appear as `price_equivalent` in `iu_source`.
The next estimator handles missing predictions. Invalid outputs and
model errors fail the country read.

An all-wave ratio can be available even without a local price. A live
ladder therefore supplies quantities and provenance and has no saved
catalogue or fit ID. For prices, use the fitted estimators directly.

## Spatial prices and validation

The following optional arguments to `Metrology.hierarchical_capeau_dercon`
are illustrated in the [guide](../guide/metrology.md#pooling-prices-within-periods).

| Argument | Meaning |
| --- | --- |
| `price_penalties` | `None` keeps prices free. Supply a positive scalar or one vector below country through market for a fixed schedule. In a vector, `None` omits that increment. Nest vectors to tune. |
| `price_criterion` | Default `"metric_prices"` for one log error per held-out metric purchase. Choose `"masked_prices"` for one per masked cell. |
| `price_loss` | Same choices as `loss`, which it inherits by default. |
| `price_targets` | Optional additional cells when pooling. Supply a DataFrame of unique complete `PRICE_KEY` columns plus the intermediate `hierarchy` columns. Use `lot=1` and string labels for every other field. Use `period=t` with the default period. The same market must have one stable path in a country. |
| `validation_quantities` | Required with `criterion="physical_quantities"`. Use an aligned Series of independent kg or L totals per purchase to tune unit penalties. Missing measurements and defined metric sizes are skipped. |

For pooled prices, each block in `manifest["options"]["selection"]` has
the unit decision and a nested `price_selection`. Each is zero-based.
For a grid of price schedules, `price_selection["unit_choices"]` records
the unit candidate chosen on each price fold's training groups. Read
`price_n` as the number of local reports at this stage and `price_anchor_n`
as the number of metric reports supporting the component. Requests add
no evidence. They affect the catalogue, leaving the source reports intact.

## Adding producer sales

`Metrology.hierarchical_capeau_dercon` accepts an optional `sales` frame
and `sale_targets` crosswalk. See the [worked example](../guide/metrology.md#using-producer-sales-with-hcd).
Use a unique, named crop index including `t`, `i`, the crop (`j` or
`crop`) and the chosen market. Include each transaction once.
Both frames need the same geography definitions. Use the retail food
stage. Sales have stage `producer`.

For a sales-only CD fit use `Metrology.capeau_dercon_sales`. Joint HCD
uses the same rule for attaching the sale role. Supply `Quantity_sold`
and `Value_sold`. A positive answer to either records a sale. The fit
counts and skips sales with incomplete keys. Both amounts must be
positive to train. A missing `Unit_sold` can take the harvest row's
`u` when it names a usable unit. The report preserves `Unit_sold` as
recorded and marks the source in `u_source`. The crosswalk still has
to identify the package. Harvest quantities and survey kilogram totals
stay out of the fit.

Keep `Sale_gate` and `Sale_coverage` on Malawi crop sales. Only a
`yes` response, `complete` coverage and two positive amounts support
training or a validation ratio. Each complete line records two
positive amounts or two zeros. If every line records both amounts
but one contains a different pairing, coverage is `unmatched`.
Positive totals cannot repair that mismatch. The same rule applies
when another provider supplies either diagnostic anywhere in its crop frame, even on
an unsold harvest or an incomplete key. Empty columns inherited from
another country in a pooled table leave an unrelated provider unchanged.
Neither `eligible` nor `validate_non_donors` replaces the evidence.
Rebuild older Malawi frames before fitting. Keep the country label
consistent with the source when passing `country=`.

Pass a common country and currency as for purchases, or supply them in
each source. If food uses a currency Series, include `currency` in the
sale data.

Index `sale_targets` identically to `sales`, including row order.

| Field | Use |
| --- | --- |
| `good`, `form`, `u` | Required. Assign the food item label, comparable form and native package explicitly. A missing match excludes the row. The mapping cannot change a stated size or assign a metric definition to an unknown package. |
| `period` | Required if the food period is a Series. Otherwise defaults to the supplied common period or the wave. |
| `unit` | Required only when the food unit is a Series. With scalar `unit` both use that dimension. With `unit=None` infer the dimension of local packages from unambiguous eligible stated sizes across both roles within country, good, form and currency. |
| `eligible`, `holdout` | Optional nonmissing booleans. The first replaces the crop donor screen for training only. A holdout on either side, even on an unsold harvest, excludes the whole dependency group before tuning. |
| `group` | Required only with custom food `groups`. Use the same global labels. The default groups by country and household across waves. |

Inspect `manifest["options"]["sale_reports"]` for sale counts, unit
sources, incomplete keys and sale provenance when available. The argument
`eligible` controls purchase training, independently of `sale_targets.eligible`.
The flag `validate_non_donors=True` admits flagged reports from either
role for holdout checks. Only purchases contribute to tuning.
Joint fits match whole numeric identifiers across integer and floating
columns. Text labels retain their spelling. With default groups, a numeric
household ID and a text ID that would become the same label in one country
raise an error, even on a flagged unsold harvest. Use consistent types in
both sources or give explicit dependency groups.

If `good` or `form` is missing, the sale has no matched package. An
unmatched litre sale can stay in the crop table for a kilogram fit.
Its report retains `Unit_sold` and `u_source`, and its holdout flag
still applies. A matched litre package requires a litre target.

`sale_gap` defaults to `"separate"` with sales. Use `"constant"` or one
`(space, time)` penalty pair to estimate a gap. The grid in `penalties`
tunes unit effects on **purchase** targets. The validation groups'
sales are excluded from the fold too. Each entry of
`manifest["options"]["selection"]` records the training counts
`purchases` and `sales` and a `gap` dictionary. Its `status` is
`separate`, `estimated` or `unidentified` (separate-price fallback).
`mixed_cells` counts training cells with both stages. `log_gap` gives
the common producer-minus-retail log coefficient when estimated.
For a varying gap, subtract fitted log retail from log producer prices
to recover the local gap where both are available.

`price_n` and `native_n` count direct reports at that stage. Shared
package counts and component anchors can include both stages.
`measurements("crop_production", role="sale")` returns the sale fields
and annotations at the original grain. The bound food views include acquisitions only.
A saved fit contains both sets of reports.

## Supplying results from another method

`Metrology.from_tables` accepts a manifest, prices, conversions and optional
source reports. See `direct_evidence` in `examples/metrology.py` for a
complete supplier with a weighed basket and two price quotes.

### Manifest

Use nonempty strings for `method`, `version`, `evidence_id`, `uncertainty`
and `validation`. Identify the training data separately from the attached
reports. Describe uncertainty and exclusion rules precisely enough for a
reader to judge which comparisons are independent.

- `domain` is a dictionary of text definitions, including product, period,
  market and currency conventions. The reader derives `domain_id` from those
  definitions. Two fits need the same definitions for a direct comparison.
- `options` is a JSON object with string keys. Record the model choices,
  scope of sharing and meaning of the support counts there.
- `lot_rule="exact"` requires an exact match on lot. With `"constant"`,
  supply only the price at one standard unit. It applies to every positive
  lot.
- `native_rule="one"` covers a single native package. With `"constant"`,
  the native price per package applies to other counts as well.

### Catalogue columns

Provide one row per complete key. The two key lists are importable from
`lsms_library.metrology`. All key fields are labels except for the
positive numerical lot. Prices are **per** unit at that lot.

| Key | Fields |
| --- | --- |
| `PRICE_KEY` | `country, t, period, market, good, form, stage, unit, currency, lot` |
| `UNIT_KEY` | `country, t, period, market, good, form, stage, unit, currency, u` |

Use `kg` or `L` for the standard `unit` and the native package for `u`.
Supply the following value columns even when a field is unavailable.

| Table | Values and uncertainty | Status and support |
| --- | --- | --- |
| Prices | `price`, `price_se_log` | `price_status`, `price_n`, `price_places`, `price_periods` |
| Conversions | `factor`, `factor_se_log`, `price_equivalent`, `equivalent_se_log`, `price_equivalent_cov_log` | `factor_status`, `factor_n`, `factor_places`, `factor_periods` |
| Conversions, same row | `native_price`, `native_price_se_log` | `native_status`, `native_n`, `native_places`, `native_periods` |

Use `estimated`, `quoted`, `unanchored` or `unsupported` for `price_status`.
A native price can be `estimated`, `quoted` or `unsupported`. Positive levels
and available log standard errors must be finite. Standard errors must be
nonnegative. Leave unknown numeric values missing.

| `factor_status` | Quantity per native unit |
| --- | --- |
| `exact` | Put the stated size in `factor`, set `factor_se_log` to zero and leave `factor_n` missing. |
| `weighed` | Put the physical estimate in `factor`. |
| `price_equivalent_only` | Put the native price divided by the one-unit reference price in `price_equivalent`. |
| `unanchored` or `unsupported` | Leave both amounts missing. |

Use a single kind of conversion in each row. For an economic equivalent
the reader looks up `anchor_price` and `anchor_price_se_log` at `lot=1`.
Supply the covariance of log reference price and log equivalent in
`price_equivalent_cov_log` when known. A missing covariance is distinct
from zero.

Two support counts are optional: `price_anchor_n` on prices and
`factor_anchor_n` on conversions. Each counts the reports in a stated
metric size that tie the estimate's connected component to the standard
unit. Supply them only when your method has such components. An
`estimated` price or a `price_equivalent_only` row then needs at least
one, an `unanchored` or `unsupported` row has zero and an `exact` row
leaves the count missing. A supplied column with a missing count on any
of the other four statuses is refused: omit the whole column instead.
A `quoted` price or a `weighed` factor accepts any anchor count
(`price_anchor_n`, `factor_anchor_n`), or none.
Omitted counts are stored as absent and read as missing, so a result
without counts serves both columns all missing. To pass its served
tables back to `Metrology.from_tables`, drop the two anchor-count
columns too: an all-missing column counts as supplied, and is refused
wherever a row holds one of those four statuses. The served tables also
carry columns `from_tables` does not take (`fit_id`, `method`, `version`,
and on conversions `anchor_price` and `anchor_price_se_log`); drop
those as well.

Counts are nonnegative integers. A quoted price or weighing requires at
least one observation in its own count (`price_n`, `factor_n`). A shared estimate can have zero observations in
the requested cell. Give distinct place and period labels as tuples or
lists. Use empty tuples for definitions and absent evidence.

### Reports and roles

Key the optional `reports` dictionary by `(table, role)`. Each entry
contains the following fields.

| Field | Meaning |
| --- | --- |
| `source_id` | Identity of the report source |
| `rows` | The original DataFrame with a complete, unique, named MultiIndex beginning with `country, t` |
| `quantity`, `value` | Original count and bill column names. Use `None` for an absent bill. |
| `targets` | A DataFrame on the identical index, in the same order, mapping each report to a target and its evidence status |

`targets` has the columns `period, market, good, form, stage, unit, currency,
lot, u, evaluation, group`. Use `in_fit`, `held_out`, `external` or
`unknown` for `evaluation`. Identify all related reports with the same
`group` label. A held-out report requires one. The reader rejects a group
or original bill declared both independent and in the fit, even if the
role changes. The supplier must identify copies and upstream dependencies
that cannot be recognized from these fields.

Use separate roles for harvests, sales and input purchases. Their native
keys, forms and units may differ. Each call to `measurements` returns a
single role without allocating one sale to multiple plots.

For `("crop_production", "sale")` the reader checks the sale evidence
above across all supplied waves before selecting the requested reports.
The declared count and bill must agree with `Quantity_sold` and
`Value_sold` when those columns are present. Without support, an external
or held-out sale keeps the supplier's `evaluation` and original amounts,
with `check_status="unknown"` and no `check_ratio`. This applies to saved
reports too. A read cannot correct an estimate fitted on earlier evidence.
Refit those catalogues to exclude unsupported sales from training.

The food views use `("food_acquired", "acquisition")`, the original
`Quantity` and the native index including `i, j, u, s`. A supplied mapping
may normalize a spelling. It must respect any stated size and dimension.

Version 1 uses JSON with scalar strings, finite numbers, booleans and
missing cells. Convert categoricals and timestamps to explicit labels
before constructing a result. Attached reports can contain confidential
survey data. Keep the file and its copies in appropriate private storage.

## Python interface

::: lsms_library.Metrology
    options:
      members:
        - ladder
        - capeau_dercon
        - capeau_dercon_sales
        - hierarchical_capeau_dercon
        - from_tables
        - save
        - open
        - catalog
        - fit_id
        - manifest
        - prices
        - conversions
        - measurements
        - compare
        - feature
