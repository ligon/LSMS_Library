# Metrology

The [guide to prices and international units](../guide/metrology.md)
covers the live ladder, the two food views and two purchase estimators.
Both estimators fit a separate price in each observed market and period.

| Specification | `Metrology` method and saved `method` identifier | Unit equivalents |
| --- | --- | --- |
| Capéau–Dercon (CD) | `capeau_dercon` | Local by default, with optional fixed sharing scopes |
| Hierarchical Capéau–Dercon (HCD) | `hierarchical_capeau_dercon` | Partial pooling across nested places and periods |

To compare saved results, pass the same target DataFrame to each fit
or call `Metrology.compare`.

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
