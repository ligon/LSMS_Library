# Prior-Art Ledger — #1045 Niger ECVMA2 harvest-start month

**Search tier:** git and ripgrep. Inherits [STANDING.md](STANDING.md),
[the calendar inventory](1045-calendar-inventory.org) Kind 3, and the Niger
country notes. Exact parent 035e6f1fc344c07832240a4522c53f007e282122.

## §1 Task

Keep only recognized civil months in the existing Float64 `harvest_month`
column of Niger 2014–15. The range-only guard admitted an invented 4.5 and
changed whether a crop sale had one legitimate harvest-line support.

## §2 Existing machinery

- `2014-15/_/crop_production.py` reads numeric `AS02EQ06A` from
  ECVMA2_AS2E1P2 and attaches the separately recorded AS2E2 household/crop
  sale via `served_harvest_lines`. `_finish_crop_production` casts
  `harvest_month` to Float64; all three other waves are structurally missing.
- `Niger/_/niger.py::inputs_hh_crop_sale_single_row` is the registry's exact
  `inputs` function and reconstructs the same line counts from the same field.
  Reuse a single private ECVMA2 value selector in both callers.
- The independent oracle `tests/test_gh1457_niger_multi_plot_sales.py::_lines`
  models raw eligibility without importing the producer's calculation.
  Preserve its independence and update its expected domain as well.
- Stock `datetime_parse._date_receipt_columns` and `_strict_date_consumer`
  cover Tanzania crop months, not this Niger script and registry reader.
  A shared MONTH/reporting enrollment would need selected-wave cold/warm
  and coverage-union scope, separate from accepting only discrete source codes.

## §3 Source definition

The registered catalog 2676 `NER_2014_ECVMA-II_v02_M`, [F19 V603](https://microdata.worldbank.org/catalog/2676/variable/F19/V603?name=AS02EQ06A),
labels AS02EQ06A the month harvest began. Numeric, discrete, 0 decimals.
00 says no harvest or not yet started and carries no month. Codes 1–12
are civil months. The adjacent [F19 V604](https://microdata.worldbank.org/catalog/2676/variable/F19/V604?name=AS02EQ06B)
is harvest-end, with a distinct unfinished-harvest 99; not a new source
or start-month sentinel. No issue #1529 dry-season area/yield interpretation.

## §4 Invariants

Keep source selection, columns, Float64, keys, amounts, all quantity/Kg/value
sentinels and the stock sale policy including the existing lone hollow
exception. Change only support implied by a previously admitted invalid
month. Keep every sale once with identical quantity, kilos, value and unit.
The dictionary is source authority, not a native incidence or rebuild check.

## §5 Reuse decision

Keep `pd.to_numeric` and require membership in the existing 1–12 domain.
Do not round, cast to date, generalize to other sources, infer a new field,
or add warnings/receipts/strict dispatch.

## §6 Remaining limits

Phase 3 selected-scope reporting/receipt integration and Phase 4 policy stay
open. No raw data, public claims of prevalence or provider/cache activity.

### Verification

- Selector and the two live callers — OK (§2–§5) on exact role-paired
  generated Stata inputs through the actual W2 script and
  `Country.derivation_inputs`. Decimal-only support cannot justify an on-field
  sale; an independently substantive line and a legitimate month-only line
  still can. Standalone hollow fallback and per-sale totals stay intact.
