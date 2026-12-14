# Prior art for the plot area lower tail (GH #1518 item 5a)

Search used git and ripgrep at development `41b106c9f`. See [STANDING.md](STANDING.md).

## §1 Task

Apply the [December 13 ruling](https://github.com/ligon/LSMS_Library/issues/1518#issuecomment-7682544121)
to the delivered `plot_features.Area` in all countries. Count findings before
enabling the warning. The Nigeria GPS fallback is a separate build rule.

## §2 Existing machinery

| Location at base | Purpose | Tests |
| --- | --- | --- |
| `lsms_library/quantity_audit.py:568–605` | Area is already in the upper screen. The lower screen selects a subset of those columns. | `test_quantity_screen.py`, `test_gh1493_near_zero_screen.py` |
| `quantity_audit.py:1031–1133` | `audit_quantities` shares cell references. `audit_near_zero` exposes the identical lower rule for measurement. | `test_gh1493_near_zero_screen.py` |
| `quantity_audit.py:1135,2098,2161` | Per-wave findings and a warning or strict exception on the delivered frame | `test_gh1482_1485_quantity_diagnostics.py`, `test_quantity_screen.py` |
| `lsms_library/transformations.py:6363` | `yield_kg` uses area as a denominator | `test_gh1460_yield_land_route.py` and country crop tests |

## §3 Definitions

`lsms_library/data_info.yml`, Columns → plot_features → Area, defines hectares.
See AGENTS.md §Site Q and STANDING §3. The diagnostic uses the served value.
The provenance unit and the raw GPS reading can both differ from it.

## §4 Invariants

Preserve index, order, values, missingness and metadata (STANDING §4).
The lower rule requires a finite positive value below one hundredth of
its positive reference cell's tenth percentile. Zero has no ratio.
Keep the standard opt-in strict lever and the independent upper rule.

## §5 Reuse

Use the existing lower-tail column map, group selection, reporting and
strict behavior. A separate GPS rule or an absolute cutoff in Site Q would
change the meaning of the screen. Check the cache hashes independently.

## §6 Decisions

Before enabling the rule, a private cold sweep of all 23 countries at
`41b106c9f` found 1,234 hits in 534,437 positive areas (579,455 total).
The 27 country-wave reports are tractable. The largest count is 444 across
two waves of Côte d'Ivoire. Inspect the source before interpreting a flag.

### Direct calls on a cross-country frame

Review at `764871c59` found that the original area ladder used the
wave alone on a pooled frame. That can hide a small plot in one
country or flag every plot in another. Normal Country and Feature
calls already screen each country before stacking. For direct calls,
use a single `country,t` comparison when both axes exist, like the
country-aware cells in GH #1482. Reuse `_reports_for` to keep counts
and offender lists separate. Check a country level and a country column.

In the four-country Feature for Burkina Faso, Mali, Niger and Senegal,
the common 2018–19 and 2021–22 waves have 59,982 plots. Pooling had
flagged 183 and 108 low areas. The country checks flagged 166 and 109,
with 94 plot decisions changing across the two waves.
