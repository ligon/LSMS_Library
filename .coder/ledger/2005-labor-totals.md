# Household totals without family labour in a survey round

Search used ripgrep and Git history, including #2413, #2142 and #2487.

## §1 Task, restated
Recover the warning prepared at `72cb47851` for the household reduction
`total_labor_days`. A sum of hired or exchange work alone may omit family
work. A zero reported for family days counts as an answer.

## §2 Existing machinery

| Location | Symbol | Use |
|---|---|---|
| `lsms_library/transformations.py` | `_labor_days_by_source` | Keep #2487's country partition and the numeric sum |
| `lsms_library/transformations.py` | `_one_country` | Scalar origin for a single country |
| `lsms_library/_pooled.py` | `has_country` and `per_country` | Respect country in either the index or a column |
| `lsms_library/transformations.py` | `TLUCoverageWarning` | Precedent for a filterable coverage warning |

## §3 Definitions & conventions in force
See STANDING.md §3, `lsms_library/data_info.yml` under `plot_labor`, the
plot labour section of `docs/guide/feature.md`, and the #2142 member-day
and gate rules.

## §4 Invariants & assumptions
See STANDING.md §4. Retain each existing value, including a reported zero.
Detect coverage in the actual rows handed to the transform. Compare countries
separately even when country is a column and the identifiers coincide.
A frame lacking the source dimension cannot establish coverage.

## §5 Reuse decision
Reuse the original coverage warning, adapted to #2487. No change to how any
total is computed. Source-specific reductions make no claim of completeness.

## §6 Open questions for the human
None for the warning. The separate Nigeria 2015–16 corrections do not enter
this change.
