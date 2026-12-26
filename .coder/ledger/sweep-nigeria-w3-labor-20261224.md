# Prior-Art Ledger: Nigeria 2015-16 plot_labor, the unread half (2026-12-24)

**Search tier used:** ripgrep + git (GitNexus not available)

## §1 Task, restated
`Country('Nigeria').plot_labor()` served 2015-16 (`t='2016Q1'`) from the harvest questions of
`secta2_harvestw3` alone, four of eight member slots. Serve all of the section, tell the two
question sets apart, and correct the round's `Wage`. Reconciled with #2413 and #2142 at `cfea9c0ae`.

## §2 Existing machinery

| symbol | what it does | decision |
|---|---|---|
| `nigeria._family_days_wide`, `_mwc_days`, `_mwc_days_direct` | person-days per block | reuse; column names are arguments |
| `nigeria._hired_cash` | workers x days x wage | kept for 2010-11, 2012-13, 2018-19, 2023-24 |
| `nigeria._plot_labor_assemble`, `plot_labor_split` | four-level frames | unchanged, so that GH #2142's branch merges; `at_labor_stage` adds the level |
| GhanaSPS `harmonize_stage` | the `stage` words | reuse `harvesting`, `field_management` |
| `data_info.yml` `plot_labor` index, `missing_level_sentinels` | `stage` is canonical; `Farm-level` = not resolved | reuse |

Malawi, Ethiopia, Tanzania and Uganda have no `stage`; `Feature()` fills `Farm-level`. Only
GhanaSPS and GhanaLSS name stages.

## §3 What the forms ask (Section A2, post-harvest)
Quoted in `Nigeria/_/CONTENTS.org`, entries of 2026-12-24.

## §4 Invariants
- Planting-visit labour stays out of the table (`plot_labor.py` docstring).
- The #2142 keys apply to both sets of answers. Preserve the 710 shorter
  windows identified in #2413 and the gate rules for zeros.
- `_num` reads an absent column as blank, so a named member slot is checked against the file.

## §5 Reuse decision
The existing `stage` vocabulary distinguishes the two questions and allows
harvest-only comparisons with 2010–11 and 2012–13.

## §6 Open questions for the human
The maintainer approved both stages and the daily group rate on 26 December.
Flag reports over 180 days in the derivation inputs. Keep the original values
and document ambiguity in the rates.

### Measurements against development at `cfea9c0ae`
Every old row is retained. Only `t='2016Q1'` changes values. The table grows from
62,821 to 80,294 rows. Keep all PersonDays keys and attach
`Nigeria::plot_labor::group-day-pay` to the constructed wages in both stages.

| 2015-16 | before | after |
|---|---|---|
| family days | 242,931 | 260,389 harvest + 548,092 before it |
| hired days | 35,747 | 35,747 + 65,148 |
| exchange days | 2,582 | 2,582 + 3,349 |
| plots with a family row | 5,364 | 5,686 |
| `total_labor_days`, sum (2,870 households) | 281,260 | 915,307 |
| `total_labor_days`, household median | 53 | 182 |
| harvest `Wage`, sum | 150,643,984 | 28,896,180 |
| pre-harvest `Wage`, sum | unavailable | 57,305,793 |
| harvest `Wage`, median above 0 | 18,000 | 6,000 |
| harvest pay per worker per day, median | 2,000 | 611 (2012-13: 800; 2018-19: 1,000) |

`Wage` changes on 1,890 of the 2,123 hired harvest rows that have one (median ratio 3).
Both estimates can be low if respondents quoted one worker's pay. No library function
computes from `plot_labor.Wage`; `currency.py` lists it as money, so `currency=` calls convert it.
