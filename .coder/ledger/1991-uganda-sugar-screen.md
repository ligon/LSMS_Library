# Uganda sugar screen (GH #1991)

2026-12-16 UTC. Base `ade1c0a45fb359f7b10f20d726ffbd9a7e1aac6e`.
Search used git and ripgrep, without a GitNexus index.

## §1 Task

Check the sharp break in Uganda's reported sugar purchases between UNPS
2018-19 and 2019-20 against Section 15B's consumption screens. Distinguish
an all-No screen from missing screens, missing items, and acquisition reports
lost before reaching `food_expenditures`. Preserve all source answers.

## §2 Existing machinery

| Path and symbol | Role and test precedent |
| --- | --- |
| `lsms_library/local_tools.py:2401`, `get_dataframe` | Source and Stata labels, as in `tests/test_gh833_uganda_aggregate_states.py:133` |
| `Uganda/2018-19/_/food_acquired.py:12` and `2019-20/_/food_acquired.py:9` | CEB01 items and home and away legs, not CEB03 screens |
| `Uganda/_/uganda.py:1127,1206` | Drops empty details and folds sources. See `tests/test_962_unit_sentinel.py` |
| `Uganda/_/categorical_mapping.org:82,183,205` | Food 147 is Sugar. Jam and sugarcane have separate codes |
| `lsms_library/transformations.py:3893`, `food_expenditures_from_acquired` | Runtime purchase surface, via Country and Feature |
| `lsms_library/diagnostics.py:652,754` | Published units and table diagnostics lack omitted screen rows |
| `tests/test_gh1917_uganda_shocks_occurrence.py:70` | Synthetic screen and follow-up combinations alongside real source checks |

## §3 Definitions

Use `STANDING.md` §3 and `CLAUDE.md` “Derived Tables”. Uganda
`_/CONTENTS.org:6284–6364` documents the released household/item key,
the seven-day CEB03 screen with follow-ups asked only on Yes, and the
missing deployed roster crosswalk. A Yes to consumption can be an own
or in-kind report. It need not imply a purchase. The food item lookup is
different from the unit lookup even when both use 147.

## §4 Invariants

Use `STANDING.md` §4. Only released CEB01 identifies item 147. Do not strip
underscores or substitute visually similar codes from another survey. A
No answer is valid. Missing, absent or contradictory information must not
be mistaken for a complete all-No screen. A blank amount stays missing.
Keep the diagnostic aggregate and independent of the unit catalog (#1990).

## §5 Reuse decision

Reuse the existing source reader, country paths and served purchase API.
A small source test is needed because the screened-out records never reach
the public acquisition table. Test the distinction with invented inputs
and verify it against the two released waves. No production warnings,
recoding, imputation or cache changes.

## §6 Open questions

As in #1525, the deployed UNPS Section 15B roster, routing and released
CEB01 crosswalk or an attributable producer correction are needed to
resolve the cause. Counts alone cannot authorize a code swap.
