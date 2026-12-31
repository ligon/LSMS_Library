# Prior-art ledger — EthiopiaRHS 1989 weekly food units (GH #1044)

**Search tier** — Local git and ripgrep against development at `479078593` and this change.
The only caller of `_erhs_1989_food_units_audit` is
`tests/test_gh1044_erhs_1989_food_units.py`. No builder imports it.
The similarly named unit lookup in the #1884 audit belongs to that module.

## §1 Task

Test what the weekly unit values can distinguish among the printed lists.
Measure the consequences of hypothetical labels on a copy of the five
acquisition waves. Keep the producer, panel, pooling rules, tests of served
units and coverage grade intact.

## §2 Existing machinery

Paths below are relative to `lsms_library/` or `countries/EthiopiaRHS/`.

| Reuse | Role and checks |
|---|---|
| `1989/_/data_info.yml:41–67`, `_/ethiopiarhs.py:120,203–305` | Long food roster, source filter, Unknown and duplicate handling. See `test_ethiopiarhs_units_1044.py` and `test_ethiopiarhs_double_punch.py`. |
| `1994a/_/data_info.yml:31–65`, `_/categorical_mapping.org` | Match the preferred item across the two wave columns. Only purchases have bills in the later roster. Use the later unit lookup as a sensitivity check. |
| `_/panel_ids.py:9–18,49–73`, `_/categorical_mapping.org:147–165` | Absolute five-digit back-reference and later composite key. The panel checks membership in the partial 1989 roster. Compare food coverage separately. Never run the panel writer here. |
| `local_tools.get_dataframe`, `code_label_map`, `data_access.get_data_file` | Survey tables, reviewed lookups and SPSS documentation via the project interfaces. |
| `country.py:12515–12542`, `transformations.py:2827,5407,5560` | Reuse the three transforms with both Country declarations. Check the complete factor partition, quantities and prices against the unchanged baseline. |
| `_erhs_1995_sugar_unit_audit.py`, `tests/test_gh2565_erhs_1999_roster_tracking.py` | Precedents for a private diagnostic, mismatch tests and separation from build code. |

## §3 Definitions in force

Inherit `STANDING.md` §§2–4, `CLAUDE.md` (“Data Access”, “Derived Tables”,
“sample() and Cluster Identity”) and `lsms_library/data_info.yml:122,151–152,4241–4356`.
Under #1068 the native modes count dropped Unknown rows separately.
See `docs/guide/coverage.md:295–306` for D1/D2. A nonempty native mode
rules out correctly-empty. A sensitivity calculation cannot regrade a cell.

## §4 Invariants

- `_/CONTENTS.org`, GH #1044, says “Two readings compete, and neither is
  established” and “Decode the wave as a whole, never a metric code alone”.
  Distinguish weekly E3, bulk D8, consumables D9, short cards and monthly
  grain receipts. The credit recode is collateral evidence only.
- “Never fabricate a label” (`.claude/skills/add-feature/food-acquired/units/SKILL.md`).
  Preserve the 13 unresolved codes, #1067 and the six later #2457 cells
  (`tests/test_u_code_leak.py:95–118`). Do not extend the latter to 21.
- `transformations.py:1235–1250,1315–1325,2963–2993` separates direct
  metric factors from baseline units and purchase evidence from disclosed
  nonpurchase fallbacks. Check the effect of 1 and 4 independently.
- No identifiers, individual reports or sparse price cells in returned
  evidence. No cached inputs or results. Normal Country reads can populate
  the caller's data root. Keep the audit out of build closures.

## §5 Reuse decisions

Use Country for served acquisitions and the existing transforms for all
derived modes. Add only the survey-specific comparisons. The general kg
estimator presupposes known anchors and cannot identify which 1989 card
was used. Compare like items with explicit reference units, keeping
sources and sites distinct. Preserve missing comparisons, dispersion,
ambiguous links and later-wave changes even when totals or counts agree.

## §6 Open questions

Which instructions governed weekly entry at each site? How were noncash
values constructed? Which sites can be independently linked? What evidence
would justify sharing any local unit across rounds? A whole-wave change
would require those decisions and a fresh coverage review.
