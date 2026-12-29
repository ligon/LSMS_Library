# Prior-Art Ledger — Malawi Module G, #2017

**Search tier used**  ripgrep and git, six-wave source comparison at 60ea6d443.

## §1 Task, restated

Keep the reported bills, amounts, units and supplied weights of Malawi's generic
food entries. Withhold inferred masses after the five rounds with those entries
map them to the Preferred label `Other`. Record the previously verified panel
documentation correction for #1962 alongside the other country notes.

## §2 Existing machinery

| Location | Evidence and choice |
| --- | --- |
| `lsms_library/country.py:4514` | Reuse `_no_kg_factor_cells` and its entire-item rule. Tested in `test_gh1042_missing_unit_spellings.py`. |
| `lsms_library/transformations.py:2275,3331` | `_declared_no_kg_mask` and the inference exclusions in `food_kg_factors` leave physical evidence intact. |
| `lsms_library/countries/Malawi/_/no_kg_factor.yml` | Extend the existing list. Its #2457 unit pairs still apply. |
| `tests/test_published_food_weights.py` | Check #2521 separately. Published IHS3 factors used for IHS2 touch no generic foods. |

## §3 Definitions and conventions in force

See STANDING.md §3, `lsms_library/data_info.yml`, the Malawi CONTENTS.org
entries for #2008, #2398, #2457 and #2521, and the panel inventory for #1962.
The unit catch-all and an unidentified food are distinct questions.

## §4 Invariants and assumptions

STANDING.md §4, #1487 and #2089 apply. A wave slice uses all-wave evidence.
The country configuration changes the country caches in Malawi. Check that
typed foods such as `Other Cereals`, all survey and metric weights, reported
bills and dietary participation stay fixed. No survey or sample edits.

## §5 Reuse decision

Use a single declaration with the literal Preferred label. No new ladder,
unit guesses, wave scripts or public options. Verify against the earlier
rules on the same input and exercise both Country and Feature.

## §6 Open questions for the human

The maintainer chose to withhold inferred mass and verify affected outputs
after reviewing the unit-only and pooled alternatives. No physical identity
across the ten codes is assumed.
