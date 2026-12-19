# Prior-Art Ledger — Malawi 2024–25 generic food label (#2008)

2026-12-16 · base `ade1c0a45` · git and ripgrep search tier. Inherits [STANDING.md](STANDING.md).

## §1 Task

Complete Malawi's existing 2024–25 food vocabulary for a generic Module G response. Verify the Preferred and Aggregate expenditure axes through Country and Feature, including strict label mode.

## §2 Existing machinery

| Location under `lsms_library/` | Existing behavior and tests | Decision |
|---|---|---|
| `countries/Malawi/2024-25/_/food_borrowing.py:32–35,315–335` | Excludes duplicate refreshment interviews before combining the cross-section and panel. Uses the released food label. See `test_malawi_food_borrowing.py`. | Reuse the producer and raw dictionaries. |
| `countries/Malawi/_/malawi.py:780–821` | `apply_harmonize_food` normalizes wave text and maps it to `Preferred Label`. | Reuse the existing mapping function. |
| `countries/Malawi/_/categorical_mapping.org:121,138` | Two spellings map to `Other` in earlier waves. The 2024–25 cell is blank on both. | Extend only the row with the matching spelling. |
| `country.py:5278,12884` and `feature.py:162` | `_relabel_j` resolves the requested vocabulary and reports unlabelled items. Feature retains the report by country. See `test_food_labels.py`. | Reuse the warning and strict-mode contracts unchanged. |

## §3 Definitions

Follow `STANDING.md` §3, `CLAUDE.md` “Derived Tables”, `data_info.yml:107,252` and the aggregate-labels skill. Commit `eff9c9a75` uses `Other` for generic “Other (specify)” responses and keeps category-specific foods distinct. `Malawi/_/CONTENTS.org:3253` records this earlier spelling. The historical “No Malawi wave serves =Other (Specify)= now” at line 4823 is about units.

## §4 Invariants

Apply `STANDING.md` §4. Preserve the raw codes, source ownership (#1275), all household-wave sums and earlier wave labels. Keep diagnostics enabled for any genuinely unmapped items. An edit to a build-time org file affects Malawi cache hashes beyond the one cell.

## §5 Reuse decision

Reuse the existing Preferred and Aggregate `Other` row. This adds a wave spelling to the crosswalk. It creates no new demand bucket and requires no warning exemption, loader change or conversion rule.

## §6 Open questions

None. Confirm that the two 2024–25 native dictionaries agree on the generic spelling and that the 2013–14 blank-unit repair (#1992) needs no change here.
