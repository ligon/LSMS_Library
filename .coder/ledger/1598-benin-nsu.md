# Benin’s national weights for reported food units (#1598)

Used ripgrep and Git. Continues the rulings after #2208. See `STANDING.md`
§§3–4, `CLAUDE.md`, `lsms_library/data_info.yml` and the country notes.

## §1 Task

Apply the survey’s national 2021–22 table to Benin’s `food_acquired`.
Earlier codes need a comparison of item, unit and size meanings before
a household’s recorded amount can be expressed in kilograms.

## §2 Existing machinery

| Function | Source | Use |
|---|---|---|
| `nsu_unit_weights`, `derive_nsu_kg_factor` | `ehcvm.py` | Join the survey’s product, unit and size. |
| `nsu_product_crosswalk` | `ehcvm.py` | Map earlier products to the table’s vocabulary. |
| `food_acquired_with_unit_weights`, `inputs_unit_weight` | `ehcvm.py` | Compute and expose the original inputs. |
| `_collect_file_paths_from_block` | `local_tools.py` | Include both the weight file and the labels in the input hash. |
| `test_ehcvm_unit_weights.py` | `tests/` | Check factors, provenance, scope and refusal cases. |

## §3 Definitions

See #1452 and each country’s `CONTENTS.org` for the national lookup and
#1487 for wave pooling. The earlier Benin entry “Kilograms” records why
#1598 was deferred. One must distinguish the survey’s stated mass from
the price-based estimate used when a stated mass is unavailable.

## §4 Invariants

Keep original amounts, purchases and household keys. Apply only the
survey’s own weights. Preserve tested behaviour for Burkina Faso, Mali,
Niger and Senegal. Keep the existing whitespace comparison (#1965).

## §5 Reuse decision

Extend the existing EHCVM lookup with Benin’s table. Check moved unit
and size codes explicitly when reading the older file. Their numerical
values alone would pair incompatible answers.

## §6 Decisions

The maintainer approved the national table and a label comparison for
2018–19 on 20 December 2026 (G11). The next day’s ruling on moved codes
(R-S7) includes Gobelet. Size 7 stays withheld. The other country notes
record remaining source questions for Togo, Guinea-Bissau (#1727),
Côte d’Ivoire and Senegal. No table is added for those cases.

## §7 Review

The original label check accepted a changed container with an extra
qualifier, and the build could reduce a duplicate national key before
the input reader rejected it. Two qualified labels and a duplicated
record each failed the new tests before the revision. All 34 selected
checks passed after requiring the full normalized phrase and checking
uniqueness on the shared read. No source in this release has either
problem.
