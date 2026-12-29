# Panel attrition when surveys omit rounds (#2590)

Search tier used — ripgrep and Git history on development through #2586.

## §1 Task

Count distinct identifiers in a table and their overlap between pairs of
rounds. A survey can omit the table in one round. A household can also
have many lines in a single round.

## §2 Existing machinery

| Symbol | Definition at the base | Reuse |
|---|---|---|
| `panel_attrition` | `lsms_library/local_tools.py:5326`, exposed by `ll.tools` | Keep the set intersection and optional return of identifiers. Extend the caller order and absent-round handling here. |
| `Country.panel_attrition` | `country.py:12114` | Use the existing public reader and the same comparison routine. Retain the roster default and old positional arguments. |
| `Country.data_scheme` and `_validate_waves` | `country.py:4861,4897` | Include runtime-derived tables listed by the country. Retain the normal validation of requested rounds. |
| `refuse_pooled` | `_pooled.py:53` and `tests/test_pooled_country_transforms.py:328` | The result and optional sets carry no country key. Retain this guard. |
| `food_audit._axis` | `food_audit.py:33–53` and `tests/test_food_valuation_support.py` | Check for duplicate key names and use level codes to preserve large integer IDs when another entry is missing. Keep household ID handling independent of food label cleaning. |
| `panel_attrition` in `Ethiopia/_/ethiopia.py:537` | Local implementation using `j` and a different call signature | Leave this separate. The public path uses `i` by default. |
| Uganda real-data tests | `tests/test_panel_attrition.py:21–78` and ledger #1006 | Exercise the existing matrix and comparison tests with the required caches populated. |

## §3 Definitions

See `STANDING.md` §§3–4, `lsms_library/data_info.yml` under Index Info,
`docs/guide/panel-data.md` under Panel Attrition and the split convention
in `local_tools.panel_attrition` at the base. The returned identifiers
in a split comparison are from the later of the two requested rounds.

## §4 Invariants

A count of rows would overweight households with more people or more
items. Use distinct IDs. Count the diagonal and upper triangle, leaving
the opposite triangle empty. Preserve ID types. The source is a public
table after its ordinary ID mapping. Do not walk the IDs a second time.
An equal ID in two rounds does not prove the household stayed in the
panel. See the Malawi identity ledger #1278 and the survey crosswalks.

## §5 Reuse

Keep one public comparison routine. Let the country select and load the
table. A direct frame can represent a selection that has already been
filtered by the analyst. The helper must keep working on reset frames
and original named indices.

## §6 Decision

On 28 December 2026 the maintainer approved a keyword-only `feature=`
for a registered table or a supplied frame. Retain the household roster
and survey round order by default. A named reader ordinarily uses the
requested rounds. The `panel_ids` mapping has no survey rows.
The guard in `_pooled.country_codes` also checks that a frame with named
countries belongs to this survey. The separate helper accepts arbitrary
round labels in a caller-provided frame. Omit missing IDs and count zero
for absent rounds in either mode.

An isolated absent-only request exposed two exceptions. For the
independent plot inputs in #1831, the Burkina Faso, Mali and Malawi
compilers cannot assemble a selection with no declared wave input.
Mali's 2017–18 food expenditures can return an empty frame without even
the round key. Read the full table in these cases and count only the
requested rounds. Keep the existing build paths and propagate errors.
