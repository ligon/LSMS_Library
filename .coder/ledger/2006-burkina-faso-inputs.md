# Prior-art ledger for #2006, Burkina Faso input purchases

Search used ripgrep and Git on development at `5d46293a5`. GitNexus was unavailable.
See also `2006-malawi-inputs.md` for Malawi's separate release and payment rules.

## §1 Task

Check the 2014 EMC W8 and W9 answers against the published agriculture form.
Describe how the purchase answers, missing values and reported amounts differ.
Keep the current table coverage and do not recode any report.

## §2 Existing machinery

| Source | Role | Decision |
|---|---|---|
| `sweep-agw-docs-20261221.md` §6 and Burkina Faso `CONTENTS.org` under #2006 | Counts five positive payments after Non | Reproduce the counts and check other W9 details independently |
| `lsms_library.local_tools.get_dataframe` | Reads stored codes and applies source-specific missing codes | Compare both modes before counting by W8 |
| `Burkina_Faso/_/missing_codes_tier_a.yml` | The 2014 input file has a rule for A17B only | Leave W8 and W9 as recorded |
| `1188-burkina-input-purchase-routing.md` | Later EHCVM household roster | Keep its separate gift, purchase and usage fields out of the EMC check |

## §3 Definitions and conventions in force

See `STANDING.md` §3. The INSD
[agriculture questionnaire](https://microdata.worldbank.org/catalog/2538/download/47099#page=12),
pp. 12–13, asks about use in W2, gifts in W5 and purchases in W8. A W9
answer consists of a unit, quantity or amount. A zero is a recorded answer.
A blank W8 cannot be assigned to either answer category.

## §4 Invariants and assumptions

See `STANDING.md` §4. Count released rows, without filtering by sample or
by use. Check repeated household/input keys and keep the purchase unit
distinct from the used unit. The paper instructions cannot establish the
reason for a disagreement in the release.

## §5 Reuse decision

Use the existing source reader and compare only with other purchases of the
same input in the same unit. Keep this a check of source records. EMC has
no 2014 `plot_inputs` builder. Documentation and tests have no cache inputs.

## §6 Open questions

The export and any editing rules for W8 and W9 remain unknown. The amount
comparison alone cannot identify a corrected amount or establish nonresponse.

### Phase 3 — verification

Pending the released-data checks.
