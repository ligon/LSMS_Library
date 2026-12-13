# #1834/#1742 Tanzania: the optional third recorded coping position

## 1. Task

Correct only Tanzania's country-level required-column declaration for
HowCoped2. Both modern stocked Section R files publish two response
positions, while the pooled producer also emits the R3 position. Ordinary
2019–20-only fails the script-path required-column guard in exact 9f26a646
even though its configured default YAML producer made a successful frame.

## 2. Existing machinery and source evidence

Git/ripgrep plus official versioned release dictionaries. The
[2019–20 v06 HH_SEC_R F35](https://microdata.worldbank.org/catalog/3885/data-dictionary/F35?file_name=HH_SEC_R)
and [2020–21 v02 hh_sec_r F26](https://microdata.worldbank.org/catalog/5639/data-dictionary/F26?file_name=hh_sec_r)
each list eight variables ending hh_r04_1 and hh_r04_2. Q2's three shock
ranks are not three Q4 coping positions. Both modern YAMLs and both modern
fallback scripts omit position 3. The pooled script explicitly reads
hr_06_3. See Tanzania CONTENTS:3585 for R3 versus R4 and :3756 for the R1/R2
coping caveat. Continue to identify the household by the round r_hhid,
not the back-cast UPHI lineage. The public dictionaries do not authenticate
a different fielded/export version.

## 3. Related decisions

See STANDING.md, data_info.yml, 1834-unranked-shocks.md and issue #1834.
The #1908 occurrence/rank closeout preserves recorded follow-up values
(and unranked YES / followed-up NO rows). It does not require a third slot
when the supplier does not record one. #1742 distinguishes nonemission
from an emitted all-null column, and must keep both proof classes.

## 4. Invariants

No fabricated third field, changed values, row filtering, source mapping,
strict Make or generic receipt policy. Only the Tanzania country scheme
marks this field optional. This country-grain declaration weakens the
generic required-column check for all Tanzania selections, including R3.
Protect the old stock emission with its existing explicit source-column
read plus a generated public regression. Other required columns remain
required. Preserve actual older third responses and wide union semantics.

## 5. Reuse and collateral

Reuse _required_scheme_columns, existing finalization, coping rules, and
Feature's ordinary assembly. The optional marker is not a padding rule.
Changing the Tanzania scheme bytes invalidates Tanzania country-cache
hashes for other tables too, as the standing cache contract documents.
Opaque historical membership may retain the all-null carried field on a
warm subset. Do not remove it by guessing or weaken the receipts.

## 6. Verification

Invented root with the exact tracked Tanzania configs and Section R routes,
no native sources. Test both modern cold/public shapes, remaining required
fields, and singleton Feature. Test pooled R3 through its real producer
and exact ordered receipt behavior after wider Country cache production,
including loss of modern Wave origin as a separate opaque control.
