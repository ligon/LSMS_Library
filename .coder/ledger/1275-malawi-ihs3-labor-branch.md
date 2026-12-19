# Malawi IHS3 own Module D plot labor branches

## §1 Task

Restore reported hired and exchange/free person-days omitted by the 2010–11 Full_Sample Module D leaf. Do not change hours, wages, keys, producer family, another wave, or a panel/cross-section assignment rule.

## §2 Existing machinery

Searched tracked code with Git and ripgrep. `Malawi/2010-11/_/plot_labor.py` alone owns this role and prepares `case_id`, `ag_d00` and original physical positions before calling shared `_plot_labor_block` and `assemble_plot_labor`. The reducers `_sum_cols` and `_mean_cols`, retention predicates, assembler `sum`/`first`, and source-qualified unknown-plot identity are covered in `tests/test_1120_malawi_labor_observations.py` and `.coder/ledger/1120-malawi-labor-public.md`. `tests/test_gh1831_malawi_plot_publication.py` covers ordinary per-wave ownership and no fallback receipt. All four registered labor leaves retain the stock Make rule and one-table writer.

## §3 Conventions

Inherit `STANDING.md`, `CLAUDE.md`, `lsms_library/data_info.yml`, the 2010–11 leaf and the Malawi country registry. Original questionnaires are registered by `Malawi/2010-11/Documentation/SOURCE.org`, catalog 1003, `MWI_2010_IHS-III_v01_M`. The own questionnaire's PDF pp. 17–19 binds D45 Yes=1 to D46 and No=2 to D47/D48, D49 Yes=1 to D50 and No=2 to D52/D54. The own Stata flags lack value labels. D50 is reported exchange/free labor, not proof of complete all-season coverage where question body and heading disagree. `Malawi/_/CONTENTS.org` 2026-11-09 §1120 distinguishes valid plot keys from source-qualified physical unknown-plot observations, correcting the older compiler note. Do not rename the `other` role.

## §4 Invariants

Use only matching affirmative flags to admit the respective combined report without displacing a recorded nonzero split day or any reported split wage. Do not add alternate amounts to a split report or interpret unavailable/unrecognized flags. Keep original raw row order and authority, reader, shared calculation, family behavior, plot/unknown-plot handling, and cash wage/null semantics (including reported zero); do not read in-kind or exchange network identities. Preserve the existing independent Wave producer through the single revised executable digest, not new ownership. No modern eligibility or alternate-wave interpretation.

## §5 Reuse decision

Adapt only the IHS3 driver's input slots for eligible D46/D50 reports. Reuse the exact stock sums, mean, filters, identifiers, assembler, IO and Make. Keep no additional runtime change in cross-wave helpers, parser, table registry schema or cache framework. Exercise the generated physical stock producer and public Country result before and after, including absent/No/unknown/conflict and previously retained records.

## §6 Remaining authority

No choice about overlapping/missing flags, modern schedules, fielded activity totals or new estimates. Preserve the legacy split answer if there is a split report and leave modern missing-D45 gate separate.
