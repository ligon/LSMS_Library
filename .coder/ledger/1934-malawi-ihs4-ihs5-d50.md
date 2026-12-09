# Malawi 2016–17 / 2019–20 own XS D50 plot labor

## §1 Task

Honor the reported exchange/free plot labor in the exact 2016–17 IHS4 and 2019–20 IHS5 Cross_Sectional Module D roles. Do not interpret newer or older waves, hired branch precedence, cash/in-kind definitions, or the corresponding Panel D50 fields.

## §2 Existing machinery

Git and ripgrep. Both stock leaves run `_plot_labor_block` and `assemble_plot_labor` once with the appropriate household and original row positions for each half. Their XS calls explicitly decline exchange/free labor because split `ag_d52*`/`ag_d54*` is absent. The 2016 XS `read_module_d_columns` selects only named fields to skip an unrelated Latin-1 byte, while 2019 reads the stock full role. The reducers, eligibility, unknown-plot source identity and known-plot aggregation are already implemented and checked by `tests/test_1120_malawi_labor_observations.py`. The 2010 driver explicitly binds its separate historical flag predicates and remains untouched at runtime.

## §3 Conventions

Inherit `.coder/ledger/STANDING.md`, `CLAUDE.md`, `lsms_library/data_info.yml`, `.coder/ledger/1120-malawi-labor-public.md`, `Malawi/_/CONTENTS.org` and the exact source-literal ledger. Official own archived Agriculture forms for IHS4 catalog 2936 and IHS5 catalog 3818 name D50 as exchange/free days. Exact verified own XS files carry D50a/b/c, do not carry split D52/D54 days, and have positive observations at existing canonical known-plot keys. D50 days are reported exchange/free labor with no wage. The own XS household prefixes `cs-17-` and `cs-19-`, garden_plot IDs and source-qualified original row identity remain in force.

## §4 Invariants

Only these two XS leaves opt in to explicitly named D50 days. Do not fabricate alternate-field names, change Panel field selection, widen the 2016 XS read beyond the three newly needed relevant fields, imply an exchange/harvest total not supported by the instrument, or choose between simultaneous hired blocks when the fielded flag is absent. Preserve the Make route, owner, sidecar/source lineage, known plot aggregation and separate unknown observations.

## §5 Reuse decision

Extend the insular reducer input selection with an optional explicit other-day-column tuple. Its old split/default design, reported-day sum and eligibility continue unchanged. Add exact generated ordinary RED/GREEN for the two producers, each with both XS and Panel roles, original identities and current publication; renew only the two existing pins. No product refactor or new data.

## §6 Remaining authority

The hired branches, 2013 Panel, and 2024–25 modern source/selection remain outside this qualification. No publication, release or live tracker action follows.
