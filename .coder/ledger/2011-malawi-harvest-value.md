# Prior-Art Ledger: Malawi Value_harvested (GH #2011, #2034)

**Search tier used:** ripgrep + git (GitNexus not available)

- **Task:** serve Module G `ag_g13_1` as `crop_production.Value_harvested`; mark amounts far too low for their count.
- **Reused:** the column and meaning of Nigeria's `Value_harvested` (GH #844); `_harvest_block` / `_consolidate_harvest` / `assemble_crop_production`; the shape of `plot_features.AreaCheck` (a word beside an unchanged value, GH #2364).
- **Not reused, with reason:** `Derivation` (nothing is constructed); Site Q (warns, leaves no mark on the row; its low tail is 100 below the 10th percentile, which here lies among the low amounts); `comparable_sets` (a part against a whole).
- **New:** `malawi.harvest_value_check`, `Value_harvested_check` (general words in `data_info.yml`).
- **Invariants:** values as entered; the mark reads one wave only; `Value_harvested_check` is not `additive`, so a `labels=` group whose lines differ in it is left unsummed (none does today: `labels='Aggregate'` is unchanged).
- **Money:** `Value_harvested` is `monetary: true`. `convert()` takes its columns from the canonical file only, so a country declaration would not reach it.
- **Evidence:** `Malawi/_/CONTENTS.org`, entry of 2026-12-24.
