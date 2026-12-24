# Tanzania plot_features: plots given up, and plot use (GH #2427)

Base 48d407485. Findings and counts: `Tanzania/_/CONTENTS.org`, entry of 2026-12-24.

## Reused
- `tanzania_nps_plots._finish` adds declared columns as NA, so rounds 1-4 and short rows need no edit.
- `_num`, `_keys`, `format_id`. `tanzania.py` is untouched: test oracles pin its text (#905, #1119).
- `Independent Wave Leaves` (#1831): the two modern wave scripts changed, so their digests are renewed.

## Decisions
- `SeasonUse`, not `LandUse` (coordinator): Cambodia's `LandUse` is the kind of land.
- `given_out`, apart from `rented_out`. The form says GIVEN OUT and gives no terms. Niger's
  `NonUseReason` has `lent_out` for "prêt (gratuit)", a free loan. Tanzania's `Tenure` is unchanged.
- `stopped_renting` for STOPPED RENTING/SHARECROPPING; the canonical note says it covers both.
- Code maps are constants in the module, read from the value labels; any other code raises.
- No value is derived for the 270 plots of 2019-20.

## Left for a ruling
- `SeasonUse` on short-rains rows (3B) and in rounds 1-4: same six codes; not built.
- `nb_plots` counts the 951 (6,560 against 5,609), and their `Certificate` is False from a blank. Both
  as before; neither changed here.

## Measured
Cold, private roots, base 48d407485 against this branch:
- 40,753 rows both; the 14 existing columns equal in value, order and dtype in all six rounds.
- Hashes moved, Tanzania only: 28 of 587 `_table_cache_hash`, 168 of 2,489 `Wave._input_hash`,
  6 of 148 wave `framework_imports_fingerprint`; 0 of 53 `build_transforms_fingerprint`.
  The canonical `data_info.yml` edit moves none.
