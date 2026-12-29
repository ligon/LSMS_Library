# Prior-Art Ledger — GH #2449 (Exclude Acquisition-Only `Farm-level` Rows from Partial-Plot Notes & Nitrogen Match)

> Per-task ledger. Inherits the repo §0 baseline in [STANDING.md](STANDING.md) — cites it, `CLAUDE.md`, `lsms_library/data_info.yml`, and per-country `CONTENTS.org` files rather than re-copying.

**Search tier used:** ripgrep + git floor.

## §1 Task, restated
In `plot_inputs` tables for countries with separate household/farm-level input acquisition summary modules alongside plot-level application modules (Malawi Modules H/F/E, Ethiopia §5 seed purchases from 2013-14, Mali EAC-I 2014-15 `s2d` and 2017-18 `s7b`), those `plot_id = 'Farm-level'` acquisition-only rows carry `Quantity = NA` (no application). `transformations.seed_kg` and `transformations.nitrogen_kg` already omit them from served kilogram totals, but:
1. `attrs['seed_partial_plots']` and `attrs['nitrogen_partial_plots']` (ruling G11) counted each such household as a plot with missing application quantity (`plots_none`, `households_none`, `lines_omitted['missing_quantity']`), and
2. `attrs['nitrogen_input_match']` only excluded Malawi's `reported_H_component`, so Malawi's `reported_F_purchase` / `reported_E_coupon_purchase` and Mali's EAC-I `s2d` / `s7b` farm-level rows inflated `matched_rows` / `unmatched_rows`.

By contrast, EHCVM household-grain application modules (`s16b` in Côte d'Ivoire 2018-19 and Mali 2018-19 / 2021-22) serve `Farm-level` (or household-grain) rows that ARE application rows (`s16bq02 == Oui`), so a missing `Quantity` there IS a genuinely missing application amount and MUST stay in `seed_partial_plots` and `nitrogen_partial_plots` (Sue's Dec 25 14-country census ruling).

Therefore, acquisition-only rows must carry an explicit `Carrier_role` value:
- Malawi (existing): `reported_H_component`, `reported_F_purchase`, `reported_E_coupon_purchase`.
- Ethiopia (new): `reported_s5_purchase` on `_farm_level_seed` rows in `Ethiopia/_/ethiopia.py` (`plot_inputs_for_wave`), declared optional in `Ethiopia/_/data_scheme.yml`.
- Mali (new): `reported_s2d_acquisition` (2014-15) and `reported_s7b_acquisition` (2017-18) on all EAC-I `Farm-level` purchase/gift rows (`Mali/2014-15/_/plot_inputs.py`, `Mali/2017-18/_/plot_inputs.py`, `Mali/_/mali.py:eaci_farm_gifts`, preserved in `plot_inputs_finalize`), declared optional in `Mali/_/data_scheme.yml`; absent/`NA` on 2018-19 and 2021-22 `s16b` waves.
- `transformations.py`: exclude rows in `_ACQUISITION_ONLY_CARRIER_ROLES` (defensively guarding non-`H` roles on `Quantity.isna()` so no row with a reported application quantity is ever dropped) from `nitrogen_input_match`, `nitrogen_partial_plots`, and `seed_partial_plots`, reporting their count separately (`acquisition_only_rows` on `nitrogen_input_match`, `lines_acquisition_only` on `_partial_plot_record`) with zero change to served `Seed_kg`, `Nitrogen_kg`, or `fertilizer_rate` frames.

## §2 Existing machinery (this task's area)
| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_partial_plot_record` | `lsms_library/transformations.py:9406` | Builds JSON-safe ruling G11 partial-plot diagnostic dict for `seed_kg` and `nitrogen_kg` | `tests/test_partial_input_plots.py` | extend (`acquisition_only=0` -> `lines_acquisition_only`) |
| `nitrogen_kg` | `lsms_library/transformations.py:9570` | Computes plot-level `Nitrogen_kg` + `attrs['nitrogen_input_match']` + `attrs['nitrogen_partial_plots']` | `tests/test_863_transforms.py`, `test_867_nitrogen_content.py`, `test_gh1190_selected_farm_carrier.py`, `test_use_answer_convention.py` | extend (exclude `_ACQUISITION_ONLY_CARRIER_ROLES`, report `acquisition_only_rows` & `lines_acquisition_only`) |
| `seed_kg` | `lsms_library/transformations.py:9787` | Computes plot-level `Seed_kg` + `attrs['seed_partial_plots']` | `tests/test_partial_input_plots.py`, `test_gh1190_selected_farm_carrier.py` | extend (exclude `_ACQUISITION_ONLY_CARRIER_ROLES` with NA `Quantity`, report `lines_acquisition_only`) |
| `SEED_ACQUISITION_ROLE` / `INPUT_PURCHASE_ROLE` / `COUPON_PURCHASE_ROLE` | `lsms_library/countries/Malawi/_/malawi.py:5547-5555` | Existing `Carrier_role` markers on Malawi Module H / F / E `Farm-level` rows | `tests/test_gh1190_selected_farm_carrier.py`, `test_malawi_input_payments.py` | reuse verbatim |
| `_farm_level_seed` / `plot_inputs_for_wave` | `lsms_library/countries/Ethiopia/_/ethiopia.py:4471,4496` | Builds Ethiopia ESS `plot_inputs`, emitting §5 `Farm-level` seed rows from 2013-14 | `tests/test_gh2395_ethiopia_input_payments.py` | extend (stamp `SEED_PURCHASE_ROLE = 'reported_s5_purchase'`) |
| `eaci_farm_gifts` / `plot_inputs_finalize` | `lsms_library/countries/Mali/_/mali.py:1756,1816` | Joins EAC-I Q05/Q07 gifts onto `Farm-level` rows (outer join) and finalizes EAC-I `plot_inputs` | `tests/test_gh2214_mali_farm_level_purchase.py`, `test_gh2391_mali_farm_gifts.py` | extend (stamp `S2D_ACQUISITION_ROLE` / `S7B_ACQUISITION_ROLE`, preserve `Carrier_role` without making it content) |

## §3 Definitions & conventions in force
- **`Carrier_role`**: optional `str` column in `plot_inputs` (`Malawi/_/data_scheme.yml:633`) distinguishing non-application carrier rows from plot applications.
- **Ruling G11 (`seed_partial_plots`, `nitrogen_partial_plots`)**: `lsms_library/transformations.py:9406`, `tests/test_partial_input_plots.py`. `lines == lines_used + sum(lines_nil) + sum(lines_omitted) + lines_unkeyed` partitions in-scope application lines; excluded acquisition-only rows stay outside `lines` and are counted on `lines_acquisition_only`.
- **`nitrogen_input_match` partition**: `lsms_library/transformations.py:9741`, `tests/test_use_answer_convention.py`. Always-present integer counters (`use_answer_rows`, now `acquisition_only_rows`) partition the input frame: `matched_rows + unmatched_rows + use_answer_rows + acquisition_only_rows == len(plot_inputs)`.
- **Malawi `plot_inputs` `Carrier_role`**: `lsms_library/countries/Malawi/_/CONTENTS.org:179-307` and `Malawi/_/data_scheme.yml:596-636`.
- **Ethiopia §5 `Farm-level` seed rows**: `lsms_library/countries/Ethiopia/_/CONTENTS.org:1680-1715`.
- **Mali EAC-I `s2d` / `s7b` vs EHCVM `s16b` `Farm-level` rows**: `lsms_library/countries/Mali/_/CONTENTS.org:5416-5926`.
- **Côte d'Ivoire 2018-19 `s16b` household-grain application rows**: `lsms_library/countries/CotedIvoire/_/CONTENTS.org:1149-1277`.

## §4 Invariants & assumptions
- All repo invariants in `STANDING.md §4` (sanctioned IO, pandas 3.0 dtypes, no `v` baked into parquets).
- **Zero served-kilogram change**: `seed_kg`, `nitrogen_kg`, and `fertilizer_rate` DataFrames (values, index, dtypes) must remain identical across Malawi, Ethiopia, Mali, and Côte d'Ivoire 2018-19.
- **Top-level `attrs` key set stability**: `tests/test_1696_dap_catchall_nitrogen.py:162` asserts `set(out.attrs) == {'nitrogen_input_match', 'nitrogen_partial_plots'}` when no assumed share is used — new counts live inside those two dicts, never as new top-level `attrs` keys.
- **`reported_H_component` backward compatibility**: `tests/test_gh1190_selected_farm_carrier.py:753` tests unconditional exclusion of `reported_H_component` in `nitrogen_kg`, while `tests/test_partial_input_plots.py:293` tests that a `reported_H_component` row with a positive `Quantity` enters `seed_kg` and counts as `lines_used`.
- **Mali `eaci_farm_gifts` outer join**: gift-only rows (`16 + 62` in 2014-15, `27` in 2017-18) enter `farm` via `farm.join(gifts, how='outer')`, so `Carrier_role` must be stamped after/inside `eaci_farm_gifts` as well as on `farm` creation, and `plot_inputs_finalize` must NOT count `Carrier_role` in `has_content`.
- **Conflict avoidance on `CONTENTS.org`**: `Ethiopia/_/CONTENTS.org` may be edited directly; `Malawi/_/CONTENTS.org` and `Mali/_/CONTENTS.org` must NOT be modified in git (proposed Mali note goes to `$SUCODER_DISPATCH_EVIDENCE_DIR/contents_addition.org`).

## §5 Reuse decision
| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Acquisition-only row marker column | reuse `Carrier_role` | Already established in Malawi (`Malawi/_/data_scheme.yml:633`) and read by `transformations.py` |
| Partial-plot record | extend `_partial_plot_record` | Add `lines_acquisition_only` without altering `_partition(rec) == rec['lines']` or `by_wave` shape |
| Nitrogen match tally | extend `attrs['nitrogen_input_match']` | Add `acquisition_only_rows` alongside `use_answer_rows` to preserve full-frame partition |
| Ethiopia §5 & Mali EAC-I acquisition marking | extend existing builders (`_farm_level_seed`, `eaci_farm_gifts`, `plot_inputs_finalize`) | Stamp at the single source of Farm-level acquisition rows; zero duplication |

## §6 Open questions for the human
- None (design settled by Dec 25 14-country census ruling on GH #2449).

---
### Phase 3 — verification (filled at task end)
- `_ACQUISITION_ONLY_CARRIER_ROLES` (`lsms_library/transformations.py`) — OK (anchored on §1/§3): explicit frozenset of the six acquisition-only `Carrier_role` values across Malawi, Ethiopia, and Mali EAC-I; leaves unmarked EHCVM `s16b` rows in scope.
- `_partial_plot_record` (`lsms_library/transformations.py`) — OK (anchored on §2/§3/§4): adds `acquisition_only=0` -> `lines_acquisition_only` outside `lines`, preserving `_partition(rec) == rec['lines']`, `by_wave` shape, JSON-safety, and top-level `attrs` key set.
- `nitrogen_kg` (`lsms_library/transformations.py`) — OK (anchored on §2/§3/§4): excludes `reported_H_component` unconditionally (GH #1190) and other `_ACQUISITION_ONLY_CARRIER_ROLES` rows when `Quantity` is NA; reports total excluded count in `attrs['nitrogen_input_match']['acquisition_only_rows']` (restoring exact input-row partition) and nitrogen-in-scope excluded count in `attrs['nitrogen_partial_plots']['lines_acquisition_only']`; `Nitrogen_kg` frame 100% identical across Malawi, Ethiopia, Mali, and CIV 2018-19.
- `seed_kg` (`lsms_library/transformations.py`) — OK (anchored on §2/§3/§4): excludes `_ACQUISITION_ONLY_CARRIER_ROLES` rows with NA `Quantity` from `_partial_plot_record` and reports them on `lines_acquisition_only`; `Seed_kg` frame 100% identical.
- `SEED_PURCHASE_ROLE` / `_farm_level_seed` / `plot_inputs_for_wave` (`lsms_library/countries/Ethiopia/_/ethiopia.py`, `data_scheme.yml`, `CONTENTS.org`) — OK (anchored on §2/§4): stamps `'reported_s5_purchase'` on all 3,834 §5 `Farm-level` rows (`pd.NA` on 181,913 plot rows), declared optional `str`.
- `S2D_ACQUISITION_ROLE` / `S7B_ACQUISITION_ROLE` / `eaci_farm_gifts` / `plot_inputs_finalize` (`lsms_library/countries/Mali/_/mali.py`, `2014-15/_/plot_inputs.py`, `2017-18/_/plot_inputs.py`, `data_scheme.yml`) — OK (anchored on §2/§4): stamps `'reported_s2d_acquisition'` (3,298 rows) and `'reported_s7b_acquisition'` (11,517 rows) on all EAC-I purchase + gift-only `Farm-level` rows without treating `Carrier_role` as content; leaves plot rows and EHCVM `s16b` 2018-19 (12,507) / 2021-22 (12,416) `Farm-level` rows `NA`.
- `Malawi/_/CONTENTS.org` and `Mali/_/CONTENTS.org` — OK (anchored on §4): untouched in git to avoid PR merge conflicts; Mali addition written to `$SUCODER_DISPATCH_EVIDENCE_DIR/contents_addition.org`.
