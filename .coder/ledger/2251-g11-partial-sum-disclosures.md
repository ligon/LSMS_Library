# Prior-Art Ledger — GH #2251 (G11 Partial-Sum Disclosures Across 7 Read-Path Reductions)

> Per-task ledger for pre-ruling design & held-data sizing audit of GH `#2251`.
> Inherits the repo §0 baseline in `.coder/ledger/STANDING.md` — cited rather
> than re-copied.

**Search tier used:** ripgrep + git + AST closure inspection (`_build_registry`).

## §1 Task, restated

Ruling G11 (PR `#2223`, maintainer 2026-12-20, "Flag them, all countries")
introduced `_partial_plot_record` in `lsms_library/transformations.py` so
`seed_kg` and `nitrogen_kg` count and name in `df.attrs` every plot whose
served total omits an in-scope input line lacking kilograms (`partial` =
served lower bound; `none` = all-omitted, absent from output), while keeping
served values unchanged. PR `#2675` (GH `#2449`) refined this to exclude
acquisition-only `Farm-level` rows carrying an explicit `Carrier_role` from
partial-plot omissions and report them on `lines_acquisition_only`.

GH `#2251` identifies **7 additional read-path reductions** in
`lsms_library/transformations.py` that drop `NaN`, non-positive area, or
unfactored lines before `groupby().sum()` and serve a potentially truncated
total without a G11 `attrs` record:

1. `harvest_kg` (`crop_production` -> `(t, i, plot_id, j)`)
2. `yield_kg` (`crop_production` x `plot_features` -> `(t, i, parcel|plot_id)`)
3. `fertilizer_rate` (`plot_inputs` x `plot_features` -> `(t, i, parcel|plot_id)`)
4. `total_labor_days` (and family/hired siblings via `_labor_days_by_source`; `plot_labor` -> `(t, i)`)
5. `farm_size` (`plot_features` -> `(t, i)`)
6. `gross_crop_revenue` (`crop_production` -> `(t, i)` or `(t, i, j|crop)`)
7. `tlu` (`livestock` -> `(t, i)`)

This pre-ruling task delivers an unimported, read-only prototype
(`lsms_library/_partial_sum_disclosure_audit.py`), offline and held-data tests
(`tests/test_gh2251_g11_partial_sum_disclosures.py`), and a static check of which
build closures reach the seven reductions. No framework or country file changes.

What is measured on held data:

- Six of the seven reductions, in Senegal and Guinea-Bissau. The fertilizer rate
  is **unavailable** in both: their `plot_inputs` names no plot and
  `fertilizer_rate` raises. Only the household-level nitrogen record is measured.
- Crop, labor and livestock are wired for `2018-19` only. Senegal's `2021-22`
  declares just `plot_features` and `plot_inputs`; Guinea-Bissau's `2021-22`
  declares none of the five tables.
- The wrappers return a proposed record beside the unchanged result. They attach
  nothing to `attrs`.

A record is compared with the live reduction: the served groups rebuilt from the
lines must be the groups the reduction served, or the audit raises. Totals that add
up are not enough, since a line in the wrong class still adds up. The reason given
to each omitted line is not checked against anything.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_partial_plot_record`, `PARTIAL_INPUT_REASONS`, `_ACQUISITION_ONLY_CARRIER_ROLES`, `_json_key` | `lsms_library/transformations.py:9392-9594` | G11 partial/none plot disclosure for `nitrogen_kg` and `seed_kg` using `sampling._FrozenList` for O(1) `copy.deepcopy` | `tests/test_partial_input_plots.py`, `tests/test_gh2449_farm_level_purchase_partial_plots.py` | extend (generalise into `partial_sum_record` in prototype) |
| `harvest_kg`, `harvest_kg_factors` | `lsms_library/transformations.py:7337,8055` | Crop harvest conversion & per-`(t, i, plot_id, j)` sum; drops `unknown_plot`, replaces `0` with `NaN`, drops `NaN` | yes | reuse (read-only audit wrapper) |
| `yield_kg`, `_YIELD_LITERAL_LAND_COUNTRIES`, `_YIELD_LAND_ROUTE_HELD` | `lsms_library/transformations.py:8311-8711` | Sums `harvest_kg` across crops per land key and divides by summed positive `Area`; carries `_KG_DISCLOSURE_ATTRS` | yes | reuse (read-only audit wrapper) |
| `fertilizer_rate`, `_FERTILIZER_LITERAL_LAND_COUNTRIES` | `lsms_library/transformations.py:11310-11635` | Calls `nitrogen_kg`, drops `Farm-level`, projects land key, divides by positive `Area`; preserves `nitrogen_assumed_share` but drops `nitrogen_partial_plots` | yes | reuse (read-only audit wrapper + projection spec) |
| `_labor_days_by_source`, `total_labor_days` | `lsms_library/transformations.py:8714-8870` | Sums `PersonDays` after `.dropna()`; dispatches pooled frames via `per_country` | yes | reuse (read-only audit wrapper) |
| `farm_size`, `nb_plots`, `_given_up` | `lsms_library/transformations.py:10415-10566` | Sums `Area > 0` per `(t, i)` (via `per_country` when pooled); `_given_up` identifies `StillHeld == False` plots | yes | reuse (read-only audit wrapper) |
| `gross_crop_revenue` | `lsms_library/transformations.py:10627-10718` | Sums `Value_sold` via `.sum(min_count=1).dropna()` per `(t, i)` or `(t, i, crop)` | yes | reuse (read-only audit wrapper) |
| `tlu`, `_tlu_species_coverage`, `_TLU_FACTORS` | `lsms_library/transformations.py:9945-10069` | Multiplies `HeadCount * factor`, drops `NaN`, sums per `(t, i)`; emits `tlu_species_coverage` | yes | reuse (read-only audit wrapper) |
| `per_country`, `has_country`, `country_codes` | `lsms_library/_pooled.py:32-230` | Splits pooled `Feature` frames by `country` and wraps newly written `attrs` into `{country: value}` | yes | cite (critical asymmetry vs `_country_index_for_transform`!) |
| `_ATTRS_CARRIERS`, `_attach_carried_attrs` | `lsms_library/feature.py:105-420,1378` | Preserves `attrs` records across `Feature.__call__` `pd.concat` | `tests/test_feature_attrs_carriers.py` | cite (applies to `Country` tables, not standalone reductions) |
| `sampling._FrozenList` | `lsms_library/sampling.py` | Immutable `list` subclass whose `deepcopy` returns `self` (JSON-safe, O(1) pandas attrs propagation) | `tests/test_partial_input_plots.py` | reuse |
| `_BUILD_TRANSFORMS`, `_closure_parts`, `framework_imports_fingerprint` | `lsms_library/_build_registry.py` | Computes content fingerprints for L2 cache invalidation | `tests/test_build_transform_hash.py` | reuse (static reachability only) |

## §3 Definitions & conventions in force

- **Canonical schemas**: `lsms_library/data_info.yml` (`crop_production`, `plot_features`, `plot_inputs`, `plot_labor`, `livestock`) and `.coder/ledger/STANDING.md §3`.
- **Ruling G11 (PR `#2223`)**: `partial` = served group that omits at least one in-scope non-nil line; `none` = unserved group that omits at least one in-scope non-nil line and uses none; `nil` = dropped line whose survey/map semantics say it adds zero (never an omission). Exact partition invariant: `lines == lines_used + sum(lines_nil.values()) + sum(lines_omitted.values()) + lines_unkeyed`.
- **Plot-labor gate zeros**: `lsms_library/derivations.yml:843-900` (`::plot_labor::gate-zero`): gate-No rows with blank day cells are served as `PersonDays = 0` (so they enter the sum as `lines_used`), whereas any un-filled `Used == False` row with `PersonDays = NA` is `nil: not_used`.
- **Senegal idiosyncrasies** (`lsms_library/countries/Senegal/_/CONTENTS.org`):
  - `plot_inputs` is household-grain `(t, i, input, crop, u)` in both `2018-19` and `2021-22` (no `plot_id`, so `fertilizer_rate` raises `ValueError` on `Country('Senegal')`, L1995); `2021-22` carries the GH `#2485` Vague 1/2 `Sac Gros` unit-card switch (L2328-2431) and literal `'DAP et autres engrais inorganiques'` (`nitrogen_assumed_share`, L1370).
  - `crop_production`, `plot_labor`, and `livestock` are wired for `2018-19` only (L1087, L2264); `plot_features` and `plot_inputs` are wired for both `2018-19` and `2021-22` (L527, L862).
  - GH `#2161` tier-B missing-code decode (L1911-1925) decodes 9 cells of `s16cq17 == 9,999` (`crop_production.Value_sold`) to `NA`; GH `#2210` (L2291-2306) wires `s16cq16b` as `Unit_sold` on all 3,479 rows including 9 without positive `Quantity_sold` (6 of which also lack `Value_sold`).
- **Guinea-Bissau idiosyncrasies** (`lsms_library/countries/Guinea-Bissau/_/CONTENTS.org`):
  - Agricultural tables (`crop_production`, `plot_features`, `plot_inputs`, `plot_labor`, `livestock`) are wired for `2018-19` only (L514, L1548, L1593).
  - `plot_features` has 2,299 missing `Area` rows out of 9,873, and `s16aq47` vs `s16aq47a` GPS unit question is unruled (GH `#1531`, L920-975), so Guinea-Bissau is held in `_YIELD_LAND_ROUTE_HELD` (`transformations.py:8311`): `yield_kg(..., on='parcel')` returns 0 rows with `PlotGrainMismatchWarning`, while `on='plot'` joins 473 plots.
  - `plot_inputs` is household-grain (`s16b`), and code 6 (`DAP e outros adubos inorgânicos`, 41 rows) stays raw/unkeyed (`no_share`, L1092).
  - GH `#2161` tier-B decode (L1489-1502) decodes 3 cells of `s16cq17 == 9,999` (`crop_production.Value_sold`) to `NA`.

## §4 Invariants & assumptions

- Repo-wide invariants per `STANDING.md §4` (sanctioned IO only; pandas 3.0; no in-tree parquets; no raw household IDs or absolute paths in tracked files).
- **Which build closures reach the target functions** (static, one tree, all 38 registered countries). This compares no hashes before and after a change. The 640 tables and 1,791 wave tables counted are declared scheme entries.
  - All 7 target reductions (`harvest_kg`, `yield_kg`, `fertilizer_rate`, `total_labor_days`/`_labor_days_by_source`, `farm_size`, `gross_crop_revenue`, `tlu`), `_partial_plot_record`, `nitrogen_kg`, and `seed_kg` are in **0** `_BUILD_TRANSFORMS` closures and **0** `framework_imports_fingerprint` closures.
  - **LANDMINE**: `harvest_kg_factors` IS in `Ethiopia`'s `framework_imports_fingerprint` (via `Ethiopia/_/ethiopia.py`), and shared helpers `_level_or_column`, `_unit_sentinel_mask`, `_is_currency_denominated` (`Ethiopia`, `GhanaLSS`, `Mali`, `Uganda`) and `_as_float` (`Ethiopia`, `GhanaLSS`, `Uganda`) ARE in build closures. Any future `#2251` implementation in `transformations.py` MUST NOT edit `harvest_kg_factors` or those four low-level helpers if it wants `0` cache hashes moved.
- **Pooled-dispatch asymmetry (`_pooled.py`)**:
  - `harvest_kg`, `yield_kg`, `fertilizer_rate`, `gross_crop_revenue`, `tlu`, `nitrogen_kg`, and `seed_kg` use `_country_index_for_transform` (single-pass pooled groupby -> single unified record with `levels=['country', ...]` and `by_wave={country: {t: ...}}`).
  - `total_labor_days` and `farm_size` currently route pooled frames through `per_country(...)`, which wraps per-country `attrs` into `{country: flat_record}`. Switching those two to `_country_index_for_transform` (or combining via `merge_partial_sum_records`) is required to keep one uniform `attrs` shape across all 9 G11 reductions.
- **Ratio bounds (`yield_kg`, `fertilizer_rate`)**:
  - Where only numerator lines are omitted the served ratio is a **lower bound**; where only area rows are omitted (a parcel with one sub-plot at `Area = NA`) it is an **upper bound**. A key with both has **no guaranteed bound**; `plots_partial_numerator` and `plots_partial_denominator` overlap on it.
  - A harvest with no usable area row and nothing omitted is `plots_unmatched`, its own class. It used to be counted as `nil_only`, as if nothing had been harvested. Guinea-Bissau on `on='parcel'`: 545. One that also omits a harvest line stays in `plots_none`.
- **`farm_size` with a carried total.** A `Farm-level` area can already hold the plots left blank (Uganda 2018-19: its `CONTENTS.org`, "so the total is counted once"). `households_partial_farm_level_unresolved` counts the households where that is possible. They stay in `households_partial`; nothing here decides whether their total is short.
- **`gross_crop_revenue`** groups with `dropna=False`, so a null crop is a group of its own there. The record's rules drop it, and the audit raises on such a frame instead of classifying it.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| Frozen JSON-safe key lists | reuse `lsms_library.sampling._FrozenList` | Already O(1) under pandas `attrs` `deepcopy` and parquet round-trip (`test_partial_input_plots.py`). |
| Unit sentinel & currency masks | reuse `transformations._unit_sentinel_mask`, `_is_currency_denominated` | Exact parity with `_partial_plot_record` and `harvest_kg_factors` without copying regexes/sets. |
| Plot / crop level resolution & given-up mask | reuse `transformations._resolve_plot_level`, `_resolve_crop_level`, `_given_up`, `_parcel_from_crop_plot`, `_parcel_from_feature_plot` | Same helpers as the reductions. The audit still rebuilds their line rules by hand, so the served groups are compared as well. |
| Unified `partial_sum_record` helper | new (prototype in `_partial_sum_disclosure_audit.py`) | Generalises `_partial_plot_record`; no production module imports it. `merge_partial_sum_records` combines only its own records: a ratio record, a `_partial_plot_record` record or one with other reasons is refused. |

## §6 Open questions for the human (pre-ruling decisions for `#2251`)

1. **`tlu` reason ordering on rows missing BOTH `HeadCount` and a species factor** (3 `Guinea Fowl` rows in Guinea-Bissau 2018-19): recommend **headcount-first** (`missing_headcount` before `no_tlu_factor`) so `lines_omitted['no_tlu_factor']` equals `tlu_species_coverage`'s `positive_rows` (+ `negative_rows`) 1-to-1 (279 in Guinea-Bissau, 90 in Senegal), vs **factor-first** (matching `nitrogen_kg`'s share-first ordering: 282 / 24 in Guinea-Bissau).
2. **`gross_crop_revenue` sale-indication threshold when `Quantity_sold` is NA but `Unit_sold` is populated** (6 rows in Senegal 2018-19 from GH `#2210` `s16cq16b`): recommend two distinct omission reasons (`missing_sale_value_qty_pos` for `Quantity_sold > 0` [Senegal 9, GNB 3 — the exact GH `#2161` `9,999` decodes!] vs `missing_sale_value_indicated` for `Sold == True` or non-NA `Unit_sold` without positive `Quantity_sold` [Senegal 6, GNB 0]) so analysts can separate definitive unvalued sales from unit-only records.
3. **Pooled `Feature` frame shape for `total_labor_days` and `farm_size`**: recommend unifying on `_country_index_for_transform` (single unified record with `country`-prefixed keys and `by_wave={country: {t: ...}}`, identical to `_partial_plot_record`), rather than `per_country`'s `{country: flat_record}` wrapper.
4. **`fertilizer_rate` `attrs` naming**: recommend attaching land-key-projected `'fertilizer_partial_plots'` (covering both plot-to-parcel numerator rollups and denominator partial areas for both `nutrient='N'` and `nutrient='product'`) AND forwarding `'nitrogen_partial_plots'` verbatim on `nutrient='N'` (mirroring `'nitrogen_assumed_share'`).
5. **Exact `attrs` key names across the 7 reductions**: confirm proposed names (`harvest_partial_plot_crops`, `yield_partial_plots`, `fertilizer_partial_plots`, `labor_partial_households`, `farm_size_partial_households`, `crop_revenue_partial_groups`, `tlu_partial_households`) and whether `groups_served`/`groups_partial`/`groups_none` or entity-specific prefixes (`plots_*`/`households_*`) should be standard on the 7 new keys.

---
### Phase 3 — verification (filled at task end)

- `partial_sum_record`, `_ratio_land_record`: the waterfall partition is arithmetic; the served groups are compared with the live reduction's index.
- `audit_*` (7 functions): call the live functions unchanged and rebuild their line rules from `transformations` helpers.
- `probe_cache_hash_blast_radius`: static reachability on one tree.
- `tests/test_gh2251_g11_partial_sum_disclosures.py`: invented frames for all 7 reductions, including ones the audit must refuse, and `requires_s3` counts for Senegal and Guinea-Bissau.
