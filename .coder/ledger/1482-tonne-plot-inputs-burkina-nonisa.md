# Prior-Art Ledger — GH #1482 (`Tonne`-Coded `plot_inputs` Re-Measurement & ML6 Simulation: `Burkina_Faso` + Non-ISA EHCVM)

> Per-task ledger for GH #1482 (pre-ruling empirical re-measurement and
> Mali-ML6-style household-report evidence-rule simulation across
> `Burkina_Faso`, `CotedIvoire`, `Benin`, `Senegal`, and `Togo`). Inherits the
> repo §0 baseline in `STANDING.md` and builds on `1482-1485-quantity-diagnostics.md`
> and `sweep-ehcvm-sack-units-20261224.md`.

**Search tier used:** ripgrep + git + AST floor (GitNexus not used in headless worker).

## §1 Task, restated
Re-measure on current `development` (post-GH #2214 `s16b_corrections`, post-GH
#2343 `organic-total-98-unknown`, post-GH #2426 Côte d'Ivoire floor decoding,
and post-GH #1696 Burkina Faso `s16a` parcel rows) all positive `Tonne`-coded
`plot_inputs` rows across `Burkina_Faso` (`2018-19`, `2021-22` Panel, and raw
unserved `2021-22` Cross_Section) and the four non-ISA EHCVM countries
(`CotedIvoire`, `Benin`, `Senegal`, `Togo` across `2018-19`/`2018` and
`2021-22`). Reconcile the historical GH #1482 / #1445 pre-GH #2214 baseline
counts and `nitrogen_kg` shares against current served tables, count how many
`Tonne` rows Site Q (`PR #1618`) names, and simulate Mali-ML6-style
(`A6 c`) household-own-report unit reconciliation, CFA unit-value triage, and
`p99(Kg dose)` withholding non-destructively in memory without changing any
served table. Every simulated verdict is a heuristic for a reader to weigh, not a finding
that a row is right or wrong.

## §2 Existing machinery (this task's area)
| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `derive_tonne_code_reunited` / `derive_tonne_code_withheld` | `lsms_library/countries/Mali/2017-18/_/mapping.py:302,373` | Mali 2017-18 EAC-I ML6 (`A6 c`) exact-identity reunion + `p99(Kg dose)` withholding on Q7D.26 parcel rows | `tests/test_gh1482_mali_tonne_rows.py` | reference baseline (read-only; EHCVM analogue in new audit module) |
| `s16b_corrections.correct_s16b` / `REVIEWED` | `lsms_library/s16b_corrections.py:310`, `lsms_library/_s16b_decisions.py:1` | Line-specific GH #2214 EHCVM `s16b` corrections already active on all 5 countries' wave scripts | yes | reuse (read-only inspection of which raw `Tonne` rows are already resolved) |
| `transformations.nitrogen_kg` | `lsms_library/transformations.py:9597` | Converts `plot_inputs` mass units (`Kg`, `Gramme`, `Tonne`, sized `Sac`, optional `Litre`) to `Nitrogen_kg` | yes | reuse for all served & counterfactual `nitrogen_kg` calculations |
| `quantity_audit.audit_quantities` / `quantity_reports` | `lsms_library/quantity_audit.py:1351,2630` | Site Q upper/lower screens (`K = 100`, `min_n = 30`, per-unit `p90` ladder `(country, t, u, input, crop) -> (country, t, u, input) -> (country, t, u)`) | `tests/test_quantity_screen.py` | reuse to count the `Tonne` rows it names |
| `ehcvm_s16a_plot_inputs` / `ehcvm_plot_inputs_with_parcels` / `plot_features_for_wave` | `lsms_library/countries/Burkina_Faso/_/burkina_faso.py:296,477`, `Benin/_/benin.py:55`, `CotedIvoire/2018-19/_/plot_features.py:60`, `Togo/_/togo.py:186` | Serves Burkina Faso `s16a` parcel rows in `plot_inputs` and defines the EHCVM `s16a` parcel-area rules (`s16aq02.notna() & s16aq03.notna()`, `s16aq47` gated on `s16aq45 == 1`, and GH `#327`'s `0 < area <= 1000` ha clamp) | yes | `_parcel_area_array` is modelled on these rules; its result was not compared with served `Area` |
| `_senegal_2021_sac_gros_audit.py` | `lsms_library/_senegal_2021_sac_gros_audit.py:1` | Standalone unimported EHCVM `s16b`/`s16a` diagnostic audit pattern (`compute_farm_area_ha`, `compute_kg_purchase_medians`, counterfactual `nitrogen_kg`) | `tests/test_gh2485_senegal_2021_sac_gros.py` | architectural pattern followed for `_ehcvm_tonne_plot_inputs_audit.py` |
| `get_dataframe` / `countries_root` | `lsms_library/local_tools.py`, `lsms_library/paths.py` | Sanctioned data and country-tree access | yes | reuse |

## §3 Definitions & conventions in force
- **Sanctioned IO & schema**: per `STANDING.md §3/§4` and `lsms_library/data_info.yml`.
- **Burkina Faso `plot_inputs` dual grain (`Burkina_Faso/_/CONTENTS.org` lines 2435–2465, 6924–6935)**: `2018-19` and `2021-22` Panel serve BOTH `s16b` household rows (`plot_id='Farm-level'`) AND `s16a` parcel rows (`plot_id='{field}_{parcel}'`); never add `Farm-level` and parcel `nitrogen_kg` together. The `2021-22` `Cross_Section` (`Data/Cross_Section/s16b_me_bfa2021.dta`) is unserved by R34 decision 4e.
- **Non-ISA EHCVM `plot_inputs` grain (`CotedIvoire`, `Benin`, `Senegal`, `Togo` `CONTENTS.org`)**: serve `s16b` household-level rows only (`(t, i, input, crop, u)` with `v` joined from `sample()`); their `s16a` parcel fertilizer reports are held in raw files but unserved in `plot_inputs`.
- **GH #2214 reviewed `s16b` corrections (`sweep-ehcvm-sack-units-20261224.md`)**: already moved 10 raw `Tonne` rows in Burkina Faso `2018-19` (including the 1,250 t NPK outlier), 1 in Burkina Faso `2021-22` Panel, 37 in CotedIvoire `2018-19`, 12 in CotedIvoire `2021-22`, 13 in Benin `2018-19`, 12 in Benin `2021-22`, 0 in Senegal, 6 in Togo `2018`, and 6 in Togo `2021-22`.
- **Senegal `2021-22` `s16bq03b` unit-card shift (`Senegal/_/CONTENTS.org` lines 2328–2425, GH #2485)**: `s16bq03b` uses the 10-code parcel-manure card (no `Tonne` code -> 0 `Tonne` rows in `s16b`), whereas `s16a` still carries `Tonne`.
- **CotedIvoire `2018-19` floors & `2021-22` damaged households (`CotedIvoire/_/CONTENTS.org` lines 2539–2550, 2655–2680, 2792–2820)**: GH #2426 decoded `s16bq03a == 350` Kg (4,442 rows) and `3,650` g (109 rows), which accounts for the shift in the `Kg` denominator relative to the pre-#2426 `#1445` baseline (`75.05%`); 2 non-inorganic `Tonne` rows in `2021-22` drop on duplicated keys of the 38 damaged households.
- **Togo `2018` source directory (`Togo/_/CONTENTS.org` line 641, 709, 2164)**: `2018` files live under `2018/Data1/`, not `2018/Data/`.
- **EHCVM `s16a` parcel-area rules (`Benin/_/CONTENTS.org:1063-1068`, `CotedIvoire/_/CONTENTS.org:1601-1614`, `Togo/2021-22/_/plot_features.py:7-8`, GH #327)**: `_parcel_area_array` is modelled on `plot_features_for_wave`: (i) filtering `s16aq02.notna() & s16aq03.notna()` when present, (ii) gating `s16aq47` on `s16aq45 == 1` (falling back to `s16aq09a/b` when `s16aq45 != 1`, e.g. Togo `2021-22` where `s16aq47` is filled on unmeasured rows), and (iii) clamping `(area > 0) & (area <= 1000.0)` ha so square-meter `s16aq47 > 1000` values (`16.7%` / `20.3%` in Benin, `1,900` of `10,697` in CotedIvoire `2021-22`) become `NaN` rather than 10,000x-inflated hectares. A farm's area is the sum of its parcels with a usable area, so it is partial where one has none.
- **`post2214_s16b_all_tonne_pos` vs `served_hh_tonne_all_pos`**: `ml6_s16b_summary` names the post-GH `#2214` raw `s16b` count `post2214_s16b_all_tonne_pos` to distinguish it from `served_hh_tonne_all_pos`, which can be lower by `+1`/`+2` on non-inorganic rows due to wave-script `#2343` organic-98 masking (`Benin 2021-22`: `158` vs `157`) or core key-collision deduplication on the 38 damaged households (`CotedIvoire 2021-22`: `268` vs `266`).
- **ML6 (`A6 c`), ruled for Mali 2017-18 only (`Mali/_/CONTENTS.org` lines 5312–5395)**; applying it to EHCVM is a simulation: (1) exact household-report unit reunion (`atol=1e-6`; a `Tonne` anchor confirms the record and is not withheld), (2) `dose > p99(Kg dose)` withholding (`Quantity = NA`, `u = Tonne`; rows without area are not withheld), (3) remaining rows kept as `Tonne`.
- **A household total need not equal its parcels' amounts** (`Burkina_Faso/_/CONTENTS.org:4256-4258`): the form's checks "do not establish that Q16B.03a must equal a sum of parcel amounts." An exact match is evidence; its absence is not evidence of an error.
- **What this audit compares**: amounts in one unit only. A parcel sum is formed only when every parcel report uses one recorded unit, and household organic manure is compared with neither parcel manure code. A `Tonne` anchor with no usable price, or no kilogram reference price, is `indeterminate`: not confirmed, and not kept.

## §4 Invariants & assumptions
- **No build path reaches the module**: `lsms_library/_ehcvm_tonne_plot_inputs_audit.py` MUST NOT be imported by any framework module, country module, wave script, or `_BUILD_TRANSFORMS` callable. Zero existing files under `lsms_library/` or `tests/fixtures/` are modified.
- **Non-mutating counterfactuals**: counterfactual `nitrogen_kg` simulations operate on deep/fresh copies in memory and never mutate served DataFrames or parquets.
- **A `Tonne` anchor is often the same report twice**: EHCVM households frequently record `s16bq09b == Tonne` beside `s16bq03b == Tonne`, so a slip in one can be a slip in both. The audit therefore splits anchors by price against the wave's median CFA per kilogram: at or above 200x (consistent with a price per tonne), 15 to 200x, and below 15x. The bands, the pooled `p99(Kg dose)` and the partial farm areas are heuristics chosen here. Gated and un-gated variants are reported side by side.
- **Privacy & synthetic-ID hygiene**: unit tests use non-numeric prefixed synthetic IDs (`'syn_ea_*'`, `'syn_hh_*'`); zero real household IDs or absolute host/scratch paths appear in any tracked file.

## §5 Reuse decision
| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Served `plot_inputs` / `plot_features` reads | reuse `Country` / `Wave` | Standard cached API; load once per country |
| Raw `s16b` / `s16a` reads | reuse `get_dataframe` + `countries_root` | Sanctioned IO only (STANDING.md §4) |
| `Nitrogen_kg` totals (served & counterfactual) | reuse `transformations.nitrogen_kg` | The library's own N-share and unit conversion |
| Site Q on `Tonne` rows | reuse `quantity_audit.audit_quantities` / `quantity_reports` | Runs the exact production screen without reimplementing its ladder |
| EHCVM `Tonne` ML6 + CFA unit-value triage & counterfactual simulator | new (`lsms_library/_ehcvm_tonne_plot_inputs_audit.py`) | Mali's ML6 helper is wave-private to EAC-I `Q7D.26`/`s7b`; EHCVM `s16b`/`s16a` needs a standalone, unimported pre-ruling audit module |

## §6 Open questions for the human
1. **Burkina Faso served `s16a` parcel `Tonne` rows**: they carry `61.37%` of `2018-19` and `58.91%` of `2021-22` Panel parcel `nitrogen_kg`. Should they be reviewed first, by a rule or line by line as in GH #2214? What a parcel row and a household total can say about each other is limited (§3).
2. **`Tonne` anchors**: if an ML6-style rule is ever applied to EHCVM, should an anchor whose price is at or above 200x the wave's median CFA per kilogram be exempt from dose withholding? Examples: Burkina `6.4 t` NPK at `293k CFA/t`, CotedIvoire `1.0 t` NPK at `320k CFA/t`, Togo `0.2 t` NPK at `250k CFA/t`.
3. **Anchors priced between 15x and 200x** (CotedIvoire `16` in `2018-19`, `4` in `2021-22`; Benin `1` and `2`): line-specific review as in GH #2214, or leave as recorded?

---
### Phase 3 — verification
- `lsms_library/_ehcvm_tonne_plot_inputs_audit.py`: no library module or build script imports it and no `_BUILD_TRANSFORMS` closure reaches it. Cache hashes were not compared.
- The difference between the raw and the served `Tonne` counts has more than one source (GH #2214, GH #2343, repeated keys of CotedIvoire's damaged households); the audit does not split it fully.
- Verdict counts `(reunited, confirmed, withheld, kept; indeterminate)` for `s16b` inorganic rows, household grain, price-gated, held sources, 2026-12-31:
  Burkina Faso `2018-19` (2, 12, 0, 2; 0), `2021-22` (0, 0, 0, 1; 0); CotedIvoire `2018-19` (3, 117, 2, 35; 8), `2021-22` (3, 63, 1, 52; 14); Benin `2018-19` (4, 6, 0, 29; 13), `2021-22` (3, 5, 2, 75; 24); Senegal `2018-19` (0, 10, 0, 3; 0); Togo `2018` (0, 0, 2, 1; 0). Before this revision the indeterminate rows were counted as confirmed or kept. The simulated `nitrogen_kg` totals did not move, because only reunited and withheld rows change a total.
- Removed in review: "most are genuinely tonne-priced", "co-miscoded", "falsely withheld" and "remaining mis-coded" as conclusions; a verdict of `confirmed_tonne` or `kept` where the price or reference was missing; comparisons between unlike units or manure kinds; the explanation of why Site Q names few `Tonne` rows.
- `tests/test_gh1482_tonne_plot_inputs_burkina_nonisa.py`: offline tests on synthetic frames and 4 `@pytest.mark.requires_s3` tests on the held sources.
