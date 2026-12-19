# Prior-Art Ledger — #1518 Nigeria plot area and harvest checks

**Search tier used:** ripgrep + git floor at 41b106c9f. Inherits STANDING.md §0.
Related ledgers are 587-nigeria-ph-plot-features-repair, 1899-nigeria-w4-ph-plot-areas,
1518-nigeria-w2-release-kg and 1518-nigeria-safe-harvest.

## §1 Task, restated

Implement [the 2026-12-13 ruling](https://github.com/ligon/LSMS_Library/issues/1518#issuecomment-7682544121)
in Nigeria's plot_features.Area. Treat a GPS reading below 10 m² including zero as
missing before the existing estimate fallback. Register the operation and trace
its operands, including cases that then have no area. Record the estimate matches
and the W1 valuation caveat. Verify the effect on harvest and yields, including
sample, PP/PH and farm sales, for Country and Feature cold and warm. Site Q is a
separate change. Q6 documentary acquisition belongs to #1978.

## §2 Existing machinery

Paths starting with _/ are relative to lsms_library/countries/Nigeria.

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| plot_features_for_wave | _/nigeria.py:2552–2752 | sect11a1 GPS first, convertible farmer estimate next, upper cap after both | #1287, #1288 | extend |
| _AREA_UNIT_TO_HA, SQM_PER_HECTARE | _/nigeria.py:2465–2484 | unit codes 5, 6, 7 and m² conversion | #587 | reuse |
| PP_QUARTER, PH_QUARTER, _data_path | _/nigeria.py:599–620,288 | round names and raw files under countries_root | #587 | reuse |
| ph_plot_features_for_wave, _fresh_ph_plot_features | _/nigeria_ph_plot_features.py:189–288 | W1–3 holdings, W4 fresh measurements | #587, #1899 | check separately |
| crop_production_for_wave, derive_hh_crop_sale_attachment | _/nigeria.py:1085,1605 | A3 and A3.ii, with separate farm rows | #843, #1433 | reuse |
| _crop_release_trace, _inputs_crop_release_kg | _/nigeria.py:4292–4411 | raw re-read and exact line alignment | #1518 W1/W2 | reuse pattern |
| derivation_inputs, call_inputs | lsms_library/country.py:4169, lsms_library/derivations.py:728 | invoke registered trace for one or all folders | test_derivations | reuse |
| harvest_kg_factors, harvest_kg, pp_ph_area_t, yield_kg | lsms_library/transformations.py:5476,5957,6280,6363 | aggregate the admitted lines and select area rounds | #1460, #1701 | reuse |

## §3 Definitions & conventions in force

- STANDING.md §3, lsms_library/data_info.yml:680–707 and _/data_scheme.yml:368.
  Area is “plot area in hectares (canonical unit)”, AreaUnit the “original survey
  unit before conversion to hectares”.
- AGENTS.md §Derived values, SkunkWorks/derived_values.org and _/derivations.yml
  (W1 rank withheld and W1/W2 release-table quantity estimates).
- _/CONTENTS.org §Heaps, ridges and stands (#860), §Default yield area (#1701),
  §W4 post-harvest plot areas (#1899) and §W1 release-table harvest kilogram estimate.

## §4 Invariants & assumptions

- STANDING.md §4. Preserve (t, i, plot_id), PP/PH membership, AreaUnit, native
  answers and unrelated columns. PP is the default denominator moved to PH.
  W4 PH admits only fresh positive GPS observations. W5 PH remains parked.
- W4 PP s11aq4a is a flag. Its estimate is s11aq4aa. W5 GPS is s11mq3.
  Code checks come from each wave's _/plot_features.py. Keep the wave script
  dependency paths intact (#1288, #1831).
- The 10 m² threshold applies to the GPS input alone, before fallback. It is
  a deliberate tolerance choice extending beyond #1957 Q2(i). Preserve the
  existing 1,000 ha cap and absence of local-unit conversion (#860).
- W2 code-0 and unmatched release lines remain missing. Never infer density.
  A3.ii attaches only to an unambiguous harvest. Farm-level rows carry no
  harvest. See _/CONTENTS.org §§W2 release-table estimate and W1 R32.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| hectares | extend local converter | No shared rule supports this Nigeria-only GPS threshold. Keep existing factors and order. |
| derivation and trace | new Nigeria registration, reuse country lookup | Separate screened observations from ordinary missing GPS and allow raw reconstruction including withheld rows. |
| harvest and yield | reuse | Verify unchanged kilogram and sale rules through existing transformations. |
| valuation | extend registry disclosure | The basin comparison is descriptive and supplies no independent rate. |

## §6 Open questions for the human

- Resolved after the separate raw census. The 29 PP observations in the ruling
  exclude four direct PH readings (3, 8.53, 0, 4.62 m², one in each W1–4).
  Apply the same rule to the four, superseding the #587 synthetic zero assertion
  while preserving its key and raw answer. W4's fresh positive measurement
  test still runs on the source before area calculation.

---
### Phase 3 — verification

- `derive_plot_area`, `plot_features_for_wave`, `ph_plot_features_for_wave` and
  `_fresh_ph_plot_features` — OK (§§2, 4–6). Independently recomputed all
  57,469 served areas from the held planting and harvest files. Relative to
  41b106c9f exactly 33 Area cells changed. No plot, original unit, native answer
  or other original field changed. The four PH readings include one fresh W4
  measurement on the same plot as the screened W4 planting reading.
- `_PP_PLOT_AREA`, `_plot_area_inputs`, `inputs_plot_gps_estimate`,
  `inputs_plot_gps_withheld`, and their registry keys — OK (§§2–5).
  Producer and reader bindings agree for all five planting scripts. The
  registered function replayed all nine estimates and 24 withheld areas
  from raw named operands, joined to Country and Feature after ID conversion.
- W1 release-table disclosure — OK (§5). With Q3 Yes on the comparison
  kilogram lines, the small and large basin ratios are 3.2064 and 2.0542.
  The W2 code-0 and unmatched groups (93 and 68) all have missing Quantity_kg
  and no harvest factor.
- Integration — OK (§4). Separate cold roots and warm processes for Country
  and Feature agreed. All 66,090 production lines, 48,149 harvest rows and
  49,089 sample rows equal base. Every plot and production row matched the
  sample cluster. Removing the 2,424 farm sales rows leaves harvest unchanged.
  On both land grains the PP route loses 19 yields, adds one and changes
  eight, all on screened keys. Direct PH loses one W4 yield. The mixed
  PP/PH request is still refused. All 25 Nigeria table hashes and the 122
  wave hashes probed for tables declared by each wave moved.
