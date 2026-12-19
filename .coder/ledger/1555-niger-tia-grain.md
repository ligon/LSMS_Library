# Prior-Art Ledger — GH #1555, Niger's Tia of grain

**Search tier used** — ripgrep + git floor at 41b106c9f, including #1452's ledger,
Niger's country history and the R38 measurement scripts.

## §1 Task, restated

For Niger 2018-19 only, implement @ligon's 2026-12-13 ruling (a) on GH #1555.
Serve a registered `crop_production.Quantity_kg` line total when a positive
harvest in Tia, recorded as Grain, has a food NSU Tiya weight by the R38
method. Retain the native quantity, unit and state. Disclose that the
restriction followed inspection of the validation data and that totals
remain partial.

## §2 Existing machinery

| symbol | path at base | role and tests | decision |
|---|---|---|---|
| `_crop_maps`, `_crop_conditions`, `_finish_crop_production` | Niger/_/niger.py:529,614,642 | Crop and unit labels, pooled state, unique production key and nullable kg. Tests in test_niger_crop_production_condition.py and test_niger_crop_survey_kg.py | reuse |
| `nsu_unit_weights`, `nsu_product_crosswalk` | lsms_library/ehcvm.py:1061,1164 | National kg by latest product × unit × size key, ordered label matches. test_ehcvm_unit_weights.py | reuse |
| `_nsu_walk`, `_nsu_read` | lsms_library/ehcvm.py:1219,1256 | Food labels from section 7 and food size codes. See .coder/ledger/1452-ehcvm-survey-unit-weights.md | use the component functions above because harvest asks no size and records section 16C crops |
| `derive_survey_kg_estimate`, registry and inputs | Niger/_/niger.py:1069, Niger/_/derivations.yml:469, Niger/2018-19/_/mapping.py:515,591 | 2021-22 survey estimate identity and precedent for wave-specific disclosed computation. test_niger_crop_survey_kg.py | retain identity, add distinct 2018-19 rule |
| `scan_script_data_refs`, `_input_hash`, `_table_cache_hash` | lsms_library/local_tools.py:3898, lsms_library/country.py:2144,6083 | Literal source dependencies and parent hash | reuse, verify the sibling-wave sidecar |
| `harvest_kg_factors`, `harvest_kg`, `yield_kg` | lsms_library/transformations.py:5476,5957,6363 | Consume line totals directly, metric rung preserved. test_niger_crop_survey_kg.py | reuse unchanged |

## §3 Definitions & conventions in force

- STANDING.md §3 and §4, AGENTS.md “Derived values” and
  SkunkWorks/derived_values.org “What the corpus already does” and “Raw-input retrieval”.
- lsms_library/data_info.yml:1640, `Quantity_kg` — “The harvest of this LINE in kilograms”,
  “OR, where a ruling says so, `Quantity` times the survey's own SHIPPED conversion table
  at the line's native key.”
- Niger/_/CONTENTS.org:2471,2540,2608,3073 and 4892–4980 (R38).
  “2018-19 has no such column: its =s16cq16c= is the sold state.”
  The 2026-12-13 ruling on GH #1555 supersedes R38's “They are not implemented”
  only for Tia of Grain.
- GH #1555 ruling and R38's `r38_measure.py`, `r38_checks.py` and `r38_extra.py`
  fix the validation population, size priority and interpretation.

## §4 Invariants & assumptions

- Niger/2018-19/_/crop_production.py:53–71 and Niger/_/CONTENTS.org:2471,4970.
  Gate on native harvest `s16cq12b` Tia and `s16cq12c` Grain. Served
  `shelled` combines Grain and Décortiqué. Codes 8 (Tia), 3 (2021 Tiya)
  and 512 (NSU Tiya) belong to different vocabularies. Keep sold quantities
  and states separate.
- R38 compares two estimates. Rerunning its recorded tools before implementation
  reproduced 3,959 Tiya/Grains lines in 2021-22, 97.1963% within 2×,
  median |log ratio| 0.112807, and 2,549 covered Tia/Grain lines in 2018-19.
  Selecting the state after seeing results and transfer across waves are
  assumptions to surface. The producer's exact factors and 16C recipe take precedence.
- Missing support stays missing with no derivation. Preserve surveyed totals
  in the other waves, 2018-19's own 36 metric lines (36,695 kg),
  index, sales and all quantities. No residual conversions from sibling rows.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| Tiya kg by crop | reuse EHCVM NSU reducers and label matching, new 16C selection | R38 uses NSU product labels with Niger's harmonize_food. For each matched product prefer Entier, taille unique, Moyen, then median over available sizes. Median across matched products with evidence. |
| 2018-19 line kg | extend the existing script with a wave-local registered function and inputs | Neither the food size rule nor the 2021-22 identity applies. Expose raw crop, amount, unit, state and the supporting NSU evidence. |
| Served provenance | extend Niger/_/derivations.yml, reuse the harvest ladder | Only supported totals carry the new key, and no KgFactor is needed. |

## §6 Open questions for the human

None blocking. The 2026-12-13 decision resolves the measurement gate. A producer
release could supersede these estimates.

---
### Phase 3 — verification

- `_tia_weights`, `tia_grain_rows` — OK (§§2, 5). The real crop crosswalk
  matches 1,005 lines by label and 1,544 through harmonize_food. All eight
  products have Entier measurements. Of 16 lines using 2021 weighings,
  seven depend on one stratum per product. A synthetic check distinguishes
  a missing Tiya weight from an absent product and exercises all size
  fallbacks, including the median across several products.
- `_tia_grain_candidates`, `derive_tia_grain_kg`, `inputs_tia_grain_kg` and
  the `tia-grain-nsu` registry entry — OK (§§3–5). A native-code oracle and
  registry replay agree exactly on 2,549 totals for 80,602 Tia. The 62
  candidates without a crop match remain missing. Synthetic inputs separate
  the harvest state from the sold state and the harmonized level.
- 2018-19 `crop_production.py` and `Derivation` — OK (§§2–5). Changing
  the sibling NSU source fingerprint moves this wave's crop hash and its
  parent. The implementation itself requires a Niger re-warm. Cold
  all-wave and singleton builds, warm reads and the Niger Feature slice
  preserve the keys, all other fields, all other rows and warnings.
  Of 49,042 rows, 13,717 are in 2018-19. The partial harvest rises from
  36,695 to 228,989.07 kg, including 192,294.07 estimated kg. Other waves
  stay exact. The 2021-22 comparator is 2,954,596.86 kg on both builds.
- The harvest and price screens — OK (§4). No estimate enters a sibling
  row or has a price-implied comparator. Of the original 35 plots with
  yields, two also have a converted Tia line. The other 33 yields are
  unchanged. The new plot count is 2,059.
- Targeted tests including native source reads, registration, survey kg,
  fields, sales, observations and price checks passed with no skipped
  cases. The scripts used for R38 are listed in Niger/_/CONTENTS.org.
