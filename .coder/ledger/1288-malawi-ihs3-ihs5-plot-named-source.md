# Prior-Art Ledger — the two remaining Malawi plot helper imports (#1288)

**Search tier used:** ripgrep and exact Git tree reads.

## §1 Task, restated

Bind the actual IHS3 2010–11 and IHS5 2019–20 plot recipes to the same configured country source already included in their plot Wave and Country identities. The bare named import is the same path fault established independently on IHPS 2013–14. These two waves need their own source and visit-grain acceptance.

## §2 Existing machinery

- `_exec_declared_source_module` and its exact ordinary IHS4 and IHPS plot callers are the implementation prior art. Reuse the same lexical Wave-to-country path and the same single existing export.
- Existing `Wave._input_hash` and `Country._table_cache_hash` own the configured country source. Keep the cache implementation, Make recipes and separate Country compiler.

## §3 Definitions & conventions in force

Malawi `_/CONTENTS.org` §plot_features governs IHS3 Full_Sample Module C/D keyed by `case_id` and `ag_c00/ag_d00`, with recorded acquire `ag_d03`. IHS5 pairs the cross-sectional and Panel C/D components with distinct `cs-19-` plus `case_id`, or native `y4_hhid`, and `gardenid_plotid`. Its D file has no acquire field: a respondent ID is not tenure. Follow STANDING.md §§2–4.

## §4 Invariants & assumptions

No changes to the data registry, source paths, restricted IHS4 reader, area and category rules, acquisition semantics, key normalization, default coverage, or managed output. Keep each tested variant separate, and do not add 2004–05 or 2024–25 coverage or change #1275.

## §5 Reuse decision

Reuse the same generated test family's clean ordinary Wave check. Expand it to the IHS3 Full_Sample and separate IHS5 components with independent key/area/tenure assertions, and keep the previously checked IHPS case. No old import cache is constructed in these new tests.

## §6 Open questions for the human

None for the two documented load bindings.

### Phase 3 — verification

- Both Wave loaders — OK (§§2–4). Exact recipe bytes preserved from WAVE through output. The declared-source assertion fails only for the two bare baseline imports and passes for all three after repair.
- Three ordinary generated Wave checks — OK (§§1, 3). Each has two independent configured helper variants with different opening keys and exact typed results except the deliberate irrigation marker. IHS3/IHPS retain acquire and distinct plot keys; IHS5 protects both components, unchanged area and missing acquire-derived values.
