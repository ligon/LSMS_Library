# Malawi strata by sample component (#1577)

## §1 Task

Record what `sample().strata` holds when two sample components share
one wave. Keep values, sampling weights and the existing whole-wave
interface intact. The approved scope is Malawi 2016–17, 2019–20 and
2024–25.

## §2 Prior art

At e80d40a56, checked #1577, #1704, the earlier rulings in Malawi's
country notes, the sample skill, and the existing sampling tests.

| Existing mechanism | Use |
|---|---|
| `SampleComponent` and the two cover selectors | Use the component after combining the files. A panel weight alone cannot identify a panel row. |
| `SamplingRecord` and `_check_served_strata` | Reuse the existing block including its evidence and controlled vocabulary for each component. |
| `Malawi::sample::ihps-stratum-by-baseline-ea` | Test the existing row filter and the stamp for 2016–17 and 2019–20 in both directions. |
| `ihps_strata` and `ihps_weight` | Preserve the additional panel information on interviews shared in 2024–25. |

## §3 Definitions

See STANDING.md, the sampling registry in `sampling.py` and the
`sample` definition in `lsms_library/data_info.yml`. The served field
and the sampling design have distinct provenance. The 2013–14 panel
file supplies six labelled strata by draw area. The 2024–25 panel
records the same categories with different spelling.

## §4 Constraints

Every component needs source, confidence and a locator (#1134). Reject
a simultaneous wave claim, incomplete or unknown components, and invalid
nested claims. Preserve single-wave and pooled reads, including the
815 shared interviews where the cross-section supplies `strata`.

## §5 Approach

Use a map keyed by the values of `SampleComponent`. Keep the ordinary
`strata_holds` property empty where there is no single answer. Compare
the complete component set to each sample and verify all six component
interpretations, the derivation selectors, and original cells.

## §6 Decisions

2026-12-27. The maintainer approved the component map and directed
spelling changes to the categorical mapping tables. Keep the two
complementary columns on overlapping interviews unchanged.
