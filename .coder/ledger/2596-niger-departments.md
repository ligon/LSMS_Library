# Prior-art ledger for GH #2596

Search tier used — ripgrep and git history at 11b02eb7ae.

## §1 Task

In Niger's 2011–12 ECVMA, read the department in
`cluster_features.District`. Preserve the sampling categories in
`sample.strata`. Check the results at household and survey cluster level.

## §2 Existing machinery

| Symbol | Source | Test and intended use |
|---|---|---|
| `cluster_features.df_main` and `df_geo` | `Niger/2011-12/_/data_info.yml`, GH #323 | `test_niger_cluster_features_geo.py`. Change the household input and keep the left join on the enumeration area. |
| `cluster_features` | `Niger/2014-15/_/data_info.yml` | The second survey reads the analogous cover items. Compare the two surveys on the design cluster. |
| `Country._apply_categorical_mappings` | `lsms_library/country.py` | Extend `Region` and `District` in the existing Org file. `test_gh812_ehcvm_strata.py` also checks the companion `strata` mapping. |
| `Country._add_market_index` and `_valuation_geo` | `lsms_library/country.py` | Exercise the existing household market join and district price estimates. |
| `sample.strata` | `Niger/2011-12/_/data_info.yml`, GH #812 | Continue to use the producer's `strate` in the welfare file. |

## §3 Definitions and conventions

See `STANDING.md` §3, `lsms_library/data_info.yml` and
`Niger/_/CONTENTS.org` on GH #679 and #812. The boundary note states
“Do not compare District across this boundary.” The earlier recipe read
a sampling stratum in one round and a department in the other. Both
releases of the first cover agree on the codes. The first visit of the
second survey provides a comparison for all 270 grappes.

## §4 Invariants

See `STANDING.md` §4 and the GH #323 and #812 checks. Preserve all
grappes and their offset coordinates, Region, Rural, the 25 sampling
strata, household identifiers, weights, links and every reported bill.
Treat the EHCVM classifications separately (GH #2616). Tracked
households' first-visit geography in 2014–15 is a separate question
(GH #2626).

## §5 Reuse decisions

Use the existing cover and the Org label dictionaries. No new
transformation or geographic crosswalk is required.

## §6 Maintainer decisions

Use the 35 departments and preserve the strata. Quantify which optional
estimates change when grouping by District.

### Phase 3 — verification

- `df_main` and the Org tables — OK (§§2–4). The two covers and served
  districts agree across all 270 clusters. The raw settlement codes
  and the region names reproduce the earlier classifications.
- `sample.strata` — OK (§4). All 25 labels remain. Of 3,968 sample
  rows, 3,051 have a different department label from their stratum.
- `_valuation_geo` — OK (§§2, 4). The before and after builds agree
  exactly with the projection. Ten median estimates change by a net
  +5,066.16 CFA and three purchase-gap estimates by +34.79 CFA. With
  the ordered own, median and purchase-gap rules the net is +5,102.62
  CFA across 12 rows. Do not add results across alternatives. Both
  unvalued expenditure totals and purchased amounts remain identical.
- The first CI run exposed a second use of District in seed prices.
  On the maintainer's instruction, retain the existing price rule and
  compare the two geographies with the same `crop_expenditures.build`
  inputs. Replacing the departments with the 25 original strata reproduces
  25,962,303 CFA. The departments give 25,661,146 CFA. The count of
  5,563 priced uses, all quantities and payments stay fixed. The guide
  and tests now cover the estimates for both groupings.
