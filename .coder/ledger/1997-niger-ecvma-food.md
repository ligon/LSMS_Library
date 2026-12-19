# Prior-art ledger for Niger ECVMA household food (#1997)

2026-12-16, base ade1c0a45. Search used git and ripgrep. GitNexus is unavailable.
Inherits STANDING.md §§2–4 and AGENTS.md (also CLAUDE.md) for the API and I/O.

## §1 Task

Expose Niger's two ECVMA seven-day passages in each of 2011-12 and 2014-15
through food_acquired. Keep the purchase, own-production and gift answers at
their native recall grain. Preserve EHCVM results and the existing sample.

## §2 Existing machinery

| Anchor in lsms_library | Behavior and test |
|---|---|
| countries/Niger/_/niger.py:19,506,1652,2098 | i, fill_missing_u, _na_exact and _community_prices_maps. See test_niger_2014_15_extension_key, test_niger_u_sentinel, test_niger_value_sentinels and test_niger_food_label_drift. |
| countries/Niger/_/mapping.py:18 and country.py:3507 | Wave-specific food hooks override country defaults. Read through YAML, local_tools.get_dataframe:2401. See test_burkina_faso_2014_passages and test_gh926_niger_curated_labels. |
| build_transforms.py:37,144,740 | Total-minus-own reshape, independent positive-measure filter, and add_visit_level. See test_gh905_vectorised_min_count_sum and test_burkina_faso_2014_passages. |
| country.py:4424,11124 and transformations.py:2698,3893,4070,4218 | Sample join, runtime derivations, pooled kg ladder and native prices. See test_962_unit_sentinel, test_food_prices_units_kwarg and test_food_expenditure_coverage. |
| feature.py:918 and recall.py:743 | Feature aligns to common grain. ask_shortfall bounds incomplete recall from a delivered visit level. See test_burkina_faso_2014_passages and test_recall_period. |
| scripts/promote_recall_records.py:164,222 (repo root) | Generate recall.yml from food_recall.csv and the delivered visit registry. See test_recall_record. |

## §3 Definitions

- data_info.yml:107,2010–2052 defines s and visit, including “A single-recall
  wave gets `visit = 1`”. AGENTS.md §Derived Tables and recall.py:619–665
  define wave-derived totals and optional period scaling.
- Niger/_/CONTENTS.org §§GH #679, #1247 and #842 define the household
  key, separate ECVMA and EHCVM panels and “=u == 'Unknown'= is NOT a unit”.
  #865 uses “The literal value only, never a range”.
- ECVMA household questionnaires, sections 13 (2011) and 12 (2014),
  distinguish purchased food consumed from the other two source blocks.
  Check the held forms and fields against all four files.

## §4 Invariants

Retain the 2014 EXTENSION before panel linkage. Use sample for v. Preserve
bills independent of positive quantities. Keep absent passages absent.
Preserve source units, prices and raw amounts without annualization. No
borrowing raw codes across programmes. Check every change in EHCVM due to
the common visit shape and #1487 pooled conversion, including subsets.

## §5 Reuse decisions

- Reuse country household conventions, labelled inputs and literal masks,
  canonical positive-measure filter, visit helper, existing period machinery,
  additive aggregation and price transforms. Extend the two YAML bindings,
  country index, label evidence and recall registry.
- New ECVMA reshape. The #876 EHCVM rule requires a total and last-purchase
  price. Mali 2014-15 drops passage and lacks own/gift money. Neither
  implements the three ECVMA quantity/unit/value blocks per passage.

## §6 Open questions

Check field widths, money sentinels, value-only entries, reported unit
labels, blank grids and passage coverage before choosing any masks. Report
ambiguous evidence and measured effects on comparability. Preserve the
existing #851 denominator and #1708 decisions.

### Phase 3

Verified on 5bde407a2 against ade1c0a45. The 2014 key uses all three
fields. Retained the grappe index for the common food schema and
checked every household against sample, including split-offs. Used
the full official product labels and two distinct numeric unit tables.
All four source grids and the Wave and Country results agree on 318,507
new rows including keys, units, values and quantities. All 12,838
value-only purchases survive, along with 149 whose quantities carry
missing codes. 307 quantity codes and 147 monetary codes become null
independently. Two disputed amounts remain, with warnings (GH #2025
and #2026). See CONTENTS.org for the code-specific evidence.

The existing EHCVM sample and all 239,878 acquisition rows are
unchanged after removing the required constant visit. The same is
true of every EHCVM payment, native quantity and native price. Under
#1487 two fallback kg factors move and one price per kg changes. The
sensitivity check used real household grouping since price inference
depends on it. Retained both nominal sack sizes (GH #2027).

The isolated country scan on both commits flags Aggregate-unavailable
when tested alone and the same two cluster_features grain warnings.
Country/Feature equality passed on default, total and week. All 122
initial source-free checks and the source regression passed. Promoted
two questionnaire-grade recall rows and updated the live count in
the guide per test_recall_period.TestCoverage.

Documented large stated quantities (GH #2028). The separate commit
67dc44301 withholds the inferred weight of Cube maggi / Unité alone
under the existing no_kg_factor.yml mechanism (GH #2029). All 11,173
matching lines have no direct weight, 5,275 and 5,898 by wave. The
counterfactual check kept all 547,212 other factors and sources intact.
The 6,858 prices per cube remain available in native units. A price
per kg cannot be computed for them. The final source-free selection
including the existing hold tests passed all 130 cases.

### 2026-12-16 review of Cube maggi in sachets (GH #2029, #2033)

The 531 Sachet lines use the same conflicting 2011 reference as
Unité. The 248 positive purchased unit values have median 250 XOF.
The 17 Kg reports imply a median 27.5 XOF/kg against 3,125 XOF/kg
from 1,295 Gramme reports. The latter convert directly but do not
enter the price-ratio baseline (transformations.py:1192–1236,1625).
No package size follows from these comparisons. Use the same
read-time declaration for both cells and leave the shared estimator
alone. In the full-evidence comparison to 5e059ef9c only the 531
Sachet factors change. All other 557,854 factors and sources agree.
The controls keep direct weights for either unit and quantities and
unit values for both. See CONTENTS.org for the reported-value versus
unit-price distinction and the visit-preserving fit advice (GH #2032).

### Review of missing codes in nullable columns

An absent unit supplies no evidence for the conditional 999 exclusion.
Only a recorded 99 does. A positive report requires an explicit Yes to
the consumption question. The existing Niger quantity checks use
`.eq(...).fillna(False)` to make these predicates independent of the
missing-value representation. The grouped tests cover all three blocks,
units 99 and 9, a blank unit and the unconditional 99,999 exclusion.
Before the change, eight nullable integer or float cases failed while
all four ordinary double-precision cases passed. The held Stata files
take the ordinary path.

### Fractional tiya labels in the unit audit

The #2055 data run found two labels matching the leading-digit rule in
`diagnostics.food_acquired_u_code_leaks`. Both MS12 passages give codes
22 and 23 the same fractional meanings on 03B, 04B and 05B. A half tiya
occurs on 2,362 acquisitions, a quarter on 501. Put the fraction after
the unit name in the 2014 household dictionary. Keep a separate key for
each fraction, all measured quantities and the original raw dictionaries.
The unchanged leak check now finds zero suspect labels. Comparing all
558,385 Country acquisition rows after the two label substitutions gives
an exact match, including the monetary fields. Tests exercise both
passages and all three sources alongside a full tiya.
