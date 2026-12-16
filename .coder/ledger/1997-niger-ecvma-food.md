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

Verification pending against §§2–5.
