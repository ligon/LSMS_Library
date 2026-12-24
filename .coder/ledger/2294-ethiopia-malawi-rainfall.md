# Prior-Art Ledger - Ethiopia and Malawi household rainfall

Issues 2294 and 2292. Base `4c6257649`, 2026-12-23. Design:
`SkunkWorks/household_geovariables.org`; first stage: `2242-uganda-rainfall.md`.
Rulings 21 to 23 of 2026-12-23.

**Search tier used:** ripgrep + git floor (GitNexus not used).

## §1 Task, restated

Serve `household_rainfall` for Ethiopia as ruled, and for Malawi's panel households in
2016-17 and 2019-20, in Uganda's shape. No other served value changes.

## §2 Existing machinery

| symbol | path | decision |
|---|---|---|
| `melt_rainfall`, `RainfallSeries` | `lsms_library/household_rainfall.py` | reused, not edited (an edit would rebuild Uganda) |
| `_leaf.load_callable` | `lsms_library/_formatting_leaf.py` | how each country's `mapping.py` binds its hook |
| the derivation registry | `lsms_library/derivations.py` | reused for the withheld starts and the wave not served |
| `tests/released_data.py` | | reused for every test on released files |

## §3 Country notes in force

- `Ethiopia/_/CONTENTS.org`: nothing on rainfall; the 2013-14 and 2015-16 files are keyed
  on `household_id2`, which the id map takes to the first wave's id.
- `Malawi/_/CONTENTS.org`, 2026-12-11: a panel household that moved keeps its baseline
  area's `v`; cross-section ids carry `cs-YY-`.
- Added to both: "Household rainfall".

## §4 Decisions

- **Withheld starts are read, checked and then blanked**, with a key in a new optional
  column, `Derivation` ("withheld and registered as withheld", decision 3 of the design).
  Uganda does not declare it, and its frame is unchanged.
- **The average start is withheld too**, per the ruling's words. 2018-19's has the same
  defect as the yearly ones; none was found in 2011-12's.
- **2013-14 has no block.** A registry entry with 0 rows says why and returns the file's
  fields.
- **`LocationBasis` repeats the guide** for 2018-19, as the design settled, though the data
  show one value per area. The country notes say so.
- **Malawi's periods come from the labels.** The year in a name is the July-June year's
  end in both files; the start code counts from July.
- **Malawi's cross-section files, 2010-11 and 2013-14 are not wired**: not in this task.

## §5 Measured

Whole-country cold builds: before the merge of development, against its base `4c6257649`.
After them the `Derivation` line left Ethiopia's scheme, a comment line changed and the
merge moved the Ethiopian blocks beside `cluster_features`. The hash probe and the tests
below were repeated on the merged tree, against development `490f2beb8`.

- Ethiopia 26 tables (3,580,062 rows) and Malawi 26 (7,863,728 rows): frame-equal, with
  the same `attrs` and warning kinds.
- New rows: Ethiopia 15,668 / 19,816 / 40,824 / 19,560 = 95,868; Malawi 15,048 / 19,068 =
  34,116. Neither warns. Every household is in `sample()`.
- `Country('Uganda').household_rainfall()`, `Feature('household_rainfall')(['Uganda'])`
  and Uganda's and Tanzania's `household_geovariables`: frame-equal, columns and `attrs`
  included.
- Hashes: 56 of 581 country-table (Ethiopia 28, Malawi 28), 308 of 2,447 wave (140, 168),
  2 of 38 framework-import, 0 of 51 `build_transforms_fingerprint`. No other country. The
  same counts before and after the merge.
- `Feature('household_rainfall')()`: 176,508 rows, three countries. It drops Malawi's
  all-blank `Product` and `NormalPeriod` before the join, with the usual warning.
- Malawi's yearly totals against the same wave's cross-section file, district medians:
  correlation 0.92, 0.96, 0.98 and 0.97; median gap 6 to 20 mm.
- Mutants on the hooks and the declarations: 20 of 21 caught, one of them (the 2013-14
  rule serving rows) only after a check was added. The last reorders two series, which the
  melt sorts.
- Tests: 558 files that name either country or read a schema, before the merge: 15,532
  passed, 15 failed. Twelve were pins the new table broke, now updated: Uganda's column
  list, the feature vocabulary (required from three countries on), the rule that no scheme
  names a derivation, and two Malawi files whose fixtures copy the hook files. One, in
  `test_gh1906_feature_audit_harness.py`, passed on rerun. Two, in
  `test_gh1062_uganda_sibling_writes.py`, fail on the base too in this environment.
- `test_table_structure.py` has one check that needs a warm cache; it fails on an empty
  data root.

## §6 For the maintainer

- `household_rainfall` is now in the coverage vocabulary, so countries that do not declare
  it grade `undeclared`.
- 2011-12's average start, 2018-19's `LocationBasis`, and Malawi's other files are open
  choices (PR text).
