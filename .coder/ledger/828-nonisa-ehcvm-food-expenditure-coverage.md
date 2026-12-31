# Prior-Art Ledger — #828 non-ISA EHCVM food expenditure coverage

> Per-task ledger inheriting the repo §0 baseline in `STANDING.md`,
> `CLAUDE.md`, `lsms_library/data_info.yml`, and the prior `#828` ledger
> `.coder/ledger/828-food-expenditure-coverage.md`.

**Search tier used:** ripgrep + git (floor).

## §1 Task, restated

Apply maintainer ruling R6 ("census, then extend", #828) to the ten
non-ISA EHCVM cells in #2760. The `food_expenditures(basis='total')`
disclosure uses the served wave key `2018-19` in Senegal, Benin,
Guinea-Bissau and CotedIvoire, `2018` in Togo, and `2021-22` in all five.
The Section 7B bindings are `Produced: s07bq04` and
`GiftQuantity: s07bq05`. The wave-specific questionnaire review in #2760
is the basis for `value_question="not_asked"`. Preserve all source answers,
served rows, values, valuation choices and defaults.

Review follow-up at `2da985e2f` found nine cells in the held acquisition
guard and eight in Country and pooled Feature checks. Verify all ten with
the staged releases, including Togo's `2018/Data1`. A separate replay with
panel preloading off showed that the synthetic reader rejected lazy map
requests in Benin and Senegal. Exercise those requests explicitly for #2748.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_REVIEWED_SOURCES` | `lsms_library/_food_expenditure_coverage.py:103` | Registry of reviewed `(country, t)` cells mapped to per-role provenance records (`produced`, `inkind`) | `tests/test_food_expenditure_coverage.py` | **extend** (add 5 countries / 10 cells) |
| `_SOURCE_FILES` | `lsms_library/_food_expenditure_coverage.py:50` | Original `#1891` six ISA EHCVM cells (`Burkina_Faso`, `Mali`, `Niger`) | `tests/test_food_expenditure_coverage.py:398` (pins exact 3-country set) | **reuse** unchanged |
| `_QUANTITY_FIELDS` | `lsms_library/_food_expenditure_coverage.py:66` | EHCVM Section 7B non-purchase quantity fields `{"produced": "s07bq04", "inkind": "s07bq05"}` | `tests/test_food_expenditure_coverage.py:424` | **reuse** |
| `_role` / `_roles` | `lsms_library/_food_expenditure_coverage.py:72,87` | Validate the provenance vocabulary for each role | `tests/test_food_expenditure_coverage.py:438` | **reuse** |
| `_reviewed_sources` / `_observe_expenditure` / `_count_coverage` / `_attach_coverage` | `lsms_library/_food_expenditure_coverage.py:310,451,459,561` at `2da985e2f` | Post-read observation, counting, `attrs['food_expenditure_coverage']` attachment, and warn-once `FoodExpenditureCoverageWarning` | `tests/test_food_expenditure_coverage.py` | **reuse** unchanged |
| `ehcvm.food_acquired_ehcvm` / `ehcvm.food_acquired_with_unit_weights` | `lsms_library/ehcvm.py` | Wave `mapping.py::food_acquired` producers serving `s='produced'` (`s07bq04`) and `s='inkind'` (`s07bq05`) with `Expenditure=NaN` | `tests/test_ehcvm_7day.py` | **reuse** unchanged |
| `Country._FOOD_DERIVED` / `Feature('food_expenditures')` | `lsms_library/country.py`, `lsms_library/feature.py` | Post-read dispatch and Feature coverage handoff | `tests/test_food_expenditure_coverage.py` | **reuse** unchanged |
| `Country._compute_panel_ids` | `lsms_library/country.py:12057` | A dictionary result for `panel_ids` requests `updated_ids` too, even on lazy access | Synthetic reader regression below | **reuse** unchanged |

## §3 Definitions & conventions in force

- **Derived tables & post-read disclosure**: per `STANDING.md §2–§3`,
  `.coder/ledger/828-food-expenditure-coverage.md`, and
  `lsms_library/_food_expenditure_coverage.py` module docstring. Disclosure
  is counts-only on read, fires only on explicit `basis='total'`, and
  never alters default or `basis='purchased'` frames or warnings.
- **`value_question` vocabulary**: closed tuple
  `("not_asked", "no_released_value_field")` in
  `lsms_library/_food_expenditure_coverage.py:69`. `"not_asked"` requires
  direct verification of a held questionnaire for that exact wave showing
  no money field for `7B.04` / `7B.05`. Release labels alone support only
  `no_released_value_field`. Counts cannot establish what was asked.
- **Grain** per `transformations.py:5334–5348,5374–5391` and
  `country.py:5096–5151` at `2da985e2f`. Count served acquisition positions
  by country, wave and role before dropping or summing expenditures.
  Qualifying gaps have finite positive quantity, no money-unit marker and
  missing expenditure before and after any requested valuation. Sample
  supplies `v` at finalization. Neither household weights nor the number of
  distinct households enters these counts.
- **EHCVM Section 7B accounting identity (GH `#876`)**: per each country's
  `_/CONTENTS.org` ("food_acquired: one row, two windows") and
  `tests/test_ehcvm_7day.py`: `s07bq04` is served as `s='produced'` and
  `s07bq05` as `s='inkind'`, both with `Expenditure=NaN` because EHCVM
  Section 7B asks money only on `(7B.08)` last purchase (`s07bq08`).
- **Country-specific wave paths & idiosyncrasies** (from each country's
  `_/CONTENTS.org`):
  - Senegal's `2018-19/_/food_acquired.py` is inactive. Both waves use
    `mapping.py::food_acquired`. The later wave withholds per-capita salt.
  - Benin's 2018–19 mapping can combine food codes. Its cross-wave unit
    weights concern physical quantities. Sample weights have a separate use.
  - Togo binds `2018/Data1/s07b_me_tgo2018.dta` and
    `2021-22/Data/s07b_me_tgo2021.dta`. The later wave's regional factor
    adjustment concerns the consumption quantity.
  - Guinea-Bissau's 2021–22 rounded quantities leave 685 `s='other'`
    rows with missing quantity under the never-purchased rule. They fall
    outside both reviewed roles.
  - CotedIvoire binds `2018-19/Data/Menage/s07b_me_CIV2018.dta`.
    In 2021–22 the H rule retains 2,722 produced and 2,045 in-kind rows
    with quantity and expenditure withheld. Only the served denominator
    includes those rows. The four earlier CILSS waves have no `food_acquired`.

## §4 Invariants & assumptions

- Repo-wide invariants per `STANDING.md §4` (sanctioned IO only; no
  in-tree `.parquet` writes; pandas 3.0 safe).
- `_SOURCE_FILES` MUST remain `{"Burkina_Faso", "Mali", "Niger"}` —
  `tests/test_food_expenditure_coverage.py::test_reviewed_scope_matches_the_shipped_wave_bindings`
  pins this exact set for the original `#1891` cells, while `_r6_cells()`
  automatically discovers all cells added to `_REVIEWED_SOURCES` outside
  `_SOURCE_FILES`.
- **Zero cache-hash movement**: `_food_expenditure_coverage.py` is
  post-read only and must not appear in any `_BUILD_TRANSFORMS` closure,
  `Country._table_cache_hash`, or `Wave._input_hash` across all countries.
- Default and purchased calls keep identical frames without this disclosure.
  On explicit total, a gap surviving valuation and result selection adds
  `attrs['food_expenditure_coverage']` and one
  `FoodExpenditureCoverageWarning` without changing the frame.
- **No `assume_cache_fresh=True` / alternate-config leakage**: enforced by
  `_reviewed_sources` (`lsms_library/_food_expenditure_coverage.py:310–321`
  at `2da985e2f`).

## §5 Reuse decision

| quantity / behavior | decision | reason |
|---------------------|----------|--------|
| 10 non-ISA EHCVM registry entries | **extend** `_REVIEWED_SOURCES` via `_roles(..., "7B", _QUANTITY_FIELDS, ...)` | Matches R6 precedent (`Ethiopia`, `Malawi`, `Mali 2014-15`, `Nigeria`, `Tanzania`) while keeping `_SOURCE_FILES` unchanged |
| Observation, counting, warning, Feature handoff | **reuse** existing `_food_expenditure_coverage.py` functions unchanged | Already handles `Country`, `Feature`, `basis='total'`, `NaN` quantities (`CotedIvoire 2021-22`), and `s='other'` (`Guinea-Bissau 2021-22`) |
| Tests for the 10 cells | **extend** `tests/test_gh828_nonisa_ehcvm_food_coverage.py` | One wave list across the acquisition, Country and pooled guards. Serve empty maps only for the two lazy panel methods. Recompute fingerprints across the registry mutation. |

## §6 Open questions for the human

- Keep #828 open. Decisions about partially valued surveys, unchecked
  caches and the legacy fallback remain outside this follow-up.
- For Benin 2021–22, `Benin/_/recall.yml:36` and
  `.coder/coverage/food_recall.csv:3` locate the Section 7B heading in the
  vague 1 form at PDF page 43. Review of the form
  `ben_ehcvm2_qnr_men_excel_vague1.pdf` located questions 7B.04–05 and
  7B.08 on PDF pages 37–43 (printed pages 33–39). Printed page 37 is
  PDF page 41.

---
### Phase 3 — verification

**Prior report at `2da985e2f` (parent `fc42f3ab4`).** The original ledger
reported 0/640 country, 0/2,767 wave and 0/18 transform changes, 110
existing tests and 16 new offline tests. Its ten held tests covered nine
acquisition cells and eight cells through Country and Feature. The
follow-up below measures a bounded set of keys and does not repeat that
corpus-wide comparison.

**Served census at `2da985e2f561419b7c25dc8ff7ee6f70840cc53d` (§§1–4).**
Using the staged private L1 and `Country.food_acquired`, I counted
positions independently of the coverage helper. In all ten waves zero
produced and zero in-kind rows had recorded expenditure. The purchase
column counts nonmissing values. The two nonpurchase columns count
eligible missing values as defined in §3. Each denominator includes
every served position in that role. No valuation was requested.

| Country | Wave | Purchases with value / served | Produced eligible / served | In-kind eligible / served |
|---|---|---:|---:|---:|
| Togo | 2018 | 67,438 / 83,213 | 19,170 / 19,170 | 10,213 / 10,213 |
| Togo | 2021-22 | 65,739 / 83,275 | 17,794 / 17,794 | 10,579 / 10,579 |
| Benin | 2018-19 | 133,126 / 147,512 | 22,192 / 22,192 | 18,645 / 18,645 |
| Benin | 2021-22 | 140,570 / 156,999 | 20,436 / 20,436 | 27,522 / 27,522 |
| CotedIvoire | 2018-19 | 182,891 / 218,224 | 43,432 / 43,432 | 35,289 / 35,289 |
| CotedIvoire | 2021-22 | 179,055 / 232,969 | 40,741 / 43,463 | 27,005 / 29,050 |
| Guinea-Bissau | 2018-19 | 77,155 / 90,381 | 22,726 / 22,726 | 13,818 / 13,818 |
| Guinea-Bissau | 2021-22 | 80,647 / 98,354 | 20,263 / 20,263 | 14,027 / 14,027 |
| Senegal | 2018-19 | 155,222 / 194,173 | 10,685 / 10,685 | 10,802 / 10,802 |
| Senegal | 2021-22 | 170,321 / 200,858 | 9,085 / 9,085 | 10,912 / 10,912 |

Togo 2018's `Data1/s07b_me_tgo2018.dta.dvc` has SHA-256
`f8070b24eebaabeb5d68d19bce6cb1d0f700c63eb2aef5bbb79e9c0e96898814`.
The `food_acquired` wave input hash is
`1e9419be2c7afd7ad7ba30120b6a7f48179692581dfc9535f24a4302f2d3d799`.
The private receipt binds all 31 wave-role counts to their sidecars and
wave hashes, including the 685 unvalued, ineligible `other` positions
in Guinea-Bissau. The public report matched all 20 reviewed roles.

The historical #876 gift counts in `_/CONTENTS.org` predate later changes.
Togo line 811 (“0 -> 10,212”) and Benin line 742 (“0 -> 18,632”) precede
the unit-size distinction in #1224. Senegal line 737 (“0 -> 10,917”)
precedes the salt exclusion documented at lines 1469–1472. The revised
counts above agree with `tests/test_ehcvm_7day.py:84–126`.

**Follow-up at `5aa2ddb56078f6747be54efed8b6c1ff5281aad8` (§§2–5).**

- A fresh process compared the five countries with the starting revision.
  Zero changes in 10 country keys and 24 wave keys for `food_acquired`
  and `sample` (including four CILSS samples), 18 transform closures and
  three combined fingerprints (food, sample, all). The in-process test
  also clears framework memos before comparing registry membership.
  The coverage module's executable syntax tree is unchanged.
- Building `sample()` explicitly and reading the acquisitions again from
  a fresh Country produced identical frames in all five countries. The
  samples had unique keys and varying weights. An invented weighted
  sample with repeated acquisition keys counted three produced rows
  across two households. Forcing lazy lookups on Benin and Senegal now
  returns both empty maps and still rejects a third, unknown method.
  This exercises the #2748 interaction without loading that branch.
- With standard conftest, 136 offline #828 and #1966 tests passed, plus
  49 controls for optional columns, clusters, purchase evidence, routing
  and valuation, and 84 argument, pooling and collision controls.
  With the staged data, 11 #828 tests (five acquisition, five Country,
  one pooled Feature) and 20 #876 role checks passed with no skips.
  The strict API audit passed.
- Country default and purchased frames matched exactly. Explicit totals
  matched the same calls with the registry lookup disabled. Togo 2018
  also passed alone. A separate pooled replay matched default, purchased
  and total frames exactly. Removing just the ten cells for the pooled
  total left its frame and purchase report unchanged. Each reviewed total
  with a remaining gap published one coverage warning and all expected
  role counts. The frame checks compare calls within this checkout.

### Failure checks in the food train

Use the same test boundaries for all ten cells and the pooled check.
Per §§2 and 4, compare frames with `tests.released_data.equal_frames`
and `check_exact=True`. Put the reads and comparisons below
`names_no_household` to keep failure reports free of survey values.
Only public country and wave arguments belong in the pytest entry point.

### Held checks after the combined review

An unexpected price result can raise pytest's own failure type. A
reader can emit Python logs and change its warning filter. Use the
#2810 guard on the public test entry point and retain the capfd drain.
For the ten known nonempty cells, also require delivered rows for every country and wave on both API paths.
