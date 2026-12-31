# Prior-Art Ledger — #828 non-ISA EHCVM food expenditure coverage

> Per-task ledger inheriting the repo §0 baseline in `STANDING.md`,
> `CLAUDE.md`, `lsms_library/data_info.yml`, and the prior `#828` ledger
> `.coder/ledger/828-food-expenditure-coverage.md`.

**Search tier used:** ripgrep + git (floor).

## §1 Task, restated

Extend Maintainer Ruling R6 ("census, then extend", GH `#828`) of the
post-read `food_expenditures(basis='total')` nonpurchase-value disclosure
registry (`lsms_library/_food_expenditure_coverage.py::_REVIEWED_SOURCES`)
to the five non-ISA EHCVM countries (`Senegal`, `Benin`, `Togo`,
`Guinea-Bissau`, `CotedIvoire`, 10 `(country, t)` cells total: `2018-19`
and `2021-22` for all except `Togo` which uses wave key `2018` and
`2021-22`). All ten cells bind EHCVM Section 7B (`s07b_me_*.dta`) with
`Produced: s07bq04` and `GiftQuantity: s07bq05` and no value question for
own production or gifts (`value_question="not_asked"`, verified directly on
all ten held Section 7B household questionnaires). `CotedIvoire` 1985-89
CILSS waves do not declare `food_acquired` and are outside EHCVM Section 7B.
No values, rows, defaults, build inputs, or cache hashes change.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_REVIEWED_SOURCES` | `lsms_library/_food_expenditure_coverage.py:103` | Registry of reviewed `(country, t)` cells mapped to per-role provenance records (`produced`, `inkind`) | `tests/test_food_expenditure_coverage.py` | **extend** (add 5 countries / 10 cells) |
| `_SOURCE_FILES` | `lsms_library/_food_expenditure_coverage.py:50` | Original `#1891` six ISA EHCVM cells (`Burkina_Faso`, `Mali`, `Niger`) | `tests/test_food_expenditure_coverage.py:398` (pins exact 3-country set) | **reuse** unchanged |
| `_QUANTITY_FIELDS` | `lsms_library/_food_expenditure_coverage.py:66` | EHCVM Section 7B non-purchase quantity fields `{"produced": "s07bq04", "inkind": "s07bq05"}` | `tests/test_food_expenditure_coverage.py:424` | **reuse** |
| `_roles` / `_role` | `lsms_library/_food_expenditure_coverage.py:72,88` | Builds validated per-role provenance records (`value_question` in `VALUE_QUESTIONS`) | `tests/test_food_expenditure_coverage.py:438` | **reuse** |
| `_reviewed_sources` / `_observe_expenditure` / `_count_coverage` / `_attach_coverage` | `lsms_library/_food_expenditure_coverage.py:249,383,391,488` | Post-read observation, counting, `attrs['food_expenditure_coverage']` attachment, and warn-once `FoodExpenditureCoverageWarning` | `tests/test_food_expenditure_coverage.py` | **reuse** unchanged |
| `ehcvm.food_acquired_ehcvm` / `ehcvm.food_acquired_with_unit_weights` | `lsms_library/ehcvm.py` | Wave `mapping.py::food_acquired` producers serving `s='produced'` (`s07bq04`) and `s='inkind'` (`s07bq05`) with `Expenditure=NaN` | `tests/test_ehcvm_7day.py` | **reuse** unchanged |
| `Country._FOOD_DERIVED` / `Feature('food_expenditures')` | `lsms_library/country.py`, `lsms_library/feature.py` | Post-read dispatch and Feature coverage handoff | `tests/test_food_expenditure_coverage.py` | **reuse** unchanged |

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
  no money field for `7B.04` / `7B.05`.
- **EHCVM Section 7B accounting identity (GH `#876`)**: per each country's
  `_/CONTENTS.org` ("food_acquired: one row, two windows") and
  `tests/test_ehcvm_7day.py`: `s07bq04` is served as `s='produced'` and
  `s07bq05` as `s='inkind'`, both with `Expenditure=NaN` because EHCVM
  Section 7B asks money only on `(7B.08)` last purchase (`s07bq08`).
- **Country-specific wave paths & idiosyncrasies** (from each country's
  `_/CONTENTS.org`):
  - `Senegal`: `2018-19/_/food_acquired.py` is dead code; live producer is
    `2018-19/_/mapping.py::food_acquired` (YAML path) and
    `2021-22/_/mapping.py::food_acquired`.
  - `Benin`: `2018-19` and `2021-22` bind `Data/s07b_me_ben{2018,2021}.dta`
    with `mapping.py::food_acquired` (wrapping `food_acquired_with_unit_weights`).
  - `Togo`: wave keys are `2018` (binding `2018/Data1/s07b_me_tgo2018.dta`,
    NOT `Data/`) and `2021-22` (`2021-22/Data/s07b_me_tgo2021.dta`).
  - `Guinea-Bissau`: `2018-19` and `2021-22` bind
    `Data/s07b_me_gnb{2018,2021}.dta`; `2021-22` also serves 685 `s='other'`
    rows with `Quantity=NaN` (`s07bq06 == 'Nunca'` rounded to 0, GH `#1697`),
    which are outside the reviewed `{"produced", "inkind"}` roles and have
    no positive quantity.
  - `CotedIvoire`: `2018-19` binds `2018-19/Data/Menage/s07b_me_CIV2018.dta`
    (nested `Data/Menage/`, uppercase `CIV`); `2021-22` binds
    `2021-22/Data/s07b_me_civ2021.dta` and withholds H outlier-replaced rows
    (`Quantity=NaN`, `Expenditure=NaN`: 2,722 `produced` and 2,045 `inkind`
    rows, so `observed_missing_input` is 40,741 of 43,463 `produced` and
    27,005 of 29,050 `inkind`); `1985-86..1988-89` CILSS waves do not
    declare `food_acquired`.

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
- **Zero frame/default drift**: default `food_expenditures()` and
  `food_expenditures(basis='purchased')` stay silent and `check_exact=True`
  frame-identical; `basis='total'` stays `check_exact=True` frame-identical
  on values/index while attaching `attrs['food_expenditure_coverage']` and
  emitting `FoodExpenditureCoverageWarning` once.
- **No `assume_cache_fresh=True` / alternate-config leakage**: enforced by
  `_reviewed_sources` (`lsms_library/_food_expenditure_coverage.py:251-257`).

## §5 Reuse decision

| quantity / behavior | decision | reason |
|---------------------|----------|--------|
| 10 non-ISA EHCVM registry entries | **extend** `_REVIEWED_SOURCES` via `_roles(..., "7B", _QUANTITY_FIELDS, ...)` | Matches R6 precedent (`Ethiopia`, `Malawi`, `Mali 2014-15`, `Nigeria`, `Tanzania`) while keeping `_SOURCE_FILES` unchanged |
| Observation, counting, warning, Feature handoff | **reuse** existing `_food_expenditure_coverage.py` functions unchanged | Already handles `Country`, `Feature`, `basis='total'`, `NaN` quantities (`CotedIvoire 2021-22`), and `s='other'` (`Guinea-Bissau 2021-22`) |
| Test suite for the 10 new cells | **new** `tests/test_gh828_nonisa_ehcvm_food_coverage.py` | Covers static config/AST/hash-stability invariants, synthetic offline tests with `'syn_hh_*'` IDs, and `@pytest.mark.requires_s3` held-data checks without mutating existing test files |

## §6 Open questions for the human

- None blocking this registry extension. Note for verification hygiene: in
  offline/restricted L1 environments where `Togo/2018/Data1/` blobs are not
  projected, live-data verification of `Togo 2018` awaits an environment
  with `Togo/2018/Data1/` blobs held (or CI `Data shard` S3 pull); its
  questionnaire (`tgo_ehcvm1_qnr_household_excel_vague1.xls`), YAML binding,
  and `mapping.py::food_acquired` hook are verified directly.

---
### Phase 3 — verification (fill at task end)

- `_NONISA_EHCVM_SOURCES` & `_REVIEWED_SOURCES` entries (`Senegal`, `Benin`, `Togo`, `Guinea-Bissau`, `CotedIvoire`) — **OK (anchored on §§2–5)**: reuses `_roles(..., "7B", _QUANTITY_FIELDS, f"{wave}/_/mapping.py::food_acquired")` with `value_question="not_asked"` verified directly against all ten held Section 7B household questionnaires; `_SOURCE_FILES` remains `{"Burkina_Faso", "Mali", "Niger"}`.
- Zero cache-hash movement & zero build coupling — **OK (anchored on §4)**: verified `0/640` `Country._table_cache_hash`, `0/2,767` `Wave._input_hash`, and `0/18` `_BUILD_TRANSFORMS` fingerprints moved across all 38 countries; AST & `_closure_parts` confirm zero coupling.
- Frame parity & disclosure contract — **OK (anchored on §§3–4)**: default and `basis='purchased'` stay silent and `check_exact=True` frame-identical; explicit `basis='total'` stays `check_exact=True` frame-identical while emitting `FoodExpenditureCoverageWarning` once and attaching `attrs['food_expenditure_coverage']` on both `Country` and `Feature('food_expenditures')` (`110 passed` in `tests/test_food_expenditure_coverage.py`, `16 passed` offline + held-data verification across 9 held cells in `tests/test_gh828_nonisa_ehcvm_food_coverage.py`; `Togo 2018` verified statically + via held Excel questionnaire + offline synthetic tests because `Togo/2018/Data1/` L1 blobs were not projected into the worker cache).
