# Prior-Art Ledger — GhanaLSS Section 8H Blank-Screener Measurement (GH #1145)

> Living, git-tracked snapshot of the machinery, definitions, and conventions
> governing GH #1145 Steps 1 and 3 (pre-ruling empirical measurement and
> counterfactual downstream simulation). Inherits the repository §0 baseline
> (`.coder/ledger/STANDING.md` where present, `CLAUDE.md`,
> `lsms_library/data_info.yml`) and extends `.coder/ledger/1141-1145-ghanalss-8h.md`.

**Search tier used:** ripgrep + git (no GitNexus MCP needed for read-only audit).

## §1 Task, restated

PR #2678 (`ae617b2a2a`) completed step 4 of GH #1145 by aligning
`GhanaLSS/_/ghanalss.py::inputs_produced_farmgate` with each wave's current
Section 8H `s8hq1` screener (`1998-99`, `2005-06`, `2012-13`, `2016-17`),
leaving steps 1 and 3 pending held-source measurement and a maintainer ruling
on whether to align `1998-99` (GLSS4), `2005-06` (GLSS5), and `2012-13` (GLSS6)
from positive selection (`== 1` / `== 'yes'`) to the GH #1140 `2016-17` (GLSS7)
rule (`!= 2` / `!= 'no'`).

This task ships a read-only, build-uncoupled audit and counterfactual module
(`lsms_library/_ghanalss_8h_screener_audit.py`) plus offline and held-data
regression tests (`tests/test_gh1145_ghanalss_8h_blank_screener.py`) without
mutating `ghanalss.py` or any `GhanaLSS/*/food_acquired.py` producer (`0`
GhanaLSS cache hashes moved):

1. **Step 1 (Raw Section 8H screener × payload partition)** across `1998-99`,
   `2005-06`, `2012-13`, and `2016-17` (`#1140` reference control): exact raw
   rows, distinct households, food items affected, visit cells, wave-scaled
   `sum_Q`, wave-scaled farmgate `sum_E`, and served-row completeness, reported
   separately for blank-screener rows and explicit-`"No"` rows.
2. **Step 3 (Before vs after counterfactual downstream impact)** across
   `food_acquired`, `food_expenditures` (`basis='purchased'` and `basis='total'`),
   `food_quantities_from_acquired(..., units='kgs')`, and `nutrition` (WAFCT
   2019), evaluated both for aligning GLSS4–6 (`eq_yes -> ne_no`) and for the
   GLSS7 `#1140` reference control (`eq_yes -> ne_no`).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
| --- | --- | --- | --- | --- |
| `get_dataframe`, `df_from_orgfile`, `format_id` | `lsms_library/local_tools.py` | Sanctioned Stata/orgfile readers and ID formatter | yes | reuse |
| `countries_root` | `lsms_library/paths.py` | Config tree root honoring `LSMS_COUNTRIES_ROOT` | yes | reuse |
| `food_expenditures_from_acquired`, `food_quantities_from_acquired`, `U_UNKNOWN` | `lsms_library/transformations.py:5186,5407` | Canonical derived expenditure and kilogram conversions | yes | reuse |
| `derive_produced_farmgate_value`, `_farmgate_hhid`, `inputs_produced_farmgate` | `lsms_library/countries/GhanaLSS/_/ghanalss.py:664–784` | Current 8H valuation, per-wave household key, and screened input reader | yes (`tests/test_ghanalss_8h_farmgate.py`, `tests/test_ghanalss_8h_inputs.py`) | read-only reference (not imported or mutated; avoids hash coupling) |
| Wave `food_acquired.py` producers | `lsms_library/countries/GhanaLSS/{1998-99,2005-06,2012-13,2016-17}/_/food_acquired.py` | Wave-specific 8H screener, visit melt, unit canonicalization, `8h-farmgate` stamp, country food crosswalk, `#1042` count relabel | yes | read-only reference; replicated in memory and parity-checked (`0.0` diff) |
| `nutrition.py` (`_load_fct`, `_load_food_codes`, `_quantities`, `build`) | `lsms_library/countries/GhanaLSS/_/nutrition.py:111–220` | WAFCT 2019 nutrient matrix after dropping `NON_PHYSICAL_UNITS` (`value`, `all`, `none`) | yes (`tests/test_ghanalss_nutrition.py`) | replicated in memory in audit module |
| `_ghanalss_8h_screener_audit.py` | `lsms_library/_ghanalss_8h_screener_audit.py` | Top-level read-only screener × payload classifier, summarizer, and counterfactual harness | new (`tests/test_gh1145_ghanalss_8h_blank_screener.py`) | new (top-level to keep `0` build-closure coupling) |

## §3 Definitions & conventions in force

- **Repeated-visit calendar mapping**: `GhanaLSS/_/CONTENTS.org:1393–1431` —
  8H opens with screeners `s8hq1` ("HH consume any home produce") and `s8hq2`
  ("No. of months eat home produce"); visit quantities run `s8hq3..s8hq8 ->
  visits 2..7` in GLSS4, GLSS6, GLSS7 and `s8hq3..s8hq12 -> visits 2..11` in
  GLSS5 (`s8hq3` is visit 2, not a total; `CONTENTS.org:1626–1637`).
- **8H farmgate derivation**: `GhanaLSS/_/derivations.yml:160–205`,
  `GhanaLSS/_/CONTENTS.org:1432–1484` — `Expenditure = Quantity * Price`
  stamped with `GhanaLSS::food_acquired::8h-farmgate` only when both factors
  are non-null; `1991-92` (GLSS3) is excluded by coverage.
- **GH #1140 screener ruling & GH #1145 scope**:
  `GhanaLSS/_/CONTENTS.org:1485–1536,5980–6060,6184–6235` — GLSS7 drops only
  explicit `"No"` (`s8hq1 != 2`), keeping 39 blank-screener quantity rows (11
  households, 109 quantity cells, 108 priced cells, `sum_Q = 285.00`,
  `sum_E = 1,009.05` GHS) and 17 blank price-only cells on `u='Unknown'`.
- **Unit code 0 (`None` -> `Unknown`) and `#1042` count relabel**:
  `GhanaLSS/_/CONTENTS.org:2197–2513`, `GhanaLSS/_/no_kg_factor.yml` — code 0
  maps to `Unknown`, then own-produced `Chicken`, `Egg`, and `Coconut (fresh)`
  on `Unknown` map to `Single` in `2005-06` and `2012-13`; `Egg` count units
  are declared `no_kg_factor` for `food_quantities(units='kgs')`, while
  `nutrition.py` omits `no_kg`.
- **Currency denominations**: `1998-99` and `2005-06` are in old cedi (`GHC`);
  `2012-13` and `2016-17` are in new cedi (`GHS`, `1 GHS = 10,000 GHC`).

## §4 Invariants & assumptions

- **Zero build-closure coupling**: `lsms_library/_ghanalss_8h_screener_audit.py`
  must never be imported by `ghanalss.py`, any `GhanaLSS/*/food_acquired.py`,
  or any `@build_transform` closure (`lsms_library/_build_registry.py`), so
  `0` GhanaLSS `Country._table_cache_hash` and `Wave._input_hash` digests move.
- **Zero-filled non-consumer rows in GLSS5–6**: in `2005-06` and `2012-13`,
  explicit-`"No"` rows are zero-filled in Stata (`q = 0`, `s8hq2 = 0`,
  `s8hq13/s8hq9 = 0 ('none')`, `s8hq14/s8hq10 = 0`), so positive payload
  (`> 0`) must be distinguished from non-null zero-fill. In contrast, `2012-13`'s
  60 blank-screener rows are all-`NaN` across `s8hq1..s8hq10`.
- **Wave-specific served-row gates**:
  - `1998-99`: drops `Quantity == 0`/NA and `u` NA (`dropna(subset=['u'])`),
    reduces duplicates via quantity-weighted price mean, reconciles
    `guinea corn` + `sorghum` after `to_country_food_labels`.
  - `2005-06`: groups by `(i, j, u, Price)` with `dropna=True` after replacing
    `0 -> NaN`, so a missing or zero price drops the row even if `Quantity > 0`.
  - `2012-13`: maps `foodcd` via Stata label `Label_8h` (where two blank-screener
    rows carry the GH #782 typos `'alchoholic beverages'` / `'non-alchoholic beverages'`),
    averages `Price` within `(i, j, u)` before dropping zero/NA visits.
  - `2016-17`: keeps both quantity-bearing and price-only visit cells (blank
    raw unit -> `U_UNKNOWN`).
- **Four-wave local L1 scope**: held-data verification operates on the four
  valued Section 8H waves (`1998-99`, `2005-06`, `2012-13`, `2016-17`) via
  per-wave `Wave.food_acquired()` / `Wave.sample()`, avoiding S3 calls for
  GLSS1–3 (`1987-88`, `1988-89`, `1991-92`).

## §5 Reuse decision

| quantity | decision | reason |
| --- | --- | --- |
| Raw 8H reads & org tables | reuse `local_tools.get_dataframe` / `df_from_orgfile` / `paths.countries_root` | Enforces `LSMS_COUNTRIES_ROOT`, L1 cache policy, and read-only hygiene |
| Downstream food expenditures & kg conversion | reuse `transformations.food_expenditures_from_acquired` and `food_quantities_from_acquired` | Guarantees counterfactual deltas match the library's exact read-time estimators |
| Per-wave produced pipeline & WAFCT nutrition | new in-memory read-only replica in `_ghanalss_8h_screener_audit.py` | Avoids mutating or importing country build scripts (`0` hash coupling) while achieving verified `0.0` parity across all 606,339 served produced rows |

## §6 Open questions for the human (Tier-C ruling on GH #1145)

1. **Pre-GLSS7 blank-screener alignment (`1998-99`, `2005-06`, `2012-13`)**:
   Held-source measurement proves `1998-99` (0 blanks) and `2005-06` (0 blanks)
   have no blank screeners, and `2012-13`'s 60 blank screeners (6 households) are
   100% `NaN` across `s8hq2..s8hq10`. Aligning GLSS4–6 to `!= 'no'` produces
   **zero** change across `food_acquired`, `food_expenditures` (`purchased` and
   `total`), `food_quantities(units='kgs')`, and `nutrition`, while adding 60
   all-NA rows to `2012-13` `derivation_inputs` and invalidating all GhanaLSS L2
   food cache hashes. **Recommendation**: leave GLSS4–6 producers and
   `ghanalss.inputs_produced_farmgate` unchanged for `#1145` (or defer any
   syntactic `!= 'no'` standardization until a future GhanaLSS `food_acquired`
   rebuild).
2. **Conflicting explicit-`"No"` rows with positive payload in GLSS4–6**:
   Distinct from `#1145` blank screeners, explicit-`"No"` rows carry positive
   quantities in `1998-99` (346 rows, 272 households, `sum_Q = 5,380.52`,
   `sum_E = 1,822,907.00` GHC), `2005-06` (422 qty rows, 240 households,
   `sum_Q = 8,285.00`, `sum_E = 38,131,910.01` GHC), and `2012-13` (212 qty
   rows, 153 households, `sum_Q = 1,926.30`, `sum_E = 4,029.54` GHS), whereas
   `2016-17` has 0 quantity-bearing `"No"` rows (12,038 constant price-only
   fills). Under `#1140` ("drop only No"), all explicit `"No"` rows stay dropped.

---
### Phase 3 — verification

- `classify_8h_screener_rows`, `summarize_8h_screener_partition` — OK (anchored on §§2–4):
  Exact screener × payload partition matches `GhanaLSS/_/CONTENTS.org:1517–1536`
  on every wave (`1998-99`, `2005-06`, `2012-13`, `2016-17`) and separates
  zero-fills from positive answers.
- `simulate_wave_produced_counterfactual` — OK (anchored on §§2, 4):
  Verified against served `Wave.food_acquired()` (`s == 'produced'`) across all
  four waves (`98,440`, `170,291`, `197,925`, `139,683` rows): `index_equal = True`,
  `max_abs_Q_diff = 0.0`, `max_abs_E_diff = 0.0`, `max_abs_P_diff = 0.0`,
  `derivation_equal = True`.
- `compare_downstream_counterfactual`, `compute_nutrition_from_acquired`, `audit_ghanalss_8h_blank_screeners_held` — OK (anchored on §§2–5):
  Confirms `0` delta across all downstream tables for GLSS4–6 `eq_yes -> ne_no`
  alignment, and detects the exact GH #1140 GLSS7 control deltas (`+126`
  `food_acquired` rows, `+108` stamped rows, `+285.00` native `sum_Q`,
  `+1,009.05` GHS `sum_E`, `+241.0806` kg in `food_quantities(units='kgs')`,
  `+480,240.99` kcal in `nutrition`).
- Zero-hash-coupling proof (`tests/test_gh1145_ghanalss_8h_blank_screener.py`) — OK (anchored on §4):
  AST scan of `lsms_library/`, `_BUILD_TRANSFORMS` closure check,
  `framework_imports_fingerprint`, and deterministic 64-hex `Country._table_cache_hash`
  / `Wave._input_hash` verification confirm `0` GhanaLSS cache hashes moved.
