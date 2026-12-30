# Prior-Art Ledger — #2086 EHCVM Per-Product/Unit/Size Stated-Mass vs National Unit-Weight Discrepancy Audit

**Search tier used:** ripgrep + git floor (commit `1bc2b537f` on `development`, plus `git show b4c82a49e`). Inherits `STANDING.md` §§0–5, `CLAUDE.md`, `lsms_library/data_info.yml`, `.coder/ledger/1985-purchase-coverage.md`, and `.coder/ledger/1598-benin-nsu.md`.

## §1 Task, restated

Provide a read-only, pre-conversion diagnostic and regression test suite that audits per-`(product, unit, size)` national NSU weights (`ehcvm_nsu_*2021.dta`) against stated package masses parsed from both the NSU unit dictionary and Section 7B's last-purchase unit dictionary (`s07bq07b`), compares each cell against its package-wide `(unit, size)` median across products, and joins exposed Section 7B latest-purchase and consumption counts across Burkina Faso and Niger (`2018-19`, `2021-22`, keeping Burkina Faso 2021-22 `Panel` and `Cross_Section` separate). No served `food_acquired` consumption kilogram, expenditure, or missing bill changes, and zero build-path cache hashes move.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `STATED_LABEL_TOLERANCE`, `_stated_kg`, `_report_overruled_labels` | `lsms_library/ehcvm.py:1079-1122` | Parses stated masses/volumes from unit labels and warns on consumption rows where `nsu_kg_per_unit` differs by `> 2x` | `tests/test_ehcvm_unit_weights.py` | reuse (`STATED_LABEL_TOLERANCE`, `_stated_kg`) |
| `NSU_TABLES`, `NSU_TABLE_WAVE`, `nsu_unit_weights`, `_nsu_walk`, `_nsu_codes_carried` | `lsms_library/ehcvm.py:1022-1450` | Declares NSU table specs, computes per-`(product, unit, size)` national medians (honoring `year` latest-year selection), and builds 2018-19 product crosswalks | `tests/test_ehcvm_unit_weights.py` | reuse |
| `unit_match`, `served_unit_labels`, `_EXACT_METRIC_LABELS` | `lsms_library/ehcvm.py:424-621` | Compares Section 7B consumption and last-purchase units/sizes under #876 and identifies exact metric labels | `tests/test_ehcvm_7day.py`, `tests/test_ehcvm_unit_weights.py` | reuse |
| `_section_7b_files`, `section_7b_unit_labels`, `KG_UNIT_CODE`, `LITRE_UNIT_CODE` | `lsms_library/food_audit.py:782-1102` | Enumerates Section 7B files per component and reads build-formatted unit labels (including Burkina Faso 2021-22 `#1965` sack spelling alignment) | `tests/test_food_audit_last_purchase.py` | reuse |
| `get_dataframe`, `get_categorical_mapping` | `lsms_library/local_tools.py` | Sanctioned data/dictionary readers (with curated Tier-B `#2054` missing-code decoding) | corpus-wide | reuse |
| `audit_nsu_stated_package_weights`, `audit_country_purchase_package_weights` | `lsms_library/_ehcvm_package_audit.py` | Pure-DataFrame and country-level pre-conversion audit joining per-cell NSU medians, package-wide medians, both unit dictionaries, and Section 7B latest-purchase/consumption exposure | `tests/test_gh2086_ehcvm_package_weight_discrepancies.py` | new (separate read-only module to avoid moving 97 EHCVM build cache hashes) |

## §3 Definitions & conventions in force

- **Stated-mass tolerance & parsing:** `STATED_LABEL_TOLERANCE = 2.0` and `_stated_kg` (`lsms_library/ehcvm.py:1079-1103`). Discrepancy is strict: `ratio > tol` or `ratio < 1 / tol` (matching `_report_overruled_labels`).
- **National NSU cell median:** `nsu_unit_weights` (`lsms_library/ehcvm.py:1132-1166`) — median of positive rows per `(product, unit, size)` divided by `per_kg`, restricted to latest `year` per key where `year` is declared (`Niger` `annee`).
- **#876 valuation & #1985 unmatched purchase candidates:** `Burkina_Faso/_/CONTENTS.org:1624-1755`, `Niger/_/CONTENTS.org:2321-2380`, `.coder/ledger/1985-purchase-coverage.md:114-146`. Unmatched candidates require positive 7-day purchased remainder `(s07bq03a - s07bq04 - s07bq05).clip(0) > 0`, positive `s07bq07a` and `s07bq08` (after `#2054` panel 9,999 decoding and `#1707` Mali exclusion), and `~unit_match`. Two-lot mass-convertible candidates further require a mass scale on the consumption lot (exact `Kg`/`Litre` or NSU table weight) and exclude Niger 2018-19 `#1708` off-quarter-grid computed last-purchase quantities.
- **Preservation policy (#2086):** Preserve all served consumption kilograms and current missing bills pending producer evidence for any conversion.

## §4 Invariants & assumptions

- Per `STANDING.md §4`: read exclusively through `get_dataframe` / `get_categorical_mapping`; no DVC CLI or network calls; pandas 3.0 safe.
- **Zero cache-hash blast radius:** `_ehcvm_package_audit.py` is never imported by `ehcvm.py`, `country.py`, `build_transforms.py`, or any wave `mapping.py`, so 0 `Country._table_cache_hash` and 0 `Wave._input_hash` values move.
- **Conflict avoidance:** Do not modify `Burkina_Faso/_/CONTENTS.org`, `Niger/_/CONTENTS.org`, or `lsms_library/ehcvm.py` on this branch (proposed `CONTENTS.org` additions recorded in dispatch evidence).
- **Component separation:** Burkina Faso `2021-22` `Panel` and `Cross_Section` Section 7B files are scanned separately before any aggregation (`Burkina_Faso/_/CONTENTS.org:1686-1715`).

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| Per-cell national NSU median | reuse `ehcvm.nsu_unit_weights` | Identical positive-weight and latest-year-per-key semantics as `#1452` |
| Stated mass parsing & default tolerance | reuse `ehcvm._stated_kg`, `ehcvm.STATED_LABEL_TOLERANCE` | Exact parity with `_report_overruled_labels` and `transformations._parse_explicit_metric` |
| 2018-19 product crosswalk | reuse `ehcvm._nsu_walk` (unique 1-to-1 links) | Avoids raw code-collision trap (`118 = Sel` vs `Pâte d'arachide`) |
| Section 7B file discovery & formatted unit labels | reuse `food_audit._section_7b_files`, `food_audit.section_7b_unit_labels` | Applies `#1965` sack spelling alignment and preserves component split |
| Per-cell package audit + Section 7B exposure join | new module `lsms_library/_ehcvm_package_audit.py` | `_report_overruled_labels` only sees consumption rows; putting the purchase-side audit in its own read-only module avoids moving 97 EHCVM build hashes |

## §6 Open questions for the human

- **Producer-level reconciliation of flagged cells (narrowed residual):** The six exposed `> 2x` latest-purchase lines (5 in Burkina Faso `2021-22` at `(139, 137, 0)` `Sel` `5 kg` stated vs `25.0 kg` median; 1 in Niger `2018-19` at `(114, 135, 0)` `Arachides séchées en coques` `100 kg` stated vs `42.509 kg` median) and the 56 Burkina Faso `> 20%` sensitivity lines (`(12, 136, 0)` and `(1, 138, 0)`) remain unvalued under `#876`. Confirming whether those NSU weights reflect physical container fill (e.g., light unshelled groundnuts in a 100-kg-class grain sack) vs coding/entry errors (`25,000 g` entered in a `5 kg` salt sack cell) requires producer documentation or fieldwork verification outside the held microdata.

---
### Phase 3 — verification

- `lsms_library/_ehcvm_package_audit.py::audit_nsu_stated_package_weights` — OK (anchored on §§2, 3, 5): reuses `ehcvm.nsu_unit_weights` and `ehcvm._stated_kg`, checks both NSU and Section 7B dictionaries, computes package-wide `(unit, size)` median control, and supports both `factor_tolerance` and optional `rel_tolerance`.
- `lsms_library/_ehcvm_package_audit.py::audit_country_purchase_package_weights` — OK (anchored on §§2, 3, 4, 5): reuses `_section_7b_files`, `section_7b_unit_labels`, `_nsu_walk`, and `unit_match`; honors `#2054` / `#1707` / `#1708`; reproduces all GH #2086 Burkina Faso (`5` at `>2x`, `34 + 22 = 56` at `>20%`) and Niger (`1` at `>2x`) counts with zero cache-hash movement and zero served-value mutation.
- `tests/test_gh2086_ehcvm_package_weight_discrepancies.py` — OK (anchored on §§1, 3, 4): offline synthetic suite plus `@pytest.mark.requires_s3` empirical suite with zero undeclared `pytest.skip` calls.
