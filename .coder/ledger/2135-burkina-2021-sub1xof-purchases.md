# Prior-Art Ledger — GH #2135 (Burkina Faso 2021-22 Cross-Section Sub-1-XOF Last Purchases)

> Living, git-tracked ledger for the GH #2135 diagnostic audit. Inherits the
> repo §0 baseline in `.coder/ledger/STANDING.md` — cites `STANDING.md`,
> `CLAUDE.md`, `lsms_library/ehcvm.py`, `lsms_library/food_audit.py`, and
> `lsms_library/countries/Burkina_Faso/_/CONTENTS.org` rather than copying them.

**Search tier used:** ripgrep + git floor (plus direct read-only inspection of
held Burkina Faso L1 files and documentation PDFs).

---

## §1 Task, restated

Audit the 260 Section 7B last-purchase lines in `Burkina_Faso` wave `2021-22`
`Cross_Section` (`Data/Cross_Section/s07b_me_bfa2021.dta`, WB catalog 6277)
whose implied native unit value `s07bq08 / s07bq07a <= 1 XOF`, describe how
these lines differ from the rest, which occur in the 2021-22 Cross-Section (`260 / 108,453` paid
lines) and never in the 2021-22 Panel (`0 / 50,270`) or 2018-19 (`0 / 97,966`),
compare five arithmetic readings with the peer median (as recorded, the bill as a
price per unit, the bill times 100 or 1,000, bill and count exchanged), reconcile all 260 lines against the consumption
file `ehcvm_conso_bfa2021.dta` (`modep == 1`), quantify downstream effects on served
`food_acquired`, `food_expenditures`, `food_prices`, `food_quantities`, and
Site Q (`quantity_audit`), and deliver a read-only, build-isolated audit module
and synthetic + held-data test suite without moving any served values or
`Burkina_Faso` cache hashes.

---

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `food_audit.screen_last_purchases` | `lsms_library/food_audit.py:849` | Source-grain EHCVM Section 7B screen computing `purchased_remainder`, `paid`, `same_code`, `same_unit`, `unit_value`, `valued_876`, `low_unit_value`, `cell_unit_value`, `cell_reports` | `tests/test_food_audit_last_purchase.py` | **reuse** |
| `food_audit.last_purchase_screen` | `lsms_library/food_audit.py:1058` | Multi-wave / multi-component wrapper over `screen_last_purchases` reading via `get_dataframe(..., missing_codes=False)` and applying wave formatters | `tests/test_food_audit_last_purchase.py` | **reuse** |
| `ehcvm.derive_ehcvm_purchase_value` | `lsms_library/ehcvm.py:424` | #876 7-day purchase valuation `(s07bq03a - s07bq04 - s07bq05).clip(0) * (s07bq08 / s07bq07a)` on unit/size match | `tests/test_ehcvm_7day.py` | **reuse** (via `food_audit`) |
| `2021-22/_/mapping.py::food_acquired` | `lsms_library/countries/Burkina_Faso/2021-22/_/mapping.py:141` | Two-component (`Panel` + `CS_` `Cross_Section`) `food_acquired` hook + `#1965` `LastPurchaseUnitCode` formatter | `tests/test_ehcvm_7day.py`, `tests/test_issue1965_burkina_unit_spelling.py` | **reuse** (untouched) |
| `local_tools.get_dataframe` | `lsms_library/local_tools.py:805` | Sanctioned L1 reader (per `STANDING.md §2/§4`) | repo-wide | **reuse** |
| `paths.countries_root` | `lsms_library/paths.py` | Sanctioned config/data root resolver (`LSMS_COUNTRIES_ROOT`-aware) | repo-wide | **reuse** |
| `quantity_audit.audit_quantities` / `implausible_quantities` | `lsms_library/quantity_audit.py:1351` / `1403` | Site Q quantity outlier screening (`food_acquired.Quantity`) | Site Q tests | **reuse** (read-only verification) |
| `_burkina_2021_sub1xof_audit` | `lsms_library/_burkina_2021_sub1xof_audit.py` | GH #2135 ratios and slopes, off-25-FCFA scaling diagnostic, `ehcvm_conso` reconciliation, 17-product summary | `tests/test_gh2135_burkina_2021_sub1xof.py` | **new** (read-only diagnostic module, unimported by builders) |

---

## §3 Definitions & conventions in force

- **#876 7-day purchase valuation**: `Quantity = (s07bq03a - s07bq04 - s07bq05).clip(0)`, `Expenditure = Quantity * (s07bq08 / s07bq07a)` when units and sizes match (`ehcvm.unit_match`), else `NA`; registered as `Burkina_Faso::food_acquired::7day-purchase-at-last-purchase-unit-value` in `lsms_library/countries/Burkina_Faso/_/derivations.yml` and documented in `lsms_library/countries/Burkina_Faso/_/CONTENTS.org` ("food_acquired: one row, two windows (GH #876)").
- **#1276 / #1244 two-component 2021-22 split**: `Data/Panel/` (catalog 6224, v01 by content, bare / 2018-linked IDs) and `Data/Cross_Section/` (catalog 6277, v01, `CS_`-prefixed household IDs via `burkina_faso.cs_i`). Each component is weighted to the national population independently (`2021-22/_/data_info.yml`).
- **#2054 / #1983 panel-only 9,999 missing-code rule**: `missing_codes.yml` decodes `s07bq08 == 9999` as missing on `2021-22/Data/Panel/s07b_me_bfa2021.dta` only; `food_audit` reads files as stored (`missing_codes=False`), and the two `#2054` panel bills carry no `#2135` flag (`Burkina_Faso/_/CONTENTS.org`, lines 6153–6245, 6459–6463).
- **#1965 sack-spelling formatter**: `2021-22/_/mapping.py::LastPurchaseUnitCode` aligns `'Sac (25kg)' -> 'Sac (25 Kg)'` and `'Sac (50kg)' -> 'Sac (50 Kg)'` in both components so label-based `unit_match` agrees with numeric unit/size codes (`Burkina_Faso/_/CONTENTS.org`, lines 6383–6425).
- **#2135 `low_unit_value` screen**: `food_audit.screen_last_purchases` flags paid last purchases (`s07bq07a > 0` and `s07bq08 > 0`) with `s07bq08 / s07bq07a <= 1.0` XOF per native unit (`Burkina_Faso/_/CONTENTS.org`, lines 6481–6494).
- **#1452 NSU national unit weights**: `Quantity_kg` uses national medians of `poids_moyen` from `Panel/ehcvm_nsu_bfa2021.dta` (whose table content equals the Cross-Section copy); `ehcvm_nsu` weights are never used to convert prices across units (`lsms_library/ehcvm.py`, `Burkina_Faso/_/derivations.yml`).
- **Derived food tables**: `food_expenditures`, `food_prices`, and `food_quantities` are runtime-derived via `Country._FOOD_DERIVED` (`STANDING.md §2/§3`).

---

## §4 Invariants & assumptions

- Repo-wide invariants per `STANDING.md §4`: sanctioned IO only (`get_dataframe`, `countries_root`), no `dvc` CLI calls, pandas 3.0 compliance (no `inplace=`, no chained assignment).
- **Zero served-value mutation & zero cache-hash movement**: GH #2135 is a Tier-C maintainer decision question. `_burkina_2021_sub1xof_audit.py` MUST NOT be imported by any country/wave builder (`mapping.py`, `burkina_faso.py`, `ehcvm.py`, `country.py`, `build_transforms.py`) and MUST NOT register any `@build_transform`.
- **No hardcoded cache hashes in tests**: cache-hash isolation is proven via AST import scan, `_BUILD_TRANSFORMS` non-registration, and deterministic 64-hex SHA-256 digest checks, never hardcoded hex literals.
- **Annualization factor for `ehcvm_conso`**: UEMOA's `depan` (`modep == 1`) annualizes weekly consumption by `365 / 7` (`lsms_library/ehcvm.py:45-58`).
- **Zero grouping collisions for the 253 valued rows**: `Burkina_Faso/_/CONTENTS.org` (lines 1696–1698) confirms none of the 258 positive-remainder `#2135` lines shares a canonical `(t, v, i, j, u, s, visit)` key with another purchased line; 1 additional served row (`Beignets, galettes`, `Unité (Petit)`) has `Expenditure == 0.0` (the `#1985` zero-bill row, not a paid `#2135` row).

---

## §5 Reuse decision

| quantity / behavior | decision | reason |
|---------------------|----------|--------|
| Source-grain 7B screening (`paid`, `unit_value`, `valued_876`, `low_unit_value`, `cell_unit_value`) | **reuse** `food_audit.last_purchase_screen` / `screen_last_purchases` | Already implements `#876` + `#1965` formatter replay + `#2135` flag with full unit & held-data test coverage (`tests/test_food_audit_last_purchase.py`). |
| Reading raw `.dta` files (`s07b_me_bfa2021.dta`, `ehcvm_conso_bfa2021.dta`) | **reuse** `local_tools.get_dataframe` + `paths.countries_root` | Sanctioned IO invariant (`STANDING.md §4`). |
| Ratios, slopes, off-25-FCFA scaling, `ehcvm_conso` reconciliation | **new** `lsms_library/_burkina_2021_sub1xof_audit.py` | Read-only diagnostic layer specifically for `#2135` that stays outside build closures so zero cache hashes move. |
| Downstream served-table comparison | **reuse** `Country._FOOD_DERIVED` + `transformations.food_acquired_valued` + `quantity_audit` | Measures exact downstream impact without duplicating derived-table logic. |

---

## §6 Open questions for the human (Tier-C maintainer decisions)

The audit shows that the two 2021-22 files differ, not why. The affected field
and the mechanism are unresolved; no document or cleaning script for catalog
6277 is held. Producer validation and cleaning rules remain to be checked
(the open item on `#2135`).

- Field labels: `%rostertitle%` in the panel file, `[PRODUIT]` in the
  cross-section (read once; not pinned by a test).
- Bills off the 25-FCFA grid: `11,899 / 108,453` (10.97%) in the cross-section,
  none off the 5-FCFA grid; 5.72% in the panel; 0.08% in 2018-19.
- Off-grid bills by count: in the panel the median unit value stays at 1.7-1.9
  times the cell median (counts below 50); in the cross-section the median bill
  stays at 0.50-1.05 times it for counts of 3 up.
- Slopes of log bill on log count in the seven cells with ten or more flagged
  rows: -0.29 to +0.24, against +0.41 to +0.95 on the other paid rows. This
  counts against one constant divisor. It does not separate a wrong bill from a
  wrong count, and the rows are selected on the ratio.
- Readings, rows within 25% / within a factor of 2 of the peer median, of 260:
  bill times 1,000 `0 / 3`; exchanged `3 / 6`; bill as a unit price `53 / 112`;
  bill times 100 `71 / 138`. The first version of this ledger did not report the
  last one, which fits more rows than the reading it favoured.
- `ehcvm_conso` (`modep == 1`): `161 / 253` valued rows within 1% of #876,
  `92 / 253` higher (`29,161.19 XOF` against `813.63 XOF` a week).

The downstream figures under Option B were computed once for the PR. Neither the
module nor its tests recompute them.

Two peer medians are in use: the ratios take the screen's `cell_unit_value`
(recent, paid, above the cutoff); the scaling table takes paid reports on the
25-FCFA grid with no recency rule.

Narrowed Tier-C options for maintainer ruling on `#2135`:
1. **Option A (Status quo + documentation + read-only flag — default until ruled)**:
   Keep served `food_acquired` unchanged (`0` cache hashes moved), document the
   pattern in `Burkina_Faso/_/CONTENTS.org`,
   and expose the read-only screen via `food_audit.last_purchase_screen` and
   `_burkina_2021_sub1xof_audit`.
2. **Option B (Withhold `Expenditure` -> `NA` on the 253 Cross-Section `<= 1 XOF` valued rows, registered derivation)**:
   Leave `Quantity` and `Quantity_kg` untouched, set `Expenditure = NA` on
   Cross-Section rows with `s07bq08 / s07bq07a <= 1 XOF` (analogous to `#2054`
   withholding, with a registered derivation key). Cash `food_expenditures` drops
   by `2,594.80 XOF` (`0.0031%` of 2021-22 total), `Beignets, galettes / Unité (Petit)`
   median `unitvalue` recovers from `12.50` to `20.00 XOF` (`+60%`), and
   `median_price` non-purchase valuation rises by `+4,745.62 XOF` (`+784.38`
   produced, `+3,961.24` in-kind). Caveat: the `<= 1 XOF` threshold is a sharp
   cutoff inside a wider set of low off-25-FCFA bills, some with
   `1 < uv <= 5 XOF` at counts of 2 to 10.
3. **Option C (Re-interpret `s07bq08` as per-unit price — NOT recommended)**:
   `s07bq08` on these rows is mostly below the peer unit value
   (`med(s07bq08 / cell_uv) = 0.40`, only `53 / 260`
   within 25% of peer median), treating `s07bq08` as the household's paid unit
   price would still give less than peer medians do (`71,915 XOF` vs `151,618 XOF` at
   peer medians) and replace a reported bill by an assumption.

---

### Phase 3 — verification

- `lsms_library/_burkina_2021_sub1xof_audit.py::screen_sub1xof_hypotheses` — `OK (anchored on §2/§5)`: consumes `food_audit.screen_last_purchases` output directly without reimplementing `#876` or `#2135` screening; non-mutating.
- `lsms_library/_burkina_2021_sub1xof_audit.py::summarize_hypotheses` — `OK (anchored on §1/§5)`: pure summary over hypothesis ratio columns.
- `lsms_library/_burkina_2021_sub1xof_audit.py::bill_quantity_elasticity` — `OK (anchored on §1/§5)`: within-cell log-log slopes; a flat slope counts against one constant divisor and does not separate a wrong bill from a wrong count.
- `lsms_library/_burkina_2021_sub1xof_audit.py::compare_non25_bill_scaling` — `OK (anchored on §1/§5)`: pure Panel vs Cross-Section off-25-FCFA-grid scaling diagnostic.
- `lsms_library/_burkina_2021_sub1xof_audit.py::reconcile_with_conso` — `OK (anchored on §4/§5)`: pure `ehcvm_conso` (`modep == 1`, `365/7` annualization) comparison; keys must be recorded and unique on both sides.
- `lsms_library/_burkina_2021_sub1xof_audit.py::summarize_by_product` — `OK (anchored on §4/§5)`: one row per product; a sum over no recorded value is NaN.
- `lsms_library/_burkina_2021_sub1xof_audit.py::audit_burkina_three_files` — `OK (anchored on §2/§4/§5)`: sanctioned `get_dataframe` + `countries_root` + `food_audit.last_purchase_screen` only; zero build-closure imports; zero cache-hash movement.
- `tests/test_gh2135_burkina_2021_sub1xof.py` — `OK (anchored on §4)`: offline synthetic tests, AST + `_BUILD_TRANSFORMS` + deterministic 64-hex cache-hash isolation checks (no hardcoded hex strings), and `@pytest.mark.requires_s3` held-data pins.
