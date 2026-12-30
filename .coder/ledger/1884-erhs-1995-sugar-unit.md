# Prior-Art Ledger — GH #1884 (EthiopiaRHS 1995 `g`-Coded Sugar Purchase)

> Per-task ledger for GH #1884. Inherits the repo §0 baseline in `STANDING.md`
> — cites `STANDING.md`, `CLAUDE.md`, `lsms_library/data_info.yml`, and
> `lsms_library/countries/EthiopiaRHS/_/CONTENTS.org` rather than re-copying.

**Search tier used:** ripgrep + git (floor); direct read-only inspection of
`EthiopiaRHS/{1994a,1995,1997}` source files and held documentation.

## §1 Task, restated
Validate the single `EthiopiaRHS` `1995` (`food3.dta`, Round 3) `food_acquired`
purchase row for `Sugar` (`q36_1b = 75`, `q36_2a = 0.25`, `q36_2b = 92`,
`q36_2c = 1.50` ETB) that decodes through `EthiopiaRHS/_/categorical_mapping.org`
`harmonize_unit` (`92 -> g`) to `0.00025 kg` in `food_quantities(units='kgs')`
and `6,000.0 ETB/kg` in `food_prices(units='kgvalue')`, triggering Site Q's
high-tail `QuantityImplausibleWarning` (and low-tail `audit_near_zero` on
`food_quantities`) plus `StatedVsInferredKgWarning`. Audit raw `food3.dta`
(`convert_categoricals=False` and `True`), `1995`'s held unit authorities
(`ERHS_hhquestionnaire_1995.pdf`, `Codeunit1unit1234.SPS`, `Codeunit1.SPS`,
`Codepridc1item1234.SPS`, `Overview...pdf`), and sibling rounds (`1994a`
`food1.dta`, `1997` `food4.dta`). Per `#1884`, do not alter the served quantity
or infer kilograms without source unit-authority corroboration; if unresolved,
retain Site Q's warnings, document the source ambiguity in
`EthiopiaRHS/_/CONTENTS.org`, and ship a read-only audit module and tests with
zero cache-hash movement.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `EthiopiaRHS/_/categorical_mapping.org::harmonize_unit` | `lsms_library/countries/EthiopiaRHS/_/categorical_mapping.org:397` | Maps 1994+ numeric ERHS unit codes to canonical labels (`1 -> kg`, `2 -> 100 kg`, `19 -> litre`, `30 -> Value`, `92 -> g`, ...) | `tests/test_ethiopiarhs_units_1044.py` | reuse (no mutation) |
| `EthiopiaRHS/1995/_/data_info.yml::food_acquired` | `lsms_library/countries/EthiopiaRHS/1995/_/data_info.yml:47` | Extracts `food3.dta` (`q36_2a/2b/2c`, `q36_3a/3b`, `q36_4a/4b`) with `converted_categoricals: False` and `harmonize_unit` | `tests/test_ethiopiarhs_units_1044.py`, `tests/test_gh1883_ethiopiarhs_food_only_villages.py` | reuse (no mutation) |
| `EthiopiaRHS/1995/_/mapping.py::food_acquired` | `lsms_library/countries/EthiopiaRHS/1995/_/mapping.py:55` | Fixes five GH `#1883` renumbered `food3.dta` households before calling `ethiopiarhs.food_acquired` | `tests/test_gh1883_ethiopiarhs_food_only_villages.py` | reuse (no mutation) |
| `EthiopiaRHS/_/ethiopiarhs.py::food_acquired` | `lsms_library/countries/EthiopiaRHS/_/ethiopiarhs.py:194` | Melts wide per-source triplets into `(i, j, u, s)`, applies `format_id` to `u`, maps missing units to `U_UNKNOWN`, drops double-punches | `tests/test_ethiopiarhs_units_1044.py`, `tests/test_ethiopiarhs_double_punch.py` | reuse (no mutation) |
| `transformations.food_prices_from_acquired` / `food_quantities_from_acquired` / `food_kg_factors` | `lsms_library/transformations.py` | Derived food kg factors (`metric` rung `0.001` for `g`, emitting `StatedVsInferredKgWarning`), `kgvalue`/`unitvalue` prices, and `kgs` quantities | core food test suite | reuse |
| `quantity_audit.audit_quantities` / `audit_near_zero` / `check_quantities` | `lsms_library/quantity_audit.py` | Site Q non-mutating plausibility screens (`QuantityImplausibleWarning` at `K=100x` above p90; low-tail near-zero check at `100x` below p10) | `tests/test_quantity_audit.py` | reuse |
| `local_tools.get_dataframe` / `df_from_orgfile` / `paths.countries_root` | `lsms_library/local_tools.py`, `lsms_library/paths.py` | Sanctioned L1 reader, org-table parser, and country root resolver (per `STANDING.md §2/§4`) | core IO test suite | reuse |
| `_erhs_1995_sugar_unit_audit` | `lsms_library/_erhs_1995_sugar_unit_audit.py` | Read-only GH `#1884` audit helpers for `food3.dta` unit-code distribution, `g`-coded purchase benchmarking, and served Site Q verification | `tests/test_gh1884_erhs_1995_sugar_unit.py` | new (diagnostic-only, 0 hash movement) |

## §3 Definitions & conventions in force
- **Sanctioned IO & no-mutation contract**: `STANDING.md §4` (read only via
  `get_dataframe` / `df_from_orgfile` / `countries_root()`, never `pd.read_stata`
  or `pyreadstat` in library code).
- **Site Q contract**: `lsms_library/quantity_audit.py:18-33` — counts and names
  implausible values without clipping, rescaling, NaNing, or dropping.
- **ERHS unit-code scheme & open `#1061` boundary**:
  `lsms_library/countries/EthiopiaRHS/_/CONTENTS.org` (`* GH #1044`,
  `** Weights and median prices on "other" units (GH #2457)`, and
  `** Not fixed here (residuals)`): `1994b` and `1995` Stata files label only
  codes `1..31`, while codes `40..98` in `1995` follow the unified `1997`
  (`food4.dta`) dictionary (`92 = 'Gram'`), and `1995`'s unit scheme remains
  open under `#1061`.
- **ERHS `1995` food hooks & non-renumbered status**:
  `lsms_library/countries/EthiopiaRHS/1995/_/mapping.py` (`RENUMBERED`, GH `#1883`)
  and `CONTENTS.org` (`* 2026-12-24 — 1994b and 1995 food households that demo123 lacks`).
- **Keep unresolved source anomalies intact**: `CONTENTS.org` (`* 2026-12-16 — 1997 food quantity with terminal nines (GH #1983, #2067)`):
  do not alter a recorded value without explicit round-specific instrument or
  cleaning-syntax authority.

## §4 Invariants & assumptions
- All `STANDING.md §4` invariants apply (sanctioned IO, pandas 3.0 compliance,
  no hardcoded `files("lsms_library")/"countries"`).
- **Zero cache-hash movement**: `EthiopiaRHS/_/categorical_mapping.org`,
  `EthiopiaRHS/_/ethiopiarhs.py`, `EthiopiaRHS/1995/_/data_info.yml`, and
  `EthiopiaRHS/1995/_/mapping.py` are NOT modified. Placing the opt-in read-only
  audit module at top-level `lsms_library/_erhs_1995_sugar_unit_audit.py` moves
  `0 / 18` `EthiopiaRHS` `Country._table_cache_hash` values and `0 / 144`
  `Wave._input_hash` values (`CONTENTS.org` is excluded from hashing).
- **Privacy invariant**: No individual household identifiers appear in this
  ledger, `CONTENTS.org`, library code, or tests.
- **Scope boundary**: Held L1 verification covers `EthiopiaRHS/{1994a,1995,1997}`
  (`food1.dta`, `food3.dta`, `food4.dta`, `price1234_rev.tab`, `1995/Documentation/*`).
  `1994b` (`food2.dta`) and external `Unitconv.dta` / `Conv_rev.dta` are not
  held in this scope and are recorded as unexamined, not assumed.

## §5 Reuse decision

| quantity / behavior | decision (reuse / extend / new) | reason |
|---------------------|--------------------------------|--------|
| Reading `food3.dta` and `harmonize_unit` | reuse `local_tools.get_dataframe` & `df_from_orgfile` | `STANDING.md §4/§5` sanctioned IO |
| Derived `food_prices` / `food_quantities` / `food_kg_factors` | reuse `transformations.food_prices_from_acquired`, `food_quantities_from_acquired`, `food_kg_factors` | `STANDING.md §5` default reuse |
| Site Q high-tail price & low-tail quantity checks | reuse `quantity_audit.audit_quantities` & `audit_near_zero` | `STANDING.md §2`; avoids reimplementing Site Q thresholds |
| `1995` `food3.dta` unit-code distribution & `g`-coded Sugar audit | new (`lsms_library/_erhs_1995_sugar_unit_audit.py`) | Read-only diagnostic specific to GH `#1884`, following `_malawi_ihs5_price_review.py` / `_niger_diagnostics.py` pattern with zero hash impact |

## §6 Open questions for the human
- None blocking GH `#1884` closure. If IFPRI's external `Unitconv.dta` /
  `Conv_rev.dta` conversion tables or the original `1995` paper questionnaire
  for the flagged Debre Birhan purchase are later acquired, revisit whether
  code `92` on that single row was a `kg` (`1`) keypunch error (see also `#1061`
  for the broader `1994b`/`1995` high-code scheme audit).

---
### Phase 3 — verification (fill at task end)
- `lsms_library/_erhs_1995_sugar_unit_audit.py` — `OK (anchored on §2, §4, §5)`:
  read-only, sanctioned IO only (`get_dataframe`, `df_from_orgfile`,
  `countries_root`), reuses `transformations` and `quantity_audit` directly,
  mutates no served tables, moves `0 / 18` `Country._table_cache_hash` and
  `0 / 144` `Wave._input_hash` entries.
- `lsms_library/countries/EthiopiaRHS/_/CONTENTS.org` — `OK (anchored on §3, §4)`:
  documents the complete `1995` `food3.dta`, `ERHS_hhquestionnaire_1995.pdf`,
  `.SPS`, and `food4.dta` unit-authority audit with no household IDs.
- `tests/test_gh1884_erhs_1995_sugar_unit.py` — `OK (anchored on §2, §4)`:
  genuinely synthetic offline tests plus `@pytest.mark.requires_s3` held-data
  verification against `EthiopiaRHS/{1994a,1995,1997}` L1 blobs.
