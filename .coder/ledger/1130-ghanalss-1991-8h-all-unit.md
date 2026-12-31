# Prior-Art Ledger — GH #1130 (GhanaLSS 1991-92 Section 8H `u='All'` & `8h-farmgate` Audit)

> Per-task ledger inheriting `.coder/ledger/STANDING.md` (§0). Read-only
> pre-ruling investigation of `GhanaLSS` `1991-92` (GLSS3) Section 8H own-produce
> valuation (`8h-farmgate` extension options and `u == 'All'` semantics).

**Search tier used:** ripgrep + git floor (no live GitNexus MCP server in this
headless worker; substitution declared).

## §1 Task, restated

`GhanaLSS` `food_acquired` leaves `Expenditure` as `NaN` on all `1991-92`
(GLSS3) `s='produced'` rows (`287,712` rows), because `FARMGATE_WAVES` in
`lsms_library/countries/GhanaLSS/_/ghanalss.py:652` excludes `'1991-92'`. As a
consequence, `Country('GhanaLSS').food_prices(units='kgvalue')` is empty for
`1991-92` (`.coder/coverage/absent_verdicts.csv:37`, verdict
`empty-pending-machinery`). Before choosing among Option A (countable non-`All`
units only), Option B (include `u == 'All'` via `Q * P` or a distinct registered
derivation key), or Option C (status quo), GH #1130 requires reading the GLSS3
Section 8H questionnaire and interviewer manual and testing `u == 'All'`
empirically against GSS's own consumption aggregates (`EXP7.DTA`, `SUBAGG26.DTA`,
`AGG10.DTA`, `POV_GH.DTA`). This task delivers a read-only, unimported
diagnostic module and tests. No country config or derivation registry changes.

**Names.** The issue's Option B values `All` as the whole harvest. Multiplying the
counted `All` items by their unit price is a different action, so this audit names
actions instead of reusing the letter:

| action | own production valued | in the issue |
|---|---|---|
| `none` | nothing | Option C |
| `countable_qp` | `Q * P`, units other than `All` | Option A |
| `all_units_qp` | `Q * P`, `All` included | not an option there |
| `all_unit_price_per_visit` | `1 * P` per visit on `All` | the whole-lot reading, as a control |

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `FARMGATE_WAVES`, `derive_produced_farmgate_value`, `inputs_produced_farmgate` | `lsms_library/countries/GhanaLSS/_/ghanalss.py:652-770` | `8h-farmgate` valuation (`Expenditure = Quantity * Price`) for GLSS4–GLSS7 | `tests/test_ghanalss_8h_farmgate.py` | **cite only** (frozen pending ruling) |
| `GhanaLSS::food_acquired::8h-farmgate` | `lsms_library/countries/GhanaLSS/_/derivations.yml:140-185` | Derivation registry entry excluding `1991-92` | `tests/test_ghanalss_8h_farmgate.py` | **cite only** (frozen pending ruling) |
| `1991-92/_/food_acquired.py` | `lsms_library/countries/GhanaLSS/1991-92/_/food_acquired.py:1-221` | Builds `1991-92` `food_acquired` (`S9B` purchased + `S8H` produced with `wide_to_long` price-only padding) | `tests/test_ghanalss_visit_alignment.py` | **cite only** (read-only audit target) |
| `food_expenditures_from_acquired`, `food_prices_from_acquired`, `food_kg_factors` | `lsms_library/transformations.py:5186, 5560, 2827` | Canonical derived food tables and kg-factor inference | `tests/test_coverage_matrix.py`, food suite | **reuse** in counterfactual simulation |
| `is_this_feature_sane` | `lsms_library/diagnostics.py` | Sanity grader behind `coverage_matrix.grade_feature` | `tests/test_coverage_matrix.py` | **reuse** to test `sane` transition |
| `_ghanalss_glss123_sample_audit.py` | `lsms_library/_ghanalss_glss123_sample_audit.py` | Precedent read-only unimported audit module for GhanaLSS GLSS1–3 (`#1142`) | `tests/test_gh1142_1139_1138_ghanalss_glss123.py` | **pattern to follow** |
| `_ghanalss_1991_8h_all_unit_audit.py` | `lsms_library/_ghanalss_1991_8h_all_unit_audit.py` | Read-only GH #1130 anatomy, `EXP7`/`POV_GH` benchmark, and one-wave valuation of each action | `tests/test_gh1130_ghanalss_1991_8h_all_unit.py` | **new** (unimported diagnostic) |

## §3 Definitions & conventions in force

- **Derived food tables & kg factors**: per `STANDING.md §3` and
  `lsms_library/transformations.py:5186, 5560`.
- **GLSS3 Section 8H `u == 'All'` (code 25)**: `1991-92/Documentation/pdf/G3QPartB.pdf`
  pp. 8.9–8.12 (PDF pp. 9–12) prints a 25-code unit list with no `Single`/`Piece`
  code and code `25 = All`; `1991-92/Documentation/pdf/G3Intman.pdf` p. 42
  (`PART H: CONSUMPTION OF OWN PRODUCE`, `QUESTION 3`) defines `ALL` explicitly as
  the unit code for single-item counts (*"Goods for which the units are difficult
  to measure and are therefore determined by single units like one (1) pineapple,
  etc. ALL should be used for the unit code. The number of single items consumed
  is then recorded for the number of units. eg. 64 coconuts could be 64 ALL."*).
  This contrasts with GLSS1/GLSS2 Section 9B code 22 `'All'` = *"the whole lot"*
  (`GhanaLSS/_/CONTENTS.org:5456`, `derivations.yml:188-212`).
- **GLSS3 stratified recall & GSS `EXP7` / `POV_GH` annualization**:
  `GhanaLSS/_/CONTENTS.org:1656-1686`, `G3Intman.pdf` §1.9 & p. 43, and
  `1991-92/Documentation/pdf/Aggregat.pdf` pp. 8–9, 20, 33, 36–37, 39, 41:
  urban households receive 10 asks at 3-day intervals (9 bounded visits = 27
  days) and rural households 7 asks at 2-day intervals (6 bounded visits = 12
  days). GSS computes `EXP7.hp = sum(s8hq4..s8hq12) * s8hq14 * (365 / days) * (months / 12)`
  identically on `s8hq13 == 25` (`'All'`) and countable units (`99.83%` exact
  match on `All` under actual `S0B` schedule), sums to `SUBAGG26.homepro`, and
  applies the Scott & Amenuvegbe (1990) recall-duration factors (`1 / 1.029^2`
  urban, `1 / 1.029^3` rural) to produce `AGG10.impfoodc == POV_GH.impfoodc`.
- **Contradiction with `GhanaLSS/_/CONTENTS.org`, reported and not edited here.**
  It says `All` "reads as \"the whole harvest\" rather than a countable quantity",
  and gives that and the 28% as why `1991-92` is not wired "until someone reads the
  GLSS3 form". The manual, reread for this correction, gives "64 coconuts could be 64
  ALL". Also `CONTENTS.org:1468-1472`,
  `GhanaLSS/_/ghanalss.py:648-652`, `GhanaLSS/_/derivations.yml:178-181`, and
  `.coder/ledger/ghanalss-produced-qp.md §4` repeat both premises. The 28% counts price-only visit slots as
  rows; of the rows with a quantity, 99.8% also have a price.

## §4 Invariants & assumptions

- All `STANDING.md §4` invariants apply (sanctioned IO only via `get_dataframe`
  and `Country`; pandas 3.0 discipline; no hardcoded 64-char hex hashes in tests;
  `encoding="utf-8"` on text reads).
- `_ghanalss_1991_8h_all_unit_audit.py` MUST NOT be imported by a package entry
  point, build transform or country script. The test checks that statically; no
  before/after hash comparison was made.
- **Wave-subset safety**: `Country('GhanaLSS').food_prices(waves=['1991-92'], units='kgvalue')`
  triggers GH #1487 all-waves pooling (`country.py:12575-12591`), so single-wave
  counterfactual simulations call `transformations.food_prices_from_acquired`
  directly on `Country('GhanaLSS').food_acquired(waves=['1991-92'])`. The API
  estimates its kilogram factors from all seven waves, so these row counts and the
  `sane` result are not what it would serve. **They retire no coverage verdict.**
- **Price-only padding invariant**: `1991-92` `food_acquired` carries `207,293`
  price-only replicated visit rows (`Quantity` NaN, `Price` non-null) out of
  `287,712` produced rows; active consumption denominator is `80,419`
  (`Quantity > 0`), and price-only rows must remain `Expenditure = NaN` and
  unstamped under every valuation option.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `food_expenditures` / `food_prices` counterfactuals | **reuse** `transformations.food_*_from_acquired` | §0 default; avoids duplicating derivation or kg-factor ladder |
| `food_prices` sanity check | **reuse** `diagnostics.is_this_feature_sane` | exact boundary used by `coverage_matrix.grade_feature` |
| raw `S8H` / `EXP7` / `POV_GH` / `S0B` reads | **reuse** `local_tools.get_dataframe` | sanctioned IO (§0/§4) |
| GH #1130 anatomy, GSS benchmark, & one-wave valuation of each action | **new**, in `lsms_library/_ghanalss_1991_8h_all_unit_audit.py` | read-only unimported diagnostic (follows `_ghanalss_glss123_sample_audit.py` precedent) |

## §6 Open questions for the maintainer (GH #1130 ruling)

1. **Which action** (`none`, `countable_qp`, `all_units_qp`): Given that `G3Intman.pdf` p. 42 defines
   `All` (code 25) as single-item counts and GSS `EXP7.DTA` / `POV_GH.DTA`
   values `All` by `Q * P` with `99.83%` exact float agreement (and GLSS4–GLSS6
   already apply `8h-farmgate` `Q * P` to `u == 'All'`), should `1991-92` extend
   `GhanaLSS::food_acquired::8h-farmgate` to all `80,277` active `Q & P` rows
   (`99.82%` of active consumption), or stamp `u == 'All'` (`22,548` rows) under
   a separate key, or restrict to non-`All` (`57,729` rows = `71.79%`, dropping
   `99.4%` of Egg and `72.9%` of Chicken)?
2. **Follow-up items if `all_units_qp` lands**:
   - Should `1991-92/_/food_acquired.py` drop the `207,293` `wide_to_long`
     price-only phantom visit slots (GH #851) before or alongside extending
     `8h-farmgate`?
   - Should `GhanaLSS/_/no_kg_factor.yml` add `All` to `Egg` (since `99.4%` of
     GLSS3 own-produced `Egg` rows sit on `u == 'All'`, yielding an inferred
     `0.363` kg/egg on the single-wave slice)?
   - Should `1991-92` keep its `280` `s8hq1 == 2` positive-quantity rows (which
     GSS `EXP7.DTA` includes on `279/280` rows), aligning with GH #1141/#1145?
   - `.coder/coverage/absent_verdicts.csv:37` (`GhanaLSS,food_prices,1991-92`) can be
     retired only after the implementation PR builds the pooled
     `food_prices(units='kgvalue')` and `1991-92` grades `sane` there.

---
### Phase 3 — verification

- `lsms_library/_ghanalss_1991_8h_all_unit_audit.py` — `OK (anchored on §2, §4, §5)`:
  unimported read-only diagnostic module; reuses `get_dataframe`,
  `transformations.food_expenditures_from_acquired`,
  `transformations.food_prices_from_acquired`, and `diagnostics.is_this_feature_sane`.
- `tests/test_gh1130_ghanalss_1991_8h_all_unit.py` — `OK (anchored on §3, §4)`:
  invented frames, static reachability checks, and `requires_s3` counts for
  `1991-92`. No test needs `1991-92` to stay unwired.
