# Prior-Art Ledger — GH #2256: Cross-Country `plot_labor` Gate-Zero Census & Mean/Median Impact Audit

> Per-task ledger. Inherits the repo §0 baseline in `.coder/ledger/STANDING.md`
> and builds directly on `.coder/ledger/labor-gate-20261220.md` (PR #2200),
> `.coder/ledger/sweep-plot-labor-keys-20261221.md` (PR #2239, origin of the
> GH #2256 residual issue), and `.coder/ledger/sweep-plot-labor-keys-20261224.md`
> (GH #2142 follow-up). Zero served `plot_labor` outputs or cache hashes move on
> this branch; this ledger and its read-only audit module supply the complete
> cross-country evidence for the maintainer's unified Tier-C ruling.

**Search tier used:** ripgrep + git floor (direct inspection of all 15 country
`plot_labor` builders, `lsms_library/derivations.yml`, `lsms_library/labor_days.py`,
`lsms_library/data_info.yml`, and the seven EHCVM `CONTENTS.org` files).

## §1 Task, restated

`plot_labor` is a script-path table (`materialize: make`) declared by 15 countries
in `Feature('plot_labor').countries`. Across the corpus — and within **Niger**
itself across the ECVMA (`2011-12`, `2014-15`) to EHCVM (`2018-19`, `2021-22`)
boundary — builders treat a labour gate answered `"No"` (`2 = Non`, or worker
count `0`) over blank day cells in incompatible ways:

- Some waves emit `PersonDays = 0` stamped `::plot_labor::gate-zero`
  (`Niger` ECVMA hired/other, `Tanzania` hired + SDD/Y5 family, `Uganda` hired +
  2009-10/2010-11/2019-20 family, `Ethiopia` hired/other, `Nigeria` W1-W4 hired).
- Other waves omit all-`"No"` parcels altogether (`Mali`, `Niger`, `Burkina_Faso`,
  `Senegal`, `Benin`, `CotedIvoire`, `Guinea-Bissau`, `Togo` EHCVM `s16a`;
  `Mali` EAC-I; `Malawi`; `GhanaSPS`; `GhanaLSS`).
- Some ungated or partially-filled blocks serve explicit `0` rows without
  `::plot_labor::gate-zero` (`Niger` ECVMA family, `Ethiopia` W1-W3 family and
  partial hired/other, `Nigeria` W1-W2 family / W1-W3 other / W5 hired,
  `Tanzania` R1-R4 family, `Uganda` 2011-12..2015-16 family and 2011-12 other).

This task delivers:
1. A complete static convention classification over all 15 `Feature('plot_labor')`
   countries.
2. A held-data census reproducing all 14 rows of GH #2256 (`Niger` 2011-12 to
   2021-22, `Mali` 2018-19/2021-22, `Burkina_Faso` 2018-19) and extending the
   exact measurement to every other held EHCVM wave (`Burkina_Faso` 2021-22
   Panel and Cross_Section, `Senegal` 2018-19 and 2021-22, `Benin` 2018-19 and
   2021-22, `CotedIvoire` 2018-19 and 2021-22, `Togo` 2018 and 2021-22),
   strictly separating explicit all-`"No"` parcels from partially missing /
   wholly unanswered gate parcels, `"Yes"`-blank parcels, and recorded `0`-day
   rows, and quantifying exact row counts, means, and medians under Policy 1
   (universal `gate-zero`), Policy 2 (omit `gate-zero`), and Status Quo.
3. Read-only audit module `lsms_library/_plot_labor_gate_zero_audit.py` and
   offline + held-data regression tests `tests/test_gh2256_plot_labor_gate_zero.py`,
   with **zero** served-value changes and **zero** cache-hash movement.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `GATE_ZERO`, `GATE_OVERRULED`, `MEMBER_DAY_SUM`, `WORKERS_TIMES_DAYS`, `WEEKS_TIMES_DAYS` | `lsms_library/labor_days.py:61-178` | Framework `plot_labor` derivation key constants | `tests/test_plot_labor_keys_*.py` | reuse unchanged (avoid moving importing countries' cache hashes) |
| `gate_days`, `nobody_worked`, `said_no_beside`, `line_keys`, `union_line_keys` | `lsms_library/labor_days.py:80-325` | Rule (c) gate evaluation and multi-line key union | `tests/test_plot_labor_keys_*.py`, `tests/test_plot_labor_derivations.py` | reuse conceptually; do not edit |
| `::plot_labor::gate-zero` entry | `lsms_library/derivations.yml:836-967` | Canonical rule text and country scope (`Ethiopia`, `Niger`, `Nigeria`, `Tanzania`, `Uganda`) | `tests/test_derivations.py` | cite unchanged |
| `get_dataframe`, `format_id` | `lsms_library/local_tools.py` | Sanctioned DVC/local reader and canonical ID formatter | corpus-wide | reuse (per `STANDING.md §5`) |
| `countries_root` | `lsms_library/paths.py` | `LSMS_COUNTRIES_ROOT`-aware config path resolver | corpus-wide | reuse (per `STANDING.md §4`) |
| `static_convention_table`, `classify_ehcvm_s16a_gates`, `policy_impact_summary`, `audit_ehcvm_s16a_file`, `audit_niger_ecvma_wave`, `held_ecvma_ehcvm_census` | `lsms_library/_plot_labor_gate_zero_audit.py` | Read-only GH #2256 static catalog, strict EHCVM gate classifier, and ECVMA+EHCVM Policy 1 vs Policy 2 impact evaluator | `tests/test_gh2256_plot_labor_gate_zero.py` | new top-level audit module (not imported by any builder -> 0 cache hashes moved) |

## §3 Definitions & conventions in force

- **Canonical `plot_labor.Derivation` contract**: `lsms_library/data_info.yml:4140-4164` and `lsms_library/derivations.yml:836-967`.
- **Rule (c) ("reported days win; gate fills 0 only over blank cells")**: `lsms_library/labor_days.py:80-110`, maintainer ruling A1/U17 (2026-12-19, GH #2115), extended to Niger ECVMA by ruling Q2 (2026-12-21, PR #2239).
- **EHCVM Section 16A phase gates**: family gates `s16aq32` (prep/sowing), `s16aq34` (maintenance), `s16aq36` (harvest) over `s16aq{33,35,37}b_*`; non-family (hired) gates `s16aq38`, `s16aq40`, `s16aq42` over `s16aq{39,41,43}{a,b,c}_*`. Codes: `1 = Oui`, `2 = Non`.
- **EHCVM `s16a` non-family days formula**: `workers x days` (`::plot_labor::workers-times-days`, ruling G9 Q1, 2026-12-20; `Mali/_/CONTENTS.org:2242-2256`, `Burkina_Faso/_/CONTENTS.org:6270-6291`).
- **Explicit all-`"No"` vs missing gate**: per `lsms_library/derivations.yml:859` ("A missing answer is not No"), a parcel qualifies for an EHCVM gate zero ONLY when all three phase gates for that source are explicitly `2 = Non` and every gated day (and wage) cell is blank. Partially missing (`Non` + `NA`) or wholly unanswered (`NA` + `NA` + `NA`) gate parcels MUST stay `NA` / omitted.

## §4 Invariants & assumptions

Inherits `STANDING.md §4` plus GH #2256-specific findings:

- **Zero mutation / zero cache-hash movement**: `lsms_library/_plot_labor_gate_zero_audit.py` is not imported by any country module, wave script, or `lsms_library/country.py`; verified by AST import scan (`tests/test_gh2256_plot_labor_gate_zero.py`) and pre/post hash diff across all 15 `plot_labor` countries (432 table hashes, 1,420 wave hashes, `build_transforms_fingerprint`: 0 changed).
- **Niger ECVMA partial-passage `gate-zero` mechanism**: Niger ECVMA `2011-12` and `2014-15` emit `0` per passage block (`days.mask(gate.eq(2) & days.isna(), 0)`) and collapse PP + PH-sowing + PH-harvest with `sum(min_count=1)` (`Niger/2011-12/_/plot_labor.py`, `Niger/2014-15/_/plot_labor.py`, `Niger/_/niger.py:_finish_plot_labor`). Consequently, **2,823 of Niger's 18,724 served ECVMA `gate-zero` rows** (`431` hired / `440` other in 2011-12; `946` hired / `1,006` other in 2014-15) have fewer than all 3 blocks answered `"No"` (because one passage is missing or carries an `NA` gate, and in 2014-15 `other` 1 parcel has `"Yes"` with blank days in one block alongside `"No"` in another). Any unified Policy 1 ruling must specify whether ECVMA keeps per-block `gate-zero` or tightens to all-3-blocks-`"No"`.
- **EHCVM partial-NA & all-NA gate hazard**: several EHCVM files hold non-trivial counts of blank-cell parcels whose gates are wholly `NA` or partially `Non`+`NA` — notably `Senegal 2018-19` (55 family all-NA; 55 hired all-NA + 1 partial `Non`+`NA`), `Benin 2021-22` (1 family all-NA; 37 hired all-NA + 2 partial `Non`+`NA`), `Burkina_Faso 2018-19` (7 family all-NA; 17 hired all-NA + 1 partial `Non`+`NA`), and `Togo 2018` (5 family all-NA; 6 hired all-NA + 1 partial `Non`+`NA`). Only `gates.eq(2).all(axis=1)` is safe; `(gates != 1).all(axis=1)` would silently fabricate zeros on unanswered parcels.
- **Unwired / non-distributed EHCVM waves**:
  - `Burkina_Faso 2021-22` ships both `Panel` (`7,350` valid parcels) and `Cross_Section` (`14,496` valid parcels) `s16a` files with complete labour grids, but `plot_labor` is not wired in `Burkina_Faso/_/data_scheme.yml` (`Burkina_Faso/_/CONTENTS.org:6039`).
  - `Senegal 2021-22` ships `s16a_me_sen2021.dta` (`6,112` valid parcels) with complete labour grids, not yet wired in `Senegal/_/data_scheme.yml`. (Wired 2026-12-31, GH #2774.)
  - `CotedIvoire 2021-22` ships `s16a_me_civ2021.dta` (`15,220` valid parcels) with **only the 6 phase use flags** (`s16aq32`..`s16aq42`) and zero day/worker/wage columns (`asked-not-distributed`; `CotedIvoire/_/CONTENTS.org:1614-1617`).
  - `Togo`'s first EHCVM wave is named `2018` (not `2018-19`), reading `2018/Data1/s16a_me_tgo2018.dta`.
- **EHCVM wage-only rows**: `Senegal 2018-19` (`2` hired rows) and `Senegal 2021-22` (`1` hired row) report a hired wage with blank `PersonDays`; these are excluded from `PersonDays` means/medians and must not be turned into `gate-zero` rows.
- **Zero recorded `0`-day parcels and zero overruled gates across all 15 EHCVM `s16a` files**: every non-NA EHCVM parcel `PersonDays` is strictly positive, and `0` rows have a phase gate `2 = Non` beside positive days in that phase. By contrast, Niger ECVMA serves `2` (2011-12 hired), `1` (2011-12 other), `3` (2014-15 hired), and `9` (2014-15 other) recorded `0`-day rows where a gate answered `1 = Oui`, plus `141` / `119` recorded `0`-day ungated `family` rows and `1` overruled row (`2011-12` `other`, 1 day).

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| raw `.dta` reads & ID formatting | reuse `get_dataframe`, `format_id`, `countries_root` | `STANDING.md §4/§5` |
| served Niger ECVMA frames | reuse `Country('Niger')[wave].grab_data('plot_labor')` | avoids pulling unheld waves via `sample()` while exercising the exact served wave parquet |
| static convention catalog, strict EHCVM gate classifier, Policy 1 vs 2 impact evaluator | new `lsms_library/_plot_labor_gate_zero_audit.py` | read-only audit machinery; must not enter `labor_days.py` so zero country cache hashes move |

## §6 Open questions for the maintainer (Tier-C ruling on GH #2256)

1. **Unified EHCVM + ECVMA gate-zero policy**:
   - **Option 1 (Universal `gate-zero`, rule (c) across ECVMA & EHCVM)**: emit `PersonDays = 0` (`::plot_labor::gate-zero`) on every EHCVM parcel where all 3 phase gates explicitly equal `2 = Non` over blank cells (`+49,725` rows across the 11 wired EHCVM waves in the 7 held countries, plus `Guinea-Bissau 2018-19`). Harmonizes Niger across 2014-15 -> 2018-19 (hired mean `4.81 -> 19.07`, median `0.0 -> 0.0`) and aligns West Africa with Tanzania, Uganda, Ethiopia, and Nigeria. Cost: re-warms 7-8 EHCVM countries (plus an explicit sub-ruling on whether Niger ECVMA tightens its `2,823` partial-passage `gate-zero` rows to all-3-blocks-`"No"`).
   - **Option 2 (Omit `gate-zero` rows — recorded-day rows only)**: drop Niger ECVMA's `18,724` `gate-zero` rows so West Africa serves only recorded-day (and wage-only) rows; callers wanting unconditional per-parcel averages join onto `plot_features` and fill missing with `0`. Harmonizes Niger across 2014-15 -> 2018-19 (hired mean `16.50 -> 43.36`, median `8.0 -> 18.0`) at a 1-country re-warm cost (`Niger` only), while leaving East/Southern/Anglophone countries (`Tanzania`, `Uganda`, `Ethiopia`, `Nigeria`) on `gate-zero` unless Option 2 is extended corpus-wide (5-country re-warm).
   - **Option 3 (Status quo)**: keep mixed conventions within Niger; disclosed via `Derivation` on ECVMA rows only, invisible in EHCVM served frames.

---
### Phase 3 — verification

- `lsms_library/_plot_labor_gate_zero_audit.py:static_convention_table` — `OK (anchored on §1, §2)`: covers all 15 `Feature('plot_labor').countries` with valid classification labels verified against builder source and `lsms_library/derivations.yml`.
- `lsms_library/_plot_labor_gate_zero_audit.py:classify_ehcvm_s16a_gates` — `OK (anchored on §3, §4)`: enforces `gates.eq(2).all(axis=1)` for explicit all-`"No"`, preserves `partial_no_na_blank` / `all_na_blank` / `yes_blank` / `wage_only` / `recorded_zero_gate_yes` / `gate_overruled` distinctly, and passes synthetic + held-data conservation checks across all 15 EHCVM `s16a` files.
- `lsms_library/_plot_labor_gate_zero_audit.py:policy_impact_summary` — `OK (anchored on §1)`: computes exact row counts, sums, means, and medians for Policy 1, Policy 2, and Status Quo; verified on synthetic and held data.
- `lsms_library/_plot_labor_gate_zero_audit.py:audit_niger_ecvma_wave` / `held_ecvma_ehcvm_census` — `OK (anchored on §4, §5)`: reproduces all 14 rows of GH #2256 and extends to all 36 ECVMA + EHCVM `(country, wave, source)` slices; reconciled against `Country(c)[w].grab_data('plot_labor')` for all 13 wired waves.
- `tests/test_gh2256_plot_labor_gate_zero.py` — `OK (anchored on §4)`: offline synthetic + AST isolation tests and `@pytest.mark.requires_s3` held-data pin tests all pass; 0 cache hashes moved across all 15 `plot_labor` countries (432 table hashes, 1,420 wave hashes).
