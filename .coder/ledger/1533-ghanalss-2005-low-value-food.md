# Prior-Art Ledger — GH #1533 (`GhanaLSS` `2005-06` low-tail `Value`-unit `food_acquired` rows)

> Living, git-tracked snapshot of the machinery, definitions, and conventions
> bearing on GH #1533. Inherits the repo §0 baseline in
> `.coder/ledger/STANDING.md` — cites `STANDING.md`, `CLAUDE.md`,
> `lsms_library/data_info.yml`, and `lsms_library/countries/GhanaLSS/_/CONTENTS.org`
> rather than re-copying them.

**Search tier used:** ripgrep + git (floor). gitnexus was not invoked.

## §1 Task, restated

Diagnose the `413` `u='Value'` rows in `GhanaLSS` wave `2005-06` (GLSS5) of the
registered `food_acquired` table that Site Q's lower-tail screen
(`quantity_audit.audit_near_zero`, GH #1493) flags as more than `100x` below
their `(t, u, j)` cell's 10th percentile (median `3.0` GHC against cell `p10`
median `2,000.0` GHC). Trace every flagged row back to raw GLSS5 microdata
(`Data/partb/sec9b.dta`), the printed questionnaire (`Documentation/G5QPartB.pdf`),
and GSS's official expenditure aggregates (`Data/aggregates/GLSS5-e.zip`,
`GLSS5-exp.zip`, `GLSS5-agg.zip`), discriminate H1 (library-side wiring bug),
H2 (post-July 2007 `10,000:1` GHS redenomination vs. raw trailing-zero
truncation), and H3 (count/code entered in an amount field), and add a
read-only diagnostic module plus offline and held-data L1 tests without moving
any `GhanaLSS` cache hash or mutating served data.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `audit_near_zero` / `implausible_quantities` | `lsms_library/quantity_audit.py:1405` / `:1442` | Site Q lower-tail screen (`p10 / Quantity > 100`, positive values only, `(t,u,j) -> (t,u) -> (t)` ladder, report-only never mutates) | `tests/test_quantity_audit.py` | reuse |
| `GhanaLSS/2005-06/_/food_acquired.py` | `lsms_library/countries/GhanaLSS/2005-06/_/food_acquired.py:1-256` | Builds `2005-06` canonical `food_acquired` from `partb/sec9b.dta` (`s='purchased'`, `u='Value'`, `Quantity == Expenditure`) and `partb/sec8h.dta` (`s='produced'`, `8h-farmgate`) | `tests/test_ghanalss_visit_alignment.py`, `tests/test_ghanalss_8h_farmgate.py` | reuse (unchanged) |
| `GhanaLSS/1998-99/_/food_acquired.py` & `2012-13/_/food_acquired.py` | `lsms_library/countries/GhanaLSS/{1998-99,2012-13}/_/food_acquired.py` | Sibling multi-visit GLSS waves for cross-wave `u='Value'` comparison (old GHC vs post-2007 GHS) | GhanaLSS test suite | reuse (unchanged) |
| `get_dataframe`, `df_from_orgfile`, `format_id` | `lsms_library/local_tools.py` | Sanctioned data/org readers and ID formatting (`STANDING.md §2/§4`) | yes | reuse |
| `get_data_file` | `lsms_library/data_access.py` | Sanctioned L1/DVC file locator (used to open `GLSS5-{exp,e,agg}.zip` read-only) | yes | reuse |
| `countries_root` | `lsms_library/paths.py` | Honours `LSMS_COUNTRIES_ROOT` (`STANDING.md §4`) | yes | reuse |
| `_ghanalss_2005_value_unit_audit` | `lsms_library/_ghanalss_2005_value_unit_audit.py` | Read-only GH #1533 forensic helpers (`verify_value_unit_parity`, `classify_multi_visit_trajectories`, `summarize_household_scale_context`, `reconcile_with_gss_aggregates`, `discriminate_hypotheses`) | `tests/test_gh1533_ghanalss_2005_value_unit.py` | new (diagnostic-only, unimported by builders) |

## §3 Definitions & conventions in force

- **LCU-only `u='Value'` convention**: `GhanaLSS/_/CONTENTS.org:4036-4058` and
  `GhanaLSS/2005-06/_/food_acquired.py:10-12` — before 2016-17, GLSS Section 9B
  elicits purchase expenditure only (no physical quantity, no unit); served
  rows emit `s='purchased'`, `u='Value'`, `Quantity == Expenditure`, and
  `Price = NaN`. `transformations.py:72-79,320-363` treats `u='Value'` as
  currency-denominated by design.
- **GLSS5 currency denomination**: `GhanaLSS/_/CONTENTS.org:3306-3311` and
  `lsms_library/data_info.yml` (`Currency`) — `2005-06` is denominated in old
  Ghana Cedis (`GHC`, prior to the July 2007 `10,000 GHC = 1 GHS`
  redenomination); `Expenditure` is nominal local currency by contract.
  (Note: `CONTENTS.org:3074` contains a prose typo reading "100:1 redenomination";
  line `3308` gives the true `1 GHS = 10,000 GHC` factor.)
- **GLSS5 Section 9B visit mapping**: `GhanaLSS/_/CONTENTS.org:1387-1420` and
  `G5QPartB.pdf` pp. 36–49 (printed pp. 9.13–9.26) — `s9bq1..s9bq10` map to
  calendar visits `2..11` (10 consumption asks over a 33-day cycle; 3-day
  spacing).
- **Site Q report-only contract**: `lsms_library/quantity_audit.py:25-39` and
  `GhanaLSS/_/CONTENTS.org:3125-3142` — count and name implausible values;
  never silently clip, rescale, NaN, or drop source rows without an unambiguous
  library bug or explicit maintainer ruling.

## §4 Invariants & assumptions

- Repo-wide invariants per `STANDING.md §4`: sanctioned IO only
  (`get_dataframe` / `get_data_file` / `countries_root`; no `pd.read_stata`,
  no `dvc` CLI), pandas 3.0 discipline, no `v` baked into parquets.
- **Zero cache-hash movement**: `_ghanalss_2005_value_unit_audit.py` is never
  imported by any wave script, `country.py`, or `_build_registry._BUILD_TRANSFORMS`,
  so every `GhanaLSS` `Country._table_cache_hash` and `Wave._input_hash` is
  structurally invariant.
- **No household-ID leakage**: tracked files, ledgers, reports, and tests report
  aggregate counts, quantiles, and distributions only — never individual
  household IDs (`i`, `hhid`, or `(clust, nh)` pairs).
- **Single-source-truth `sec9b` harmonization**: `2005-06/_/food_acquired.py`
  sums multiple `freqcd` codes that map to one canonical `j` within `(i, j, visit)`.
  Exactly one of the 413 flagged rows (`Milk (powder)`, visit 2, `4.0`) sums
  two raw cells (`freqcd=45` `= 2.0` + `freqcd=46` `= 2.0`), so `414` raw
  positive cells map to `413` served rows across `394` `(clust, nh, freqcd)`
  records.
- **GSS GLSS5 aggregate oracle split**: `GLSS5-e.zip/e10.dta` and
  `GLSS5-exp.zip/exp10.dta` hold food items (`384` of `394` flagged records);
  GSS classifies tobacco codes (`freqcd` `163`, `164`, `165` — the remaining
  `10` of `394` flagged records) in `GLSS5-e.zip/e9.dta` (frequent non-food).

## §5 Reuse decision

| quantity / check | decision | reason |
|------------------|----------|--------|
| Site Q lower-tail screening (`413` rows) | reuse | Call `quantity_audit.audit_near_zero` and `implausible_quantities` directly |
| Raw `sec9b` / `harmonize_food` reading | reuse | `local_tools.get_dataframe`, `df_from_orgfile`, `format_id`, `paths.countries_root` |
| Reading `.dta` inside `GLSS5-{exp,e,agg}.zip` | reuse | Locate archive via `data_access.get_data_file`, extract to temp dir, read via `get_dataframe` |
| H1/H2/H3 hypothesis discrimination & GSS oracle reconciliation | new | Specific forensic analysis for GH #1533; isolated in `_ghanalss_2005_value_unit_audit.py` |

## §6 Open questions for the human

- **Maintainer Tier-C policy ruling for raw GLSS5 `sec9b.dta` low-tail `Value` cells**:
  H1 (library wiring bug) and H2-redenomination (post-2007 `10,000:1` GHS) are
  both definitively refuted, and GSS's official GLSS5 aggregates (`e10`/`exp10`/`e9`)
  use all `394 / 394` flagged records verbatim with zero rescaling. The `413`
  served rows (`3,431` GHC = `0.000023%` of wave purchased food expenditure) are
  raw source keypunch slips in `sec9b.dta` — predominantly `~1,000x` trailing-zero
  truncation among multi-visit trajectories (`99/165` in `[500, 2000]`, median
  `1,000x`), combined with boundary-visit spikes (`visit 2`: `109`, led by
  `val=20`; `visit 11`: `85`, led by `val=3, 1`) and `249` single-visit cells
  that cannot be unambiguously distinguished from counts/codes without paper
  forms. Should the library:
  1. **(Recommended) Keep served `2005-06` `food_acquired` rows verbatim** under
     Site Q's count-and-name contract (matching GSS's own released aggregates and
     leaving all `GhanaLSS` cache hashes unchanged), documenting the finding in
     `GhanaLSS/_/CONTENTS.org`; or
  2. Expose an opt-in diagnostic flag / downstream screen (without mutating
     default served data); or
  3. Mask/NA a documented subset at source (which would diverge from GSS's
     official aggregates and leave the `498` unflagged `< 100` GHC food cells
     arbitrarily split at Site Q's `p10 / 100` boundary).

---
### Phase 3 — verification

- `lsms_library/_ghanalss_2005_value_unit_audit.py::verify_value_unit_parity` — OK (anchored on §3): verifies `u='Value'` `s='purchased'` and `Quantity == Expenditure` without mutating input.
- `lsms_library/_ghanalss_2005_value_unit_audit.py::extract_near_zero_value_rows` — OK (anchored on §2/§5): reuses `quantity_audit.audit_near_zero` and `implausible_quantities` directly.
- `lsms_library/_ghanalss_2005_value_unit_audit.py::classify_multi_visit_trajectories` — OK (anchored on §3/§4): traces `(i, j, visit)` to raw `s9bq1..s9bq10` without fabricating values or collapsing multi-`freqcd` sums.
- `lsms_library/_ghanalss_2005_value_unit_audit.py::summarize_household_scale_context` — OK (anchored on §3/§4): evaluates whole-household and same-visit scale context purely as aggregate summaries.
- `lsms_library/_ghanalss_2005_value_unit_audit.py::reconcile_with_gss_aggregates` — OK (anchored on §4/§5): reconciles `e10`, `exp10`, `e9`, and `agg7` using sanctioned `get_data_file` + `get_dataframe` IO.
- `lsms_library/_ghanalss_2005_value_unit_audit.py::discriminate_hypotheses` — OK (anchored on §3): maps empirical checks to H1/H2/H3 verdicts and Tier-B vs Tier-C policy recommendation.
- `tests/test_gh1533_ghanalss_2005_value_unit.py` — OK (anchored on §4): covers synthetic offline logic, structural zero-hash coupling (AST + `_BUILD_TRANSFORMS` + deterministic 64-hex computation, zero hardcoded digests), and held-data L1 assertions (`@pytest.mark.requires_s3`), with zero household IDs and zero undeclared `pytest.skip`.
