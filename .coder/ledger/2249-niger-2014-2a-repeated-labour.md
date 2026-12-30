# Prior-Art Ledger — GH #2249 (`Niger` `2014-15` Section 2A Repeated Parcel Labour Lines)

> Living, git-tracked prior-art ledger for GH #2249. Inherits the repo §0
> baseline in `.coder/ledger/STANDING.md`.

**Search tier used:** ripgrep + git floor (gitnexus not invoked).

## §1 Task, restated
Audit the 405 repeated household-field-parcel keys (`(GRAPPE, MENAGE, EXTENSION,
AS02AQ01, AS02AQ03)`) across 912 of 5,139 lines in `Niger` `2014-15` post-harvest
Section 2A (`ECVMA2_AS2AP2.dta`), which `Niger/2014-15/_/plot_labor.py` currently
sums onto `(t, i, plot_id, source)` via `niger._finish_plot_labor` (PR #2196,
v0.21.0). Reproduce all GH #2249 baseline and cross-roster counts, measure exact
stage-block repetitions beyond the first, audit all held `2014-15/Documentation/`
PDFs for how `AS02AQA` was generated, and run per-hectare (`days/ha`,
`wage_FCFA/ha`) and `2011-12` longitudinal panel econometric checks to
discriminate crop-split vs repeated-parcel-total hypotheses. Deliver a read-only,
opt-in audit module (`lsms_library/_niger_2014_2a_labour_audit.py`) and synthetic
plus held-L1 tests (`tests/test_gh2249_niger_2014_2a_labour.py`) while leaving
served `Niger` `2014-15` `plot_labor` sums, keys, and cache hashes completely
unchanged (per GH #2249).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `Niger/2014-15/_/plot_labor.py` (`_rows`) | `lsms_library/countries/Niger/2014-15/_/plot_labor.py:39` | Reads `ECVMA2_AS2AP1.dta` and `ECVMA2_AS2AP2.dta` (family, hired, other; sowing + harvest stages), applies rule-(c) gate zeros and day/wage sentinels | `tests/test_gh2013_niger_2014_ph_harvest_labor.py` | leave untouched (GH #2249) |
| `Niger/2011-12/_/plot_labor.py` (`_rows`) | `lsms_library/countries/Niger/2011-12/_/plot_labor.py:39` | Parallel 2011-12 ECVMA `plot_labor` builder reading `ecvmaas1_p1.dta` and `ecvmaas1_p2.dta` | `tests/test_gh2013_niger_2014_ph_harvest_labor.py` | leave untouched |
| `niger._coerce_days`, `_coerce_wage`, `_finish_plot_labor`, `plot_labor_inputs` | `lsms_library/countries/Niger/_/niger.py:2648-2930` | Shared ECVMA sentinel coercion (`99/999` days, `999999` wage), `(t, i, plot_id, source)` sum collapse, and derivation inputs | `tests/test_gh2013_niger_2014_ph_harvest_labor.py` | mirror rules read-only; do not edit `niger.py` (would move every Niger hash) |
| `Wave.grab_data('plot_features')` | `lsms_library/countries/Niger/2014-15/_/plot_features.py`, `2011-12/_/plot_features.py` | Canonical parcel `Area` (ha) with ECVMA missing-code and GH #2364 area rulings | `tests/test_gh2361_niger_parcel_answers.py` | reuse for held parcel areas |
| `get_dataframe`, `format_id` | `lsms_library/local_tools.py` | Sanctioned Stata reader and canonical ID formatter | repo-wide | reuse (per `STANDING.md §2/§5`) |
| `countries_root` | `lsms_library/paths.py` | Resolves `LSMS_COUNTRIES_ROOT`-aware config/data directory | repo-wide | reuse (per `STANDING.md §4`) |
| `_niger_2014_2a_labour_audit.py` | `lsms_library/_niger_2014_2a_labour_audit.py` | Read-only GH #2249 forensic audit (cross-roster alignment, exact stage-block repetition, SUM vs MEAN per-ha & 2011-12 longitudinal DiD) | `tests/test_gh2249_niger_2014_2a_labour.py` | new (opt-in diagnostic, outside build closure) |

## §3 Definitions & conventions in force
- **Household key (2014-15)**: `(GRAPPE, MENAGE, EXTENSION)` formatted as
  `GRAPPE + '0' + zero-padded MENAGE + EXTENSION` via `niger.i` (GH #679;
  `Niger/_/CONTENTS.org:511-600`). Extensions `0` and `1` link to 2011-12 via
  `Niger/_/updated_ids.json`; extension `2` (split-offs) is unlinked.
- **Parcel key (`plot_id`)**: `"{field}_{parcel}"` — `(AS02AQ01, AS02AQ03)` in
  `ECVMA2_AS2AP2.dta`, `(AS01Q01, AS01Q03)` in `AS2AP1`/`AS1P1`/`AS1P2`/`AS1AP2`,
  `(AS02EQ01, AS02EQ03)` in `AS2E1P2`, `(as01q03, as01q05)` in 2011-12
  `ecvmaas1_p2.dta`.
- **ECVMA labour blocks & sentinels**: Family sowing/upkeep `2A.28-33`, harvest
  `2A.36-41`; mutual aid (`other`) sowing/upkeep `2A.34`, harvest `2A.42` (col E
  outlay is not a wage); hired sowing/upkeep `2A.35`, harvest `2A.43` (col E is
  cash wage). Sentinels: `99`/`999` days, `999999` wage. Rule (c) gate zero:
  `gate == 2` fills `0` only over blank day cells (`Niger/_/CONTENTS.org:7219-7353`).
- **PR #2196 F4 / GH #2249 baseline**: `Niger/_/CONTENTS.org:7268-7296` records
  405 repeated keys / 912 rows in 273 households (`322` x2, `67` x3, `14` x4,
  `1` x5, `1` x6), `AS2AP1` listing 397 once each, and positive-day row counts
  on repeated keys (`2A.34`: 83/73, `2A.35`: 234/191, `2A.42`: 34/21, `2A.43`:
  94/58). `Niger/_/CONTENTS.org:7705-7716` (GH #2363) notes not to sum repeated
  2A lines to test for activity.
- **Documentation mechanism**: `Niger/2014-15/Documentation/ecvma2_quest_ag_el_p2.pdf`
  pp. 3-9 shows no printed order-number column on any grid (`AS02AQA`, `AS01QA`,
  `AS01QB`, `AS02EQ0` are CSPro sequential entry line numbers; `ddi-documentation-english_microdata-2676.pdf`
  p. 13 confirms paper questionnaires entered in CSPro by field team operators).
  Pages 4-5 added a new `SECTION 1: AGRICULTURE - ACCESS A LA TERRE` parcel-crop
  continuation (`ECVMA2_AS1AP2.dta`, `AS01QB`, 10,157 rows) immediately ahead of
  page 6's Section 2A header instruction `(Reprendre les numéros d'ordre des mêmes
  parcelles au premier passage telles qu'elles apparaissent dans la Section 1
  ci-dessus)`. Three technical documents listed on DDI pp. 17-18
  (`ECVMA2_Basic_Info_Doc.pdf`, `ECVMA2_Manuel_Enqueteur_p1.pdf`,
  `ECVMA_Manuel_P2.pdf`) are not held in `Niger/2014-15/Documentation/`.

## §4 Invariants & assumptions
- All repo invariants in `STANDING.md §4` apply (sanctioned IO only, pandas 3.0,
  `countries_root()` resolution, no in-tree parquets).
- **Zero cache-hash movement**: `_niger_2014_2a_labour_audit.py` MUST NOT be
  imported by any module in `lsms_library/` or registered in `_BUILD_TRANSFORMS`,
  and `Niger/2014-15/_/plot_labor.py` and `Niger/_/niger.py` MUST NOT be edited.
- **Zero served-data mutation**: GH #2249 explicitly directs retaining original
  order/plot IDs and leaving `#2196` sums unchanged until a source explanation
  or maintainer stage-wise policy ruling is made.
- **Privacy**: never record real household identifiers in tracked ledgers,
  docstrings, or synthetic tests.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Stata source reading & ID formatting | reuse `get_dataframe`, `format_id`, `countries_root` | `STANDING.md §5` |
| Parcel `Area` (ha) with ECVMA rulings | reuse `Wave.grab_data('plot_features')` | avoids reinventing `ecvma_area_rulings` (GH #2364) |
| Panel household ID walk (`2014-15 -> 2011-12`) | reuse `Niger/_/updated_ids.json` | exact committed GH #679 crosswalk |
| GH #2249 forensic alignment, stage-block & intensity checks | new `lsms_library/_niger_2014_2a_labour_audit.py` | read-only diagnostic isolated from `_BUILD_TRANSFORMS` and Niger cache hashes |

## §6 Open questions for the human
- **Tier-C/D residual for GH #2249**: Empirical evidence across four
  identification strategies (Pass-1 `AS2AP1` placebo `0.98x`, cluster-FE + area +
  crop-count `2.23x` SUM vs `1.05x` MEAN, within-household FE on 150 dual-type
  households `2.05x` SUM vs `1.03x` MEAN, and 2011-12 panel DiD on 251 vs 1,168
  households `2.16x` SUM vs `1.04x` MEAN) demonstrates that the dominant bias on
  the 405 repeated keys is **duplicated parcel totals** (inflating 16%-18% of
  served 2014-15 `plot_labor` days/wages), while a genuine crop-split minority
  remains (notably hired harvest `2A.43`: `1.17x` SUM vs `0.60x` MEAN because
  36/94 positive rows sit alone on one crop line). Should a future release
  (a) acquire `ECVMA_Manuel_P2.pdf` / `ECVMA2_Basic_Info_Doc.pdf` first,
  (b) keep `#2196` SUM with an opt-in audit flag, or (c) apply an explicit
  deduplication / averaging policy on repeated keys?

---
### Phase 3 — verification
- `lsms_library/_niger_2014_2a_labour_audit.py` — `OK (anchored on §2, §3, §4, §5)`:
  read-only, sanctioned `get_dataframe` / `countries_root` IO only, reuses
  `Wave.grab_data('plot_features')` and `updated_ids.json`, unimported by any
  builder, absent from `_BUILD_TRANSFORMS` and all 380 `_closure_parts` entries;
  reproduces every GH #2249 baseline count (`5,139`, `405` keys / `912` rows /
  `507` excess, `36 / 88 / 10 / 14` = `1,576` days and `1,403,795` FCFA,
  `6,662` unique 2011-12 keys) and all intensity/longitudinal benchmarks.
- `tests/test_gh2249_niger_2014_2a_labour.py` — `OK (anchored on §4)`:
  4 synthetic offline unit tests (including AST import scan, `_BUILD_TRANSFORMS`
  closure check, and non-hardcoded deterministic 64-hex hash verification) plus
  3 `@pytest.mark.requires_s3` held-L1 tests pinning all GH #2249 counts and
  intensity ratios; zero undeclared `pytest.skip(...)`, zero real household IDs.
