# Prior-Art Ledger — A5: sale above harvest on declared comparable sets (GH #2140, #2139, #2144; later #2112, #2123)

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md` (= `AGENTS.md`)
> and `lsms_library/data_info.yml` rather than copying them.

**Search tier used:** ripgrep+git floor.  The GitNexus MCP server did not
connect in this session, so call sites were swept with `rg` (blast radius in
§2).

**Branch:** `sweep/a5-sale-screen-20261220`, base `04325397a`.

## §1 Task, restated

This is ruling A5 (@ligon 2026-12-20; authoritative text:
`backlog-20261218/packet/DECISIONS.org` §A5).  It adds a READ-TIME,
REPORT-ONLY screen beside Site Q.  The screen names a served `crop_production`
row whose `Quantity_sold` exceeds its harvested `Quantity`.

- **Scope.** It judges only the pairs a country DECLARES comparable: unit,
  condition, `production_obs` pattern, crops and waves.  The declaration lives
  in one validated YAML per country, `countries/{C}/_/comparable_sets.yml`,
  beside `population.yml`.  That file is not a build input.
- **Counting.** Per wave it counts what it cannot check: rows outside the set,
  unit and condition mismatches, `Farm-level` sales, and so on.
- **Reporting.** It reports on Site Q's channels, under site
  `sale-above-harvest`: the ledger, `quantity_reports()`, its own
  `SaleAboveHarvestWarning`, and `LSMS_QUANTITY_STRICT`.
- **Invariants.** It never alters a value and moves 0 hashes.
- **First build.** Crop QUANTITY in Malawi (Modules G/I), Ethiopia (§9/§11,
  five cereals in kg, W2-W5), Nigeria W1/W2 (A3) and Uganda 2019-20
  (AGSEC5A/5B Q6/Q7).
- **Later instances.** #2112 (value) and #2123 (purchase above use) must fit
  the same mechanism.  #2071 stays its own issue.

## §2 Existing machinery

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `check_quantities` | `quantity_audit.py:2325` | Site Q entry point.  It is called in `Country._finalize_result` (`country.py:6121`) on the frame restricted to the served waves, with served labels.  Each sub-screen is in its own `try`. | yes | **extend**: one more sub-screen call (`quantity_audit.py:2392-2402`) |
| `_record_quantity_report` / `quantity_reports` | `quantity_audit.py:2261`, `:2289` | Per-(country, table) ledger and its accessor | yes | **reuse** |
| `_emit_quantity_report` | `quantity_audit.py:2270` | Warns via a site-to-class map; raises `QuantityImplausibleError` under the lever | yes | **extend**: one map entry (`:2284`) |
| `_format_quantity_report` | `quantity_audit.py:2157` | Message text per site | yes | **extend**: dispatches to `comparable_sets.format_report` (`:2162`) |
| `ReportedKgFactorPriceWarning`, site `reported-kg-factor-price` | `quantity_audit.py:684`, `:552`, `:1899` | The #1755 precedent: a site with its own subclass on Site Q's lever | yes | **precedent followed** |
| `Q._axis`, `Q._numeric`, `_MAX_NAMED` | `quantity_audit.py` | Index-or-column reader; float64 numeric with NaN (avoids the nullable `.gt` NA trap) | yes | **reuse** |
| `population.yml` loader | `population.py` | Validated per-country, per-wave YAML beside `data_scheme.yml`, outside the hash | yes | **pattern reused** (sibling file, refusal on unknown fields) |
| `_build_registry._EXCLUDED_CALLABLES` | `_build_registry.py:302-309` | Keeps read-path callables out of every fingerprint | yes | **extend**: 8 names |
| `country._BUILD_INPUT_SUFFIXES` | `country.py:1876` | `.py .csv .json .txt .tab .tsv` (plus non-CONTENTS `.org`); `.yml` is not hashed | — | **relied on** |

Blast radius (`rg`): `check_quantities` has one production caller
(`country.py:6121`).  `_emit_quantity_report` and `_format_quantity_report`
are module-internal.  `comparable_sets` is imported only by `quantity_audit.py`
(lazily, inside `check_quantities`) and the tests.  Nothing in a build path
imports it.

## §3 Definitions & conventions in force

- **Site Q's report contract.** `site`, `country`, `table`, `column`, `wave`,
  `n_judged`, `n_implausible`, `offenders`; it never clips, drops or NaNs.
  Cited from `CLAUDE.md` § "Site Q", table row "reported `KgFactor` (GH #1755)".
- **`Farm-level`.**  A structural plot marker for a sale or harvest that has no
  plot (`CLAUDE.md` § "The plot axis is `plot_id`"; Malawi and Ethiopia: GH
  #1457).
- **`u = 'Unknown'` and `condition = 'unknown_condition'`.**  These are index
  sentinels, never comparable (Uganda `CONTENTS.org` 3668-3672; Nigeria and
  Malawi per #842's pattern).  The loader refuses them as declared labels.
- **"A failure must not read as absence"** (`CLAUDE.md`, GH #1546).
  `ComparableSetError` subclasses `Exception` and `check_quantities` re-raises
  it.  Any other failure of the screen warns `SaleAboveHarvestWarning`,
  "could not run", and serves the table.

## §4 Invariants & assumptions

- **Report-only.**  `audit_comparable_sets` reads; the frame is returned
  unchanged by `check_quantities`.  Pinned by
  `test_check_quantities_files_a_report_and_changes_nothing` and mutant M8.
- **0 hashes.**  The YAML is not a build input (`.yml`; pinned by
  `test_the_file_is_not_a_build_input`).  Every `comparable_sets` callable is
  in `_EXCLUDED_CALLABLES` (pinned, with a non-vacuous probe, by
  `test_the_exclusion_keeps_the_screen_out_and_this_test_can_fail`).
- **The comparison is on SERVED labels.**  The Site Q call site passes the
  frame after `_finalize_result`'s mappings.  Malawi's `u`, Nigeria's folded
  sizes (`_canon_unit`) and Uganda's `harvest_units` labels are therefore what
  is compared, not raw codes.  This is why Nigeria's set holds only
  single-code labels (§6 Q1).
- **Waves.**  Requested-wave scoping is inherited from Site Q.  A request for
  an undeclared wave pays only the partition of `t`.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| ledger, accessor, lever | reuse | The ruling names Site Q's |
| warning class | new subclass (`SaleAboveHarvestWarning(QuantityImplausibleWarning)`) | Ruling, after #1755 |
| comparable set | new (`comparable_sets.py`) | No existing per-country declaration of comparability.  `population.yml` is the template for placement and validation |
| comparison | new, generic `Kind` (part, whole, unit and condition columns, value) | So #2112 (`Value_sold` against a harvest value) and #2123 (`plot_inputs` `Quantity_purchased` against `Quantity`, `Unit_purchased` against `u`) would each be a new `Kind`, plus a site constant, a warning subclass and one line in each of `_format_quantity_report` and `_emit_quantity_report`.  #2123 fits today's shape (`conditions: not-recorded`); #2112, two currency amounts, also needs an optional unit pair in `_partition`.  No test exercises a second kind.  The loader refuses an unregistered kind |

## §6 Open questions for the human

1. **Nigeria's sized units.**  `nigeria._canon_unit` folds each container-size
   family (A3 codes 11-14, 21-24, ...) into one served label, and W1-W3 serve
   no kg factor.  The screen can therefore judge only single-code labels, and
   GH #2139's 17 (W1) and 29 (W2) sized-unit flags stay *uncheckable*.  Two
   options would let it judge them: serve the native size (a raw-code column
   or a size-preserving `u`), or a sold kg factor.  Both are table changes.
   This blocks judging 1,242 (W1) and 2,266 (W2) raw pairs.
2. **Should a declared wave with no flag file a report?**  As built, a wave
   files a report only when it names a row.  Its per-bucket counts are in that
   report's `counts`, and for every wave in `comparable_set_coverage()`.  A
   zero-offender report would put a warning on every read of a clean wave.
   The ruling's "per wave, the screen also counts what it cannot check" is met
   through the accessor, not through the ledger, for clean waves.  An
   undeclared wave never reaches the ledger at all: Malawi 2024-25's 9,222
   `Farm-level` sales are visible only through `comparable_set_coverage()`.
   Is that the intended reading?
3. **Uganda condition 99 / 99** (`other_condition`; "Not Applicable" in
   2018-20) is kept as like with like.  That is an inference from
   `CONTENTS.org` 2447-2450, not a ruling.  No flag rests on it.
4. **`bench/feature_audit/scan.py`** needs no edit; this is not a question.
   `_SITE_Q_WARNING_TAXONOMY` classifies by `issubclass`, so
   `SaleAboveHarvestWarning`, a `QuantityImplausibleWarning`, is filed as
   `quantity_implausible`, and its text, which can name households, is never
   copied.  `_quantity_findings` drains the report as a `quantity_report`
   finding, with `site = 'sale-above-harvest'`, from the keys every Site Q
   report carries.  This follows the #1755 pattern
   (`ReportedKgFactorPriceWarning`, a `SurveyKgPriceWarning`).  A distinct
   check name would be cosmetic.  The framework lane edits that table, so it
   was left alone.
5. **Undeclared waves.**  These are left undeclared on purpose:
   - Malawi 2024-25: every sale is `Farm-level`.
   - Ethiopia 2011-12: §9 is short; 821 of 1,754 sales have no §9 row.
   - Nigeria W3-W5: not measured by #2139.
   - Uganda's other six waves: not measured by #2144.

   Each would be one more set, with its own evidence.

---
## Measurements

All counts are cold, on the served frame at base `04325397a` (node step
`a5-m3`), with the screen applied.  Head frame-equality and costs are in the
next table.

### Per wave: what is judged and what cannot be checked

Columns (rows recording a sale):
- **rows**: rows recording a sale;
- **farm**: `Farm-level`;
- **out**: outside the set;
- **nw**: no harvest;
- **np**: no sale quantity;
- **uu / um / uo**: unit unrecorded / mismatch / outside the set;
- **cu / cm**: condition unrecorded / mismatch;
- **ind**: indeterminate;
- **judged**, **above**, **2x** (above twice).

| country | wave | rows | farm | out | nw | np | uu | um | uo | cu | cm | ind | judged | above | 2x |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Malawi | 2010-11 | 7,379 | 1,431 | 1,055 | 3 | 2 | 1 | 724 | 1,126 | 23 | 136 | 0 | 2,878 | 70 | 50 |
| Malawi | 2013-14 | 2,598 | 528 | 437 | 25 | 0 | 0 | 205 | 369 | 0 | 33 | 0 | 1,001 | 15 | 10 |
| Malawi | 2016-17 | 7,412 | 1,635 | 722 | 31 | 0 | 0 | 1,055 | 854 | 0 | 126 | 0 | 2,989 | 75 | 43 |
| Malawi | 2019-20 | 11,179 | 2,673 | 1,558 | 10 | 0 | 0 | 1,117 | 1,264 | 0 | 268 | 0 | 4,289 | 101 | 70 |
| Malawi | 2024-25 | 10,419 | 9,222 | 1,197 (wave) | | | | | | | | | — | | |
| Ethiopia | 2011-12 | 3,725 | 2,064 | 1,661 (wave) | | | | | | | | | — | | |
| Ethiopia | 2013-14 | 5,079 | 2,171 | 2,280 | 0 | 473 | 0 | 0 | 0 | 0 | 0 | 13 | 142 | 12 | 10 |
| Ethiopia | 2015-16 | 4,595 | 2,161 | 1,974 | 1 | 185 | 0 | 0 | 235 | 0 | 0 | 0 | 39 | 1 | 1 |
| Ethiopia | 2018-19 | 2,574 | 1,075 | 1,316 | 0 | 68 | 0 | 0 | 100 | 0 | 0 | 0 | 15 | 1 | 1 |
| Ethiopia | 2021-22 | 2,631 | 1,219 | 1,161 | 1 | 68 | 0 | 0 | 142 | 0 | 0 | 0 | 40 | 2 | 1 |
| Nigeria | 2011Q1 | 3,677 | 0 | 0 | 10 | 51 | 64 | 78 | 1,270 | 0 | 0 | 0 | 2,204 | 91 | 64 |
| Nigeria | 2013Q1 | 3,515 | 0 | 0 | 12 | 19 | 6 | 128 | 2,299 | 0 | 0 | 0 | 1,051 | 31 | 15 |
| Uganda | 2019-20 | 6,677 | 0 | 0 | 0 | 0 | 258 | 188 | 0 | 1 | 453 | 0 | 5,777 | 4 | 2 |

The other waves are outside the set on `wave`: Nigeria 2016Q1, 2019Q1 and
2024Q1, and Uganda's other six.  `unmatched_declarations()` is empty for all
four countries.

### Against each issue's own rule, row by row

Each issue's raw rule (the multiset of id and amount tuples) is a subset of
the served judged pairs plus indeterminate pairs, in every wave.  Nothing is
raw-only.

| issue | wave | raw pairs | raw above | served judged | served above | served-only pairs (named in CONTENTS) |
|---|---|---:|---:|---:|---:|---|
| #2140 Malawi | 2010-11 | 2,865 | 69 | 2,878 | 70 | 13: 9 repeated G keys, 3 repeated I keys (one is the extra flag, 10 + 15 bags against 17), 1 blank `ag_i01` |
| #2140 Malawi | 2013-14 | 995 | 15 | 1,001 | 15 | 6: 5 repeated I keys, 1 `ag_i01 = 2` with a recorded sale |
| #2140 Malawi | 2016-17 | 2,989 | 75 | 2,989 | 75 | 0 |
| #2140 Malawi | 2019-20 | 4,289 | 101 | 4,289 | 101 | 0 |
| #2140 Ethiopia | 2013-14 | 152 | 13 | 142 + 13 ind. | 12 | 3: Teff 36/8 (grams blank), Teff 50/50 and Maize 150/90 (a blank §9 line).  The raw flag Barley 50 + grams is indeterminate |
| #2140 Ethiopia | 2015-16 | 38 | 1 | 39 | 1 | 1: Wheat 200/200 (a blank §9 line) |
| #2140 Ethiopia | 2018-19 | 15 | 1 | 15 | 1 | 0 |
| #2140 Ethiopia | 2021-22 | 38 | 1 | 40 | 2 | 2: Maize 30/50 (extra flag) and 150/10 (an `s11q07 = 2` record beside the sale) |
| #2139 Nigeria | 2011Q1 | 3,446 (2,204 single-code) | 108 (91) | 2,204 | 91 | 0; 1,242 sized raw pairs (17 flags) counted as unit outside the set |
| #2139 Nigeria | 2013Q1 | 3,317 (1,051 single-code) | 60 (31) | 1,051 | 31 | 0; 2,266 sized raw pairs (29 flags) likewise |
| #2144 Uganda | 2019-20 | 5,777 | 4 | 5,777 | 4 | 0 |

Above twice: Malawi 173 on both sides, Ethiopia 13, Uganda 2.

### Head, frame equality, cost, lever, hashes

All runs are at head `78ace796d` (code), or `8e61af6dc` / `63c119d88`, which
change only `CONTENTS.org` and `AGENTS.md`.  The runs are cold, in private
data roots on node job 43569066.

**`crop_production` is frame-equal to base** (`assert_frame_equal` against
the base pickles) in all four countries: Malawi, Ethiopia, Nigeria, Uganda
(step `a5-h1`).  The reports filed at head equal the base-side screen counts
in the table above, wave for wave.

**Every other table of the four countries is frame-equal to base**
(`compare.py`, `assert_frame_equal`, step `a5-cmp`).  Every table of each
country was built cold at head `8e61af6dc` (steps `a5-hall-{mw,mw2,et,ng,ug}`;
Malawi's tables were split across two steps) and compared with a cold build
at base `04325397a`:

| country | tables equal | base build |
|---|---|---|
| Malawi | 25 of 25 | `mwe-base-mw` |
| Ethiopia | 24 of 24 | `mwe-base-et` |
| Nigeria | 24 of 24 | `a5-ball-ng` |
| Uganda | 27 of 27 | `ugr-base-all`, the Uganda rulings lane's base build at `04325397a` |

No table failed to build on either side.

**Derivation keys on the judged rows** (step `a5-h1`):
- Malawi: none.  Every judged pair is a rung-0 attachment, an exact
  stated-equal match with no key.
- Ethiopia: all 236 carry `Ethiopia::crop_production::hh-crop-sale-single-row`,
  the registered attachment of a holder-crop sale to its single §9 line.  The
  amounts compared are survey answers.
- Nigeria: 72 of 3,255 carry `Nigeria::crop_production::w2-release-kg`.  That
  key stamps `Quantity_kg`, not the native `Quantity` the screen compares.
- Uganda: the table carries no `Derivation` column.

**Warm cost.** A spy wraps `audit_comparable_sets` inside
`Country(c).crop_production()`: 3 warm reads, each in a fresh instance.

| country | rows | screen | warm read | share |
|---|---:|---|---|---:|
| Malawi | 196,947 | 139-171 ms | 2.09-2.47 s | 7% |
| Ethiopia | 98,350 | 82-87 ms | 1.23-1.27 s | 7% |
| Nigeria | 66,090 | 60-64 ms | 1.17-1.30 s | 5% |
| Uganda | 134,164 | 118-119 ms | 1.91-2.11 s | 6% |

Cold, the screen took 172 / 90 / 66 / 126 ms.  A country with no
`comparable_sets.yml` pays one cached `stat`.

**`LSMS_QUANTITY_STRICT=1`.**  Each declared wave, and the all-wave call, was
read with the screen and with it stubbed out:
- Newly raising: **Malawi 2013-14** and **Ethiopia 2021-22**.  Each raises
  `QuantityImplausibleError` with the sale-above-harvest message, and reads
  `ok` without the screen.
- Already raising on another Site Q report, with an unchanged message:
  - Malawi 2010-11, 2016-17 and 2019-20;
  - Ethiopia 2013-14, 2015-16 and 2018-19;
  - Nigeria 2011Q1 and 2013Q1;
  - Uganda 2019-20;
  - every all-wave call.

**Hashes** (`hashprobe.py` / `hashcmp.py`):

| comparison | table | wave | btf | fwimp |
|---|---|---|---|---|
| base `04325397a` -> head `78ace796d` | 0 of 559 | 0 of 2,345 | 0 of 45 | 0 of 38 |
| head -> head + no-op in `comparable_sets._partition` | 0 of 559 | 0 of 2,345 | 0 of 45 | 0 of 38 |
| head -> head + no-op in `local_tools.df_data_grabber` (positive control) | 559 of 559 | 2,315 of 2,345 (30 `None` both sides) | 45 of 45 | 11 of 38 |

The `.yml` files are not hashed (`_BUILD_INPUT_SUFFIXES`).  The CONTENTS
entries are skipped (`_ORG_HASH_SKIP`).

### On the other lanes' frames

The head screen was run on the other lanes' `crop_production`.  The pins
(judged, above, above twice, indeterminate) are those of the base table above,
and `unmatched_declarations()` is empty in every case.

- **Uganda rulings lane** (`sweep/uganda-rulings-20261220` at `05a4b53b1`;
  step `a5-ugl`).
  - Method: a cold build at the lane's tip, with this branch's
    `comparable_sets.py`, `quantity_audit.py`, `_build_registry.py`, Uganda
    YAML and test checked out on top.  The lane touches none of the shared
    files, so this is the merge for them.
  - Result: 156,351 rows (it adds 2005-06 `Farm-level` rows and
    `harvest_status`).  2019-20 gives the same 5,777 / 4 / 2 / 0 and the same
    four offenders, each carrying `harvest_status = fully_harvested`, which is
    what #2144 asks the diagnostic to show beside its flags.
    `TestServed -k Uganda` passes.
- **#2199** (`sweep/malawi-ethiopia-20261220`).
  - Its Malawi frame at `f19947ba9` (step `mwe-hmw78`) gives identical pins.
  - `f19947ba9..0d47d3c40` touches no `crop_production` input: the FIES
    helpers and `food_audit.py`.
- **#2196** (`sweep/nigeria-niger-20261220` at `66c9e9ff3`).  It touches no
  Nigeria W1/W2 `crop_production` input: the W5 date-shape fingerprint, Niger
  `plot_features`, `derivations.yml` and CONTENTS.  It was not rebuilt.

## Tests and mutants

`tests/test_a5_sale_above_harvest.py`:
- **Data-free.**
  - The bucket partition, on nullable and plain frames.
  - Coverage sums.
  - Keyword sets (`all`, `not-recorded`, `exclude_*`), indeterminate, and
    `require_value: false`.
  - The report, the warning text, and that the frame is unchanged.
  - Silence when nothing is above; strict raises; no file means no screen.
  - A refused file propagates; a screen that cannot run warns.
  - Unmatched declarations warn.
  - 22 loader refusals plus invalid YAML.
  - Every shipped file loads.
  - The file is not a build input.
  - The entry points are excluded, with a non-vacuous probe, and no shipped
    fingerprint contains the screen.
- **Cache-gated** (`TestServed`, `requires_s3`): per-wave pins of judged,
  above, above twice and indeterminate on the served frames of all four
  countries.

**Mutants** (step `a5-mut`; each applied alone to the head clone, data-free
tests run with `-x`, then reverted).  10 of 10 were caught:

| mutant | caught by |
|---|---|
| M1 loader accepts unknown fields | `test_a_refused_file_fails_the_read_rather_than_could_not_run` (and the refusal parametrization) |
| M2 no `unit_mismatch` bucket | `test_every_sale_lands_in_exactly_one_bucket` |
| M3 no `indeterminate` bucket | `test_a_declared_shortfall_makes_a_close_pair_indeterminate_never_a_flag` |
| M4 tolerance dropped (`part >= whole`) | `test_every_sale_lands_in_exactly_one_bucket` |
| M5 `ComparableSetError` swallowed as "could not run" | `test_a_refused_file_fails_the_read_rather_than_could_not_run` |
| M6 site -> `SaleAboveHarvestWarning` map entry removed | `test_check_quantities_files_a_report_and_changes_nothing` |
| M7 `audit_comparable_sets` not in `_EXCLUDED_CALLABLES` | `test_the_entry_points_are_excluded` |
| M8 the screen writes the frame | `test_check_quantities_files_a_report_and_changes_nothing` |
| M9 unmatched-declaration guard silenced | `test_a_declaration_matching_nothing_warns` |
| M10 `Farm-level` not separated | `test_every_sale_lands_in_exactly_one_bucket` |

**The suites guarding the shared files** (step `a5-ext`, at `6789c2a8d`,
`-n 2 --dist=loadfile`, `-m 'not requires_s3'`) gave **1,625 passed, 0
failed** (17 min).  They were found with `rg -l
'_EXCLUDED_CALLABLES|quantity_audit|_SITE_Q_WARNING_TAXONOMY|__subclasses__'
tests bench`, plus the files that inventory `_/` siblings and hashes:

- `test_quantity_screen`, `test_gh1482_1485`, `test_gh1493`, `test_gh1559`,
  `test_gh1569`, `test_gh1739`, `test_gh1744` (the feature-audit Site Q
  taxonomy), `test_gh1755`, `test_gh1825`, `test_gh1960`;
- `test_build_transform_hash`, `test_failure_is_not_absence`,
  `test_cache_hash_invalidation`, `test_country_cache_dependencies`,
  `test_countries_root_override`, `test_gh803`;
- `test_sampling`, `test_null_read_guard`, `test_null_index_guard`,
  `test_gh675`, `test_parallel_waves`, `test_missing_codes`, `test_gh1069`,
  `test_derivations`, and this file.

`test_gh1744_feature_audit_site_q.py` exercises the taxonomy, and it passes
here and on both merged trees below.  The taxonomy matches by `issubclass`
(§6 Q4), so the new class is classified as `quantity_implausible` with no
entry of its own.

**The cache-gated half of the Site Q suites** (step `a5-gated`, at
`8d0cdbc63`, `-n 6 --dist=loadfile`, `-m requires_s3`, cold private root)
gave **49 passed, 1 skipped, 0 failed**.  These are the tests that read real
`crop_production` and could pin report counts, warnings or strict raises.
They were found with `rg -l requires_s3 $(rg -l
'quantity_reports|QUANTITY_STRICT|QuantityImplausible|SurveyKgPrice' tests)`:
`test_gh1493`, `test_gh1559`, `test_gh1755`, `test_gh1960`,
`test_gh1967_malawi`, `test_mali_crop_sold_kg`, `test_niger_crop_sold_kg`,
`test_quantity_screen` and this file.  The skip is
`test_quantity_screen.py:699`: it needs a warm Tanzania 2020-21 parquet,
which a private root does not hold.

**On throwaway merges with the lanes that share code** (a step clone at the
lane's tip, `git merge --no-commit` of this branch, nothing pushed), the data-free
A5 tests, `test_build_transform_hash.py`, `test_quantity_screen.py`,
`test_gh1755`, `test_gh1744` and one lane-specific suite all pass:
- `sweep/cache-20261220` (`0f9dcd51b`; it adds `_EXCLUDED_CALLABLES` and
  `_EXCLUDED_CONSTANTS` entries beside this branch's), with
  `test_gh1069_dvc_cache_path_precedence.py`: **210 passed** (step
  `a5-mcache`).
- `sweep/framework-20261220` (`0cf0cb1c0`), with
  `test_uganda_crop_condition.py`: **172 passed** (step `a5-mfw`).  At this
  tip the lane edits neither `quantity_audit.py` nor `_build_registry.py`.
  Its `country.py` changes are the purchase-gap `cluster_features` handler
  and the `Age` dtype pass, and its `data_info.yml` change is the
  `food_acquired.Price` entry.  None touches a column the screen reads, so
  no `crop_production` was rebuilt on it.

**Per-country mutants** (step `a5-lm`).  Each changes one YAML at head and
reruns the warm `TestServed` pins for that country.  4 of 4 were caught:

| mutant | pin that fails |
|---|---|
| Y1 Ethiopia: drop `understated_by_up_to` | 2013-14: the 13 indeterminate pairs are judged instead |
| Y2 Malawi: drop `exclude_obs` (crop code 48 comes back) | at least 2019-20: above 101 becomes 105, above twice 70 becomes 71 (pytest truncates the rest of the dict) |
| Y3 Nigeria: declare the folded `Sack/Bag` in W1 | 2011Q1 judged and above move |
| Y4 Uganda: narrow `obs` to `slot:1` | 2019-20 (5,777, 4, 2, 0) becomes (4,753, 2, 1, 0) |

The unmutated pins pass, cold (8 passed, 578 s) and warm (8 passed).

Unmutated: 42 passed (data-free).  The full file on the node, warm, gives 50
passed, including the 8 cache-gated `TestServed` (step `a5-h1`).  The
neighbouring suites (`test_gh1755_*`, `test_build_transform_hash.py`) and the
A5 tests gave 114 passed and 1 failed (step `a5-t3`).  The failure was this
file's exclusion probe: without the exclusion, `_closure_parts` refuses
`KINDS` as an un-serialisable constant rather than folding the module.  The
test now accepts either outcome as proof the walk entered the module.

---
### Phase 3 — verification

- `comparable_sets.audit_comparable_sets` — OK (anchored on §3 Site Q report
  contract, §4 report-only).
- `comparable_sets._parse_registry` — OK (§5: population.yml pattern;
  refuses unknown fields and values).
- `quantity_audit.SaleAboveHarvestWarning` and the site map entry — OK (§2
  #1755 precedent).
- `quantity_audit.check_quantities` sub-screen call — OK (§3 "a failure must
  not read as absence": `ComparableSetError` re-raised; others warn and serve).
- `_build_registry._EXCLUDED_CALLABLES` entries — OK (§4 0 hashes).

---
## Draft PR body

Resolves #2140
Resolves #2144 (beside the harvest status it asks for once `sweep/uganda-rulings-20261220` lands: on that lane's frame all four offenders carry `harvest_status = fully_harvested`)
Addresses #2139 (the sized-unit pairs are counted, not judged; residual R1 below, recommend SPLIT)
Addresses #2112 (the mechanism takes it as one more kind; residual R2 below, recommend NARROW)

**What it does.**  Ruling A5 (@ligon 2026-12-20) adds a read-time,
report-only screen beside Site Q.  It names a served `crop_production` row
whose `Quantity_sold` exceeds its own `Quantity`, and judges only the pairs a
country declares comparable.

- **Declaration.**  The pairs are declared in
  `countries/{C}/_/comparable_sets.yml`, beside `population.yml`, and that
  file is not a build input.  A set names its waves, units, conditions, crops
  and a `production_obs` pattern, and may require a positive sale value.
- **Uncheckable rows.**  Every other row that records a sale is counted per
  wave as uncheckable.  The reasons are: `Farm-level`, outside the set (wave,
  crop or obs), no harvest, no sale quantity, unit or condition unrecorded,
  mismatched or outside the set, no value, or indeterminate.  Indeterminate
  means a declared understatement of the sale could carry the pair above its
  harvest.  The counts are in each report and, for every wave, in
  `comparable_set_coverage()`.
- **Lever.**  The screen reports on Site Q's ledger (`quantity_reports()`),
  under site `sale-above-harvest`, with `SaleAboveHarvestWarning`, a
  `QuantityImplausibleWarning`.  `LSMS_QUANTITY_STRICT=1` makes it fatal.
- **Loader.**  An unknown kind, field or value raises `ComparableSetError`.
  `check_quantities` re-raises it rather than reading it as "could not run".
  Any other failure of the screen warns and serves the table.
- **Invariants.**  No value moves, and 0 hashes move.

**The four sets, and the idiosyncrasy behind each.**  The full text is in
each country's 2026-12-20 `CONTENTS.org` entry.

- **Malawi** (Modules G and I).  The sale has its own unit and its own
  condition (#824, #833).  Like with like is therefore equal unit and
  condition labels on one row: kilograms or 50 kg bags; shelled, unshelled or
  not applicable; not crop code 48 (#1228).  Module P is out of the set, and
  2024-25 is all `Farm-level`.
- **Ethiopia** (§9 and §11, five cereals in kg, W2-W5).  A §11 sale sits on a
  §9 row only where the holder-crop has one §9 line, and its quantity only in
  the row's unit (#1457).  W2 serves the kilos of a kilos-and-grams sale, so
  the set declares `understated_by_up_to: 0.999`.  A pair the unread grams
  could carry above the harvest is counted indeterminate (13 pairs, one of
  them the issue's Barley flag) and never flagged.
- **Nigeria** (A3, W1/W2).  The questions do not share a reference period:
  harvest since the last visit, sales since the harvest, main buyer only.
  `_canon_unit` folds each container-size family into one served label, and
  W1-W3 serve no kg factor.  The set therefore holds only labels that come
  from one raw code in their wave.
- **Uganda** (AGSEC5A/5B Q6/Q7, 2019-20).  The sale is asked on the harvest's
  own row and condition slot, through the same unit and condition tables, so
  equal labels are equal codes.  `Others specify` is excluded, and the PART
  follow-ups are not served (#647).

**Measured** cold at base `04325397a`.  The table gives rows named of pairs
judged, against each issue's raw rule:

| country, waves | served, at base | issue's raw rule |
|---|---|---|
| Malawi 2010-11, 2013-14, 2016-17, 2019-20 | 70 / 2,878; 15 / 1,001; 75 / 2,989; 101 / 4,289 | 69 / 2,865; 15 / 995; 75 / 2,989; 101 / 4,289 |
| Ethiopia 2013-14, 2015-16, 2018-19, 2021-22 | 12 / 142 (+13 indet.); 1 / 39; 1 / 15; 2 / 40 | 13 / 152; 1 / 38; 1 / 15; 1 / 38 |
| Nigeria 2011Q1, 2013Q1 | 91 / 2,204; 31 / 1,051 | 108 / 3,446; 60 / 3,317 (single-code: 91 / 2,204; 31 / 1,051) |
| Uganda 2019-20 | 4 / 5,777 | 4 / 5,777 |

- **Row by row.**  Every raw pair of each issue's rule is a served pair
  (judged, or for Ethiopia's grams indeterminate).  The 25 served pairs the
  raw rules lack (Malawi 19, Ethiopia 6) are named one by one in `CONTENTS.org`.
- **Frame equality.**  `crop_production` and every other table of the four
  countries are frame-equal to base.
- **Under `LSMS_QUANTITY_STRICT`.**  Malawi 2013-14 and Ethiopia 2021-22 newly
  raise.
- **Cost.**  The warm cost is 5-7% of a `crop_production` read (60-170 ms).
- **Hashes.**  0 of 559 / 2,345 / 45 / 38 moved.  A no-op inside the screen
  moves 0; a no-op in `df_data_grabber` moves 559 / 2,315 / 45 / 11.
- **Tests.**  Data-free tests, plus cache-gated per-wave pins.  10 of 10
  mutants were caught.

**Later instances.**  A comparison is a `Kind`: table, part, whole, unit and
condition columns, and a value column.
- Each later instance is a new `Kind`, plus a site constant, a warning
  subclass, and one line in each of `_format_quantity_report` and
  `_emit_quantity_report`.
- #2123 (`plot_inputs` `Quantity_purchased` against `Quantity`, with
  `Unit_purchased` against `u`) fits today's shape.  `plot_inputs` records no
  condition, so its sets would declare `conditions: not-recorded`.
- #2112 (`Value_sold` against a harvest value) compares two currency amounts,
  so it also needs the unit pair to be optional in `_partition`.
- No test exercises a second kind.
- The loader refuses an unregistered kind, so neither can be declared before
  it is built.
- #2071 stays its own issue.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Residual drafts

**R1 (split from #2139): Nigeria W1/W2: serve the A3 container size, so sized
sale pairs can be judged.**

> `nigeria._canon_unit` folds each A3 container-size family into one served
> label: sack 11-14, basket 21-24, basin 31-34 and so on.  So does every
> later round.  W1-W3 serve no `KgFactor` or `KgFactor_sold`.  A served
> `u == Unit_sold` therefore does not mean one unit.
>
> The sale-above-harvest screen (ruling A5) can judge only labels that come
> from one raw code.  It counts the rest as uncheckable:
> - 2011Q1: 1,242 raw sized pairs, holding 17 of #2139's 108 flags;
> - 2013Q1: 2,266 raw sized pairs, holding 29 of #2139's 60 flags;
> - plus 28 and 33 pairs whose raw codes differ but fold to one served label.
>
> Either of two table changes would let the screen judge them: a column
> carrying the raw size code on both sides, or a sold kg factor.  Which, if
> either, should the table serve?  Once this residual is filed, #2139 can
> close: its reference-period note and the audit are done.

**R2 (narrow #2112): add the sale-value kind to the comparable-set screen.**

> Narrow #2112 to building `Value_sold` against the harvest's estimated value
> as a second `KINDS` entry in `lsms_library/comparable_sets.py`.  The
> mechanism, lever and per-country YAML are in place (ruling A5).  The kind
> needs:
> - its own site and warning subclass, and one line in each of
>   `_format_quantity_report` and `_emit_quantity_report`;
> - the value column pair, with the unit pair made optional in `_partition`
>   (two currency amounts have no unit labels to compare);
> - a Nigeria W1/W2 declaration, with the reference-period evidence of the
>   2026-12-20 Nigeria `CONTENTS.org` entry.
>
> Keep #2112's own caution: a flag, never a rescaling or a deletion.

### Draft close comments (post-merge)

- **#2140.**  "Done in #PR (ruling A5).  `Country('Malawi').crop_production()`
  and `Country('Ethiopia').crop_production()` now name every comparable sale
  above harvest, on Site Q's channels, without changing a value.
  - Malawi names 70 / 15 / 75 / 101 rows of 2,878 / 1,001 / 2,989 / 4,289
    judged pairs, a superset of your 69 / 15 / 75 / 101.
  - Ethiopia names 12 / 1 / 1 / 2 of 142 / 39 / 15 / 40.  Your Barley 50 kg
    plus grams pair is counted indeterminate, because the library serves the
    kilos only.
  - Every other sale is counted per wave as uncheckable, by reason, in
    `comparable_set_coverage()`.
  - Both CONTENTS entries name the served pairs your rule lacks, row by row."
- **#2144.**  "Done in #PR (ruling A5).  `Country('Uganda').crop_production()`
  names your four 2019-20 rows (two above twice) among 5,777 judged pairs,
  which equal your 2,662 + 562 + 2,091 + 462 row by row.  Unit and condition
  mismatches and unrecorded labels are counted as uncheckable.  With the
  harvest-status column of #2153, each named row carries its status; all four
  of yours are `fully_harvested`.  No value changes."
