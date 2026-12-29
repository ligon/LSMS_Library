# Prior-Art Ledger: crop_disposition follow-ups to PR #2287 (issue 2015)

> Branch `sweep/crop-disposition-followup-20261223`, from `d7d874a7d` (the approved head of
> PR #2287).  Inherits `.coder/ledger/sweep-crop-disposition-value-20261222.md` (§§1-12) and
> `STANDING.md`; this file records only the follow-ups.

**Search tier used:** ripgrep+git floor (GitNexus unavailable on Savio; CLAUDE.md "Code
intelligence").  Call sites swept with `rg` before each edit.

## §1 Task, restated

The round 2 review of PR #2287 (`sucoder-dispatch/1a817e7f.../evidence/review.md`, APPROVE at
`d7d874a7d`) left five non-blocking findings for the lane (F6, the two `CLAUDE.md` edits, is
the coordinator's):

- **F1.** The served-data tests in `test_gh2015_crop_valuation.py` (7 sites) and
  `test_gh2264_crop_disposition_uses.py` (1 site) caught `Exception` and skipped, so a crash
  in the valuation read as "no microdata".  They must skip only on a source file not held.
- **F2.** A donor wave the call serves in which no `crop_production` row carries the section
  12 key (an unkeyed frame, or no rows) was valued without donors and no warning.
- **F3.** Two donor rules had no unit test: the donor's unit is `Unit_sold`, not the harvest
  `u`; the donor keeps its household (so it can serve that household's own-sale rung).
- **F4.** The shipped-table figures in Ethiopia's `CONTENTS.org` were measured before #2261
  and the keyed donors.
- **F5.** `CONTENTS.org` and the PR #2287 ledger said the W5 questionnaire was not read.  The
  reviewer read it: question 12 of the W5 post-harvest form, and the manual.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `test_farm_participation._delivered` | `tests/test_farm_participation.py:571` | skip only on `FileNotFoundError` (PR #2267 review, F2) | reuse the rule |
| conftest `requires_s3` + run-time net | `tests/conftest.py` | skips data tests without credentials; converts `NoCredentialsError` | unchanged: credentials are its business |
| `_extra_sale_donors` | `lsms_library/crop_valuation.py` | reads the section 12 donors by key | extend (F2 warning) |
| `DonorOverlapError`, `DonorDerivationMissingError` | same | refusals | sibling warning class added |
| `s2_ethcf.py` / `s2_eth.py` | `$S2/scripts-cdb/` | the design's per-kg hold-out (leave-own-household-out, within x1.25) | re-run at the head for F4 |

## §3 Definitions in force

- "Skip only when a source is not held": `get_dataframe` raises `FileNotFoundError` for a
  source it cannot fetch; a failed wave script is `CalledProcessError` and must fail
  (`test_farm_participation._delivered`'s docstring).
- Section 12 donors: rows whose `Derivation` carries
  `Ethiopia::crop_production::sect12-sale-period` (PR #2287 ledger §12, B1).

## §4 Invariants

- A warning raised inside `_extra_sale_donors`'s `catch_warnings(record=True)` block would be
  counted in `read_warnings` and never reach the caller: the F2 warning is issued after it.
- No served use is of a crop its household sold in section 12
  (`ethiopia._attach_sect12_sales`), so the own-sale rung via a section 12 sale is reachable
  only in a unit test (review F3).

## §5 Reuse decision

| need | decision | reason |
|---|---|---|
| narrow skip | reuse `_delivered`'s rule as a context manager `_held` | several sites make two calls |
| missing-donor signal | new `DonorSalesMissingWarning(UserWarning)` | not an error: a wave can genuinely have no outside sales |
| F4 hold-out | re-run the design's scripts | the CONTENTS caveat cites the design's measure |

## §6 Open questions

None.  Rulings in force: PR #2287 ledger §§9-12.

---

## §7 Build

Commits: `89abd0c5b` (F1-F3, the F2 CONTENTS sentence, this ledger); then the docs commit
(F4, F5, the F1 helper test fix, the two AGENTS.md edits); then the development merge.
Scripts: `/global/scratch/users/ligon/tmp/sue-compute/scripts-cdb/` (`f_mut.sh`, `f_unit.sh`,
`f_del.sh`, `f_meas.sh`, `f4_measure.py`, `f_swallow.py`, `f5_docs.py`, `f_pdf.sh`,
`f5_s9.py`; the design's `s2_eth.py` / `s2_ethcf.py`).  Outputs under `$S2/out/cdb-f*`.
Every step ran on n0175 (job 43638242) or n0092 (43636818) with a private data root, removed
at step end (largest 1.0 GB).

### F1, skip only on a source not held

- `tests/test_gh2015_crop_valuation.py`: a `_held(what)` context manager catches only
  `FileNotFoundError`; the 7 `except Exception: pytest.skip` sites use it.
  `test_gh2264_crop_disposition_uses.py`'s one site catches `FileNotFoundError` only.
  `test_a_served_call_skips_only_for_a_source_not_held` pins the rule data-free:
  `FileNotFoundError` skips; `ZeroDivisionError`, `DonorOverlapError`,
  `DonorDerivationMissingError`, `RuntimeError`, `KeyError`, `CalledProcessError` propagate.
- First cut of that test used `pytest.raises(type(exc))`.  The mutant widening the helper back
  to `except Exception` SURVIVED it (`1 skipped`): a skip is a `BaseException`, so it passed
  through `pytest.raises` and skipped the test itself, the F1 pattern in miniature.  The test
  now catches `pytest.skip.Exception` and fails.
- Faults, cold root at `89abd0c5b` (step `cdb-f1-del`), served-data tests of `test_gh2015`
  (`-m requires_s3`, 22 tests) unless named:

  | fault | review's result (with `except Exception`) | now |
  |---|---|---|
  | none (baseline, `test_gh2015` + `test_gh2264` served) | | 25 passed, 0 skipped |
  | X1: valuation raises for Burkina Faso (review's) | 1 failed, 4 skipped | 5 failed, 0 skipped |
  | N1: unkeyed priced rows also donate, so `DonorOverlapError` for Ethiopia (review's) | 2 failed, 5 skipped | 7 failed, 0 skipped |
  | X2: valuation raises for Mali (lane's) | not run | 6 failed, 0 skipped |
  | X3: `crop_disposition_uses.attach` raises for Mali, default path; `test_gh2264` served (lane's) | not run | Mali failed; 2 passed |

### F2, a served donor wave with no keyed row warns

- `crop_valuation.DonorSalesMissingWarning(UserWarning)`, issued in `_extra_sale_donors`
  after the nested read's `catch_warnings(record=True)` block, per wave over `want` (the donor
  waves the call serves) on `mine & (t == w)`.  The record's shape is unchanged.
- `test_a_served_donor_wave_with_no_keyed_row_warns`: unkeyed frame and empty frame each warn
  once naming both served donor waves; one wave keyed names only the bare one; keyed rows
  everywhere served, or a 2018-19-only call (no read: `asked == []`), do not warn.  The
  `alone` case of `test_section_12_sales_donate_and_add_no_rows` now asserts the warning.
- Delivered: `test_a_valued_call_changes_no_default_value[Ethiopia]` asserts no
  `DonorSalesMissingWarning` on the all-waves call (passes: W1-W3 keyed).
- Through the real `Country` (`f_swallow.py`, the review's `nokeys` / `empty` cases):
  all waves -> one warning naming 2011-12, 2013-14, 2015-16 (69,889 rows read, or 0);
  `waves=['2015-16']` -> names 2015-16 only; `waves=['2018-19']` -> no read, no warning;
  unchanged `crop_production` -> no warning, donors in all three waves.

### F3, two donor rules

- `s12()` takes `unit_sold=` and `hh=`.
- `test_a_section_12_donor_is_priced_in_its_sale_unit_not_its_harvest_unit`: 12 Avocado
  sales in Sack on rows harvested in Kg price a use in Sack (`median_sale_unit`, 12.0) and give
  a use in Kg no price; record per_unit 12, per_kg 0.
- `test_a_households_own_section_12_sale_prices_its_own_use`: h1's own section 12 sale at 7 a
  Kg prices its use `own_sale_unit` 21.0; h2 gets the median, 12.0.

### Mutants (step `cdb-f1-unit`, unit tier of `test_gh2015`, baseline 45 passed)

| mutant | result |
|---|---|
| N2 unit taken from the harvest `u` (review's string) | killed (the sale-unit test) |
| N3 donor household dropped (review's string) | killed (the own-sale test) |
| F2 no warning | killed (2 tests) |
| F2 any wave keyed counts for all | killed |
| F2 loops `spec['waves']`, not the served ones | killed (2 tests) |
| F1 helper catches `Exception` | survived the first cut (above); killed after the fix (step `cdb-f9-fin`, merged head) |

### Other checks at `89abd0c5b`

- Unit: `test_gh2015`, `test_gh2264`, `test_crop_disposition`, `test_gh2263`,
  `test_feature_attrs_carriers`, `-m 'not requires_s3'`: 166 passed.
- `api_surface_audit --kwargs --strict` rc 0; `gen_data_method_docs --check` rc 0.
- Config tier (`-m 'not requires_s3' -n 10 --dist=loadfile`): 22,188 passed, 43 skipped,
  4 xfailed, 0 failed (29 min).
- Delivered, cold, the seven files of PR #2287's focused set: 321 passed, 0 skipped, 0 failed.

### F4, Ethiopia's shipped-table figures (step `cdb-f4-meas`, cold, `89abd0c5b`)

`f4_measure.py`: two valued calls, without and with `crop_conversion_factors(by_code=False)`.
Recipients = non-sale uses, `Response` reported, `Quantity` > 0 (the pinned test's
definition).

| | W1 | W2 | W3 | W4 | W5 |
|---|---|---|---|---|---|
| recipients | 14,709 | 23,312 | 19,540 | 15,117 | 11,342 |
| valued, no table | 14,652 | 23,226 | 17,789 (91.0%) | 12,579 (83.2%) | 9,775 (86.2%) |
| valued, table | 14,652 | 23,233 | 18,976 (97.1%) | 13,945 (92.2%) | 10,621 (93.6%) |
| thin, no table / table | 208 / 208 | 237 / 237 | 2,725 / 255 | 2,983 / 911 | 1,629 / 731 |
| "another unit, no kg", no table / table | 0 / 0 | 15 / 8 | 1,272 / 106 | 1,886 / 548 | 1,165 / 330 |
| `price_implied` uses, no table / table | 0 | 0 | 5,976 / 96 | 1,614 / 51 | 1,322 / 392 |

- Rows with `shipped` kilograms 57,424 (W2 9,536, W3 20,661, W4 15,229, W5 11,998): 48,642
  uses, 8,782 sales.  Without the table they were `metric` 35,495 (Kg 26,978, Quintal 8,401,
  Gram 116), `price_implied` 8,373, `none` 13,556.  Had none: W2 7, W3 10,625, W4 7,239, W5
  4,058 (19,314 uses, 2,615 sales).  Kilograms move on the 116 Gram rows only, max 3.6e-7;
  `survey_kg` rows unchanged.  Record: offered 57,424, rejected by screen 0, served 57,424,
  section 12 donor sales served 4,701.
- These agree with the review's re-measurement (97.1 / 92.2 / 93.6%, thin 255 / 911 / 731,
  992, W3 price-implied 96).
- Hold-out, the design's estimator re-run at the head (`s2_eth.py`, `s2_ethcf.py`; each
  kilogram-priced sale of the default frame priced leave-own-household-out, within x1.25):
  Region 59.2% (n 3,452) -> 50.8% (n 5,011), District 69.6% (2,559) -> 62.3% (3,493), the
  design's figures exactly.  It reads the default frame, which this branch does not change,
  and neither the section 12 donors nor price-implied kilograms; CONTENTS says so.

### F5, the W5 questionnaire

- Form (`esps_w5_post_harvest_questionnaire_english_final.xls`, through `get_data_file`; xlrd
  fails on its string table, so read as bytes, steps `cdb-f4-meas` and `cdb-f5-pdf2`): "Was
  the area harvested less than the area planted?"; "Why was the area harvested less than the
  area planted? / READ RESPONSES. LIST UP TO 2 REASONS"; codes "... CROP THEFT....6 / NOT
  READY/NOT FINISHED..7 / OTHER(SPECIFY)..8".  The byte scan does not give the question
  number; the manual does.
- Manual (`manual_household_agriculture_and_community_questionnaires_wave_5.pdf`, pypdf in a
  node-local target, step `cdb-f5-pdf2`), PDF page 100, printed 99, section 9 (the next
  heading is "SECTION 10: HARVEST LABOR"): "Q10. Was area harvested less than the area
  planted? If yes, use code 1. If no, use code 2 & skip to Q13.  Q11. Record the percentage
  of the area planted that has been harvested.  Q12. Ask why the area harvested was less than
  the area planted. Read the responses to the holder. You may list up to two reasons."
- Data (`f5_s9.py`, step `cdb-f5-s9`): `sect9_ph_w5` 13,772 lines; `s9q10` 1 on 1,370, 2 on
  10,254, missing 2,148; `s9q12g` answered on 1,370 lines, all with `s9q10` = 1, 460 yes.
- Edited: Ethiopia `CONTENTS.org`'s gross-output bullet; PR #2287's ledger §12 (in place,
  marked) and its copy of the #2298 draft (annotated, the copy left as drafted).  #2298 is the
  coordinator's (it now carries the confirmation).
- Not edited, another lane's: `Ethiopia/_/derivations.yml` (the permanent-crop window entry)
  says "no W5 questionnaire is held", but three W5 questionnaires have been held since GH #650
  (`CONTENTS.org`, 2026-11-10 entry).  Reported to the coordinator.

### AGENTS.md (CLAUDE.md links to it), approved by the maintainer 2026-12-23

The coordinator relayed the exact wording; applied with nothing added: the `crop_disposition`
(GH #2263) Site Q row after `plot_labor.PersonDays`, its columns in the scope row's upper- and
lower-tail lists, and the purchase-gap sentence ("Ethiopia's `District` was then a bare code
repeated across Regions, fixed since by GH #2156").  PR #2287 ledger's longer draft row is
marked superseded.

### Development merged

`1f9675348` merges GitHub development `1ab8d3a92` (#2287 in as `189ab430a`; also #2288, #2260,
#2302, #2303, #2304, #2305, #2309).  No conflicts; Ethiopia `CONTENTS.org` auto-merged
(development's hunks end near line 6,900, this branch's start at 7,089).  A clean merge runs
no post-commit hook, so the merge is published with the next commit.

### Final step at the merged head

Steps at `788fd2f74` (the merge plus the PR body draft), private roots, removed at step end:

- **Hash probe**, `cdb-f9-fin`: development `1ab8d3a92` (its own clone, `PYTHONPATH` and
  `LSMS_COUNTRIES_ROOT` on it; the JSON records `1ab8d3a92`) against the head.  Moved: 0 of
  575 `_table_cache_hash`, 0 of 2,411 `Wave._input_hash` (30 `None` both sides), 0 of 48
  `build_transforms_fingerprint`, 0 of 38 `framework_imports_fingerprint`; no errors.  The
  head differs from development by exactly this branch's seven files, so this is the
  branch's own footprint (the coordinator's base `d7d874a7d` is #2287's head, now inside
  development).  `AGENTS.md`, `CONTENTS.org`, tests and the ledgers are in no hash.
- **Unit tier** (the five focused files, `-m 'not requires_s3'`): 166 passed.  API audit rc 0;
  docs check rc 0.
- **Unit mutants**: all six killed, the F1 helper mutant among them (`1 failed`, the
  skip-only-on-a-source-not-held test).
- **Delivered, cold** (`cdb-f9-del`, the seven files): 321 passed, 0 skipped, 0 failed
  (10 min 23 s).  Baseline served 25 passed.  Faults: X1 5 failed, N1 7 failed, X2 6
  failed, X3 Mali failed; 0 skipped in any.  The donor warning through the real `Country`
  as at `89abd0c5b` (nokeys / empty: all waves -> the three donor waves named, `2015-16` ->
  that wave, `2018-19` -> nothing read, no warning; unchanged: no warning, donors in all
  three).  Root 1.0 GB.
- **F4 at the merged head** (`cdb-f9-meas`, cold, 80 MB): `f4.json` identical to
  `cdb-f4-meas`'s in every field.  The merge brought no Ethiopia build code and no
  `crop_valuation.py` change (development's `transformations.py` edits since `d7d874a7d`
  are docstrings only).
- **Config tier** (`-m 'not requires_s3' -n 10 --dist=loadfile`): rc 0; 22,295 passed, 43
  skipped, 4 xfailed, 0 failed (24 min 44 s).  The Uganda baseline coverage notice
  ("0/65 entries ... deselected=65") is the deselection report the same tier printed at
  `89abd0c5b`, not a failure.

After the step: `CONTENTS.org`'s shipped-factors bullet said "Measured warm"; corrected to
"cold" (the root was new).  No hash input.

Development has since moved to `23ac02291` (#2308, Uganda 2018-19 farm area: 11 files, none of
this branch's).  `git merge-tree` against the head is clean.  Not merged, so the reported head
is the one the checks ran on; the merge master can take it.

## §8 PR body (draft; not posted; the PR opens after #2287 merges, which it has)

Title: crop_disposition valuation: PR #2287 review follow-ups

---

Follow-up to #2287, from its round 2 review.  Refs #2015, #2263, #2264.  No served value
changes.

**F1. A served-data test skips only when a source file is not held.**  The served tests in
`tests/test_gh2015_crop_valuation.py` caught every exception and skipped, so a crash in the
valued call read as missing data.  They now go through `_held()`, which catches only
`FileNotFoundError` (what `get_dataframe` raises for a source it cannot fetch);
`tests/test_gh2264_crop_disposition_uses.py` does the same.  Any other exception fails the
test.  `test_a_served_call_skips_only_for_a_source_not_held` pins the rule without data, and
fails rather than skips if the helper is widened again.

Fault injection on a cold root (served tests of `test_gh2015`):

| fault | before | now |
|---|---|---|
| valuation raises for Burkina Faso (review's) | 1 failed, 4 skipped | 5 failed, 0 skipped |
| unkeyed priced rows donate too, so `DonorOverlapError` for Ethiopia (review's) | 2 failed, 5 skipped | 7 failed, 0 skipped |
| valuation raises for Mali | | 6 failed, 0 skipped |
| `crop_disposition_uses.attach` raises for Mali (`test_gh2264`) | | Mali fails |

**F2. A served donor wave with no keyed row warns.**  Ethiopia's section 12 sales donate only
through their `sect12-sale-period` key.  If a wave the call serves (2011-12, 2013-14 or
2015-16) has no row carrying it, because the key was renamed or the rows were not served,
`crop_valuation.DonorSalesMissingWarning` names the wave; that wave is valued from section
11's sales alone.  Unserved waves are not read and never warn.  No wave warns today; the
delivered test asserts it.  Checked through the real `Country`: with the key stripped, an
all-waves call names all three waves, `waves=['2015-16']` names that wave, and
`waves=['2018-19']` reads nothing and says nothing.

**F3. Two donor rules get unit tests**, killing the review's two surviving mutants: a section
12 donor prices a use in its *sale* unit, not its harvest unit; and a household's own section
12 sale prices its own use (`own_sale_unit`), so the household is kept.

**F4. Ethiopia's shipped-table figures re-measured** at this branch (cold), in
`Ethiopia/_/CONTENTS.org`.  With `shipped_factors=crop_conversion_factors(by_code=False)`,
coverage of reported uses goes W3 91.0 -> 97.1%, W4 83.2 -> 92.2%, W5 86.2 -> 93.6%; "sold in
another unit, no kilograms" 4,338 -> 992.  These match the review's re-measurement.  The
design's hold-out accuracy figures were re-run and are unchanged.

**F5. The W5 questionnaire is read.**  The "questionnaire not read" caveat on `s9q12g` (the
"not ready" reason, GH #2298) is replaced by the post-harvest form's text and the field manual
(section 9, PDF page 100, printed 99): Q12 asks why the area harvested was less than the area
planted, only after a Yes at Q10.  In the data `s9q12g` is answered on exactly the 1,370
lines with `s9q10` = 1.

**AGENTS.md** (CLAUDE.md links to it), with the maintainer's wording: a `crop_disposition`
row in the Site Q table and its columns in the scope row; the purchase-gap paragraph now says
Ethiopia's `District` was a bare code, fixed since by GH #2156.

**Checks** at the merged head (development `1ab8d3a92`), private roots:
- focused unit tier 166 passed; API audit and docs check clean;
- delivered, cold root (the seven crop_disposition files): 321 passed, 0 skipped;
- the four faults above, the review's two mutants (F3) and four more on F1 and F2: all fail
  as they should;
- config tier (`-m 'not requires_s3'`): 22,295 passed, 43 skipped, 4 xfailed, 0 failed.

**Cache:** 0 moved against development `1ab8d3a92`: 0 of 575 table hashes, 0 of 2,411 wave
hashes, 0 of 48 and 0 of 38 fingerprints.  The edits are read-path code, tests and docs.

Found, not fixed (another lane's): `Ethiopia/_/derivations.yml`'s permanent-crop entry says
no W5 questionnaire is held; three have been held since GH #650.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
