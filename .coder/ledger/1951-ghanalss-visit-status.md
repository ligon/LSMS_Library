# Prior-Art Ledger — GH #1951 (GhanaLSS visit-status evidence)

Inherits `.coder/ledger/STANDING.md`. Search used git, ripgrep and the
Python import and transform-closure tests. GitNexus was unavailable.

## §1 Task, restated

Inventory the independent cover evidence for each of seven GhanaLSS releases
before deciding whether a household's food exposure can ever be identified.
Compare that evidence with raw and food-selected source measurements. Keep
the stratum decision for GLSS3 in #1083 and the conversion policy with the
maintainer. This is the GhanaLSS diagnostic split from #1148.

## §2 Existing machinery

| Path and symbol | Use and tests |
|---|---|
| `lsms_library/recall.py`, `recall_records`, `ask_shortfall`, `to_period` | Read the records only. The shortfall proxy counts food carriers, so cannot establish a visit. Keep conversion unchanged. See `test_recall_record.py`, `test_recall_period.py`. |
| `GhanaLSS/_/recall.yml` and `_/CONTENTS.org`, repeated visits and interview-date sections | Evidence grades, recall caveats and calendar grain. See `test_ghanalss_visit_alignment.py` and `test_ghanalss_interview_date.py`. |
| `GhanaLSS/_/visit_dates.py:24-199`, `inputs_glss4`, `inputs_glss5` | Every original source row, parsed date, assigned contact and reason. See `test_ghanalss_visit_inference.py` and `test_ghanalss_visit_derivations.py`. |
| `GhanaLSS/*/_/food_acquired.py` and wave `categorical_mapping.org`, `harmonize_food` | Reuse item lookup, question alignment and screen definitions. See `test_ghanalss_visit_alignment.py`, `test_ghanalss_12b.py` and `test_gh1008_ghanalss_null_keys.py`. |
| GLSS6 `2012-13/_/food_acquired.py` (#2793) and its `harmonize_food` table | Numeric `foodcd` and Stata screener labels, with validation before selection. Compare the GLSS6 controls in `test_gh2793_ghanalss_glss6_codes.py`. |
| `lsms_library/local_tools.py`, `data_access.py`, `paths.py` | Use `get_dataframe`, `get_data_file` for DCT text, `df_from_orgfile`, `format_id`, `countries_root`. See STANDING §§2/4. |
| `lsms_library/_ghanalss_visit_status_audit.py` | Private diagnostic only. Extend its tests in `tests/test_gh1951_ghanalss_visit_status.py`. |

## §3 Definitions and evidence

- #1148 and `.coder/ledger/1999-food-visit-evidence.md` establish that
  “A food-row count cannot count interviews.” Read status separately.
  Cross-tabulate both directions, including a complete result with no
  measurement and a measurement with no corresponding complete result.
- `GhanaLSS/_/CONTENTS.org`, repeated visits, and `_/recall.yml:22-83`
  distinguish calendar contacts from consumption asks. In GLSS1/2, Y00A
  dates describe two rounds. Only GLSS2 has Y00B Section 12 first and
  check-up results. Y00C is a distinct page. 12A measures purchases since
  the first visit, with the nominal fortnight fallback. 12B records value
  per occasion, without a visit window. Its derived fortnight is separate.
- GLSS3 through GLSS7 use 9B q1 and 8H q3 at contact 2. GLSS5 has ten
  asks over eleven contacts. GLSS4, GLSS6 and GLSS7 have six asks over
  seven contacts. GLSS7 gives only household completion and an intake
  date in the inspected cover. Keep its physical 9B quantity separate
  from money. Earlier monetary purchases have no physical 9B quantity.
- GLSS6 Section 8H follows `_/CONTENTS.org` Trap 8 and the #2793 correction.
  The old audit selected on decoded item text. Source spellings differ
  from `Label_8h` even where the numeric `Code_8h` is unambiguous. Use
  `get_dataframe` with numeric answers and the same file's Stata
  value-label dictionary for the exact `s8hq1` affirmative screen.
  Screeners occupy Q1 and Q2. The quantities in Q3–Q8 belong to visits
  2–7. Pooling farmgate prices and deriving value remain outside the
  source comparison.
- GLSS3 has seven nominal rural asks (unaided) and ten urban asks
  (diary-assisted). The note's “q8..q10 urban-only” is too strong as a
  statement about raw slots by `POV_GH.loc2`. Compare late measurements
  after the large-number guard, separately by row, cell, slot and household.
  Group by actual `clust`. A cluster with no valid late date is a pattern,
  insufficient to assign field protocol. The #1083 diagnostic on development
  also studies annualization. That evidence is outside this comparison.
- `GhanaLSS/_/CONTENTS.org`, anchored chronology, cautions that the old
  investigation “depends on selecting the first duplicate record”. Dates
  can suggest a contact under the registered model. They cannot supply a
  missing result or resolve conflicting outcomes. The GLSS4 first-interval
  caveat and both `config-comment` evidence grades remain in force.
- `slurm_logs/2026-09-11_ghanalss_visit_dates/`, each wave's “What shipped”
  sections, distinguish primary results, check-ups and interviewer pages.
  Result 3 means not applicable in GLSS2–4 and discontinued in GLSS5–6.
  Extra GLSS6 A01/B1 rows require investigation, not extra food asks.

## §4 Invariants

Follow STANDING §4. Do not change production imports, registered transforms,
YAML, scripts, dates, weights, recall, denominators or `period=None`. Preserve
the union of cover and source households, including records without positive
answers. Distinguish missing pages, missing slots, blank and unknown results,
agreeing and conflicting duplicates, unexpected slots and unresolved links.
Never keep the first duplicate. Keep all keyed work internal. Release only
coarse aggregate evidence and synthetic examples. In GLSS6, ignore
configuration rows without an 8H code. Require unique integral keys with
nonempty preferred labels. Reject unresolved affirmative codes. Do not round a fractional source code onto a valid key.
Missing codes on excluded lines stay in the raw inventory.

## §5 Reuse decision

Reuse §2. Extend the private audit because neither interview dates nor food
shortfalls measure cover conflicts. Use independently keyed primary and
corroborating pages. Reconcile GLSS4/5 dates with the registered assignments.
Only compare overlapping results for unambiguous common events. Report the
raw bucket and the item/screener selection separately, before unit, price,
derivation and grouping rules. These are source diagnostics. They cannot
claim parity with served tables. Distinguish no record, all blank, explicit
zero, negative, invalid, large marker and finite positive evidence.
Use the same GLSS6 numeric keys as #2793. Keep the diagnostic's own
selection mask because the serving decoder takes only screened rows,
while the raw comparison also needs excluded rows and their lookup status.

## §6 Remaining decisions

- Withhold any household conversion. Dates alone, section-only or summary
  results and the early non-recall values cannot establish each food ask.
  Missing anchors, unresolved coverage, duplicate or unexpected visits and
  conflicting pages also require refusal. Report clean cover separately for
  review without granting exposure.
- Determine whether partial, discontinued, not-applicable or check-up
  results can identify either food module. Decide when to refuse versus
  retaining the declared wave fallback with a warning. A reported zero or
  positive measurement cannot decide this.
- Resolve GLSS3 assignments and exceptions in #1083 independently. Seek
  evidence on extra contacts and dual-page conflicts before any change to
  recall metadata. Empirical spacing alone cannot promote its basis.


## Verification against §§2–5

- The source readers, cover reconciliation and food lookup reuse §2. The
  cross-tabs extend the private diagnostic only. They count source rows,
  reported measurements and distinct household slots separately. For
  GLSS3 the two modules' late positives agree at all three grains and at
  household grain with a separate cluster and household join using the
  #1083 large-marker guard. The locality caveat in §3 remains material.
- The dates and status tests cover order changes, missing anchors,
  duplicate date or result reports, off-calendar records, ambiguous
  alignment, separate check-ups and contradictory overlap. The GLSS6
  comparison conservatively treats extra contacts as unresolved.
- Aggregate release tests include mixed nullable and ordinary Boolean
  flags. Counts remain integral before coarsening. Only gap medians with
  adequate support may pass as numeric values. The source-free gate
  checks the production import tree and registered transform closures.
  Base and candidate country and wave fingerprints agreed for sample,
  food acquisition and interview dates.
- To reproduce the duplicate-order check from the checkout root, run
  `PYTHONPATH="$PWD" .venv/bin/python -m pytest -q tests/test_gh1951_ghanalss_visit_status.py -k duplicate_date_or_result`
  using the project interpreter and private roots. The synthetic example
  reverses conflicting records and expects the same unresolved pair.
  Held checks require access to the listed cover and module sources.
