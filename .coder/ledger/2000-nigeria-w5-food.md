# Prior-Art Ledger — #2000 Nigeria Wave 5 household food

2026-12-16. Search tier used: ripgrep + git history. Inherits STANDING.md.
The existing v02 physical folder and visit-specific covers are already held.
2023-24/Documentation/SOURCE.org lists a newer v03 separately. The two
tracked household questionnaire checksums match the v02 sidecars.

## §1 Task, restated

Wire 2023Q3 and 2024Q1 in Nigeria's canonical food_acquired table. Keep
the two visited quarters distinct and preserve the eight prior quarters'
reported bills. Retain the last purchase and the two unvalued seven-day
consumption sources. Keep food prepared outside the household separate.

## §2 Existing machinery

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| food_acquired_for_wave | Nigeria/_/nigeria.py:4760 | maps each quantity and its unit separately, applies factors and the canonical reducer | test_nigeria_food_item_decode.py | extend for raw Stata codes |
| harmonized_food_labels(t) | Nigeria/_/nigeria.py:641–753 | food-only visit decoder, distinct from crop code lookup | test_nigeria_food_item_decode.py | extend the quarter codebook |
| food_unit_labels, sized_food_unit | Nigeria/_/nigeria.py:3917–3977 | per-quarter units and separate size codes | #607, #1033 tests | extend from each visit's labels |
| stamp_w4_last_purchase_window | Nigeria/2018-19/_/mapping.py:94–195 | #881 registered identity, reconstructible inputs after collapse | test_gh881_nigeria_w4_purchase_window.py | reuse the pattern for W5 |
| sample, panel links | Nigeria/_/CONTENTS.org:1007,1112,1294 | visit's own cover, walk and cluster join | existing tests | reuse |
| recall generation | scripts/promote_recall_records.py:72–83,179–238 | varying by-s records omit a single duration, corpus evidence count in comments | existing recall tests | add two rows, regenerate |
| _NIGERIA_ROUNDS | lsms_library/_food_expenditure_coverage.py:179–207 | #828 provenance for nonpurchase roles | test_food_expenditure_coverage.py | add visits |
| Assembly | Nigeria/_/Makefile:34–52, Nigeria/_/food_acquired.py:6, data_scheme.yml:161 | physical recipes, concatenation and script-path declaration | existing checks | extend |
| Metric guard (#2019) | transformations.py:1621,3121,4146,4807, _food_iu.py:104 | known metric scales, unknown-unit refusal for price and conversion | #1041, #1068 tests | reuse explicit scales and the existing sentinel |
| Compound tags | derivations.py:188, Nigeria/_/nigeria.py:4716 | union_keys preserves both event and withheld-conversion evidence | #871, #1502 | reuse |

## §3 Definitions & conventions in force

- STANDING.md §3, lsms_library/data_info.yml:2010, Nigeria/_/data_scheme.yml:161.
- Catalog 6410, held GHS-Panel W5 household questionnaires, post-planting
  §6B pp. 77–78 and post-harvest §5B pp. 65–66. Q2, Q4 and Q5 refer
  to seven-day consumption. Q6 checks any purchase within 30 days,
  Q7 asks about the most recent purchase and Q8 is the amount paid for it.
  Q3 is consumption from purchases. Neither a weekly nor a 30-day
  purchase flow can be inferred from a single event.
- Nigeria/_/CONTENTS.org:6–34 (#1144) and :250–315 (#607). Use each
  quarter's own item and unit evidence. The historical statement that
  a W5 lookup raises describes the prior gap.
- Nigeria/_/CONTENTS.org:154–171 (#881), :344–496 (#1033), :497 (#1041)
  and :6228–6274 (#828). The WAITING nonfood recall entry is unrelated.

## §4 Invariants & assumptions

Follow STANDING.md §4. Keep the reviewable source paths as literals, preserve
the declared intake sources and missingness, and keep Q8 paired to Q7.
Keep earlier item, unit and payment semantics intact. Both PP and PH use the
same physical folder, with their own logical t and cover. Never manufacture
a single exposure or value an unasked source. Generated recall comments in
other countries carry the corpus count only. Check that parsed data stay
unchanged there (recall.py:21–31 and country.py:1822,2279,6231).

## §5 Reuse decision

Use existing source-specific construction and the #881 event contract. A
W5 registration is needed because its operands and provenance differ.
Reuse the shared derived APIs, sample join, canonical reducer, period gate
and coverage carrier. The missing-quarter test should retain its negative
control with absent columns while testing the newly available quarters.

## §6 Open questions for the human

None for reported purchase timing. Record any unresolved dictionary or
size meanings as such, without guessing.

2026-12-16 addendum, GH #2019. A separate source review found five
explicit metric responses with the wrong scale. Check both blocks even
when Q2 never becomes a food acquisition. Preserve operands and use
the existing no-unit policy for affected acquisitions until the effective
unit is resolved. Distinguish this from package sizes (#2021) whose
conversion factors are retained.

---
### Phase 3 — verification

- OK (§§1–3) `food_acquired_for_wave` retains the canonical source reducer.
  W5 uses separate visit columns, source paths and operands. The W5 package
  decoder reads recorded sizes and retains survey factors, including #2021.
- OK (§§2–4) `w5_metric_check`, `w5_metric_conflicts` and the conflict
  derivation protect explicit metric responses using existing scales,
  the sentinel and compound derivations. Five conflicts in the two source
  blocks leave two affected acquisitions. The synthetic test exercises
  both blocks, controls, source replay and refusal of price evidence.
- OK (§§2–5) `stamp_w5_last_purchase_window`, `_w5_inputs` and the W5
  registrations reuse #881, retaining timing and raw operands. The
  by-source recall records have no assumed exposure or weekly scaling.
- OK (§§1–4) Coverage and both producer entry points include the new
  logical visits. The visualization example and its synthetic control
  preserve most-recent-held behavior. Of 20 generated recall files only
  Nigeria changes parsed content. Header comments reflect corpus counts.
- Source-free selection passes 82 checks. Private verification covers
  the complete build, sample, native amounts, prior waves and cache rereads.

## Follow-up to §2 and §4, W5 Make identity

The new physical food target is a prerequisite of the stock food compiler.
The shared Makefile also identifies the reviewed housing and plot producers
(#1831), absent W5 nonfood route (#1288) and W5 date column receipt (#1742).
The extra food recipe invalidated all four admissions. The changes below
require a comparison with the preceding Make graph and verification that
changing the reviewed producers still declines ownership. See the Nigeria
ledgers for #1831, #1288 and #1742, and the existing WAITING item on pooled
nonfood recall. Neither the meaning of nonfood expenditure nor the review
status of other survey cells changes.

The graph has one new food prerequisite and recipe. All four other sets
of producer and compiler bytes are unchanged. Forced dry runs of each
physical output and country target, including the private interview-date
graph, give identical commands in all 24 comparisons against 11c6544da.
Keep exact operational Make matching and renew the four digest references.
Check the real W5 date owner explicitly. Its code participates in the
all-table build fingerprint, so changed identity also requires a cache
refresh outside Nigeria.

Verification against §§2–5 gave 52 passing controls before the W5 addition
and 12 failures among the same 52 tests with the unreviewed graph. A new
stock date test failed independently. All 173 focused tests, including
the modified-recipe refusals, pass with the four renewed references.
The released and updated data paths are exercised separately. The
updated date check really does change the shared build signature in
all eleven metadata probes. The nonfood digest alone does not. See
#2037 for narrowing that cost without weakening admission.
