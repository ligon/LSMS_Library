# GH #905 — GhanaSPS acquisition and harvest sums

Base `60ea6d4430acec0672b92e2dcdf0c9ac17ee74ee`. Search via Git, ripgrep
and AST per AGENTS.md §Code intelligence. The shared prior-art-ledger
skill was unavailable. This follows the repository README, TEMPLATE and
STANDING.md. Country paths below are relative to
`lsms_library/countries/GhanaSPS` at the base.

## §1 Task

Reduce the cost of the two named sums in each food wave script and the
numeric sums in `sum_duplicate_harvest_records`. Preserve every wave's
input choices, grouping, output order, types, attributes and missingness.
The ceiling is four ULP per cell, including signed cancellation near zero.

## §2 Existing machinery

| Source | Role and reuse |
|---|---|
| `2009-10/_/food_acquired.py:73–113`, `2013-14/_/food_acquired.py:61–85`, `2017-18/_/food_acquired.py:60–84` | Three valued sources. Keep the melt, eligibility and final sort. The sum blocks date to `2a04ed366`. |
| `_/ghanasps.py:629–635,774–811,844–892` | Preserve the no-duplicate identity return, group count, measure order, month union and first-seen key order. The reducer dates to `7d5ca148e`. Its two callers are the 2009-10 crop script at line 172 and the later YAML waves' hook at line 887. |
| `tests/test_ghanasps_crop_production.py:87–155,187–379` and ledger `ghanasps-crop-production.md` | Existing schema, seasons, sales, counts, plots and months. Keep the test and the sources of those quantities. |
| `lsms_library/build_transforms.py:144–225`, `tests/test_gh905_vectorised_min_count_sum.py:58–67` | Retain the four-ULP limit. The shared grouped kernel can change signed sums. |
| Ledgers `905-tanzania-public-extraction.md` §4 and `905-mali-eaci-purchase-sums.md` §§2–5 | Reuse the singleton strategy. Keep the scalar sequence for every multirow key. The witness `[1e16, 1, 1, -1e16]` must still give zero. |

## §3 Definitions and survey detail

Inherit STANDING.md §§3–4, CLAUDE.md §§Grain Collapse, Missing-value
codes and sample(), and `lsms_library/data_info.yml:122,208`. The local
indices are in `_/data_scheme.yml:4–24,593–603`. The food scripts' old
“no sample table” claim contradicts `_/CONTENTS.org` §Cluster identity
and the registry. The API joins clusters. Preserve unmatched food keys.
The same notes' §Crop production assigns season by file in 2009-10
despite the erroneous major-season label in S4AV2. Subsequent harvests
use annual recall. Preserve product qualifications, the distinction
between absent and zero sales, and the #2161 read-time missing codes.

## §4 Invariants

- Keep food's `dropna=False`, sorted keys and Quantity then Expenditure.
  Keep harvest's `dropna=False, sort=False`, even for missing keys.
  Once any key repeats, even singleton months pass through `month_string`.
- Preserve the original callback's numeric dtype inference, warnings,
  all-blank results, input order and failures. No operand filters.
- Use existing IO, sample join, hash and coverage gates (STANDING.md §4).
  `country.py:2586–2621` fingerprints all local Python inputs. Expect a
  GhanaSPS-wide cold rebuild. Warm country reads bypass these reducers.

## §5 Reuse decision

Use one private GhanaSPS implementation for the common numeric work if
equivalence and speed hold. Existing shared food finalization cannot
supply these signed sums or the harvest month rule. Leave historical
oracles and helpers fixed. Compare the base and candidate on the actual
script and hook paths, with separate time and correctness checks.

## §6 Open questions

No scientific or interface choice requested. The authorized reader owns
held-source acceptance. Synthetic timings cannot establish survey speed.

### Phase 3 — verification

- `_/ghanasps.py:797–823` at `3c6eb056d`, `_sum_measures` — OK (anchored
  on §§2, 4–5). Group numbers place the scalar results back at their
  original keys. Each native signed integer or float32/64 column gets
  its own sum so overflow in one cannot change another column's dtype.
  Retain named aggregation for other types (e.g. float16 can overflow
  in the scalar path while a grouped sum widens). No length or magnitude
  cutoff. Empty groups and inputs with no singletons retain named agg.
- The three `food_acquired.py` calls (lines 108, 81, 80 in wave order)
  — OK (anchored on §§2–4). Same eligible rows, measures and sort.
  The comment about unavailable clusters was contradicted by
  `_/CONTENTS.org:411–417,497–502` and `_/data_scheme.yml:11–17`.
  The API's final order starts with `i, t, v` (`country.py:6414–6424`).
- `sum_duplicate_harvest_records` at lines 826–840 — OK (anchored on
  §§2–4). Reuses the duplicate census and original month method.
  No change to either caller, the sales rule or the season assignment.
- `tests/test_gh905_spfast.py` — OK (anchored on §§1–5). New scalar
  reference tests include signed cancellation, a subnormal remainder,
  overflow and pre-existing warnings, missing operands and keys,
  key order, identity, dtypes, attrs and the no-measure refusal.
  No previous helper, oracle, test or shared module changed.
- Source-free review — 34 new cases and 16 existing cases passed. On
  1,200 more invented frames the two versions agreed exactly (42,510
  rows, 603 warnings per version). Five paired trials on 8,192 invented
  inputs gave median speedups of 14.96×, 15.35× and 16.35× for the food
  scripts without file IO, and 3.62× for sparse harvest repeats. All
  pairs ran at 0.98× and no duplicates at 1.00×. Offline Make and YAML
  runs on invented inputs produced identical cold, warm and forced
  Country results. None of these counts estimates survey prevalence.
- Cache audit — all 13 computed method keys, 39 wave keys and seven
  script stamps changed, including unrelated GhanaSPS methods. Four
  method names are derived views. No cache was cleared. Acceptance on
  held inputs, including per-site timings, remains with the authorized
  reader. No scientific decision changed.
