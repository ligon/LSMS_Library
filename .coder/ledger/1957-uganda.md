# Uganda Section 16 shock dates and follow-ups (GH #1957)

Search used git and ripgrep at `da7448a7f` and the preceding Uganda reviews
at `af3107763` and `f9ca0f48c`. Inherits [STANDING.md](STANDING.md).

## §1 Task

Apply the [13 December ruling](https://github.com/ligon/LSMS_Library/issues/1957#issuecomment-7679993363)
to Uganda's eight `shocks: !make` producers. Preserve the raw reasons for
membership, the reported precision and the estimates registered in three waves. Record
the independent #1968 Uganda measurement in CONTENTS only.

## §2 Prior art

Locations under `lsms_library/` at the stated starting revision.

| Location | Operation and tests |
|---|---|
| `shock_events.py:17–156`, `datetime_parse.py:616` | Importable membership error, recorded/any_recorded and component diagnostics with warm replay. See `test_gh1957*` and the shared #1957 ledgers. |
| `countries/Uganda/_/uganda_shocks.py:57–150,161–255` | Occurrence, membership and interpolation-free month parsing, estimate and registry replay. See `test_gh1917_uganda_shocks_occurrence.py`. |
| `countries/Uganda/2005-06/_/shocks.py:18–89` | Year only, Q4/Q8/Q9 evidence, recoded coping ranks. See `test_uganda_2005_shocks_coping.py`. |
| `countries/Uganda/{2009-10,…,2019-20}/_/shocks.py` | `parse_datetime(kind='month')` after label admission, then signed offsets from each cover. See `test_gh1045_uganda*shock_month.py` and `test_gh1434_uganda_shocks_ag_fallback.py`. |
| `countries/Niger/_/niger_shocks.py:217–230` | Refuse evidence lost to the all-null drop. See `test_gh1917_ehcvm_shocks_occurrence.py`. |
| `countries/Uganda/_/derivations.yml:192–240` | The year-inferred key covers Year and its dependent Onset. See `test_gh1917_uganda_shocks_occurrence.py`. |

## §3 Definitions

Use STANDING §3, CLAUDE.md “Dates” and “Derived Values” and
`data_info.yml:945–966,1085–1177`. Uganda CONTENTS (10–11 December, #1917)
defines “ANY follow-up” including unserved ones. #1957 confirms “a filler
is an answer”. The order of coping answers is not a ranking of shocks.
`Onset` is in signed months. Only 2009–10 through 2011–12 infer `Year`.

## §4 Invariants

STANDING §4 applies. Count after membership from raw responses and before
cover joins. An unanswered occurrence with only hidden evidence must fail
loudly before all-null deletion. Keep No and every recorded zero. Keep the
2009–10 prefix gate, later full names, #1045 audit, malformed-label failures
and independent cover validation. Preserve the 2015–16 household-first
`hh` bridge, the 2018–19 20018 correction and the explicit year-1 case.
No date imputation or change to year estimation. A sourced recall window
can flag a year, never erase it. Do not infer a window from another wave.

## §5 Decisions

Reuse the shared answer mask, importable exception, shock component bounds,
date ledger and wave stamps. Extend the Uganda adapter for its restricted
month vocabularies, evidence-only baseline questions and wave-specific
questionnaire citations. #1957 Q1 supersedes the synthetic 2104 pass-through
and Onset 0 in the 2013–14 #1045 and 2015–16 #1434 tests. Retain those
inputs and check missing Year and Onset, a counted impossible year and
unchanged independent month checks. Replace the single-report assertions
where the year now has a separate report. Preserve all release oracles.

## §6 Checks

Compare private-root builds on `41b106c9f` and the integrated changes,
fresh-process reads, scoped warning replay, ordered columns, row and
value digests, and one-to-one reconstruction of the registered estimates.
Verify questionnaire windows against held documents. Keep #1742 and the
pre-existing missing 2005–06 Shock key outside this change.

### Phase 3 — verification

- `occurrence`, `followed_up`, `require_content` and eight callers — OK
  (§§2–4). The shared predicates keep False, zero and fillers, reject
  whitespace and work positionally. Every script checks the actual served
  fields with keys in the index. The five hidden questions in 2005–06 each
  trigger the shared error when they alone support an unanswered row. No
  such record occurs in the releases. Raw membership counts sum to 14,557.
- `EARLIEST` and `reported_year` — OK (§§3–5). Section 16 locators are
  in Uganda CONTENTS under GH #1957. The baseline's five-year instrument
  gives 2000 as the lower edge, despite the manual's “since March 2001”.
  The five counts of retained early answers are 1, 12, 8, 15 and 2. The
  2018–19 year 1 stays NA with month 7, now counted. The distinct 20018
  repair predates the count. Cover dates are assembled independently and
  malformed covers still fail. The 2104 assertions superseded in §5
  concern the reported shock year only.
- `_impossible_month`, `admit_month`, `month_number` and the seven month
  producers — OK (§§2,4). The #1045 report keeps its raw column name and
  admitted population. A numeric impossibility alone enters a separate
  `Month` report. The seven real releases have none. Tests cover zero,
  numeric text, English labels, 2009–10 prefix admission and errors on
  unknowns. A synthetic Country build with one 13 per wave gave one
  warning per requested wave, including all seven fresh-process warm
  subsets. No parquet was rewritten on those warm calls.
- `strict_onset` and `inputs_shock_year` — OK (§§2–4). Guard empty
  arithmetic when no shock can be dated. An impossible month cannot seed
  a duration-only estimate. On the released data, loading raw inputs by
  the registry and recalculating both Year and Onset matched all 5,496
  keyed rows exactly and one to one.
- Default Country and Feature — OK (§§3–5). Cold and fresh-process warm
  row hashes, ordered columns, dtypes, indices and per-wave Country slices
  agree with `41b106c9f`. The country footer repeats the seven month and
  five year reports. Five warnings replay with wave scope. All nine
  selected Uganda invariance entries matched (45 comparisons). The other
  44 entries were out of scope.
- The #1968 CONTENTS note cites the independent PR #1979 review and
  aggregate receipt at `dc2144c84`. It describes that revision only. No
  harvest code, threshold or data changed here.
- Test changes — OK (§§2,4–5). The 2005 coping writer now checks the
  year audit. The #1045 checks for 2013–14, 2018–19 and 2019–20 and the
  #1434 checks for 2015–16 now also check the Year report. The targeted
  #1045, #1434, #1917, #1957 and 2005 coping tests passed (184 tests).
- Backend checks — OK for ordinary and date-strict (§4). Cold and warm
  Country results agreed within both routes. Moving the Make compiler's
  Shock column onto its (i,t) index reproduced the default ordered digest
  `2ca1b2ce35968306be02eedcdc262818d90a80a1dffc53458af5e9af96696522`
  without sorting. CONTENTS records the observed order alongside the
  October 31 note. The independent read-strict default path still raises
  on the existing missing 2005–06 Shock key. At `da7448a7f` read-strict
  Make hit Site R in the staged output path. The shared layer handles
  that check separately. Neither failure was recast as a successful run.

### 2013–14 unmatched visit, independent review of d92c3a475

The 2013–14 producer computes elapsed months only after an inner
HHID join. At line 58 an empty matched set reaches a pandas Period
subtraction before the existing `unreached` step can rescue the shock.
This includes a lone impossible month with an absent year or cover.
Exercise both cases and a reported month without a year using the
GH1917 grid. Preserve the existing `dropna` on matched offsets. The
other endpoint checks in `uganda_shocks.strict_onset` require both dates
on matched rows, which would reject partial 2013–14 records.
