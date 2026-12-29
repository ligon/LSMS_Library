# Prior-art ledger for #1948 · Uganda Section 16 month precision

**Search tier** — Git, ripgrep and Python AST at `60ea6d443`. No GitNexus
index or shared prior-art skill here. Follow the repository README and
[STANDING.md](STANDING.md). Line references below refer to the pinned base.

## §1 Task

Reconcile the ISA calendar list with landed #1045 work. Finish the
seven Uganda `shocks: !make` month producers (2009–10 through 2019–20)
without changing the survey's admission rules, answers, signed elapsed
months, provenance or cache contract. Leave 2005–06, public interview
dates and all other tables alone.

## §2 Existing machinery

| Base under `lsms_library/` | Role | Reuse and test |
|---|---|---|
| `datetime_parse.py:92–182,591–653,828` | Exact internal month owners, parser, stamps, requested replay | One explicit Gregorian `kind='month'` call per wave. Keep `test_gh1045_parse_datetime.py::TestScopedTag`. |
| `country.py:2581–2617,3061,7295,7659,8965,15499` | Parser digest, wave and country reads, shocks consumer | Keep the normal write and replay paths. Check both reports and warnings. |
| `shock_events.py:71–196` | Requested warnings and reported calendar components | Keep #1957 separate from parser strictness. See `test_gh1957_shock_events.py`. |
| `countries/Uganda/_/uganda_shocks.py:119–167,186–203,218–320` | Source grammar, year screening, signed periods, estimate and registered inputs | Extend month admission and share month composition. Keep estimation and `test_gh1917_uganda_shocks_occurrence.py`. |
| `countries/Uganda/{wave}/_/shocks.py`, `_formatting_leaf.py:32` | Source paths, cover joins, rule loaded from one generation | Keep the real scripts and their reader/writer boundary. See `test_gh1045_uganda*shock_month.py`, #1434 and #1957 Uganda tests. |

## §3 Definitions

See STANDING §3, CLAUDE.md “Dates” and “Derived Values”, `data_info.yml:124,1743,2022–2127`
and Uganda `_/derivations.yml:706–751`. The #1045 inventory (Kinds 2–4)
predates #1917 and #1957. Read the seven [Uganda](1045-uganda-2011-12-shock-characterization.md)
wave ledgers alongside [1957-uganda.md](1957-uganda.md) and Uganda
`_/CONTENTS.org:6615–6635,7900–8002,8078–8185,8450–8509`. The #1917
year estimate is the only registered construction on these rows.

## §4 Invariants

- Apply STANDING §4. No change to source identities, membership before
  recoding, appended rows, column and key order, nullable types or duplicate
  cover behavior. Preserve the #2012 boolean storage ruling.
- Keep the 2009 prefix and the later full-label refusal before the join.
  Drop incomplete covers only in the first two estimated-year waves.
  Preserve 2011–12's empty join and matched-blank refusals. Keep nullable
  offsets in 2013–14 and 2015–16, the latter's household-first bridge,
  the frame-wide 2018 repair and the 2019 character cover.
- Keep the #1045 report before joining, including months with no reported
  year, and the #1957 exceptional components at their existing sites.
  Durations can imply negative offsets. A cover month cannot supply a day.
  Do not introduce new bounds or error policy on malformed cover components.

## §5 Reuse decision

Use the existing label gate to bound the shared parser's broader language
and check exact agreement. Reuse monthly periods for both endpoints, never
the date parser's partial-day branch. Keep the original selection and
registered inputs aligned. Reuse the existing #1045 dependency and #1957
warning filters. Measure the one-time local edit separately from a later
parser edit. No global tag, new calendar kind or public derivation.

## §6 Questions

Pandas can accept malformed numeric cover components after decimal packing.
Changing what those yield needs a ruling and evidence. Do not infer any
native incidence from invented inputs. Private source parity and publication
are separate gates.

### Phase 3 — verification

Code and tests are in `e605bec66`. At the pinned base the seven registered
checks already round-tripped numeric months. Fourteen endpoint assemblies
remained. The candidate passes the admitted text through the same checks,
retains each admission as a disagreement guard and works in monthly periods.
The exceptional-input fallback retains the old assembler's behavior,
including refusals, on vectors outside the ordinary numeric representation.
No cleaning decision or public day was added. The period helper also
determines which covers date the registered year inputs.

Generated comparisons against the exact base scripts and helper gave 405
cases in each of default and strict mode. All 456 successful pairs matched
in order, values, types, warnings, reports and writer arguments (23,226
rows). The other 354 pairs refused with the same exception class and read
order. The 14 new tests passed. The wider selected suite gave 995 passes
and six skips (five protected Burkina checks, one optional calendar
dependency). An eight-wave synthetic Country run reproduced the nine
estimated rows, 12 reports and per-wave strict replay from both cold
policies. This is generated evidence only.

The declared-input census excluded the panel-ID properties. Against 628
Country and 2,702 Wave-grid entries, the seven files alone move 36 and 252.
With the common helper this is 36 and 288, all Uganda, including 2005–06.
No shared transform or country framework-import digest changes. A simulated
parser edit moves 38 and 120, including just Uganda's one shocks table and
seven shock waves. The replay-only probe moves zero. No current key changes
for notes, test or ledger edits. The separate dispatch report records the
full denominators, skipped checks and private verification procedure.

Held-source agreement remains a condition of adoption. Compare the eight
wave parquets and country parquet with the pinned Uganda baseline, then
check native membership, covers, provenance, footer ownership and selected
warnings. The worker did not access held sources or perform any re-warm.
