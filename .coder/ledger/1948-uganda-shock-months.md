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

Pending the base comparison, scoped tests and key census.
