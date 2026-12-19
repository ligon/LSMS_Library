# Prior-Art Ledger — #1045 Uganda 2015-16 internal shock month

Inherits `STANDING.md` and `1045-calendar-inventory.org`. Search tier Git and rg.
Previous 2013-14 private prerequisite is `2c26299e29d6a4e5de365f4be10722e6792a0fd3`.
The 2015-16 producer blob is identical there and at hosted `1123ff278`.

## §1 Task, restated

Verify the 2015-16 shock producer against its own source and cover routes using
only invented cooked source frames. If warranted, extend the reviewed internal
shock-month parser/report to this exact consumer without changing the cover
bridge or adding any public date, derived value, or eligibility rule.

## §2 Existing machinery

- `Uganda/2015-16/_/shocks.py:24-83` implements the current cooked parser,
  three inputs, cover preference/refusals, offsets and writer.
  `tests/test_gh1434_uganda_shocks_ag_fallback.py` exercises the bridge.
- `Uganda/2015-16/_/interview_date.py` reads just `gsec1` for its separate
  public Gregorian civil-date table via `assign_datetime`. That table and
  `tests/test_gh1045_uganda_interview_date.py` stay unchanged.
- Private W13 `parse_datetime(kind="month")` consumes the admitted current
  `%B` result and asserts exact round-trip. Its `_INTERNAL_MONTH_OPERANDS`,
  `internal_month_operand_fingerprint`, `wave_datetime_audit` and the stock
  writer/replay serve a non-calendar table through a scoped dependency.
  Reuse them, not a second registry or parser.
- `tests/test_gh1045_parse_datetime.py::TestScopedTag` checks source call
  identity, global table tags and local parser dependency movement.

## §3 Definitions

`Uganda/_/CONTENTS.org` at hosted lines 5367–5474 and 5970–5984 says that
GSEC16's column named HHID uses the cover's **hh** namespace. The historical
two AGSEC1-only valid rows use their own recorded identity and month. The
separate Gregorian civil-day table can expose attributed partial-date
imputation, not an input or imputation rule for these shock offsets.
The 2015-16 `Year` and `Duration` are source answers. `Onset` is signed
whole calendar months between the recorded month operands, with neither an
observed day nor a defensible replacement for a missing month.

## §4 Invariants

Keep the gated year sample, ordered keys, warnings, existing key/duplicate
refusals, exact cooked month admission, existing cover year/month assembly,
original lookup and types, primary cover even if its date is missing, AG-only
fallback, and unmatched recorded key. No feeding full Gregorian date
imputation into a shock. No public schema/axis/Derivation change and no
out-of-wave audit report. Follow `STANDING.md §4` on I/O.

## §5 Reuse decisions

Reuse exact legacy admission and date assembly followed by the W13 kind=month
asserted round-trip for the shock operand only. Reuse the existing wave-scoped
dependency and stock report footer. Do not refactor the cover or add a generic
calendar tag to shocks. Document the ordinary whole-wave script invalidation
separately from recurrence under only a parser edit.

## §6 Open questions

Both actual native and protected integration verifications remain separate.
The dependency is the private W13 prerequisite, not assumed shipped. Never
replace cover date parts, re-interpret years or admit new labels based on these
invented controls.

## Verification

- OK (§2–§4): 15 invented bridge/operand checks pass on the unchanged
  producer and remain green after migration, including no target versus
  target with no date, signed and missing offsets, and refusals in order.
- OK (§2–§5): the ordinary no-DVC Country fallback runs the wave's real
  writer on three invented readers. The Wave report is fresh, the Country
  report is replayed from that Wave, and the later same-process warm
  read changes no artifact or input count.
- OK (§4–§5): a parser-only edit moves the two exact shocks Wave consumer
  keys and the Uganda shocks Country key in the bounded probe (along
  with previously scoped interview dates). All three selected global
  transform keys are identical before/after this producer patch.
  Ordinary whole-folder W15 changes invalidate the respective selected
  interview_date and sample keys once; the W13 and W18 wave keys do not move.
- The combined focused suite passed 115, with two real-cache warm tests
  skipped in the empty root and one native case excluded.
  None of these outcomes is native-data, hosted CI or landing evidence.
