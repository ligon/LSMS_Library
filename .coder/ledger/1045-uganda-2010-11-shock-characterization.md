# Prior-art ledger — #1045 Uganda 2010-11 shock month characterization

Inherits `STANDING.md`, `1045-calendar-inventory.org` and the later
Uganda internal-month ledgers. Search tier: Git and rg. W10's directory
and the Uganda scheme match hosted `1123ff278a988a77447e02d8a1921cec8a3b6e23`
at private W18 `4b9acbd2958d1331164a78fb98725f757b82c434`.
The sealed dispatch routing is `uganda-1045-early-shocks-reconciliation.oXv7IbWp/ROUTING.org`.

## Scope and existing machinery

- `Uganda/2010-11/_/shocks.py:12-26` reads uppercase
  `../Data/GSEC16.dta` and `../Data/GSEC1.dta`. It gates on a nonmissing
  `h16q02a`, decodes full English month labels with pandas `%B`, filters
  the uppercase `HHID` cover keys before date assembly, drops missing
  assembled dates, and uses the stock inner merge.
- `shock_yr` at lines 28-54 computes `Year` from duration, shock month
  and cover year/month. It is not a reported-year field. Its comment
  "suppose onset must >= duration" does not establish that invariant.
  The signed period subtraction and the duration are separate columns.
- The public Gregorian cover date and its partial-date derivation in
  `Uganda/_/CONTENTS.org:5977-5989` are a different producer. The
  fixed-storage note did not replay W10 source inputs. The section 15
  recall WAITING item and W10 coping vocabulary grant no year change.

## Invariants and decision boundary

Pin the exact cooked output with invented boundary cases for all current
duration branches, missing operands, strict label refusal, and duplicate and
unmatched covers. Use the later writer-test seam with private roots and no
source or cache payload reads. Do not turn the current heuristic into a new
rule. The root's public dictionary check gives duration range 0-12; a
greater-than-12 fixture is a stock code-domain control, not a native claim.

An audit-only option could shadow the admitted numeric month with
`parse_datetime(kind="month")` and require an exact legacy-dtype round-trip.
Measure that without a production change, and keep the year heuristic,
cover dates, registry and report writer out of this characterization.

## Verification and next decision

All ten source-free checks pass on the stock producer. The typed duration
matrix includes the strictly less-than / equal-to / greater-than thresholds,
missing duration, the later and earlier source months, durations 0 and 1,
and the signed negative control. A missing source month is dropped early.
An empty cooked text label is distinct: if matched, the old producer fails
at the missing period's `.n` rather than reporting a year or offset.
The absent cover year/month and missing cover record are omitted instead.

The independent shadow call agrees exactly with the stock numeric month
series after restoring its dtype, including the source index and null mask.
It sees twelve canonical months and one unmatched empty label, no imputation.
The producer consumes only its original month series. There is no product
or registry edit. For a future qualified implementation, give the
existing internal-month mechanism a W10-only entry and pass only the
admitted numeric month, keep the legacy gate and restore its dtype
before `shock_yr`. In particular
do not replace the cover assembly or pass any inferred year to the parser.
A product patch and its hash, footer and held-source validation remain
separate decisions.

## Approved W10-only product scope

Start at characterization `314d685b1278c5f3beb50225a9849b3cc776aeda` with
the exact W18 prerequisite. Preserve the stock `%B` admission, restore the
same month dtype after an exact nullable round-trip, and audit only the
admitted numeric `h16q02a` before parsing the cover date. Do not change
either assembled endpoint, the uppercase `HHID` join, the explicit
missing-cover-date removal, the duration branches or `shock_yr`.

Reuse the scoped dependency, Wave footer and replay already used by the
later verified consumers. The W09 three-character `%b` path and W11's
distinct missing-cover route remain separate and unedited. Keep the
ten characterization controls, test writer report/replay in W10,
and distinguish one-time producer-file fingerprint movement from the
exact recurring dependency under a parser-only edit. Native replay
is outside this author patch.

## Product verification

- The original W10 script still passes all ten typed characterization
  controls. The candidate passes those controls plus the W10-only writer
  report and in-memory replay check. The combined focused suite passes
  59 with two deselections and no guarded source/cache attempts.
- The candidate still fails at the stock point on matched blank month
  differences, filters absent cover dates as before, and retains both
  negative onset and missing duration in their tested cases. A temporary
  permissive raw-month substitution loses all four tested label refusals.
- The exact script delta is import, admitted-month round-trip, and writer
  report only. W09/W11/W13/W15/W18/W19 script bytes match the parent.
  The one-time script edit moves 28 Uganda Country and 22 W10 Wave
  hashes of 230 checked. No other sampled keys move. The separate
  parser-edit control selects W10 and the four existing shocks wave
  dependencies, Uganda shocks Country, and the existing dates digest.
