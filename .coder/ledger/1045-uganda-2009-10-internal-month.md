# Prior-art ledger — #1045 Uganda 2009-10 prefix month

Inherits `STANDING.md`, `1045-calendar-inventory.org`, the sealed early
shock routing, and private W10 `cc7720c1c9958cbc762d35fcf093f4828c6d3acc`.
Git and rg confirm the entire W09 directory and Uganda scheme match
hosted `1123ff278a988a77447e02d8a1921cec8a3b6e23`.

## Scope and machinery

- `Uganda/2009-10/_/shocks.py:12-27` reads uppercase
  `../Data/GSEC16.dta` and `../Data/GSEC1.dta`. It filters nonmissing
  `h16q02a`, takes the first three characters and parses them with
  `%b`. A full label, suffix annotation or spelling that shares an
  admitted prefix can pass. This is not the W10/W11 full `%B` gate.
- The uppercase `HHID` cover restriction uses W09's own `h1bq2c` year
  and `h1bq2b` month. The cover's `h1bq2a` day and public chosen
  interview-date derivations do not enter this producer. It removes
  missing assembled cover dates before its inner merge and does not
  collapse duplicates.
- `shock_yr` at lines 29-55 derives Year; a reported shock year is not
  an input. The code comment "suppose onset must >= duration" is not an
  invariant. Follow the measured stock code, not a new scientific rule.
  The relevant Uganda LOGBOOK, TODO, and WAITING entries and the separate
  public Gregorian cover method do not grant a new shock policy.

## Plan and boundary

Pin stock prefix admission and failure timing, numeric output types,
duration branches, signed Onset and cover handling before editing.
If preserved, register only W09 `h16q02a` and audit the admitted
numeric month. Require exact nullable equality, then restore the old
month dtype before inference. Do not change either assembled endpoint,
Year, Duration, covariate labels, output schema, or any sibling producer.
Use the established wave-local dependency and existing footer/replay.
Generated frames and metadata only. No native claim or protected run.

## Verification

- Stock characterization `1f5027463685c99f18977b50035dd2eea394d72d`
  passes all nine source-free tests. The exact typed output passes on
  the candidate too, including signed offsets under >12 and exactly
  12 duration, missing duration, duplicate covers, and unmatched and
  missing-cover exclusions.
- Annotated and alternate strings with an admitted prefix are not
  rejected. Leading space, short/unknown prefix and numeric text still
  refuse before the merge. An invented empty string or numeric value
  in a mixed cooked column can reach missing month and the stock
  matched-period refusal.
- The candidate passes 69 focused cases with two deselected. On
  temporary copies, a full-label gate loses one accepted annotation
  case, and ungated shared raw-month parsing loses four strict
  refusals. The added writer-argument and in-memory replay check
  sees only W09's admitted month. No guarded payload opens occurred.
- The one-time W09 producer edit moves 28 Uganda Country and 23 W09
  Wave keys of 230 checked. Other sampled keys are unchanged.
  The parser-only mutation selects the six exact shock Wave
  dependencies, Uganda shocks Country, and the existing dates
  digest. Other shock producer bytes and the parser body are untouched.
