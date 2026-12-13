# Prior-art ledger — #1045 Uganda 2018-19 internal shock month

Inherits `STANDING.md`, `1045-calendar-inventory.org` and the private W13,
W15 and W19 internal-month ledgers. Search tier: Git and rg.
The W18 directory and Uganda scheme are identical at hosted
`1123ff278a988a77447e02d8a1921cec8a3b6e23` and accepted private W19
`c8ef8b711261938bb0f15430c912cad81552c733`.

## §1 Task

Characterize the W18 shock producer on cooked invented frames, then reuse
the wave-local internal month if stock behavior is demonstrably preserved.
Do not change which values or records the existing correction serves.

## §2 Machinery and §3 Definitions

- `Uganda/2018-19/_/shocks.py:12-30` uses case-sensitive
  `../Data/GSEC16.dta` and `../Data/GSEC1.dta`, gates on a nonmissing
  `s16q02y`, then executes the existing numeric frame-wide
  `df.replace(20018, 2018).loc[df['s16q02y'] != 1]` operation.
  The comment "fix erroneous year entries" and inventory Kind 4 shorthand
  describe the intent, not the narrower mechanics. The operation is not
  limited to the year column. Do not infer a native nonyear occurrence.
- The cover is restricted to eligible lowercase `hhid` keys before its
  own month/year are parsed. The producer decodes full cooked English
  `s16q02a` labels with `%B` before the inner join. It constructs
  disposable month anchors, subtracts periods and reads `.n` directly.
- `Uganda/_/CONTENTS.org` puts Gregorian partial-day rules in the
  separate `interview_date` table and notes the distinct W15 cover
  fallback. Neither is W18's shock data policy.

## §4 Invariants and §5 Reuse

Preserve admission and operation order, duplicate join behavior, signed onset,
the existing missing/refusal distinction, durations and the native output
schema. Keep numeric correction frame-wide exactly as in stock. Register only
the cooked W18 shock month after the old label gate, reuse the W19 exact
nullable round-trip, stamp its report, and leave both day-1 period anchors
alone. Do not add a public date or a derivation. Separate one-time producer
fingerprint movement from a parser-only edit.

## §6 Open boundary

Only generated rows and metadata hashes are admitted here. The underlying
native distribution, correction authority and native parity are not tested.

## Verification

- Exact stock passed all ten cooked Wave controls with numeric cover operands.
  The candidate passed all 48 focused checks, with two W15 checks deselected.
  W13, W15 and W19 producer bytes remain unchanged.
- In temporary source copies, narrowing the stock correction to the year
  changes only the invented Duration sentinel in the frame comparison.
  Permissive month parsing loses four expected label refusals. Ungated
  full-date parsing loses two matched blank-month refusals. No guarded
  source or cache payload opens occurred.
- The one-time W18 producer edit moves 28 Uganda Country and 22 W18
  Wave keys out of 230 checked. Other Uganda waves, the 28 global
  transform keys and three Malawi controls are unchanged. The parser-only
  mutation moves the four opted-in Uganda shock Wave keys, the Uganda
  shocks Country key and the existing date-class digest only in its scope.
