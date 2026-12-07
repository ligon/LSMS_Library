# Prior-art ledger — #1045 Uganda 2019-20 internal shock month

Inherits `STANDING.md`, `1045-calendar-inventory.org` and the W13/W15
internal-month ledgers. Search tier: Git and rg. Exact hosted base is
`1123ff278a988a77447e02d8a1921cec8a3b6e23`. The private prerequisite is
`5af99c2e6a07f03126ee193aeed0a7d8c56f10c5`. Its entire W19 directory and
country scheme match hosted development.

## §1 Scope

Characterize the cooked W19 shock and cover operands, then reuse the approved
private internal-month architecture if the strict producer behavior holds.
W18, actual survey inputs, released cover-date handling, and the clock ruling
are out of scope.

## §2 Machinery and §3 Definitions

- `Uganda/2019-20/_/shocks.py:10-26` reads only the literal `Data/HH/gsec16`
  and `Data/HH/gsec1` members. It gates on reported `s16q02y`, parses full
  cooked English month labels from `s16q02a` before its inner `hhid` merge,
  and extracts signed month differences. The own cover's `year` and `month`
  fields are character in the catalog; no numeric-only reader or day is needed.
- The public cover-date script instead reads `Data1/HH/gsec1.dta` and includes
  the day. The `CONTENTS.org:5970-5983` civil-date imputation is for that
  separate table. W15's agricultural cover fallback and guarded missing Onset
  likewise do not supersede W19's single-cover inner merge and direct `.n`
  access. See `CONTENTS.org:5460-5471` and the W15 private ledger.
- The v03 World Bank dictionary names the released month, year, duration and
  income field under these exact names. In particular, leave `s10q03a` as
  income. The occurrence and year marginals are not a joint eligibility proof.

## §4 Invariants and §5 Reuse

Keep the exact legacy admission, year, duration, cover filtering, join order,
error/omission boundary, existing output dtypes, and calculated Onset. If used,
the existing shared parser receives only the admitted month and the exact
country/wave/table/operand scope at that prejoin position. It must not take
either endpoint as a full date or alter internal day-1 period construction.
Reuse the existing explicit dependency registry and report footer.
Measure producer-edit hash movement separately from parser-only movement.
Do not add a public date, derivation key, or global shock calendar tag.

## §6 Open boundary

The comparison uses invented cooked values only. The occurrence membership,
actual source parity, and protected integration remain outside this author check.

## Verification

- The unchanged W19 producer passes all ten characterization cases. The
  candidate preserves all ten, with the internal audit tested only on the
  candidate. In an invented matched row, a blank shock month, cover month
  or cover year still raises at month subtraction. An unmatched blank
  shock month is omitted by the existing inner join.
- The focused candidate suite passes 38, with two cases deselected. A
  permissive month substitution loses all four required label refusals,
  and an ungated full-date substitution admits two matched blank-month
  rows that stock refuses. No survey/parquet payload reads were attempted.
- The once-only producer edit moves 28 Uganda country and 22 Uganda W19
  wave hashes out of 230 checked keys. Every other Uganda wave, all 28
  global transform keys, and three Malawi controls remain unchanged.
  The separate parser-edit test changes the three exact Uganda shocks
  wave consumers, the Uganda shocks Country key, and the existing global
  date digest, not the unrelated sampled keys.
