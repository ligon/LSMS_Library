# Prior-Art Ledger — #2482 Mali 2014–15 food

Search used ripgrep and git at `cfea9c0ae`. GitNexus was unavailable.
This task inherits `STANDING.md` §0. Paths below are relative to
`lsms_library` and country paths to `countries/Mali`.

## §1 Task, restated

Apply the 2026-12-24 Mali ruling to EACI section 13 in both passages.
Decode exact missing codes before pooling. Keep evidence of an acquisition
when only codes were recorded, without losing a real contribution on the
same item. Distinguish source lines, pooled rows and bill-only payments.

## §2 Existing machinery

| Code | Role | Checks to reuse |
|---|---|---|
| `_/missing_codes.yml` and `missing_codes.decode` | Exact, file-specific tier B decisions and read reports | #1983 decode, replay and live checks |
| `2014-15/_/data_info.yml` and `2014-15/_/mapping.py:food_acquired` | Three source streams and unit labels in each passage | #1594, #1983 |
| `missing_codes.separate_amount` | Puts an unmeasured bill on Value before combining visits | #1983 price and metrology checks |
| `country._normalize_dataframe_index` and `Country._finalize_result` | Add measured contributions with min_count=1, union provenance, remove rows with no non-index fields | #871 and food quantity tests |
| `_/derivations.yml` and `derivations.call_inputs` | Document a row operation and recover its native inputs | #1994 and registry checks |

## §3 Definitions and conventions in force

See `STANDING.md` §3, `data_info.yml` food tables, `_/data_scheme.yml`
food_acquired and `_/CONTENTS.org` entries #380, #851, #1494, #1594,
#1983 and #2020. Missing code precision follows `docs/guide/missing-codes.md`.
The 24 December decision covers a quantity or payment separately and keeps
the line. It supersedes the earlier exclusion of code-only contributions.

## §4 Invariants and assumptions

See `STANDING.md` §4 and `AGENTS.md` on missing codes, derived values
and grain. Keep both seven-day asks, EACI14 household keys and the existing
unit mapping. Do not turn a genuinely empty source into a row. Preserve
recorded zero payments and other real answers. A bill without a quantity
must never buy the other passage's measured quantity. Keep the original
data available through native reads. No changes to farm tables or EHCVM.

## §5 Reuse decision

Extend the existing tier B decisions and wave melt. Keep the existing
sum, bill separation and price logic. Audit the coded cells against their
native rows before choosing how to carry a decoded-only row through
the finalizer. Reuse the derivation registry if a mark is needed.

## §6 Open questions for the human

None on this food scope. The census and the older wave count refer to
different grains. Reconcile them before finalizing the implementation.
