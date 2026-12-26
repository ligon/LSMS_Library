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

Extend the existing tier B decisions and keep the sum, bill separation
and pricing paths. The wave hook sees only the decoded values. Read
the twelve relevant original columns of each listed source to recover
which separate streams carry codes. Reapply the same decoder to obtain
its mask. Match passage, household and the source food label before
pooling aliases. Require a unique match for every marked line. This
costs two projected reads on a cold build. Warm reads use the cache.

Keep a Derivation key for a coded contribution which the ordinary
positive-answer or zero-bill rule would have missed. The finalizer
retains this key when both amounts are empty and unions it when another
contribution carries a measurement. The input reader exposes the
original units, amounts and item code before label mapping. It also returns
the served item and unit on its index, so the original contributions
join to the pooled rows by name.
No new numeric substitute is used. No identifiers are stored in the decisions.

## §6 Open questions for the human

None for these food lines. The ruling distinguishes a coded answer
from an absence of evidence. The ordinary seven-day passage treatment
and the two-passage exposure stay in force.

## §7 Checks against development

There are 479,304 native rows in each file. Passage, household and the
original item code uniquely identify them. All 1,240 source streams
with a coded quantity or bill are on affirmative food answers. The
number of decoded cells rises from 1,238 to 1,254. Each of the sixteen
added codes is the exact single-precision representation of 999.9.
See the dated country entry for their overlap with 157 previously
dropped lines and the 143 with no previous household, food and source
row. A synthetic test checks each representation, both passages, real
neighbours and independent contributions on the same item.

Native quantities lose twelve observations. Four sums retain their
real amounts, a total of 17 in their respective source units. Nine
unit values drop and four change. After conversion, the kilogram
subtotal falls by 5,028.84 kg against cfea9c0ae, which already has
the tea exclusion. Conversion uses pooled factors. The 2014-15
kilogram output loses ten keys and 7,890 retained quantities change.
At median prices one unmeasured XOF 99,990 estimate disappears and
seven retained estimates rise by XOF 706.67 in total. Every purchase
agrees by key. The original digest, item counts and coverage of the 21
zero bills still pass after distinguishing the additional one from
the raw answers.

A fresh reconstruction from both native files matched all 122,323
served quantities, payments and missing positions. Keep the live
subset check on its own cache. A parallel full build can otherwise
add the EHCVM-only kilograms column between two reads of EACI.

## §8 Purchase-gap evidence (#2147)

The full suite found a missing donor classification. All 159 wave
contributions marked for a coded answer lack both a quantity and a
payment. Eight of the 150 marked pooled keys also have a measured
contribution. Only one contains both a positive purchase quantity
and a payment. These are the household's own observations. Classify
the key as `own-evidence` per R7. The ordinary eligibility conditions
still exclude a missing-only line.

A before/after run on 122,323 rows gave identical values under
`purchase_gap_median` and the same 99,126 eligible donors. The count
of unclassified donors fell from one to zero. The #876 test now
expects precisely the EAC-I mark in 2014–15, checks its count and
still rejects all keys in Burkina Faso 2014.
