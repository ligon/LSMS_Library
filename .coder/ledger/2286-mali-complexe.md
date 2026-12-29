# Prior-Art Ledger — Mali EAC-I Complexes (GH #2286, #1956)

Search tier used was ripgrep and git at `60ea6d443`. GitNexus and the shared
ledger skill were unavailable. Paths below are relative to the Mali country
directory unless qualified.

## §1 Task, restated

Distinguish the two named 2017-18 inputs and the single truncated 2014-15
category in the household part of `plot_inputs`. Use the two names as separate
2017-18 purchase price groups under #2451. Correct the historical use and
purchase counts. Leave every plot application and the #1482 anchors intact.

## §2 Existing machinery

| Symbol | Path at base | Behaviour | Tests and decision |
|---|---|---|---|
| `_S2D_TYPE`, `_s7b_type` | `2014-15/_/plot_inputs.py:219`, `2017-18/_/mapping.py:191` | Classify household answers before pooling | #2214, extend |
| `harmonize_input`, `_input_labels` | `_/categorical_mapping.org:632`, `_/mali.py:1744` | Map codes to preferred labels via `lsms_library/local_tools.py:3425` | #2214, extend the table |
| `_purchase_totals`, `_applied_somewhere` | Both wave scripts, 2014-15 lines 263–336 and 2017-18 lines 191–266 | Q08, ordered sums, unit agreement and admission | #905, #2214, #2299, #2482, reuse |
| `eaci_farm_gifts`, `plot_inputs_finalize` | `_/mali.py:1756,1816` | Keep independent Q05/Q07 answers and explicit missing responses | #2391, #2482, reuse |
| `_Q7D26`, `_s7b_slot`, `_s7b_anchors` | `2017-18/_/mapping.py:145,219,252` | Four application slots and separate tonne comparison | #1482, reuse |
| `_mineral_purchases`, `derive_sac_purchases`, `derive_sac_uses` | Same file, lines 557, 573, 614 | Site Q, price and cluster tests, parcel checks and original operands | #2451, extend only the purchase product set |
| `nitrogen_kg` | `lsms_library/transformations.py:9565` | Applied mass | #2451, reuse |

## §3 Definitions & conventions in force

Inherit `STANDING.md` §§3–4, `CLAUDE.md` (Categorical mappings, Derived
Values), `lsms_library/data_info.yml:277,4155` and `_/data_scheme.yml:414`.
See `_/CONTENTS.org` on #1482, #2214, #2299, #2391, #2482 and #2451,
`sweep-agw-ehcvm-malawi-20261221.md` at line 1109, and the #2391 and #2451
Mali ledgers. The 2014-15 agricultural form pp. 10 and 12 separates plot
applications from the household roster. Q02 records use and Q08 purchase.

## §4 Invariants & assumptions

- The two 2014-15 answers share one released title. Neither order nor the
  respondent distinguishes them. In 2017-18 only complete titles qualify.
- No Complexe plot slot exists. A gift can keep a purchase No. Preserve
  line-level decoding, recorded zeros, all bills and the #905 reducers.
- Keep the #1482 reconciliation, area and dose rules. Both product mappings
  must agree for a #2451 use. Preserve the four plot slots, their quantities,
  nitrogen and derivation keys. Leave the digest-gated Makefile alone.
- The country table is a build input (`lsms_library/country.py:2530–2536`).
  Expect a Mali cache rebuild.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| Household labels | Extend the two existing projections and Mali's table | Option C preserves the detail available in each wave. |
| Purchase and gift evidence | Reuse both reducers and the gift helper | The grouping key alone changes. |
| Sack units | Reuse #2451 with distinct mineral price groups | The named products have their own kilogram and sack evidence. |
| Plot records | Reuse #1482 and #2451 as written | No evidence assigns a household product to a parcel. |

## §6 Open questions for the human

The maintainer approved option C and separate purchase price groups. No grade
or allocation is proposed. Check the released titles and aggregate comparisons
with the private reader.

---
### Phase 3 — verification

- `_S2D_TYPE`, `_s7b_type`, `harmonize_input` — OK (anchored on §§2, 4).
  The country table resolves three unique labels. Synthetic runs of both
  scripts separate farm purchases and gifts and leave the plots alone.
- `_mineral_purchases` — OK (anchored on §§4–5). Six purchase price
  groups feed the existing cluster and line checks. A synthetic farm
  buying three products supplies three price observations.
- `_s7b_slot` documentation and #1956 evidence — OK (anchored on §§3–4).
  The corrected description distinguishes Q02 use from Q08 purchases.
  The comparison itself, `_s7b_anchors`, both #905 reducers and both
  #2451 decision functions match the pinned code.
- Mali regression tests — OK (anchored on §§2–5). The source-free
  selection passed 447 checks. Country-specific release assertions use
  the approved private measurements. Cold source replay needs the
  authorized reader.

## Price evidence after the product split

The maintainer retained the #2395 buyer exclusion and accuracy rule after
seeing the effect on estimates. I replayed both classifications on the same
source purchases and compared all positive uses by key. Only `Other inorganic`
changed, by −1,007,904.67 CFA on 69 uses in 2014–15 and −8,740,379.66 on
280 uses in 2017–18. Neither wave gains or loses a priced use. Payments
agree for every farm. The original price estimates implicitly pooled
household Complexe purchases with a plot answer that names no grade.

The tests replay `_ladder` without the target buyer. It prices 41 and 60
of the remaining 41 and 62 household purchases. The median absolute
log errors of 0.095 and 0.059 pass the same threshold in each round.
Restoring only the 2017–18 reported sack units gives 849,456,457.51 CFA
on 27,423 valued uses. With the inferred units, the figure is
848,816,007.51 on 27,415. Both have 7,384 payment entries and the same
294,277,530 CFA paid. Each product's total remains fixed within the farm.
The `crop_expenditures` calculation runs after the table is read. No
change to its shared estimator or conversion order is needed.
