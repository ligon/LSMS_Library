# Prior-art ledger — Mali fertilizer sacks, GH #2451

Search tier used was ripgrep and git at 5d46293a5. GitNexus was unavailable.

## §1 Task, restated

In Mali 2017–18 EAC-I plot_inputs infer kilograms for 90 Q7B purchase units
and 164 Q7D plot use units. Mark the other 139 plot units in scope Unknown.
Preserve reported quantities, cash, earlier corrections, unrelated prices and
raw inputs for every registered inference.

## §2 Existing machinery

| Symbol | Location at base | Tests and reuse |
| --- | --- | --- |
| _s7b_type, _purchase_totals | 2017-18/_/plot_inputs.py:183,217 | Reuse the #2214 classification, preserve #905 summation. |
| _s7b_slot, _q7d26_records | 2017-18/_/mapping.py:108,124 | Reuse the independent #1482 classification and Q7D.26 unit card. |
| _parcel_area, _with_area, _kg_dose_reference | Same file lines 213–254 | Reuse #1482 GPS / estimate fallback and 99th percentile. |
| _tonne_served_index, _tonne_raw | Same file lines 275,338 | Reuse the finalized labels, #1494 keys, parcel identity and checked raw reads. |
| _apply_tonne_code_rules, inputs_tonne_code_reunited | Same file lines 291,361 | Reuse the one-answer check and the #1482 input retrieval pattern. |
| implausible_purchases | quantity_audit.py:1165 | Reuse Site Q on the original purchase units and quantities for eligibility. |
| PAYMENT_CLASSES, _evidence, _unit_doubtful, _far_from_country | crop_expenditures.py:149,504,600,489 | Extend the #2395 classifications and retain original-unit warning evidence after holdout. |

## §3 Definitions and conventions in force

Inherit STANDING.md §§3–4, AGENTS.md Derived Values, docs/guide/derivations.md,
SkunkWorks/derived_values.org §What the corpus already does, data_info.yml
plot_inputs and Mali/_/CONTENTS.org #1482, #2214, #2299 and #2395. Q7B
uses a household input roster. Q7D.26 has four distinct parcel slots.
Complexe fertilizers appear under Other inorganic for purchases and NPK
for the independent #1482 comparison. A plot inference needs both to agree.

## §4 Invariants and assumptions

The printed cards and manual pp.22–23 and 27 distinguish kg and Sac. The
maintainer chose a marked inference on 27 December 2026, based on eight
clusters with at least three eligible mineral sack purchases, all below one
tenth of the per-input sack median. Each line and the household pair must
price within half to twice the kg median. Preserve the other two purchases.
Only original positive Sac plots are in scope. Require a supported purchase
of the same product under both mappings, aggregate Sac amount at least 25,
no other positive use unit except kg, and a plausible dose as kg using the
existing reference. Every tested cutoff from 15 through 50 selected the
same pairs. Leave unrelated purchases, seeds, harvest, organic inputs, gifts,
and the earlier 22 reunited and 48 withheld tonne answers unchanged.

## §5 Reuse decision

New registered purchase, plot and withheld-unit branches are needed. #1482
covers tonne entries only. Expose the raw variables and diagnostics at input
grain. Use the existing suspect class to keep inferred purchases out of
neighbours' prices. Preserve the Sac evidence in the unit warning alone,
because removing these observations instead released 15 organic valuations
worth 37,551,500 CFA. Preserve the holdout exclusion and prior total checks.
Mali's 2017–18 plot_inputs script and #2214 tests also serve #2391. Keep
the gift and sack changes in disjoint sections.

## §6 Open questions

None for this change. The remaining 53 low-price pairs and an isolated DAP
case outside this cluster pattern remain unresolved. No speculative mapping
for those cases.
