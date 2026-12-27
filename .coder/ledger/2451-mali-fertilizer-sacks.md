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

## Phase 3 verification

- `_s7b_type`, `_mineral_purchases`, `derive_sac_purchases` — OK (§§2–4).
  One purchase classification. The Q7B card also contains Sachet. A prefix
  match for Sac would admit it, so only the exact price units qualify.
  Site Q removes one of 2,903 sack pairs before the cluster check.
- `derive_sac_uses`, `_apply_sac_code_rules` — OK (§§2–4). The #1482 area
  and dose reference, 594.588 kg/ha, applies to the positive original Sac
  entries in scope. The 22 reunited and 48 withheld tonne answers survive.
  The two product mappings agree on 164 inferred parcels. Eight apparent
  matches by the purchase labels alone are in the 139 withheld units.
- `_tonne_served_index`, `_attach_parcel_operands`, `inputs_sac_purchase`,
  `inputs_sac_use`, `inputs_sac_withheld` and their registry entries — OK
  (§§2, 3, 5). The raw keys match the served rows. All 109 Q7B purchase
  lines join to 90 farm keys. Both parcel branches expose the original
  Q7D answers, parcel area inputs and linked Q7B components.
- `PAYMENT_CLASSES`, `_unit_doubtful` — OK (§§4–5). The two expenditure
  views keep 294,277,530 CFA in payments. The 18 doubtful manure and other
  organic uses remain unpriced. All 30,690 unrelated household rows and
  8,591 unrelated purchase rows agree column by column. The revised unit
  keys split 14 rows and combine six. Every household and product retains
  the same quantities, number of payments and cash total.
- The guide comparison uses the four original household splits from
  `bench/research/crop_expenditures/hidden.py` (§5). Of 5,053 complete
  purchases, 98.35% were priced across splits, with a median error factor
  of 1.029. The inferred units themselves still require the judgement in §4.

## Follow-up on harvest and seed units, 27 December 2026

Matched Q11C to Q7F by farm, field, parcel and crop on all 244 lines in
the eight clusters. For kg/ha compare single crops occupying the whole
GPS-measured parcel. Use medians from at least ten farms outside the eight
clusters, matching crop and harvest state or crop and local/improved seed.

- Of 100 harvests in sacks, one was unfinished and one lacked enough
  peers. On 98 comparable lines the median ratio to peer kg/ha is 0.97
  using reported factors and 0.01 reading counts as kg. One exceeds ten
  times the median and its count equals Q11C.16 quantity times the reported
  kg equivalent. Both visits say sack with the same factor. A forecast
  cannot establish the harvest. The #1755 price check covered 59 factors
  and flagged none. Separately, three of these clusters account for 100 of
  the 101 cart entries with quantity and factor both 100 (#1753).
- Q11C.11 offers only grams and kilograms. Of 35 positive payments, 34
  have comparable plot rates. The gram line has under 1% of the median
  kg/ha and over 100 times the median payment per kg used. These measures
  share the same quantity. Q11C.13 supplies no purchased quantity (#2214).
  No harvest, seed or fertilizer decision changes.
