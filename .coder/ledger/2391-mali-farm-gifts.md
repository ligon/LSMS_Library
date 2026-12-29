# Prior-art ledger — Mali farm input gifts, GH #2391

Search tier used was ripgrep and git at 5d46293a5. GitNexus was unavailable.

## §1 Task, restated

Serve the gift answer, quantity and unit on the Farm-level rows of Mali's EAC-I
plot_inputs in 2014–15 and 2017–18. Include reported gift value separately in
2014–15, with the usual currency conversion. Keep cash purchases unchanged.

## §2 Existing machinery

| Symbol | Location at base | Tests and decision |
| --- | --- | --- |
| Received_as_gift, Quantity_received_as_gift, Unit_received_as_gift | Mali/_/data_scheme.yml:510, Mali/_/s16b_header_adapter.py | Reuse the optional columns from #1483. EHCVM preserves one input per row. EAC-I pools several. |
| eaci14_i, eaci17_i, _input_labels, _unit_labels | Mali/_/mali.py, especially lines 377 and 1744 | Reuse the #1494 household key and #2299 card spellings. |
| _S2D_TYPE, _s7b_type, _purchase_totals | Both EAC-I wave plot_inputs.py scripts, household purchase sections | Keep #905 and #2214 reductions. Add two types for gifts alone. |
| _read, collect_masks | Mali/2014-15/_/plot_inputs.py:81 | Reuse #2482 distinction between blanks and explicit missing codes. |
| plot_inputs_finalize | Mali/_/mali.py:1752 | Reuse the row admission marker and duplicate collapse. Test existing purchase behavior separately. |
| _monetary_columns, _all_monetary_columns | currency.py:192,240 | Reuse the shared monetary metadata path. GiftValue in food_acquired and Acquisition_value for seed purchases answer different questions. |
| _flat | crop_expenditures.py:278 | Its payment is Value_purchased. Test that gift additions change neither expenditure view. |

## §3 Definitions and conventions in force

Inherit STANDING.md §§3–4, AGENTS.md, data_info.yml plot_inputs and Mali/_/CONTENTS.org
entries for #2214, #2299 and #2482. Q05 is receipt, Q07 is the gift and Q08–09
are purchases. The 2014–15 agricultural form p.12 and manual p.58 ask for
quantity, unit and total value. The 2017–18 form p.14 and release have 07a/b.
The manual p.23 also mentions value, which the form and release omit.

## §4 Invariants and assumptions

Only a farm key can carry these fields. True takes precedence across pooled
answers, then explicit Manquant, then Non. Do not infer a gate from an amount.
Keep a known unit even when quantity is blank. A missing unit on a quantity
or a unit conflict leaves the unit unknown. Apply 2014–15 codes per source
line via missing_codes.yml before summing recorded numbers. Retain zeros.

The purchase scripts omit the 2014–15 phytosanitary roster. Three printed types
have the same truncated released text. Retain this text and the separate Other
phytosanitary label for gifts. Do not project their purchases selectively.
13 fertilizer and 62 phytosanitary gift pairs in 2014–15 and 25 pairs in
2017–18 need new rows. Preserve all original 3,267 and 11,447 farm keys.

## §5 Reuse decision

Extend the EAC-I farm projection and its explicit retention marker. Add one
country helper for the two gift rosters because neither the EHCVM single-input
projection nor the purchase reducer handles unit-only gifts or Manquant beside
Non. Declare the new optional Value_received_as_gift in the country and shared
schemas. Reuse the existing currency machinery without changing its defaults.

## §6 Open questions

None for this change. The maintainer approved the separate monetary field,
currency support, coarse label and missing farm rows on 27 December 2026.
The remaining phytosanitary purchase roster is a separate question.

## Phase 3 verification

- eaci_farm_gifts and plot_inputs_finalize agree with §§2–5. Each gift comes
  from the household roster. Explicit missing codes, zeros, mixed units and
  the seven 2017–18 unit-only answers survive independent line checks.
- The new value field and monetary flags agree with §§2 and 4. Both public
  paths convert all 172 reported pair values. No gift value is supplied in
  the three other rounds.
- The original purchase universe and expanded admission agree with §4. The
  release yields 75 and 25 extra farm rows. Removing the 100 rows and gift
  columns reproduced both expenditure views exactly over the two rounds,
  including 43,578 household rows and 14,109 purchase rows. Seed and nitrogen
  totals and per-plot results were unchanged.
- No contradictions or duplicate machinery found. The per-unit agreement
  rule follows #2299. The general reduce_to_agreed hook would instead issue
  a grain warning and raise under strict mode on the known conflict.
