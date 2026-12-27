# Prior-Art Ledger — GH #2338, Ethiopia's past uses of a crop

**Search tier used** — ripgrep and git history. GitNexus unavailable (AGENTS.md fallback).

## §1 Task, restated

Add a separate comparison of 2013–14 and 2015–16 section 11 amounts
that refer to the past with the section 9 harvest. Both inputs are
served tables, as for GH #2298. The result is a subtotal per household
and crop. Preserve the ordinary gross-output check and valuation.

## §2 Existing machinery

| Symbol | File in lsms_library at development 5d46293a5 | Use and tests |
|---|---|---|
| household_crop_check, _checked | ethiopia_gross_output.py:395,503 | Keep the later-wave report and its ordinary exclusions. Reuse the comparison, unit, reason and line checks. tests/test_gh2298_ethiopia_gross_output.py. |
| _section9 | ethiopia_gross_output.py:174 | Reuse the reader, full repeat rule, per-wave crop map and household ID walk. W2/W3 record two reasons and use earlier field names. |
| _flat, _check_valued_alike | ethiopia_gross_output.py:237,254 | Reuse country selection and valuation provenance. Cross-country test inventory in tests/test_pooled_country_transforms.py. |
| _donor_flags, _harvest_kilograms, _name_stated | ethiopia_gross_output.py:297–363 | Preserve the price donors for the relevant waves. GH #2298's two waves have no section 12 sales. |
| _extra_sale_donors, value_disposition, _judge_sale_prices | crop_valuation.py:956,1067,881 | Use the existing section 12 sales once, with the same screens. Share the price-screen arithmetic. tests/test_crop_sale_price_screen.py and tests/test_gh2015_crop_valuation.py. |
| _stated_kilograms | crop_valuation.py:609 | Retain existing shipped, stated and price-implied weight rules for harvests. Keep survey kilograms where the use has them. |
| _value_classes, _comparison | ethiopia_gross_output.py:607,626 | Reuse part and comparison counts over the subtotal. |
| is_share and use_timing | crop_disposition_uses.py and countries/Ethiopia/_/ethiopia_crop_disposition.py:206–232 | Identify the four realised amounts. tests/test_gh2125_ethiopia_shares.py. |

## §3 Definitions & conventions in force

- STANDING.md §3, lsms_library/data_info.yml:2454,3265 and
  Ethiopia/_/CONTENTS.org “Gross output” and “the shares, section 12
  and the timing of a use”. The latter states “Seed, sale, loss and
  stock are asked as done in every wave”.
- .coder/ledger/sweep-ethiopia-gross-output-20261223.md §§1,3–5.
  Keep “not known unfinished”, and exclude known unfinished household-crops.
  W2/W3 each record a first and a second reason.
- Use only section 11 Q3, Q14, Q15 and Q19 amounts, with realised
  timing. Keep mixed uses and all shares out. Section 12 concerns another
  window and sometimes overlaps the same holder-crop.

## §4 Invariants & assumptions

- STANDING.md §4. The ordinary check still reports both waves as
  “not checked” with planned_uses. No new table or cache input.
- A percentage alone, unknown quantity, disputed gate or zero beside a
  positive recorded weight cannot establish a zero amount.
- Crop condition and incomplete field quantities retain the GH #2298
  safeguards. The field team's independent kilogram estimate and the
  optional auxiliary code do not supply harvest weights.
- Price screening uses the whole frame. Section 12 sales can donate to
  the existing valuation only through the designated production rows.
  Copies in disposition must never vote again.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| Past subtotal | New public report, reusing the GH #2298 comparison | The partial list of uses cannot support the ordinary check. |
| Weight sources | Extend the separate report for survey_kg | W2 records kilograms alongside native amounts in section 11. |
| Price screen | Share a private helper with valuation | Avoid two implementations of the same eligibility and local price checks. |
| Field status and condition | Extend _section9 | Preserve both Q10 reasons and the existing description of fields and conditions. |

## §6 Open questions for the human

None. The 2026-12-27 decision authorizes a separate past-only comparison.
Its differences are descriptive. A smaller subtotal may reflect any omitted use.

### Phase 3 — verification

Pending source replay and regression checks.
