# Uganda nonfood: the 365-day section (2026-12-24)

- Followed: Ethiopia, Nigeria and Togo serve sections with different windows in one table, told
  apart by the `RecallWindow` column, never annualised.  `12 months` is their spelling.
- Reused: the 30-day reader, now `_nonfood_section`, called once per section; `derive_not_itemised`
  for the education total (code 606), as for the health total.
- New: `nonfood_items_365.org`, because the two sections use the same numbers for different items.
  Rounds with their own numbering are recoded in their wave scripts.
- Not done: Part E (non-consumption spending); `lorenz_curve(value='nonfood_expenditures')` adds up
  all windows, as it already did for Ethiopia, Nigeria and Togo.
- After review: an education total that the education module contradicts leaves no remainder
  (`total_contradicted`, 86 households; `education-total-contradicted` returns them).

## One purchased item above its member sum

- The 365-day education section and the 30-day health section share the existing item
  reader. Use its household costs and the education and illness lines already used for
  totals. Keep the windows, item numbers, price basis and gift / stock columns intact.
- Reuse the derivation registry and return the member reports through
  `derivation_inputs` for two new `*-item-from-members` keys. See `STANDING.md`
  and `Uganda/_/CONTENTS.org`, “The 365-day section”.
- In 78 household-rounds one purchase alone explains the excess over the positive
  reported total. The member item sum is positive in each. Complete member totals
  agree with the household total in 77. In the other the difference is UGX 500.
  This is an item check. It does not require the two reported totals to match.
- Keep a separate decision for the 11 further purchases where
  members supply no positive amount. Nine education cases have blanks for that
  item, two health cases have explicit zeros. The 22 cases involving stock or gifts
  remain as recorded.
- Check the four raw pairs and the public table before and after, including
  untouched waves, return keys, input lines and cache invalidation.

## Two health purchases with recorded zeros

- The 2019-20 illness module has explicit zeros for the disputed items on all
  three eligible lines. The other purchases sum to the recorded totals.
  On 2026-12-26 the maintainer confirmed excluding these two lines (UGX 27,000).
- A missing answer cannot justify an omission by itself. Sum the original item
  cells with `min_count=1`, and keep those zeros in the replay of the inputs.

## Nine education purchases with blank member items

- On 2026-12-26 the maintainer chose to omit all nine as a documented inference.
  Keeping the purchases would give UGX 8,854,000 against 7,683,000 in household
  totals. No individual Q15 item has a recorded zero in either file despite the
  printed instruction. See the country note for the attendance gate and totals.
- Require all current students to have positive itemised spending accounting for
  their full totals, no separate lump sum, and all other members to have skipped
  Q15. Apply the purchase-only and single-discrepancy checks above. An absent
  module, uncertain gate, incomplete accounting or unrelated item blank is
  insufficient. Preserve the reported blanks in the registered inputs.

## Replay of the routing questions

- For the omitted purchases show all member lines with the questions that
  determine eligibility. This includes 30 skips of 55 education lines and six
  skips of nine health lines. Positive replacements retain the existing selection
  of members with spending. Only the audit inputs change in this step.
