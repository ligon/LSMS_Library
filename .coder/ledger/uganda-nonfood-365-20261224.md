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
- Evidence: Uganda/_/CONTENTS.org, "The 365-day section".
