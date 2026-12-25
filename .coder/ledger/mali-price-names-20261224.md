# Mali market prices: food names (2026-12-24)

Task: `community_prices` serves three foods under another name than `food_acquired`
in the same wave. Search by ripgrep and git (GitNexus not used). Inherits STANDING.md.

| Existing | Use |
|---|---|
| `Mali/_/categorical_mapping.org`, `harmonize_food` (`Code` to `Preferred Label`) | extended: 2 rows added, 1 changed |
| `Mali/2018-19/_/mapping.py:community_prices_s05`, `Mali/_/mali.py:community_prices_finalize` | unchanged; both read that table |

A new alias column or code in the wave function was not needed. The two 2018-19
labels are spelled that way only on the market form. Details and the price check:
`Mali/_/CONTENTS.org`, section of 2026-12-24.

## Tea takes the later name (maintainer, 2026-12-24)

`Thé` in food and price, on top of `2cdb971dd`: 2 rows of the table changed, and `Thé` moved
below them so that `labels='Code'` keeps the later waves' label. Cold, private roots, before and
after: 14 calls (six tables, and spending, quantities and prices with their options) equal but for the
name, `attrs` and warnings included; keys unique; 0 of 427,228 kilogram factors move. Tea purchases
with a price in their cluster: 3,418 of 3,912, as before.
