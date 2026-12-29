# Niger 2011-12 and 2014-15: food and price names (2026-12-24)

Task: nine foods have different names in `food_acquired` and `community_prices`.
Search by ripgrep and git (GitNexus not used). Inherits STANDING.md and `1997-niger-ecvma-food.md`.

| Existing | Use |
|---|---|
| `ecvma_food` in `Niger/_/categorical_mapping.org`, read by `niger.food_acquired` | six names changed |
| `niger._CS07_VARIETY_J` (issue 1090, rice) | six variety codes added |
| `Niger/_/no_kg_factor.yml` | item name follows |

`harmonize_food` is not changed: 2018-19 prices and the crop tables read it too.

Rows in `food_acquired` (2011-12 / 2014-15 / 2018-19 / 2021-22) under the name now served:

| Name | Food rows | Price rows | Crop rows | Purchases that gain a price (2011-12 / 2014-15) |
|---|---|---|---|---|
| Maïs en grain | 3,349 / 3,342 / 1,870 / 2,291 | 1,980 / 902 / 2,221 / 0 | 69 / 41 / 48 / 20 | 2,257 / 2,296 |
| Thé | 2,711 / 2,372 / 2,143 / 2,508 | 931 / 294 / 2,236 / 0 | 0 | 1,842 / 1,224 |
| Cube alimentaire (Maggi, Jumbo, ) | 6,967 / 6,177 / 5,295 / 5,999 | 781 / 263 / 3,392 / 0 | 0 | 5,818 / 3,545 |
| Soumbala (moutarde africaine) | 5,518 / 4,700 / 3,814 / 4,656 | 1,082 / 421 / 2,568 / 0 | 0 | 3,947 / 2,679 |
| Farines de manioc | 3,205 / 2,048 / 48 / 0 | 1,013 / 386 / 0 / 0 | 0 | 2,500 / 1,454 |
| Lait caillé, yaourt | 3,423 / 2,941 / 2,950 / 3,000 | 131 / 117 / 1,490 / 0 | 0 | 544 / 594 |
| Piment | 5,869 / 5,216 / 0 / 0 | 933 / 365 / 0 / 0 | 0 | 4,022 / 2,856 |
| Huile de palme | 5,626 / 5,305 / 0 / 0 | 684 / 289 / 0 / 0 | 0 | 4,403 / 3,344 |
| Pain | 2,496 / 1,905 / 0 / 0 | 680 / 280 / 0 / 0 | 0 | 2,062 / 1,101 |

The gains sum to 46,488.

Labels: Niger has no `Aggregate` column for foods, so `labels='Aggregate'` is refused before and
after. With `labels='Original'`, food rows passing through unmapped fall from 125,267 to 78,514
(the six new names are in the table); price rows passing through rise from 0 to 1,933 (palm oil and bread).
Niger has no `nutrition` table. The price check, the cautions and the counts are in
`Niger/_/CONTENTS.org`, section of 2026-12-24.
