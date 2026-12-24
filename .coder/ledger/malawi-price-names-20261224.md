# Malawi market prices: the soft drink (2026-12-24)

Module CK item 31 is "Coca-Cola, Fanta (bottle)" on the form. `community_prices` served it as
`Soft Drink (Bottle)`, while the household food is `Soft Drinks (Coca-Cola, Fanta, Sprite, Etc.)`.
It now has the household name: one row of `harmonize_price_item` in
`Malawi/_/categorical_mapping.org`. No code changes. Search by ripgrep and git.

Same good: in the same cluster the bottle's price is the household's price per bottle or
piece (median ratio 1.00 in each wave; 106, 60 and 99 clusters; 87 to 95% within 1.5 times).

The units still differ: the market has `Bottle`, households `Bottles` (2010-11), `Piece`,
`Bottle (Small)` (2019-20), or a volume. So the price joins on cluster and food, not on unit.

To correct in `Malawi/_/CONTENTS.org` after the open Malawi pull requests (#2409, #2416,
#2419, #2421) are in: the sections of issue 827 say that Soft Drink does not join on the name
(only the beans are left).
