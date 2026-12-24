# GH #2325: an opt-in Nigeria food grouping by form

**Search tier used:** ripgrep + git. No GitNexus index here.

## §1 Task
AgWelfare asks for a `labels=` option that keeps fish by preservation and okra by
form for demand estimation. Preferred labels, the Aggregate column, defaults and
monetary totals must not change.

## §2, §5 Existing machinery and reuse
`Country._relabel_j` resolves `labels='X'` to an `X Label` column of
`harmonize_food`. One new column is enough; no library code changes. The column
was inserted with `lsms_library/util/orgtbl.py`.

## §3-§4 Conventions and invariants
- Bucket design: food-acquired skill, "Designing the Aggregate Label".
- One Preferred Label must have one target (GH #787, R16).
- Quarter codebooks are read by column name `YYYYQn`; every other cell of the
  table was checked equal after the insertion.
- A label never gets a form more specific than the one reported.

## §6 Choices for the maintainer
1. The name `Demand Label`. Others: `Aggregate (by form)`, `CFE Label`.
2. Pepper: `Pepper` and `Fresh Pepper` together under
   `Pepper (fresh or unspecified)`; or apart; or both `Fresh Pepper`, as
   Aggregate has them (ruling of 2026-11-12).
3. Gari stays pooled.

## §7 Evidence
The issue's screen is in Nigeria's `CONTENTS.org`, "Demand Label". It was run
with the CFE files of `fb9bd84c`, whose checksums match the recorded ones.

Base da7d36234 against 5bda46f13, cold, private data roots:
- 16 default and Aggregate frames are equal; warm equals cold for all 24.
- All 24 Nigeria tables compared are equal by default, `plot_inputs` included.
- `labels='Demand'`: 121 food labels become 110 groups. Expenditure per
  household-visit is equal in every grouping, 338,542,919.67 naira in all.
- CFE keeps 44 goods in the all-market fit, against 40 with Aggregate and 44 with
  Preferred labels.
- Hashes: 25 of 577 country tables and 250 of 2,420 wave tables, all Nigeria; no
  build-transform or framework-import fingerprint.

## Every Preferred Label and its Demand group
182 labels, 170 groups. The first 47 rows share a group or change name; the other
135 are their own group.

Since #2360 and #2367: 186 labels, 173 groups. `Fish--fried` (Aggregate `Fish`) is kept by
form, `Soya milk` and `Palm nuts` are their own groups, and `Cowpeas (brown or white)` is in
`Cowpea`, as in the Aggregate. Only the price lists have them.

Since #2374: 190 labels, 177 groups. `Baka`, `Moringa`, `Sweet melon` and `Turmeric` are crops
people named in 2018-19, each its own group. No food table has them.

| Preferred Label | Demand Label | why |
|---|---|---|
| Full Breakfast (Away) | Full Breakfast | as Aggregate; a shorter name for one label |
| Full Lunch (Away) | Full Lunch | as Aggregate; a shorter name for one label |
| Full Dinner (Away) | Full Dinner | as Aggregate; a shorter name for one label |
| Side dishes (Away) | Side dishes | as Aggregate; a shorter name for one label |
| Snacks (Away) | Snacks | as Aggregate; a shorter name for one label |
| Dairy beverages (Away) | Dairy beverages | as Aggregate; a shorter name for one label |
| Vegetables (Away) | Vegetables | as Aggregate; a shorter name for one label |
| Maize | Maize | as Aggregate; the screen has no estimate |
| Maize (unshelled, on the cob) | Maize | as Aggregate; the screen has no estimate |
| Maize (shelled, on the cob) | Maize | as Aggregate; the screen has no estimate |
| Maize (shelled, off the cob) | Maize | as Aggregate; the screen has no estimate |
| Maize (shelled) | Maize | as Aggregate; the screen has no estimate |
| Rice--local | Rice | passes the screen |
| Rice--imported | Rice | passes the screen |
| Other grains and flour | Other grains and flour | as Aggregate; Semovita is on the 2012Q3 price card only, so there is no pair to screen |
| Semovita | Other grains and flour | as Aggregate; Semovita is on the 2012Q3 price card only, so there is no pair to screen |
| Cassava--roots | Cassava | as Aggregate; a shorter name for one label |
| Yam--roots | Yam | as Aggregate; a shorter name for one label |
| Gari--white | Gari | screen depends on coverage; kept pooled |
| Gari--yellow | Gari | screen depends on coverage; kept pooled |
| Groundnuts (unshelled) | Groundnuts | as Aggregate; the screen has no estimate |
| Groundnuts (shelled) | Groundnuts | as Aggregate; the screen has no estimate |
| Groundnuts | Groundnuts | as Aggregate; the screen has no estimate |
| Tomato puree (canned) | Tomato puree | as Aggregate; a shorter name for one label |
| Okra--fresh | Okra--fresh | kept by form; the pooled group fails the screen |
| Okra--dried | Okra--dried | kept by form; the pooled group fails the screen |
| Fresh Pepper | Pepper (fresh or unspecified) | the first three cards say only "Pepper"; the two are never seen together |
| Pepper | Pepper (fresh or unspecified) | the first three cards say only "Pepper"; the two are never seen together |
| Leaves (Cocoyam, Spinach, etc.) | Leaves | as Aggregate; a shorter name for one label |
| Other vegetables (fresh or canned) | Other vegetables | as Aggregate; a shorter name for one label |
| Other eggs (not chicken) | Other eggs | as Aggregate; a shorter name for one label |
| Other meat (excl. poultry) | Other meat | as Aggregate; a shorter name for one label |
| Fish--fresh | Fish--fresh | kept by form; the pooled group fails the screen |
| Fish--frozen | Fish--frozen | kept by form; the pooled group fails the screen |
| Fish--smoked | Fish--smoked | kept by form; the pooled group fails the screen |
| Fish--dried | Fish--dried | kept by form; the pooled group fails the screen |
| Seafood (lobster, crab, prawns, etc) | Seafood | as Aggregate; a shorter name for one label |
| Milk tinned (unsweetened) | Milk tinned | as Aggregate; a shorter name for one label |
| Cheese (wara) | Cheese | as Aggregate; a shorter name for one label |
| Chocolate drinks (including Milo) | Chocolate drinks | as Aggregate; a shorter name for one label |
| Condiments (salt, spices, pepper, etc) | Condiments | as Aggregate; a shorter name for one label |
| Melon (shelled) | Melon | as Aggregate; the screen has no estimate |
| Melon (unshelled) | Melon | as Aggregate; the screen has no estimate |
| Melon (ground) | Melon | as Aggregate; the screen has no estimate |
| Soft drinks (Coca Cola, spirit, etc) | Soft drinks | as Aggregate; a shorter name for one label |
| Other non--alcoholic drinks | Other non alcoholic drinks | as Aggregate; a shorter name for one label |
| Beer (local and imported) | Beer | as Aggregate; a shorter name for one label |
| Non alcoholic drinks | Non alcoholic drinks | its own group, as Aggregate |
| Alcoholic drinks | Alcoholic drinks | its own group, as Aggregate |
| Guinea corn/sorghum | Guinea corn/sorghum | its own group, as Aggregate |
| Millet | Millet | its own group, as Aggregate |
| Bread | Bread | its own group, as Aggregate |
| Maize flour | Maize flour | its own group, as Aggregate |
| Yam flour | Yam flour | its own group, as Aggregate |
| Cassava flour | Cassava flour | its own group, as Aggregate |
| Wheat flour | Wheat flour | its own group, as Aggregate |
| Cake | Cake | its own group, as Aggregate |
| Buns/Pofpof/Donuts | Buns/Pofpof/Donuts | its own group, as Aggregate |
| Biscuits | Biscuits | its own group, as Aggregate |
| Meat Pie/Sausage Roll | Meat Pie/Sausage Roll | its own group, as Aggregate |
| Cocoyam | Cocoyam | its own group, as Aggregate |
| Plantains | Plantains | its own group, as Aggregate |
| Sweet potatoes | Sweet potatoes | its own group, as Aggregate |
| Potatoes | Potatoes | its own group, as Aggregate |
| Other roots and tuber | Other roots and tuber | its own group, as Aggregate |
| Soya beans | Soya beans | its own group, as Aggregate |
| Brown beans | Brown beans | its own group, as Aggregate |
| White beans | White beans | its own group, as Aggregate |
| Other nuts/seeds/pulses | Other nuts/seeds/pulses | its own group, as Aggregate |
| Coconut | Coconut | its own group, as Aggregate |
| Kola nut | Kola nut | its own group, as Aggregate |
| Cashew nut | Cashew nut | its own group, as Aggregate |
| Palm oil | Palm oil | its own group, as Aggregate |
| Butter/Margarine | Butter/Margarine | its own group, as Aggregate |
| Groundnut oil | Groundnut oil | its own group, as Aggregate |
| Other oils and fats | Other oils and fats | its own group, as Aggregate |
| Sheabutter | Sheabutter | its own group, as Aggregate |
| Coconut oil | Coconut oil | its own group, as Aggregate |
| Animal fat | Animal fat | its own group, as Aggregate |
| Bananas | Bananas | its own group, as Aggregate |
| Orange/tangerine | Orange/tangerine | its own group, as Aggregate |
| Mangoes | Mangoes | its own group, as Aggregate |
| Avocado pear | Avocado pear | its own group, as Aggregate |
| Pineapples | Pineapples | its own group, as Aggregate |
| Fruit canned | Fruit canned | its own group, as Aggregate |
| Other fruits | Other fruits | its own group, as Aggregate |
| Pawpaw | Pawpaw | its own group, as Aggregate |
| Watermelon | Watermelon | its own group, as Aggregate |
| Apples | Apples | its own group, as Aggregate |
| Tomatoes | Tomatoes | its own group, as Aggregate |
| Onions | Onions | its own group, as Aggregate |
| Garden eggs/egg plant | Garden eggs/egg plant | its own group, as Aggregate |
| Dry Pepper | Dry Pepper | its own group, as Aggregate |
| Chicken | Chicken | its own group, as Aggregate |
| Duck | Duck | its own group, as Aggregate |
| Other domestic poultry | Other domestic poultry | its own group, as Aggregate |
| Agricultural eggs | Agricultural eggs | its own group, as Aggregate |
| Local eggs | Local eggs | its own group, as Aggregate |
| Beef | Beef | its own group, as Aggregate |
| Mutton | Mutton | its own group, as Aggregate |
| Pork | Pork | its own group, as Aggregate |
| Goat | Goat | its own group, as Aggregate |
| Wild game meat | Wild game meat | its own group, as Aggregate |
| Canned beef/corned beef | Canned beef/corned beef | its own group, as Aggregate |
| Snails | Snails | its own group, as Aggregate |
| Canned fish/seafood | Canned fish/seafood | its own group, as Aggregate |
| Other fish or seafood | Other fish or seafood | its own group, as Aggregate |
| Fresh milk | Fresh milk | its own group, as Aggregate |
| Milk powder | Milk powder | its own group, as Aggregate |
| Baby milk powder | Baby milk powder | its own group, as Aggregate |
| Other milk products | Other milk products | its own group, as Aggregate |
| Coffee | Coffee | its own group, as Aggregate |
| Tea | Tea | its own group, as Aggregate |
| Sugar | Sugar | its own group, as Aggregate |
| Jams | Jams | its own group, as Aggregate |
| Honey | Honey | its own group, as Aggregate |
| Other sweets and confectionary | Other sweets and confectionary | its own group, as Aggregate |
| Salt | Salt | its own group, as Aggregate |
| Unground Ogbono | Unground Ogbono | its own group, as Aggregate |
| Ground Ogbono | Ground Ogbono | its own group, as Aggregate |
| Ground Pepper | Ground Pepper | its own group, as Aggregate |
| Other Spices | Other Spices | its own group, as Aggregate |
| Bottled water | Bottled water | its own group, as Aggregate |
| Sachet water | Sachet water | its own group, as Aggregate |
| Malt drinks | Malt drinks | its own group, as Aggregate |
| Fruit juice canned/Pack | Fruit juice canned/Pack | its own group, as Aggregate |
| Palm wine | Palm wine | its own group, as Aggregate |
| Pito | Pito | its own group, as Aggregate |
| Gin | Gin | its own group, as Aggregate |
| Other alcoholic beverages | Other alcoholic beverages | its own group, as Aggregate |
| Guava | Guava | its own group, as Aggregate |
| Cowpea | Cowpea | its own group, as Aggregate |
| Cotton | Cotton | its own group, as Aggregate |
| Acha | Acha | its own group, as Aggregate |
| Bambara nut | Bambara nut | its own group, as Aggregate |
| Sesame | Sesame | its own group, as Aggregate |
| Carrot | Carrot | its own group, as Aggregate |
| Cucumber | Cucumber | its own group, as Aggregate |
| Cabbage | Cabbage | its own group, as Aggregate |
| Lettuce | Lettuce | its own group, as Aggregate |
| Garlic | Garlic | its own group, as Aggregate |
| Ginger | Ginger | its own group, as Aggregate |
| Gum arabic | Gum arabic | its own group, as Aggregate |
| Pigeon pea | Pigeon pea | its own group, as Aggregate |
| Pumpkin | Pumpkin | its own group, as Aggregate |
| Rizga | Rizga | its own group, as Aggregate |
| Shea nuts | Shea nuts | its own group, as Aggregate |
| Sugar cane | Sugar cane | its own group, as Aggregate |
| Tobacco | Tobacco | its own group, as Aggregate |
| Walnut | Walnut | its own group, as Aggregate |
| Wheat | Wheat | its own group, as Aggregate |
| Zobo | Zobo | its own group, as Aggregate |
| Cocoa | Cocoa | its own group, as Aggregate |
| Date palm | Date palm | its own group, as Aggregate |
| Grapefruit | Grapefruit | its own group, as Aggregate |
| Jute | Jute | its own group, as Aggregate |
| Lemon | Lemon | its own group, as Aggregate |
| Lime | Lime | its own group, as Aggregate |
| Locust bean | Locust bean | its own group, as Aggregate |
| Palm kernel | Palm kernel | its own group, as Aggregate |
| Oil bean | Oil bean | its own group, as Aggregate |
| Rubber | Rubber | its own group, as Aggregate |
| Cherry (Agbalumo) | Cherry (Agbalumo) | its own group, as Aggregate |
| Eru | Eru | its own group, as Aggregate |
| Iyere | Iyere | its own group, as Aggregate |
| Other Crop | Other Crop | its own group, as Aggregate |
| Millet flour | Millet flour | its own group, as Aggregate |
| Plantain flour | Plantain flour | its own group, as Aggregate |
| Fufu/Cassava dough (akpu) | Fufu/Cassava dough (akpu) | its own group, as Aggregate |
| Moi moi | Moi moi | its own group, as Aggregate |
| Akara (bean cake) | Akara (bean cake) | its own group, as Aggregate |
| Kulikuli (groundnut cake) | Kulikuli (groundnut cake) | its own group, as Aggregate |
| Orange juice | Orange juice | its own group, as Aggregate |
| Pineapple juice | Pineapple juice | its own group, as Aggregate |
| Cooked rice and stew | Cooked rice and stew | its own group, as Aggregate |
| Fufu and soup | Fufu and soup | its own group, as Aggregate |
| Tuo and soup | Tuo and soup | its own group, as Aggregate |
| Amala and soup | Amala and soup | its own group, as Aggregate |
| Gari and soup | Gari and soup | its own group, as Aggregate |
| Pounded yam and soup | Pounded yam and soup | its own group, as Aggregate |
| Ice cream | Ice cream | its own group, as Aggregate |
| Kunu | Kunu | its own group, as Aggregate |
