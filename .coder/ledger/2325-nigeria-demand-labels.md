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
- `labels='Demand'`: 121 food labels become 110 groups. Expenditure per
  household-visit is equal in every grouping, 338,542,919.67 naira in all.
- CFE keeps 44 goods in the all-market fit, against 40 with Aggregate and 44 with
  Preferred labels.
- Hashes: 25 of 577 country tables and 250 of 2,420 wave tables, all Nigeria; no
  build-transform or framework-import fingerprint.

## Every Preferred Label and its Demand group
182 labels, 170 groups. The 47 labels in the table share a group or
change name. The other 135 are their own group, as in Aggregate; they are
listed after it.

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

Own group, unchanged: Non alcoholic drinks; Alcoholic drinks; Guinea corn/sorghum; Millet; Bread; Maize flour; Yam flour; Cassava flour; Wheat flour; Cake; Buns/Pofpof/Donuts; Biscuits; Meat Pie/Sausage Roll; Cocoyam; Plantains; Sweet potatoes; Potatoes; Other roots and tuber; Soya beans; Brown beans; White beans; Other nuts/seeds/pulses; Coconut; Kola nut; Cashew nut; Palm oil; Butter/Margarine; Groundnut oil; Other oils and fats; Sheabutter; Coconut oil; Animal fat; Bananas; Orange/tangerine; Mangoes; Avocado pear; Pineapples; Fruit canned; Other fruits; Pawpaw; Watermelon; Apples; Tomatoes; Onions; Garden eggs/egg plant; Dry Pepper; Chicken; Duck; Other domestic poultry; Agricultural eggs; Local eggs; Beef; Mutton; Pork; Goat; Wild game meat; Canned beef/corned beef; Snails; Canned fish/seafood; Other fish or seafood; Fresh milk; Milk powder; Baby milk powder; Other milk products; Coffee; Tea; Sugar; Jams; Honey; Other sweets and confectionary; Salt; Unground Ogbono; Ground Ogbono; Ground Pepper; Other Spices; Bottled water; Sachet water; Malt drinks; Fruit juice canned/Pack; Palm wine; Pito; Gin; Other alcoholic beverages; Guava; Cowpea; Cotton; Acha; Bambara nut; Sesame; Carrot; Cucumber; Cabbage; Lettuce; Garlic; Ginger; Gum arabic; Pigeon pea; Pumpkin; Rizga; Shea nuts; Sugar cane; Tobacco; Walnut; Wheat; Zobo; Cocoa; Date palm; Grapefruit; Jute; Lemon; Lime; Locust bean; Palm kernel; Oil bean; Rubber; Cherry (Agbalumo); Eru; Iyere; Other crop; Millet flour; Plantain flour; Fufu/Cassava dough (akpu); Moi moi; Akara (bean cake); Kulikuli (groundnut cake); Orange juice; Pineapple juice; Cooked rice and stew; Fufu and soup; Tuo and soup; Amala and soup; Gari and soup; Pounded yam and soup; Ice cream; Kunu.
