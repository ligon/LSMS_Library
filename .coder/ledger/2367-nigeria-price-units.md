# 2367: Nigeria community prices, 2011Q1 and 2013Q1: printed units, labels, missing items

- Source: printed Section C8 of both post-harvest community questionnaires, transcribed in
  `tests/fixtures/nigeria_c8_printed_list.txt`. The files have no unit or size column.
- `_W1W2_PRICE_UNIT` holds 2011Q1's units, `_W2_PRICE_UNIT` the seven that differ in 2013Q1;
  `_resolve_w1w2_price_item(code, t)` reads both.
- New `u` labels are codes 1023-1029. `u_kg` and `KNOWN_METRIC` give none of them a weight;
  the three stated volumes are read off the label.
- No code in the library turns `community_prices` into prices per kilogram.
- Prices are the recorded ones in every row.
- In the fixture, the item names and units were typed from the form. Four names are shorter than
  printed: chocolate drinks, condiments (W1 "salt, spices, pepper, etc", W2 "spices, etc"), soft
  drinks, and 2013Q1's "Tuwo", entered as "Tuo".
  The label column was filled from `_W1W2_PRICE_ITEM` and read against the names, so it guards against later changes only.
