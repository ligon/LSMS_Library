# 2360: Nigeria community prices, item labels in 2011Q1 and 2013Q1

- Map: `_W1W2_PRICE_ITEM` / `_W1W2_PRICE_UNIT` in `Nigeria/_/nigeria.py`, resolved by
  `_resolve_w1w2_price_item` (the code, else the code without its last digit).
- Evidence: the printed Section C8 of both post-harvest community questionnaires and
  the value labels of `item_cd` in the two held Stata files (the CSVs have none). Full
  comparison and open items: `Nigeria/_/CONTENTS.org`, "W1/W2 post-harvest items read
  against the printed lists".
- Changed: 144, 154, 611, 612, 1062 (1061 gets its own entry, same label). Units unchanged
  here; they change in `2367-nigeria-price-units.md`.
- New labels `Fish--fried`, `Soya milk`: `harmonize_food` codes 4017 / 4018, the block for
  items that only the price lists carry.
- Rule: four W2 pairs differ by good, not size (611/612, 1061/1062, 1921/1922, 1931/1932), so
  each code needs its own entry.
- `variety` holds the full code, so no two rows can meet on one key.
- Left open here, then settled on the units branch (`2367-nigeria-price-units.md`): doubtful
  labels (50, 61, 63, 106), W2 items without an entry (1911-1932), printed units.
- Tests: `tests/test_gh2360_nigeria_price_labels.py`; the #1537 comparison with the frozen
  table states the new rows (`gh2360_price_items`), four with the units branch.
