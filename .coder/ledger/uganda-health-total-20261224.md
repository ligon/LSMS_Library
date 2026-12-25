# Uganda nonfood: the health total is not an item (2018-19, 2019-20)

- Reused: `sum(min_count=1)` over purchases, own production and gifts; the `rows: 0` deletion entry
  (`Uganda::plot_inputs::seed-visit-b-repeat`); `missing_codes._NATIVE` so inputs select on the read
  the build makes (`_earnings_inputs`).
- New: `derive_not_itemised` (total minus its items, where positive), used by the wave scripts through
  `HEALTH_TOTAL`.  Item codes differ by round, so 506 is recoded in the two wave scripts, not in
  `nonfood_items.org`, where 506 is 2005-06's "combined (health + medical care)".
- Not done: a total below its items (49 and 23 households) changes nothing.
- 2019-20 code 4651 is served as 465 (motorcycle taxi fares), recoded in the wave script because
  the same code is repairs in 2018-19 (CONTENTS.org, "In 2019-20, code 4651 ...").
- Evidence: Uganda/_/CONTENTS.org, "The health total is not an item".
