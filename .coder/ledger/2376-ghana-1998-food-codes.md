# GH #2376: GhanaLSS 1998-99 purchased-food codes

Branch `sweep/ghana-1998-foods-20261223`, base `ead9c1d5a`.

## §1 The question
`Code_9b` followed the questionnaire's numbers. `SEC9B.DTA` has one more item, at 070, so the labels of 070-107 were one item off, and 108-125 had no label and were dropped.

## §2 What the definitions say
- `CONTENTS.org`: Section 9B records values only (`u = 'Value'`); a wave label the country table lacks stops the build. It said nothing about this shift.
- `CONTENTS.org`, community prices: "1998-99 no Cocoyam leaves / Tomato paste / Snail" on the food axis. True of the table, not of the survey. Corrected.
- `tests/test_ghanalss_aggregate.py`: the country's food names are a fixed list. No new name was needed.
- 2005-06 `_assert_decoded`: an unlabelled food code stops the build. Followed here. #2374 (Nigeria crop code 9996) and #2340 (EthiopiaRHS) are open questions, not a convention.

## §3 Existing machinery
`to_country_food_labels` and `reconcile_after_crosswalk` are used as they are. New: `ghanalss.decode_food_codes`.

## §4 Evidence for each code
| codes | basis | sure? |
|---|---|---|
| 001-069 | questionnaire, guide and Report agree | yes |
| 070-081 | the Data User Guide prints these numbers; Report table agrees | yes |
| 082-105 | Report Table A9.14, six figures per item, from `EXP10.DTA` | yes |
| 106-108 | the same table, from `EXP9.DTA` (GSS counts tobacco as non-food) | yes |
| 109-125 | Report Table A9.14, from `EXP10.DTA` | yes, but no document prints these numbers |

The recipe: `foodexp` by code, times `weight`, over the sum of `weight` (or of `weight * hhsize`) in `POV_GH.DTA`, for `loc2` 1, 2 and both. Each code fits one named row, and no two codes the same row.
Differences are 0.02%, or rounding for small items; the next best row is 2% to 140% off. One printed figure disagrees (avocado, urban, 4,961 against 4,693).
Independent check, not used as evidence: with this decode the share of households buying each item from 071 up has a log correlation of 0.97 with 1991-92.
No printed list of 109-125 was found in the questionnaire, the guide, the interviewer, supervisor or data-entry manuals, the price questionnaire or the World Bank's variable list.

## §5 Measurements
Cold builds of every GhanaLSS table, one private data root per arm, `ead9c1d5a` against the milk commit's tables and labels. Before is `development`, after is both changes together.

- 1987-88, 1988-89, 2005-06, 2012-13 and 2016-17 are frame-equal in every table, in default calls and with `labels='Aggregate'`.
- 1991-92 changes in one way: 4,252 purchases of unsweetened tinned milk (1,277,691 cedis, 1,222 households) move from `Milk (tinned, condensed/unsweetened)` to `Milk (evaporated)`. Row counts and money are the same. The price survey's 742 prices of that tin take the new name too (757 in 1998-99).
- `labels='1998-99'` calls the condensed milk of 2005-06, 2012-13 and 2016-17 "Milk (tinned, sweetened)", and evaporated milk "Milk (evaporated)" in every year. `labels='1991-92'` has no name for condensed milk: 602, 411, 864 and 67 rows of 1998-99, 2005-06, 2012-13 and 2016-17 keep their usual name; those of 2005-06 and later used to read "Milk (tinned, unsweetened)".
- `food_acquired` 1998-99: 542,195 to 660,172 rows: 117,953 purchases of 108-125, and 24 more because the two tinned milks are no longer summed. Own production does not change. 55 names change their purchases.
- `food_expenditures` 1998-99: 882.7 to 1,035.2 million old cedis (+17.3%), now equal to everything SEC9B records; 134,729 to 166,352 rows. `basis='total'`: 1,270.4 to 1,422.8 million (+12.0%).
- `food_quantities`: 31,623 more rows, all `Value`. `food_prices`, all four modes, and `nutrition` are frame-equal. Kilogram factors: no factor in any year moves.
- `labels='Aggregate'`: the same money; each milk is its own group, so it moves as in the default call.
- `community_prices`: only the milk name above. The other 15 tables are frame-equal.
- Typing slips: 7 of the 116,099 amounts of 108-125 are at least 300 times the item's median and add up to 16.4 of the 152.4 million gained. Served as recorded, like the 19 in the older codes; the quantity warning only counts such rows, and `quantity_reports()` lists all seven.
- `ghana_gate.py` on 1998-99 purchases, before and after: Millet/Sorghum 0.12 and 0.20, Goat/Mutton untestable and 0.46, Beer/Pito 1.51 and 0.20, palm oil/shea butter 3.47 and 4.14, the two tinned milks untestable and 1.04 (below 1 passes). No group changes.
- Hash probe: 22 of 580 country tables and 154 of 2,441 wave tables, all GhanaLSS; 0 of 51 build and 0 of 38 import fingerprints.

## §6 Not done
- Tinned milk (@ligon, 2026-12-23): the name `Milk (tinned, condensed/unsweetened)` is kept, though the food is now condensed or sweetened milk in every year. Both milks use the food-composition row of evaporated milk (10_016); 10_015 is sweetened condensed.
- In 1987-88 and 1988-89 the price survey's "Evaporated milk IDEAL" is served as `Milk`. Their food question has one code for all milk.
- The stored output of `ghana_inventory.py` was not replaced here; it was under GH #2393.
- `Code_8h` 21 "Palm Oil" was mapped to palm kernel oil in 1991-92 and 1998-99. Corrected under GH #2393 (`2393-ghana-food-names.md`).
