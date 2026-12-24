# Food prices by region, from what households paid

Research code. Nothing in `lsms_library/` imports it or changes with it. Start with `RESULTS.md`.

`$S` in these files is a private working folder: `$S/pm` holds the inputs and outputs, `$S/sealed` the hidden market prices. Neither is in git.
The averages in `tables/` are the only survey results here besides the scores and summaries in the notes.

| step | files |
|---|---|
| Rules, written first | `PROTOCOL.md`, `HOLDOUT.md`, `REGIONAL_CHECK.md` |
| Shared food list (175 foods, 3,597 survey labels) | `foods.csv`, `food_map.csv` |
| Hide market prices, and score against them | `custodian.py`, `transfer.py`, `rtfp.py`, `score.py`, `ties.py` |
| Household purchases to prices per kg or litre | `households.py`, `KILOGRAMS.md` |
| Model of regional prices | `model.py`, `folds.py`, `MODEL.md` |
| Price levels of regions and countries | `levels.py`, `LEVELS.md` |
| Public tables | `tables.py`, `tables/` |
| Checks against market prices and the ICP | `regional_check.py`, `referee.py`, `icp_check.py` |

## The tables

`tables/region_food_prices.csv` has 25 main foods and `tables/region_levels.csv` one food price level per region and wave. `t` and `Region` are spelled as in the library.

- Both are averages over 30 or more households (`n_households`). The Ethiopian village study is left out, because a region there is a few villages.
- `price` is what households typically paid per kg or litre, in the `currency` and money of the time. `lo90` to `hi90` is where the model expects 9 in 10
  market prices to fall; those ranges are too narrow in Nigeria. `hh_p25` and `hh_p75` are the quartiles of what households paid.
- `doubtful` is 1 for a price far from what most households there paid, or wrong-looking beside other waves or regions. Treat all of GhanaLSS as rough.
- `level` compares regions within one country and wave only; the country's own average in that wave, weighted by purchases, is 1. `lo90` to `hi90` is its 90% range.
  `level_medians` is the same level from plain medians, and `spend_share` the region's share of the food purchases used.
- Read `RESULTS.md` first: the check set beforehand for the regional levels was narrowly missed.

The surveys come from the World Bank Microdata Library and the national statistics offices. Their terms allow aggregated results with the source cited, and
do not allow passing on the records. Cite each survey you use; `lsms_library/countries/{country}/{wave}/Documentation/` has its source and licence. Some
licences, such as those for Malawi, Uganda and Ghana's panel survey, also bar commercial use or ask for copies of publications.
