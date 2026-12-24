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
- GhanaSPS 2013-14 and Niger 2011-12 are left out because no licence for them is on file in the library. `tables.py` skips them.
- `price` is the model's estimate of what households typically paid per kg or litre, not a plain median, in the `currency` and money of the time. `lo90` to `hi90` is where the model expects 9 in 10
  market prices to fall; those ranges are too narrow in Nigeria. `hh_p25` and `hh_p75` are the quartiles of what households paid.
- `note` holds the warnings that apply to the row. Malawi's prices use the repaired factors of issue #2369.
- `doubtful` is 1 for a price far from what most households there paid, or wrong-looking beside other waves or regions.
- `level` compares regions within one country and wave only, never countries; the country's own average in that wave, weighted by purchases, is 1. `lo90` to `hi90` is its 90% range.
  `level_medians` is the same level from plain medians, and `spend_share` the region's share of the food purchases used.
- Read `RESULTS.md` first: the check set beforehand for the regional levels was narrowly missed.

The surveys come from the World Bank Microdata Library and the national statistics offices. The library's terms of use allow reporting aggregated
results with the source cited, and do not allow passing on the records; none of the survey licences read here bars regional averages. Cite each survey you use: `lsms_library/countries/{country}/{wave}/Documentation/` has its source and
licence. (Nigeria's two rounds a year and Tanzania 2008-15 share a folder.) Some licences also bar commercial use or ask for copies of
publications, among them several for Malawi and Uganda, and those for Ghana's panel survey, Tanzania 2008-15 and Nigeria 2010-11.
