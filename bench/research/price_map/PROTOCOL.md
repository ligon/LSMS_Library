# Price map: rules of the four-country test

Written 2026-12-23, before any market price was scored. Full job: the outline paper's section 5
(`slurm_logs/OUTLINE_paper_bsd.org`). This is its "does it have legs" test.

## Question
Can food price levels built only from what households paid predict, region by region, prices recorded
independently in markets, better than one national number does? If so, by how much, and with what error range?

## Countries and waves
Mali, Niger, Malawi, Ethiopia, every wave with `food_acquired`. Then all food countries with the frozen method.

## Definitions
- **Cell**: `(country, t, Region, food)`. `Region` is that of `cluster_features` / `market_prices`. Urban/rural is
  a secondary cut. Months are used only where `interview_date` supports them; otherwise the wave.
- **food**: a label of the shared food list (`foods.csv`, `food_map.csv`). A separate optional layer. No library table changes.
- **Price**: local currency per kg, or per litre for liquids. `log` natural.
- **Household price evidence**: `food_acquired(units='iu')`, `s == 'purchased'`, `Expenditure > 0`, `Quantity_iu > 0`.
  Drop `iu_source` in {`price_equivalent`, `unsupported`}. `survey_kg` is admitted per country and wave only after
  checking it is weighed or a stated conversion and NOT derived from prices. Drop purchases the library's own donor
  rule excludes (`transformations.PURCHASE_GAP_DONOR_CLASSES`, `quantity_audit.implausible_quantities`).
  NEVER use `food_prices()` or `food_quantities(units='kgs')`: their kilograms are inferred from prices.
  Report the share of purchase spending retained, per country and wave.
- **Market price evidence (truth)**: `community_prices` and `market_prices`, only rows whose quantity is a stated or
  weighed metric amount (kg, g, L, ml, or a label stating one). Cell truth = median log price, with its number of
  readings and clusters. Cells with fewer than 3 readings are kept but flagged `thin` and left out of the headline.

## What is hidden
Made once by `custodian.py`, from a salted hash, before any model is built. The spec's sha256 goes in `HOLDOUT.md`.
1. About one third of the regions in each country (the same regions in every wave).
2. About one third of the foods (the same foods in every country).
3. Every row of Mali `market_prices`.
Builders get `visible_market.parquet` (cells outside 1-3) and `targets.parquet` (hidden cells' keys, NO price).
Builders must not call `community_prices()` / `market_prices()` or open anything under `$S/sealed/`.
Household purchases are visible everywhere: they are the input. Tuning uses folds inside the visible cells.

## Banned from the build
ICP numbers, `lsms_library/conversion/conversion_factors.org`, `numeraire=`, `convert()`, and any outside price series.
They may appear only in the scorer, as baselines or as checks.

## Scoring (fixed now)
Error of a cell = |log(predicted / market)|. Headline = median error over hidden non-thin cells, each
(country, t) weighted equally. Report hidden regions, hidden foods, and Mali market prices separately, plus by country.
Baselines, each given its best honest form:
- **B1 national PPP**: the food's typical price in the other three countries (geometric mean of national household
  medians, each divided by its country-year PPP) times this country-year's PPP. PPP = `PPP-2017` of the library table.
- **B2 one national price**: the raw national median household price of that food in that wave.
- **B3 raw regional price**: the raw median household price in that region; B2 where the region has none.
- **B4 World Bank modelled prices** (Real-Time Food Prices, microdata catalogue 4483), on matched foods, places, months.

**Pass**: median error at least 25% below B1, AND nominal 90% ranges cover 85-95% of hidden cells.
B1 is a low bar. The result is only called *useful* if it also beats B2 with a 95% interval (cluster bootstrap
over regions) excluding zero. B3 and B4 are reported whichever way they fall.
The scorer logs every run in `score_log.csv`. One final run counts; any earlier look is disclosed.

## Price levels (the PPPs)
From cell prices: a multilateral index (country-product-dummy, spending-weighted; GEKS-Fisher as the check) giving one
food price level per country-wave and per region-wave, with error ranges from resampling clusters. Checks: split
halves of households agree within stated error; Mali against Niger is read directly in francs; ICP food PPPs, if reachable.

## Known trouble, to be handled and named
- Ethiopia: 20-31% of cells tie exactly between households and community prices. Show whether that is only round
  numbers before counting Ethiopia as evidence. Report the headline with and without Ethiopia.
- Togo 2021-22, Senegal 2018-19, Niger 2018-19 (revalued purchases), GhanaLSS early waves (money only): later countries.
- Kidal's market rows in Mali repeat Gao's (98.6%): count them once.
- Richer households buy better goods, so unit values are not prices. The quality correction must be shown to help or be dropped.

## Data handling
No household or cluster rows leave the scratchpad or enter git. Committed: code, food list, protocol, hashes.
Region-by-wave results stay out of git until the maintainer rules on publication.
