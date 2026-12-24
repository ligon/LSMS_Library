# Food prices by region, from what households paid

Research code. Nothing in `lsms_library/` imports it or changes with it. Start with `RESULTS.md`.

`$S` in these files is a private working folder: `$S/pm` holds the inputs and outputs, `$S/sealed` the hidden market prices. Neither is in git.
The food-by-region prices and the price levels are therefore not here; the scripts rebuild them from `food_acquired`.

| step | files |
|---|---|
| Rules, written first | `PROTOCOL.md`, `HOLDOUT.md`, `REGIONAL_CHECK.md` |
| Shared food list (175 foods, 3,597 survey labels) | `foods.csv`, `food_map.csv` |
| Hide market prices, and score against them | `custodian.py`, `transfer.py`, `rtfp.py`, `score.py`, `ties.py` |
| Household purchases to prices per kg or litre | `households.py`, `KILOGRAMS.md` |
| Model of regional prices | `model.py`, `folds.py`, `MODEL.md` |
| Price levels of regions and countries | `levels.py`, `LEVELS.md` |
| Checks against market prices and the ICP | `regional_check.py`, `referee.py`, `icp_check.py` |
