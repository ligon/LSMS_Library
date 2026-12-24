# The price model

`model.py` predicts the market price per kilogram or litre of a food, in a place and a survey wave, from what
households paid. This file says what it does, how it did in cross-validation, and what was dropped. Every
figure here comes from the visible cells unless it says otherwise. No hidden price was seen, and `score.py` was read but not run.

## Version 2: ranges only

**Version 2 was made after the main test was scored, so the main test can no longer judge its ranges.** The transfer test,
still sealed, will. Version 1 is commit efd0cb573. Its scores on the main test stand:

- Median error 0.126 on 1,758 hidden cells, against 0.294 (B1), 0.182 (B2) and 0.157 (B3). All three differences exclude zero.
- The ranges covered 84.2% of cells, under the 85% the rule asks for. **That is a fail.** Hidden places were at 87%, hidden foods at 81%.

Version 2 changes no predicted price: the 1,895 values are byte-identical. Only `lo90` and `hi90` differ.

**Cause.** The cells of one food err together, and version 1 counted them as separate evidence. Of the variance of the errors, 56% lies
between foods or food-waves. The 1,242 visible cells hold only 42 foods, and easy foods with many cells set the tails. Malawi's
304 cells hold 8 foods. So 90% of visible cells were covered but only 86% of an average food's, and a new food is a draw of foods.

**Fix.** The 5% and 95% points now count each food once, and each food's errors are scaled by a fit that left it out. The 10% widening for
new places went, since the fix replaces it. The 15% for a wave with no market price stays as it was: without it
the folds that leave out a country and foods cover 90% of cells, with it 94%. Its value is unchanged,
but the choice to keep it was made knowing that the main test had covered less than the folds. No number was fitted to the main test.

Coverage of cells left out of the calibration. The second figure in each pair counts each food equally:

| left out | version 1 | version 2 |
|---|---|---|
| a third of the foods | 89%, 85% | 92%, 89% |
| a third of the foods and of the places | 87%, 83% | 91%, 88% |
| a country and a third of the foods | 91%, 90% | 94%, 93% |
| a third of the places, food priced elsewhere | 92%, 89% | 92%, 90% |

Median width of the ranges (log):

| | version 1 | version 2 |
|---|---|---|
| all 1,895 targets | 0.76 | 0.86 |
| food priced elsewhere in the wave | 0.75 | 0.76 |
| food not priced in the wave | 0.73 | 0.86 |
| Mali 2021-22, no market price | 0.93 | 1.09 |

What was ruled out: hiding foods and places together costs only another 1 to 2 points; the hidden foods have as many
purchases, and no more spread, than the visible ones; and weighting the visible foods to the hidden foods' mix of food groups changes coverage by 1 point. Cells with 3 to 7 readings are covered less (83% to 87% in version 1), but the number of
readings of a target is not known, so the ranges cannot use it. **The folds showed 87% to 89% for version 1 where the test gave 80% to 81%, so the
cause explains part of the miss, not all of it.** Malawi is the least explained: 77% on the test, 93% to 95% in the folds under both versions.
Whether its districts are the reason was not tested; the transfer test has no districts.

## Result

The score is the median of |log(predicted / market)|, over cells of 3 readings or more, each country-wave equal.
B2 is the raw national household median. B3 is the raw regional median, or B2 where the region has none.
0.10 is an error of about 10%.

| left out of training | model | B2 | B3 | model minus B2, 95% interval | model minus B3, 95% interval |
|---|---|---|---|---|---|
| places | **0.110** | 0.163 | 0.158 | -0.073 to -0.032 | -0.073 to -0.036 |
| foods, waves or countries | **0.129** | 0.163 | 0.158 | -0.047 to -0.016 | -0.046 to -0.016 |

These are the cells B2 covers. Over all 1,242 cells, 60 of them with no household purchase, the model scores 0.109 and
0.131. The intervals resample places.

The second row covers four fold types that give the same numbers: a food, a wave, a country, or both a food and a place left out.
In all of them the model uses no market price, because no market correction carried over (below).

| country | cells B2 covers | model, new place | model, no market price | B2 | B3 |
|---|---|---|---|---|---|
| Ethiopia | 439 | 0.094 | 0.109 | 0.151 | 0.105 |
| Malawi | 304 | 0.119 | 0.131 | **0.118** | 0.247 |
| Mali | 227 | 0.120 | 0.133 | 0.197 | 0.154 |
| Niger | 212 | 0.121 | 0.167 | 0.198 | 0.223 |

**The gain is not uniform.** In Malawi the raw national median is as good as the model or better. In Ethiopia, without
market prices, the raw regional median is as good.

## What it does

1. **Prior.** A mixed model of household cell medians, with effects for food, food by country, place, wave and food group.
   It matters only where a food was hardly bought. It is the whole prediction where nobody bought the food in that wave.
2. **Household estimate.** The national median is shrunk to the prior (worth 5 purchases). The regional median is shrunk to the
   national one (worth 10), and counts for less the further it lies from it. The same is then done over purchases whose unit
   states its size (worth 20).
3. **Market correction.** Where market prices of the same food, in the same country and wave, are visible at other places, their
   average gap to step 2 is added, robustly averaged and shrunk to zero. Otherwise nothing is added, so a country with no
   market prices needs no special case.

**Ranges.** The 90% range covers the market cell's own median, noise included. Its width depends on the number of purchases,
how spread out the food's prices are, and how far the national median is from the prior. The 5% and 95% points come from
cross-validation errors, each food counted once. In a wave with no market price at all the range is 15% wider.

## What each part adds

Each row changes one thing in step 2 (household purchases only). `Mean` is the mean error, capped at 1.
Intervals are for the change against the model, over places. A positive change means worse.

| change | median | 95% interval | mean | 95% interval | verdict |
|---|---|---|---|---|---|
| the model, steps 1 and 2 | 0.131 | | 0.208 | | |
| no step 1 where the food was bought | 0.132 | 0.000 to 0.005 | 0.208 | 0.000 to 0.002 | kept: needed where nobody bought the food |
| no preference for stated units | 0.134 | -0.005 to 0.007 | 0.214 | 0.003 to 0.010 | kept: fewer large errors, mostly Mali |
| far regions not discounted | 0.132 | -0.005 to 0.005 | 0.212 | 0.000 to 0.009 | kept: fewer large errors |
| **quality correction**, to the median household | 0.132 | -0.007 to 0.007 | 0.208 | -0.001 to 0.002 | **dropped: no gain** |
| quality correction, to the poorest quarter | 0.134 | -0.004 to 0.009 | 0.210 | 0.000 to 0.004 | dropped |
| lot size, price at 1 kg | 0.204 | 0.050 to 0.087 | 0.283 | 0.066 to 0.084 | dropped: much worse |
| lot size, at the food's usual lot | 0.160 | 0.010 to 0.042 | 0.235 | 0.022 to 0.033 | dropped |
| urban purchases only | 0.181 | 0.026 to 0.063 | 0.281 | 0.065 to 0.082 | dropped |

Most of the gain over B3 is plain shrinkage of the regional median: that alone, worth 10 purchases, scores 0.134. The rest of steps 1
and 2 is not a proven gain over it on the median (interval of the change: -0.016 to 0.000), and stated units cost Malawi 0.01.
Step 3 takes new places from 0.131 to 0.109.

The quality slope is small: a household that spends 10% more per head pays 0.1% to 0.5% more per kilogram (median food, by
country, within clusters). The lot-size slope is large, but it is partly error in the quantity, which is the
divisor of the price. Correcting for it adds that error back.

Also tried and dropped:

- **A learned gap between market and household prices** by food, food group, country or wave. For foods in a new country the
  score went from 0.134 to 0.143, and for new foods it did not improve. A food's gap in other waves of its country did not help a new
  wave either (0.141).
- **One mixed model of household and market prices together.** It scored 0.109 on new places, 0.143 on new foods, 0.152 on new countries
  and 0.128 on new waves. It loses exact round-number matches that medians keep.
- **Neighbouring places weighted by distance** (50 to 400 km): 0.127 to 0.132, against 0.131. That is within noise, so `places` is
  accepted by `fit_predict` and not used.
- Medians of cluster medians, trimmed lot sizes, other quantiles: no better.

The learned-gap rows were run on an earlier version of step 2 (0.134).

## Limits

- The constants were set by hand or by maximum likelihood on all visible cells, not inside each fold, so the scores are slightly
  flattering. Halving or doubling six of the eight moved the scores by 0.003 at most, except one (0.128 to 0.138).
- "New country" means a country left out of the market data only. Mali and Niger are neighbours, and all four are in Africa.
- **A wave with no usable purchase has no price level of its own.** It is read off the country's other waves, with a much wider
  range. Hiding five waves in turn gave level errors of 0 to 0.8 (log). A new currency between waves (Ghana 2007) is not known to the model; only
  the range widens. Treat such cells as guesses. The four-country test has none.
- Foods nobody bought in the wave have errors near 0.29 with no market price.
- Mali 2021-22 has a different kind of truth, a market price survey. Its ranges were set on community prices.
- Month and urban or rural predictions are not made.

## Transfer test

Version 2 was frozen for this test before any score. The eight countries have no market price in the inputs, so every cell gets steps 1 and 2 only.
None of their market prices was seen. Nothing was changed after their household lines arrived.

| country | wave | targets | bought in the same region | bought anywhere in the wave |
|---|---|---|---|---|
| Benin | 2018-19 | 406 | 66% | 88% |
| Burkina Faso | 2018-19 | 269 | 92% | 95% |
| EthiopiaRHS | 1994a to 1997 (4) | 290 | 58% to 77% | 76% to 93% |
| EthiopiaRHS | 2004, 2009 | 210 | **0%** | **0%** |
| GhanaLSS | 1987-88 to 2012-13 (5) | 1,940 | **0%** | **0%** |
| GhanaLSS | 2016-17 | 796 | **31%** | 62% |
| Guinea-Bissau | 2018-19 | 313 | 77% | 98% |
| Nigeria | 2010Q3 to 2024Q1 (10) | 2,211 | 81% to 95% | 83% to 100% |
| Senegal | 2018-19 | 619 | 98% | 100% |
| Tanzania | 2019-20, 2020-21 | 1,421 | 85%, 93% | 100% |
| all | | 8,475 | 60% | 69% |

- **Region names line up.** In each wave that has purchases, every target region is also in the lines. All labels follow the frozen food map.
- **Seven waves have no usable purchase** (2,150 targets, 25%). Their prices are guesses. The median range there is 9.7 (log), which says nothing.
- GhanaLSS 2016-17 matches poorly because about 3% of its lines state kilograms or litres. 32 of its 85 foods have none, maize among them.
- Median width where the wave has purchases: 1.10 with version 1, 1.29 with version 2.

**Read coverage in two parts.** The pass rule counts all cells alike, and the seven empty waves will be covered almost whatever the
truth is. If they all are, and thin cells fall evenly, the other cells must be covered 80% to 93% of the time for the total to land in 85% to 95%.
So the total could pass while the real ranges are too narrow, or fail for being too wide because of the empty waves. The folds give about 94% for a
new country, which would make about 95.5% in all, just over the limit. The ranges were not narrowed to avoid that. Report the waves with purchases on their own.

## Run

From `$S/pm`: `python model.py --out predictions_v2.parquet` for the main targets. For the transfer test:
`python model.py --lines household_lines.parquet household_lines_rest.parquet --targets transfer_targets.parquet --foods foods_transfer.csv --market '' --out transfer_predictions.parquet`.
`--market ''` means no market price. `python folds.py` prints the score tables, the coverage of left-out cells and the range constants.

## Frozen

| file | sha256 |
|---|---|
| version 2 `model.py` | `b0bd4ad9159b39c43025fb284df9ae8f7d04fc7907cb9951ca0c74236080c8e3` |
| `transfer_predictions.parquet` (8,475 rows) | `50ccdb4c4911a3c3e0c2f048c0a4e60b0c26bcfa684cf3aafc38b29522928dff` |
| `predictions_v2.parquet` (1,895 rows) | `ba97d01ee3543280784c3d979d8e5dfb231899b0735b361a63109b32062792b3` |
| `household_lines.parquet` used | `6f298c1c5995ef4fd2ced4accc2971b7c9991f6b3f2f75f98a7aab91f929a95a` |
| `household_lines_rest.parquet` used | `21448c85e62e8c9463c144c5da074139a6e0f99f6f536a3136f66ad8bb1e41ab` |
| version 1 `model.py`, scored on the main test | `f216388544c9206dcdfb1436f9034d48fc53a6b266dfef86fc18b0acc65911c7` |
| version 1 `predictions.parquet`, scored on the main test | `e7e28f7215d61610202822695cc27e1e39f093edbfa6ce53d73e6973b0c68465` |
