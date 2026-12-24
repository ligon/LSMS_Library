# The price model

`model.py` predicts the market price per kilogram or litre of a food, in a place and a survey wave, from what
households paid. This file says what it does, how it did in cross-validation, and what was dropped. Every
figure here comes from the visible cells. No hidden price was seen, and `score.py` was read but not run.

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
cross-validation errors. Ranges are then made 15% wider in a wave with no market price at all, and 10% wider where a
market correction is used.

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

## Do the ranges hold?

Share of cells covered when the ranges are calibrated without the group being checked:

| | without its places | without its foods | without its wave | without its country | lowest and highest country, in that last column |
|---|---|---|---|---|---|
| food priced elsewhere in the wave | 92% | 92% | 92% | 92% | Mali 89%, Ethiopia 94% |
| no market price used | 90% | 89% | 90% | 93% | Mali 87%, Ethiopia 97% |

The first line includes the 10% widening, and the last figure of the second line the 15%. Without them coverage was 90% over all,
but 84% to 86% in Mali. The 10% was added because remote places (such as Kidal, Tombouctou and Agadez) were covered only 82% of the time.
They are now at 86%, cities at 91% and other places at 94%. Remote places also have larger errors, 0.18 against 0.10. The hidden places
include more of them, and three capitals. In the predictions, the middle range runs from 0.65 to 1.39 times the predicted price.

## Limits

- The constants were set by hand or by maximum likelihood on all visible cells, not inside each fold, so the scores are slightly
  flattering. Halving or doubling six of the eight moved the scores by 0.003 at most, except one (0.128 to 0.138).
- "New country" means a country left out of the market data only. Mali and Niger are neighbours, and all four are in Africa.
- **A wave with no usable purchase has no price level of its own.** It is read off the country's other waves, with a much wider
  range. Hiding five waves in turn gave level errors of 0 to 0.8 (log). A new currency between waves (Ghana 2007) is not known to the model; only
  the range widens. Treat such cells as guesses. The four-country test has none.
- Foods nobody bought in the wave have errors near 0.29 with no market price. Their ranges still held (87% to 93% of 60 cells).
- Mali 2021-22 has a different kind of truth, a market price survey. Its ranges were set on community prices.
- On eight new countries the code was run only without household lines, so matching of their region names is untested.
  Check how many targets find a purchase in their own region.
- Month and urban or rural predictions are not made.

## Run

From `$S/pm`: `python model.py` writes `predictions.parquet` for `targets.parquet`. `--targets`, `--lines`, `--foods`, `--market` and `--out` take
other files; `--market ''` means none. For the transfer test use `--foods foods_transfer.csv --targets transfer_targets.parquet`, with
lines that hold all countries. `python folds.py` prints the first two tables, the ranges table and the range constants.

## Frozen

| file | sha256 |
|---|---|
| `model.py` | `f216388544c9206dcdfb1436f9034d48fc53a6b266dfef86fc18b0acc65911c7` |
| `predictions.parquet` (1,895 rows) | `e7e28f7215d61610202822695cc27e1e39f093edbfa6ce53d73e6973b0c68465` |
| `household_lines.parquet` used | `6f298c1c5995ef4fd2ced4accc2971b7c9991f6b3f2f75f98a7aab91f929a95a` |
