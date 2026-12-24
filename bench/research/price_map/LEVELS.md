# Food price levels

`levels.py` turns the cell prices of `model.py` into one food price level for each country-wave and each region-wave: how
much local currency buys one common unit of food. No outside price, exchange rate, CPI or PPP is used, and `score.py` was not
run. The levels are in `$S/pm`; the regional ones over 30 or more households are also in `tables/`. This file has the method, the checks and what can move the result.

**To compare countries, use the second index** (`levels_between.parquet`, next section). The first index, described after it, is kept beside it.
The regional index is unchanged.

## Second index between countries

**Chosen after outside checks, not before.** The first index was compared with market prices and with the ICP's food PPPs ("Price levels, checked" in
RESULTS.md). Household prices held up; the first between-country index did not. This design was fixed from the reasons given there and run once, with
no other setting tried. So those checks cannot confirm it.

- **Waves**: `year_mid` from 2016.5 to 2022.99 only: 28 waves, 15 countries, 138 foods. The geometric mean of the 28 levels is 1.
- **One basket**: the weight of a food is the mean over countries of its share of purchase spending (waves averaged within a country first; GhanaLSS and
  GhanaSPS are one country). It is the same for every wave, on the foods that wave prices.
- **Odd cells count less**: `robust`, with the scale and degrees of freedom it already had.
- **Errors**: the same 300 draws as the first index, with the basket and the `robust` step redone in each. Median standard error 1.2% from clusters
  alone, 5.6% with foods resampled. Foods missing in a wave are not filled in, so waves with short lists still rest on different foods.
- **Split halves**: 96% inside the 90% range, median difference 0.015. As weak a test as before.
- **Other waves have no level here.** Their change over time is left out. Several countries change from stated to weighed units before 2018 (Mali, Niger,
  Malawi, Nigeria, Burkina Faso), and an index over time would take that for inflation.

Against the first index the levels move by 7.6% (root mean square), most in Guinea-Bissau (+21%, log), Cambodia (+17%) and GhanaLSS (-15%).

Countries that share the CFA franc; 1 is their geometric mean in that round.

| | 2018-19 | 90% range | first index | 2021-22 | 90% range | first index |
|---|---|---|---|---|---|---|
| Benin | 0.87 | 0.77 to 0.97 | 0.90 | 0.92 | 0.84 to 1.02 | 0.95 |
| Burkina Faso | 1.01 | 0.92 to 1.10 | 1.07 | 0.99 | 0.93 to 1.05 | 0.99 |
| Cote d'Ivoire | 0.98 | 0.93 to 1.03 | 0.97 | 1.01 | 0.96 to 1.06 | 0.93 |
| Guinea-Bissau | 1.05 | 0.90 to 1.22 | 0.86 | no usable wave | | |
| Mali | 0.99 | 0.94 to 1.05 | 1.08 | 1.01 | 0.95 to 1.08 | 1.11 |
| Niger | 1.11 | 1.04 to 1.19 | 1.13 | 1.08 | 1.01 to 1.15 | 1.07 |
| Senegal | 1.05 | 0.95 to 1.16 | 1.09 | 1.10 | 0.98 to 1.22 | 1.10 |
| Togo | 0.96 | 0.87 to 1.06 | 0.95 | 0.91 | 0.82 to 1.00 | 0.87 |

- **Pairs that differ by more than their own 90% range**, 2018-19 (7 of 28): Benin below Burkina Faso, Niger, Senegal and Togo; Niger above
  Cote d'Ivoire, Mali and Togo. 2021-22 (2 of 21): Niger above Benin and Togo.
- About 5 of the 49 pairs would do so by chance if all were equal. Only Niger above Benin and above Togo shows in both rounds. Do not rank the rest.
- **Benin and Togo have the weakest data in the zone**: nearly all stated units, 18 to 38 foods, 24% to 62% of purchase spending. Part of their gap
  to Niger can be this.
- Outside the zone, Cambodia (12 foods; range -32% to +47%) and Ethiopia 2021-22 (-31% to +45%) are too loose to use.

## Method of the first index

1. **Cell prices.** Steps 1 and 2 of `model.py`: household purchases only, no market price. Labels matched `exact` or `close`
   to a shared food are used. `mixed` labels, which pool unlike foods, are not. A food has a price in a country-wave
   if 5 households or more bought it in 10 lines or more. The mixed model never supplies a price for a food nobody bought.
2. **Weights.** Shares of food **purchase** spending, sample-weighted, from every paid line, also those with no usable
   kilograms. Food that households grow or receive is not in the weights. One variant adds it (below).
3. **Between country-waves.** A spending-weighted country-product-dummy. The national price of a food is the mean of its regional log
   prices, weighted by regional spending on it. Foods bought in one survey country only are left out.
4. **Between regions.** The same index, inside each country-wave, over all its foods, those of one country included. A cell counts if 5
   households bought the food there, and a region needs 5 foods that other regions price too. The spending-weighted mean of
   the regional log levels is 0. A region's level is its country-wave's level times that relative level (`rel_national`).
5. **Base.** The geometric mean over all country-waves is 1. It is no country and no year, so only ratios mean
   anything. **Adding countries changes ratios too**: going from the first 4 surveys to all 20 moved Mali over Niger from 0.97 to 1.04 in 2021-22.
6. **Time.** Every wave is in its own currency of the time. Nothing is deflated.

## Errors

300 bootstrap draws. In each stratum of n clusters, n - 1 are drawn and weights are scaled by n / (n - 1). Strata are the survey's; Region
by urban/rural where it has none. Prices and weights are redrawn together. Ranges are the estimate plus or minus 1.645
standard errors, in logs.

- **Shortcut.** Step 1 (the mixed model) is fitted once, on the full sample. Step 2 is recomputed in each draw. In 12 draws
  where step 1 was refitted too, the moves of the levels correlated 0.9997 or better with the shortcut's, and were 0% to 2% larger.
- The fast version of step 2 gives exactly the numbers of `model.py`, in all 29,815 cells.
- `lo90` and `hi90` resample the clusters **and** reweight the foods at random, so they include the luck of which foods are shared.
  `lo90_sampling` and `hi90_sampling` resample clusters only. They are too narrow to compare countries. The median standard
  errors are 6.4% and 1.5%. Neither covers wrong kilograms or unlike goods under one name.
- For regions, `rel_lo90` and `rel_hi90` are about the region's gap to its nation, clusters only; `rel_lo90_foods` and `rel_hi90_foods` also reweight foods.

## Output

| file in `$S/pm` | rows | content |
|---|---|---|
| `levels_country.parquet` | 68 | `spend_cover` is the share of all food purchase spending behind the level |
| `levels_between.parquet` | 28 | the second index; `level_first` is the first index with the same base |
| `levels_region.parquet` | 662 | `rel_national` with its own ranges; `rel_raw` uses plain regional medians. 4 small regions have no level |
| `levels_class.parquet` | 2,132 | the index inside each food group and each `icp_class`; each has its own base. Compare only rows with one `component` |
| `top_foods.parquet` | 8,088 | 25 main foods; `lo90`, `hi90` are `model.py`'s range for a market price; `hh_p25`, `hh_p75` are of household prices |

`$S/pm/levels_four/` has the same files for the first four countries alone.

20 surveys, 68 waves. Not covered: GhanaLSS before 2016-17 (no quantities), Guinea-Bissau 2021-22 (rounded quantities), EthiopiaRHS after 1997.
Panama has a national level only. GhanaSPS 2013-14 and 2017-18 and Panama 1997 have no sample weights, so households count equally.

## Mali against Niger, in francs (first index)

Price of food in Mali over Niger, one currency, same waves.

| wave | index | sampling only | foods resampled too | direct Fisher, two countries | shared foods | range over all variants |
|---|---|---|---|---|---|---|
| 2014-15 | 0.67 | 0.61 to 0.73 | 0.53 to 0.84 | 0.64 | 30 | 0.58 to 0.83 |
| 2018-19 | 0.96 | 0.93 to 0.99 | 0.83 to 1.11 | 0.95 | 74 | 0.87 to 1.13 |
| 2021-22 | 1.04 | 1.02 to 1.06 | 0.89 to 1.21 | 1.03 | 86 | 0.92 to 1.07 |

In the two later waves the two countries cannot be told apart. **2014-15 should not be used.** Niger then has only purchases
sold by a stated weight, and its millet and maize cost more than twice those of its waves before and after. With market prices the ratio is 0.80.

In 2021-22 one cell alone adds 6%: pasta in Mali comes out at nine times Niger's price, which must be a wrong weight for a
packet. When odd cells count less, the ratio is 0.95.

## What moves the levels

Root mean square change over the 68 country-waves (log; 0.05 is about 5%).

| change | rms | change | rms |
|---|---|---|---|
| only foods of narrow quality | 0.156 | stated units only | 0.045 |
| equal weights | 0.103 | without fish | 0.032 |
| without cereals | 0.083 | labels `mixed` too | 0.032 |
| one common basket for all | 0.068 | odd cells count less | 0.031 |
| GEKS-Fisher | 0.062 | own-produced and received food added to the weights | 0.024 |
| GEKS-Tornqvist | 0.061 | with visible market prices | 0.022 |
| without meat | 0.058 | without any other food group | 0.009 to 0.027 |
| plain regional medians | 0.056 | foods of one country too | 0.004 |
| `exact` matches only | 0.046 | mean of household shares as weights | 0.033 |
| without foods of wide quality | 0.033 | | |

- **GEKS and the main index disagree in four surveys** (waves averaged): GEKS puts Guinea-Bissau 18% (log) higher, Cambodia 10% higher, GhanaLSS and
  GhanaSPS 15% to 17% lower. Elsewhere the gap is 8% or less.
- **Which foods matter most, by country** (level when the food is removed, averaged over waves): Mali milk powder, local rice and pasta, 2% each;
  Niger imported rice 3%, pasta 2%; Malawi maize flour 4%, dried fish 4%; Ethiopia beef -6%; Cambodia local rice 12%;
  GhanaLSS smoked fish -14%; GhanaSPS imported rice -17%.
- Own-produced and received food is valued at the regional price, only where its quantity is stated or weighed. That is 12% (Niger
  2014-15) to 100% of such lines.

## Regions

The figures are over 658 region-waves (Panama left out).

- The median region is 3.7% above or below its nation, and 8% of regions are more than 10% away. The dearest region costs 14% more than
  the cheapest in the median country-wave.
- **Larger than sampling error**: 66% of regions lie outside their 90% range around the nation, against 10% expected by chance. With foods resampled it
  is 38%. The spread of regional levels (standard deviation, median country-wave) is 0.051, and 0.046 net of sampling error.
- **They last.** A region's relative level correlates 0.68 with that of the country's next wave (435 pairs): 0.75 or more in Benin, Cote d'Ivoire,
  Ethiopia, Mali, Senegal, Tanzania and Uganda; 0.29 in Niger. Malawi has three regions, and no correlation.
- **They are shrunk.** `model.py` pulls regional prices to the nation. Plain medians give a spread of 0.087 (0.080 net of
  error). The truth should lie between: shrinkage predicts market prices better (MODEL.md), but it hides part of the gaps.
- **Towns are dearer** than the countryside in nearly all waves: 1% to 8% inside a region in most waves, up to 14% in Malawi. This uses `model.py` on region by urban or
  rural cells, for which it was not tested.
- **Regional deflation changes real food spending little.** Purchased food per head changes by 4.1% in the median region (7.6% with plain medians). Dear regions are also
  regions that spend more (mean correlation 0.52), so the variance of log spending between regions falls by 16%, from 0.099 to 0.083. The Gini
  coefficient over people falls from 0.474 to 0.469. 30% of regions change rank, two
  thirds of them by one place; the mean rank correlation is 0.94. Only households with a usable purchase are in this block: 85% of them on average, about half in Ghana
  and EthiopiaRHS. The 45 waves with 90% or more give the same picture (between regions 0.098 to 0.081, Gini 0.482 to 0.476).

So regional differences are real, but small beside those between households. A part may be quality. A household that
spends 10% more pays at most 0.5% more per kilogram (MODEL.md), which explains 1 or 2 points of a gap, not all of it.

## Split halves

Clusters were split at random inside strata, 30 times, and everything but step 1 was redone in each half. The standard error of the difference is
twice that of the full sample.

| | inside the 90% range | median difference | correlation of the halves |
|---|---|---|---|
| country-wave level | 95% | 0.018 | |
| region relative to nation | 97% | 0.015 | 0.82 |
| the same, plain medians | 93% | 0.034 | 0.72 |

The halves agree within the stated error; the errors are somewhat too wide. **This test is weak.** It repeats the bootstrap's own logic. Shrinkage
pulls both halves to the nation, and step 1 is common to them. It cannot see a wrong weight or an unlike good, which both halves share.

## What not to trust

- **Cambodia, GhanaSPS, Togo and Burkina Faso 2014**: the level rests on 20% to 48% of food purchase spending. Cambodia has 12
  foods, GhanaSPS 14 to 18.
- **Guinea-Bissau**: GEKS is 18% away, and it falls 13% without meat.
- **GhanaLSS 2016-17**: only 7% of its purchase spending has a usable quantity (KILOGRAMS.md). `spend_cover` counts the foods, not the lines.
- **Purchases in stated units only.** Who buys by the kilogram, and in what lot, is not random. This is all of Ethiopia, EthiopiaRHS, Tanzania, Uganda, Ghana and
  Cambodia, nearly all of Benin and Togo, and Mali 2014-15, Niger 2011-12 and 2014-15, Malawi 2004-05, Burkina Faso 2014 and Nigeria
  2010-11. Where a country changes from stated to weighed units (Mali, Niger, Malawi, Nigeria, Burkina Faso), so do its levels over time.
- **Weighed units in Mali** are dearer than stated ones. Stated units alone lower Mali by about 8%.
- **Serbia, Guatemala, Panama and Cambodia against Africa**: fewer foods in common, and often not the main ones in both places.
- **Regions of Malawi**: three large ones. By district the spread is about the same.
- Regions are interviewed in different months in some surveys, so part of a gap can be season or inflation.
- The levels are for food bought, not for all consumption.

## Run

From `$S/pm`: `levels.py prep --lines household_lines.parquet household_lines_rest.parquet`, `point`, `boot --seed 1` to `--seed 10` with
`--draws 30`, `halves --splits 30`, `write`. Then, for the second index, `resample --seed 0` (halves) to `--seed 10` with `--draws 30 --splits 30`, and `between` (2 minutes). One process, about 35 minutes, 5 GB. The summary it prints holds every figure above.

| input | sha256 |
|---|---|
| `household_lines.parquet` | `6f298c1c5995ef4fd2ced4accc2971b7c9991f6b3f2f75f98a7aab91f929a95a` |
| `household_lines_rest.parquet` | `21448c85e62e8c9463c144c5da074139a6e0f99f6f536a3136f66ad8bb1e41ab` |
| `model.py` (version 2; same point estimates as version 1) | `b0bd4ad9159b39c43025fb284df9ae8f7d04fc7907cb9951ca0c74236080c8e3` |
