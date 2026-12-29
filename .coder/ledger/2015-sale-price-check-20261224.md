# Prior-Art Ledger: sale prices compared with other sellers (issue 2015)

> Branch `sweep/sale-price-screen-20261224`, from development `386da1360`. Inherits
> `sweep-crop-disposition-value-20261222.md` and `sweep-crop-valuation-checks-20261223.md`.

**Search tier used:** ripgrep+git floor (GitNexus unavailable on Savio).

## §1 Task, restated

Maintainer rulings, 2026-12-24, on `proposal-own-sale-prices.md` (choice 1, 10x both ways):

- a sale priced more than 10x above or below the median of at least three OTHER households
  prices nothing: its own household's uses are blank and counted, and nobody else reads it;
- approved by the maintainer on 2026-12-24: a sale is kept when its price is within 3 times of the
  median of at least three other households in its cluster;
- a use priced from fewer than three sellers keeps its value and is counted under its own name.

## §2 Existing machinery

| symbol | path | use |
|---|---|---|
| `SURVEY_KG_PRICE_BAND` (0.1, 10) | `quantity_audit.py` | reused: the library's band for a price comparison (#1559) |
| `_other_sellers` | `crop_valuation.py` (#2263) | reused as it is: one vote per household, own household left out |
| `_median_ladder`, `_own_prices` | `crop_valuation.py` | reused; their donors lose the failing sales |
| `median_price_valuation` | `transformations.py` | not touched: country hashes fold it |
| `audit_quantities` (Site Q) | `quantity_audit.py` | not extended: it judges against a p90, finds no low price, and leaves UGX 1.9 billion more in Uganda |

## §3 Definitions

- Comparison, first that has three others: same wave, crop, state and unit; same wave, crop and
  state per kilogram; same wave and crop per kilogram. The last only judges, it never prices.
- Kilograms are the record's own or a stated mass, never a factor the caller passes, so
  `shipped_factors=` moves no verdict. A sale with the F4 sack signature has no price per kilogram.
- The verdict is on sales; `valuation_caution` names it. `valuation_withheld` names the blank uses.

## §4 Choices

- A use whose own failing sale would have priced it is blank even where the same household has
  no other sale; where it has another sale that passes, that one prices it.
- A sale Site Q flags still leaves its household's uses to the median (ruling Q6, #2263). A
  price-flagged sale does not. The two rulings differ; both are applied as given.
- Sales of a household under `holdout=` neither vote nor are judged: a holdout must predict.
- `ethiopia_gross_output.py` weighs a harvest without the failing sales, as the uses are weighed.
- The neighbours are judged on the basis that failed the sale (per unit, else per kilogram), same wave,
  crop and state, one vote per household. They vote even if their own sales fail, or a
  cluster with its own price level could not come back; sales Site Q rejects do not vote. A household
  with no cluster has no neighbours. Kept sales are ordinary sales: they are in every median, carry no mark,
  and are counted (`donors.kept_by_neighbours`, and the same in Ethiopia's section 12 record).
- A failing sale also votes in the country medians that judge the others. If it did not, the reviewer
  counts 51 other verdicts in Uganda, 45 in Ethiopia, 1 in Burkina Faso, most of them "not compared".
- `value_disposition` refuses a frame of several countries (it pooled their prices; the only caller,
  `Country`, passes its own frame).
- Within 3 times and not 10: at 10 the rule kept all 26 Ugandan sales that no neighbour's median came
  within 3 times of, and 51 more rows in Ethiopia, teff at 100 times the country's price among them;
  one or more of those spread coffee's prices per kilogram again, and 262 uses lost their weight.
- Failing sales leave the price-implied weights too. That step refuses a crop or unit whose prices
  spread more than 10x, and one absurd sale is often the whole spread (Burkina Faso sorghum per kilogram: 91x
  to 5x with one sale out). More uses get kilograms: Uganda 5,259, Burkina Faso 1,420, Ethiopia
  572, Mali 0, none loses them. In all but one of the 40 new cells the spread falls below 10x on
  the side that was too wide. The other (Uganda 2013-14, fresh cassava per 20-litre tin, 34 uses,
  125 kg a tin) is not explained by my rebuild of the gate, and its weight is wrong; those uses
  are valued per tin. A few new weights also change which price is used, own or median per
  kilogram for a thin median per unit: 518 uses in Uganda, 213 in Ethiopia, 282 in Burkina Faso.

## §5 Results

| | sales failing (high, low) | uses blank (own, only failing) | total before | after |
|---|---|---|---:|---:|
| Uganda | 877 (363, 514) | 631, 47 | 31.74 bn | 9.06 bn |
| Ethiopia | 319 (321 rows marked: 100, 221) | 321, 0 | 569.5 m | 114.2 m |
| Mali | 24 (9, 15) | 29, 0 | 1,006.7 m | 1,013.4 m |
| Burkina Faso | 21 (5, 16) | 26, 13 | 527.8 m | 529.5 m |

Ethiopia's section 12 sales donate through `crop_production`; the table's own copies are judged so
that their rows say so, but never donate. 161 of the 319 are the table's own, 158 section 12's.
Without the neighbours 384 sales failed, 193 of them section 12's, and 201 copies were marked: nine copies have no failing twin (eight none among the donors' rows, one a twin
that may not donate) and one twin no marked copy, so no marked sale prices anything (`twin.py`).

Uses priced from fewer than three sellers: 6,878, 4,643, 200, 883, the proposal's counts,
all at the national step with fewer than ten sales.
Differences from the proposal's trial: it did not judge Ethiopia's section 12 sales (256 uses
there, 363 here before the neighbours), let sacks with the F4 signature vote per kilogram (Mali, 25 sales and 30 uses),
and kept the old weights (Uganda, 3 uses: with a new
weight their household's own failing sale per kilogram is what would have priced them).

The "before" frames are of `74df2a8fd`; between it and `386da1360` the valuation changed only in
how its input rows are stored, and the default tables are equal.

**What the neighbours keep.** Ethiopia 71 rows (65 sales; 69 rows chat, 2 teff), 42 uses, 0.32 m birr;
Uganda, Mali and Burkina Faso none. The chat cluster 130101088801304 of 2013-14: ten sales, all marked
without the exception; nine kept, the tenth (6 kg for 37,600 birr) 14 times its neighbours' median.
Known limit: teff in cluster 070205088801302, 2015-16. Three of five sellers report about the price of
a quintal as that of a kilogram (650, 700, 1,400 birr against 12.5 and 15). The first two are kept,
with 165,500 birr of uses (0.14% of the total, half of what the neighbours bring back); the third
is not. No special rule. Uganda's half-kilogram tins of 2013-14 are not touched: they already pass.

**Not caught.** A sale is judged per unit first. Where that price is ordinary and the recorded
kilograms are not (Mali: 15 sacks of 100 kg, 5 kg), the price per kilogram is absurd and prices the
household's uses in other units: 18 uses in Uganda (1.2% of the value), 7 in Mali (0.5%), 6 in Burkina Faso
(0.7%), 0 in Ethiopia, counted as own prices more than 10x above three or more others per
kilogram. Judging the price per kilogram as well would catch these; not ruled, not built.

## §6 Proof

- Default tables of Uganda, Ethiopia, Mali and Burkina Faso, built cold: `assert_frame_equal` to
  the base frames, attrs too. In the valued frames the index, every sale row and every reported or
  zero value are equal, and no use gains a value.
- After the neighbour rule all four were built again. Uganda equals a build of `9ac9b0e02` (without the
  rule) cell for cell, Mali and Burkina Faso their frames without it; the attrs count 0 kept sales.
- Hashes against development `98642e781`: 0 of 588 table, 0 of 2,495 wave, 0 of 54 build and 0 of 38
  import fingerprints move.
- 24 mutants of `crop_valuation.py`, all killed: band 100x; low side off; two and four others;
  own household votes; failing sales still donate; a failed use takes the median; no any-state
  step; F4 kilograms vote; withheld sales judged; each mark off; implied weights read failing sales;
  two and four neighbours; neighbours from any cluster, at 10 times, at any distance; no cluster pooled as
  one; nobody kept; only passing neighbours vote; any basis supports; a sale with an impossible quantity
  judged; a frame of several countries accepted.
- Moved pins: coverage, price-implied kilograms, gross-output classes (`test_gh2015_*`) and the
  Ethiopia harvest check without a table (`test_gh2298_*`: 24 and 17 household-crops more compared).

Scripts: `/global/scratch/users/ligon/tmp/sue-compute/scripts-r28/ngc8/` (`spsframes.py`, `sps.py`,
`spsmut.py`, `ethpin.py`, `local.py`, `twin.py`); frames in `out/spf/`, without the
neighbours in `out/sps/` and `out/spr/`, base frames in `out/osp/`.
