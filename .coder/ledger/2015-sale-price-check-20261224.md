# Prior-Art Ledger: sale prices compared with other sellers (issue 2015)

> Branch `sweep/sale-price-screen-20261224`, from development `386da1360`. Inherits
> `sweep-crop-disposition-value-20261222.md` and `sweep-crop-valuation-checks-20261223.md`.

**Search tier used:** ripgrep+git floor (GitNexus unavailable on Savio).

## §1 Task, restated

Maintainer rulings, 2026-12-24, on `proposal-own-sale-prices.md` (choice 1, 10x both ways):

- a sale priced more than 10x above or below the median of at least three OTHER households
  prices nothing: its own household's uses are blank and counted, and nobody else reads it;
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
| Ethiopia | 384 (392 rows marked: 144, 248) | 363, 0 | 569.5 m | 113.9 m |
| Mali | 24 (9, 15) | 29, 0 | 1,006.7 m | 1,013.4 m |
| Burkina Faso | 21 (5, 16) | 26, 13 | 527.8 m | 529.5 m |

Ethiopia's section 12 sales donate through `crop_production`; the table's own copies are judged so
that their rows say so, but never donate. 191 of the 384 are the table's own, 193 section 12's; 201
copies are marked. Nine copies have no failing twin (eight none among the donors' rows, one a twin
that may not donate) and one twin no marked copy, so no marked sale prices anything (`twin.py`).

Uses priced from fewer than three sellers: 6,878, 4,643, 200, 883, the proposal's counts,
all at the national step with fewer than ten sales.
Differences from the proposal's trial: it did not judge Ethiopia's section 12 sales (256 uses
there, 363 here), let sacks with the F4 signature vote per kilogram (Mali, 25 sales and 30 uses),
and kept the old weights (Uganda, 3 uses: with a new
weight their household's own failing sale per kilogram is what would have priced them).

The "before" frames are of `74df2a8fd`; between it and `386da1360` the valuation changed only in
how its input rows are stored, and the default tables are equal.

**Probably true prices left out.** Sellers are compared nationally. Marked sales within 10x of
the median of at least three other households of the same cluster (`local.py`): Ethiopia 123 of
392 (most of them chat; median ratio to the neighbours 0.94), Uganda 26 of 877 (median ratio 0.11, at
the band's edge), Mali and Burkina Faso 0. They blank 111 uses in Ethiopia (0.58 m birr, 0.5% of
the new total) and 11 in Uganda. Sparing a sale its neighbours support would keep them; not ruled, not built.

**Not caught.** A sale is judged per unit first. Where that price is ordinary and the recorded
kilograms are not (Mali: 15 sacks of 100 kg, 5 kg), the price per kilogram is absurd and prices the
household's uses in other units: 18 uses in Uganda (1.2% of the value), 7 in Mali (0.5%), 6 in Burkina Faso
(0.7%), 0 in Ethiopia, counted as own prices more than 10x above three or more others per
kilogram. Judging the price per kilogram as well would catch these; not ruled, not built.

## §6 Proof

- Default tables of Uganda, Ethiopia, Mali and Burkina Faso, built cold: `assert_frame_equal` to
  the base frames, attrs too. In the valued frames the index, every sale row and every reported or
  zero value are equal, and no use gains a value.
- Hashes against `386da1360`: 0 of 586 table, 0 of 2,483 wave, 0 of 53 build and 0 of 38 import
  fingerprints move.
- 13 mutants of `crop_valuation.py`, all killed: band 100x; low side off; two and four others;
  own household votes; failing sales still donate; a failed use takes the median; no any-state
  step; F4 kilograms vote; withheld sales judged; each mark off; implied weights read failing sales.
- Moved pins: coverage, price-implied kilograms, gross-output classes (`test_gh2015_*`) and the
  Ethiopia harvest check without a table (`test_gh2298_*`: 24 and 17 household-crops more compared).

Scripts: `/global/scratch/users/ligon/tmp/sue-compute/scripts-r28/ngc8/` (`spsframes.py`, `sps.py`,
`spsmut.py`, `ethpin.py`, `local.py`, `twin.py`); frames in `out/sps/`, base frames in `out/osp/`.
