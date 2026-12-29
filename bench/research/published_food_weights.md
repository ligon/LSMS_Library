# When a different round publishes a weight for the same unit

For [#2484](https://github.com/ligon/LSMS_Library/issues/2484), I would
try a **compatible published weight ahead of both price estimates** when
the goal is physical kilograms. A separately published figure predicted
a held-out regional weight better in both Malawi and Nigeria, even where
the food had its own purchase ratio. The two surveys do not establish
that containers keep their size everywhere. The option is explicit and
the library default stays the same.

## What changes in Malawi

Malawi's 2004–05 survey (IHS2) has no conversion table. For a matching
food, unsized unit and household region, the closest later schedule is
IHS3 (2010–11, Appendix D). These are the three examples from the issue.
All figures are kg per native unit.

| Food and unit in 2004–05 | Reports | Current price estimate | IHS3 North | Central | Southern |
| --- | ---: | ---: | ---: | ---: | ---: |
| Tanaposi Rape, bunch | 3,962 | 0.067 | 0.35 | 0.42 | 0.28 |
| Onion, bunch | 745 | 0.067 | 0.25 | 0.31 | 0.29 |
| Banana, piece | 3,628 | 0.100 | 0.17 | 0.16 | 0.18 |

Summing the converted lines in each row of the table gives the following
unweighted totals. Other units of each food are outside these sums.

| 2004–05 reports | Current kg | Borrowing first, kg |
| --- | ---: | ---: |
| Tanaposi Rape, bunches | 2,725.60 | 14,155.96 |
| Onion, bunches | 97.80 | 424.63 |
| Banana, pieces | 5,437.20 | 9,230.43 |

The 2019–20 figures for these examples agree to two decimals. Treating
the two schedules as independent evidence would overstate confidence.
And the 2004–05 prices offer a warning. Dividing the median paid per
bunch by the median paid per kg gives 10/36 = 0.278 kg for onion but
3/50 = 0.060 kg for rape. There are only 4 and 10 kg purchases respectively.
Neither the ratios nor the transferred weights tell us what a 2004–05
bunch actually weighed.

```python
import lsms_library as ll

policy = ll.Metrology.ladder(inference=["published", "median_price_ratio"])
rows = ll.Country("Malawi").food_acquired(
    waves=["2004-05"], units="iu", metrology=policy)
print(rows.groupby(["iu_source", "iu_rung"]).size())
```

This policy substitutes a weight on **83,135 of 176,192** reports. Of
these, 43,381 would use the food's own purchase ratio and 39,754 would
use the ratio across foods. For the latter group alone, request
`["item_unit", "published", "median_price_ratio"]`. Both orders change
the source on all 8,335 example reports. Neither increases coverage here.
There are still 1,258 unresolved reports with the full back-up ladder.

The live reader uses the target household's 2004–05 region. It matches
only IHS3 codes 08, 09, 10, 16, 17 and 21 (Bunch, Piece, Heap, Cup, Tin
and Basin). It preserves sizes, leaves unmatched geography alone and
never averages household ratios. The new values are in `Quantity_iu`
with `iu_source="borrowed"` and `iu_rung="published/2010-11"`. The
survey fields, including `Quantity_kg` and `Derivation`, stay intact.
Malawi's separate 2024–25 borrowing rule is unchanged.

## Held-out schedules

Remove the held-out survey totals before running the existing live price
ladder. Retain counts and expenditures, including those of the target
round. Compare predictions on the same cells, one observation per food,
unit and region, conditional on the price rung that would actually serve
the cell. The food-specific rung includes `item_unit_tight`.

For a prediction *p* and reference factor *k* the error is ln(*p* / *k*).
The table shows **price estimate → published weight**. The median absolute
error measures distance from the reference. MAD measures dispersion
around the median signed error. The 90th percentile is of absolute error.

| Reference and price rung | Regional cells | Median absolute error | MAD | 90th percentile |
| --- | ---: | ---: | ---: | ---: |
| Malawi, food-specific | 203 | 0.580 → 0.325 | 0.582 → 0.285 | 1.540 → 0.826 |
| Malawi, across foods | 161 | 1.030 → 0.306 | 0.647 → 0.303 | 2.871 → 0.942 |
| Nigeria, food-specific | 129 | 0.390 → 0.228 | 0.387 → 0.228 | 1.061 → 0.846 |
| Nigeria, across foods | 247 | 0.709 → 0.236 | 0.485 → 0.239 | 1.856 → 0.933 |

Giving each food-unit pair one vote also favors borrowing. Take the
median absolute error across regions for each method within a pair.
Borrowing wins for 53 of 74 food-specific pairs in Malawi and 23 of 36
in Nigeria. Against the across-food estimate it wins for 44 of 55
and 75 of 94, respectively. These comparisons are descriptive. Pairs
can share prices or survey methods.

**Malawi.** Predict IHS3 from IHS5 (2019–20). Hide every use of the
IHS3 schedule in 2010–11, 2013–14 and 2016–17. Require a unique food,
unit and region in each table, the same normalized unit code and an
observed IHS3 total that reproduces the printed factor. Exclude IHS5
“other, specify” codes. Multiple codes mapping to one preferred label
can otherwise collapse distinct plates or pails.

Of 588 common regional cells, 546 have an observed IHS3 application.
Exclude an entire food-unit pair if any matched region has identical
figures at two decimals. This
sensitivity check leaves 364 cells in the table above. Equal figures
could reflect reuse or coincidence. Restricting further to units used
by the proposed rule leaves 44 food-specific cells (0.683 → 0.172)
and 49 across-food cells (0.808 → 0.312). These are medians of absolute
log error. None of the restrictions proves independence.

**Nigeria.** Use both 2012Q3 and 2013Q1 national conversion tables
(W2), checking all 32,770 observed applications against the decoded
tables. Use the 534 distinct national entries to predict the 2,247
zonal cells observed in W3 (2015Q3 and 2016Q1). Hide both
W3 rounds' kg together and omit later rounds with line-level factors.
The reference is the unique survey kg per native unit in a zone across
the two W3 rounds. Exclude 16 matches where W2 gives a liquid conversion,
leaving 376 of 392 common cells. Excluding all derica sizes too gives
0.390 → 0.220 on 101 food-specific cells and 0.647 → 0.124 on 152
across-food cells.

The overlap here is milk cup, cigarette cup, paint rubber and three
derica sizes. None establishes whether a W2 “piece” has the same
meaning in 2010Q3. The live option therefore makes no Nigerian transfer.

## How often could this come up elsewhere?

Among 22 countries declaring `food_acquired`, 20 returned 13,924,085
reports. Nepal and Peru lacked a configured wave source or country
builder. They are outside the denominator. Of the 20, seven supplied
`Quantity_kg`. The other 13 contributed no observable applications of
a published schedule in these data.

Count positive local-unit reports with no usable survey kg, screened by
the live reader's unit and country exclusions. Look for the same preferred
food and unit with a schedule applied in another round of the same country.
Count each gap once. **Only elsewhere** excludes cases with any such
application in the target round as well. The last two columns split that
stricter count by the current `food_kg_factors` price rung.

| Country | Another round | Only elsewhere | Food-specific | Across foods |
| --- | ---: | ---: | ---: | ---: |
| Benin | 1,548 | 0 | 0 | 0 |
| Burkina Faso | 6,719 | 5,758 | 5,652 | 106 |
| Mali | 1,001 | 0 | 0 | 0 |
| Niger | 3,106 | 3,102 | 1,807 | 1,295 |
| Nigeria | 2,044 | 2,044 | 679 | 1,365 |
| Senegal | 130 | 0 | 0 | 0 |
| **Outside Malawi** | **14,548** | **10,904** | **8,138** | **2,766** |
| Malawi | 187,712 | 176,795 | 123,479 | 53,311 |

Five Malawi reports in the stricter count have no price estimate.
This screen counts **applications** including reuses of one release in
several rounds. In Malawi these are IHS3 and IHS5 and their documented
reuses. In Nigeria only the W2 and W3 conversion keys qualify. In the
five EHCVM countries the national unit-weight key must be present.
The older-wave exclusions in #1452 remain in force.

Matching labels alone can overstate transferability. In addition, a
schedule can contain entries unused in its own round. For instance,
the full Nigerian W2 tables match 2,258 “piece” reports in 2010Q3,
of which only 1,274 have an observed W2 application. This is a separate
table lookup and should not be added to the Nigerian row.

## Reproduce

From a checkout with survey access, run the following command. The
[driver](published_food_weights.py) prints aggregate results only.
The [ledger](../../.coder/ledger/2484-food-weight-waves.md) lists source
conventions, existing exclusions and tests.

```sh
PYTHONPATH=. LSMS_BUILD_WORKERS=1 python -m bench.research.published_food_weights
```
