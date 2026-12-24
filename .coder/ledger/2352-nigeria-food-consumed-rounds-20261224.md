# 2352: `food_consumed` at the post-planting visits and 2013Q1

Branch `sweep/nigeria-food-consumed-rounds-20261224`, stacked on `a18f24368` (the first three
visits). Contract: `docs/guide/food-consumed.md`. Counts and lists: `Nigeria/_/CONTENTS.org`,
"food_consumed". The machinery and its reuse are in
`2352-nigeria-food-consumed-20261223.md`, §2; nothing new was needed.

**Search tier used:** ripgrep and git; GitNexus is not available here.

## §1 Task, restated

Serve 2015Q3, 2018Q3, 2023Q3 and 2013Q1 in the same layout, with the same refusals. For
2010Q3, 2011Q1 and 2012Q3, only write down what a missing row could mean.

## §3 Decisions

| choice | why |
|---|---|
| one block per wave, two files, each visit naming its own variables | `file:` takes per-file names; a second table or script is not needed |
| 2015Q3's 129 foods without a source have no row | the rule decided for 2016Q1; the same registry entry returns both visits' lines |
| not read as purchases, though 122 of them bought exactly the total | nobody stated the source; it would be an inference |
| 59 more 2015Q3 foods that differ from the total are served as recorded | a correction would be a guess; `CONTENTS.org` lists them |
| a metric amount gets a factor only where the World Bank's table lists that food in that unit | the label says `conversion-table`. One row has none: 2015Q3, household 140052, a litre of item 101. No 2016Q1 row changes |
| the guide names the households that said No to every food | `InterviewResult` cannot find them in 2015Q3: 20 other completed interviews are not in the food file |
| foods with no answer recorded (71 in 2013Q1, one in 2015Q3) come from a registry entry, `answer-not-recorded` | a missing row must not be read as No, and a list in a guide cannot be used by code |
| a visit without that entry refuses a blank answer and an incomplete list of foods | otherwise a new hole would read as No |
| 2013Q1's kg, g, l and cl get the unit's own scale, labelled `metric-unit` | its table has no metric rows, and 74% of the amounts are metric. They are not estimates. `food_acquired` leaves them blank |
| 2013Q1 cells whose `g_cl` flag is read the other way are labelled `conversion-table-rescaled` | the number is the table's, the scale is the library's reading (issue 1502) |
| 2010Q3, 2011Q1 and 2012Q3 are not served | the task; reasons and recommendations are in `CONTENTS.org` |

## §4 Invariants

- With two files in a block, a variable that a file lacks is read as blank, not refused. The
  test therefore checks every declared name against the released columns.
- Those of the first ledger hold.

## §5 Verification

Base is `a18f24368`, cold builds in private roots.

- **Every released amount is served once** at all seven visits: 77,282, 85,460, 95,268 and
  86,418 new rows; the three earlier visits are unchanged.
- **The guide's Yes/No table equals the released answers** in every cell of all seven visits.
- **Own production and gifts equal `food_acquired`** on all 63,652 new rows, and
  `food_own_gift_7d` on all 18,489 of 2018Q3.
- **No other Nigeria table moves.**
- **Hashes.** Nigeria only: 26 tables and 260 wave tables; no build fingerprint.
- **Mutants.** 53 of 53 killed.
- **Cost.** 602,615 rows, warm 2.7 s, 59 MB.
