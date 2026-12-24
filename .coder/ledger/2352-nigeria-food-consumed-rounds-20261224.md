# 2352: `food_consumed` at the post-planting visits

Branch `sweep/nigeria-food-consumed-rounds-20261224`, stacked on `a18f24368` (the first three
visits). Contract: `docs/guide/food-consumed.md`. Counts and lists: `Nigeria/_/CONTENTS.org`,
"food_consumed". The machinery and its reuse are in
`2352-nigeria-food-consumed-20261223.md`, §2; nothing new was needed.

**Search tier used:** ripgrep and git; GitNexus is not available here.

## §1 Task, restated

Serve 2015Q3, 2018Q3 and 2023Q3 in the same layout, with the same refusals. For the four
rounds of waves 1 and 2, only write down what a missing row could mean.

## §3 Decisions

| choice | why |
|---|---|
| one block per wave, two files, each visit naming its own variables | `file:` takes per-file names; a second table or script is not needed |
| 2015Q3's 129 foods without a source have no row | the rule decided for 2016Q1; the same registry entry returns both visits' lines |
| not read as purchases, though 122 of them bought exactly the total | nobody stated the source; it would be an inference |
| 59 more 2015Q3 foods that differ from the total are served as recorded | a correction would be a guess; `CONTENTS.org` lists them |
| a metric amount gets a factor only where the World Bank's table lists that food in that unit | the label says `conversion-table`. One row has none: 2015Q3, household 140052, a litre of item 101. No 2016Q1 row changes |
| the guide names the households that said No to every food | `InterviewResult` cannot find them in 2015Q3: 20 other completed interviews are not in the food file |
| the one line missing from the 2015Q3 file is `NA` in the guide's Yes/No table | the answer is not known |
| waves 1 and 2 are not served | the task; reasons and recommendations are in `CONTENTS.org` |

## §4 Invariants

- With two files in a block, a variable that a file lacks is read as blank, not refused. The
  test therefore checks every declared name against the released columns.
- Those of the first ledger hold.

## §5 Verification

Base is `a18f24368`, cold builds in private roots.

- **Every released amount is served once** at all six visits: 85,460, 95,268 and 86,418 new
  rows; the three earlier visits are unchanged.
- **The guide's Yes/No table equals the released answers** in every cell of all six visits.
- **Own production and gifts equal `food_acquired`** on all 50,029 new rows, and
  `food_own_gift_7d` on all 18,489 of 2018Q3.
- **No other Nigeria table moves.**
- **Hashes.** Nigeria only: 26 tables and 260 wave tables; no build fingerprint.
- **Mutants.** 35 of 35 killed.
- **Cost.** 525,333 rows, warm 2.6 s, 53 MB.
