# Prior-Art Ledger — sweep-ethiopia-gross-output-20261223 (GH #2298)

**Search tier used:** ripgrep + git (GitNexus is not available on Savio).

## §1 Task, restated

Report, for Ethiopia's `crop_disposition` (section 11) and `crop_production` (section 9),
whether a household-crop's recorded uses add up to its harvest.  Report only.

Rulings (@ligon 2026-12-23; 1 to 3 are the recommendations of issue 2298):

1. From 2013-14 on, the check uses household-crops not known to be unfinished, under exactly
   that label: "not known unfinished", never "finished".
2. 2011-12: no check.  A consumption share is not a gross output.
3. 2013-14 and 2015-16 are left out for now, because their uses include planned ones
   (issue 2338 tracks them).
4. All recorded uses are summed, not only those with a price.
5. The 2018-19 write-in `NOT READY/NOT FINISHED` beside the damage question (`s9q14_os`)
   counts as known unfinished too.
6. So does the 2018-19 write-in "Not harvested/ Still on the field/will be harvested until
   yekatit 30" beside the condition of the harvested crop (`s9q07_os`).
7. A 2018-19 condition coded "other" that says "cut (but not yet piled)" (4 lines) or "not yet
   threshed" (7) in words is read as that condition.  It was this branch's choice; the
   maintainer confirmed it.

So 2018-19 and 2021-22 are built.  No served value, default, table or cache hash changes.

## §2 Existing machinery

| symbol | what it does | decision |
|---|---|---|
| `crop_valuation.gross_output_check` | #2015's check, Mali and Burkina Faso | its full / partial / none arithmetic is called, not copied; Ethiopia's rows stay out of its result |
| `crop_valuation.GROSS_OUTPUT_NOT_BUILT` | the structured record for Ethiopia | extended: which function reports which waves |
| `crop_valuation._stated_kilograms` | shipped / stated / price-implied kilograms of a use | reused for the harvest, so both sides convert alike |
| `transformations.harvest_kg_factors` | the harvest ladder | reached through the above; not edited (Ethiopia's hashes fold it) |
| `ethiopia.crop_conversion_factors(by_code=False)` | the World Bank table keyed (t, j, u) | the caller's `shipped_factors=` |
| `quantity_audit.implausible_quantities` | Site Q's verdict per row | counted, never used to drop |
| `local_tools.id_walk`, `ethiopia._eth_crop_label_map_for_wave` | household ids, crop labels | reused, so raw section 9 answers join the served rows |

## §3 Definitions in force

- *Known unfinished*: any section 9 field of the crop answers "not ready / not finished"
  (W4 `s9q12` = 7, or exactly `NOT READY/NOT FINISHED` in `s9q12_os`, 8 lines, or
  `s9q14_os`, 10 lines; W5 `s9q12g` = 1), or describes its harvest as "Not harvested/ Still
  on the field/will be harvested until yekatit 30" (`s9q07_os`: W4 371 lines with one "31"
  and one in Amharic, W5 2; ruling 6 for 370, the Amharic line and W5's by §5 decision 9).  Q12 is asked only where less was harvested than
  planted, Q14 where the crop was damaged.
- *Household-crop*: `(t, i, j)` in section 9's file or in section 11.
- *Shipped factor, stated mass, price-implied weight*: `KG_FACTOR_LAYERS`; ruling Q8-1 (a
  shipped factor only from the caller).

## §4 Invariants

- The new module is read-path and no country script imports it, so no hash moves (§7).
- Section 9 answers are read from the source file at report time: no served table has them,
  and serving them would move Ethiopia's hashes.
- A section 9 line that did not join its served row would leave an unfinished crop in the
  population.  The served harvest rows are therefore counted against the file's lines for
  every household-crop, and a difference is a reason of its own (0 today).
- Every wave the frame holds is in the summary; a wave no ruling covers is refused.

## §5 Decisions taken here (listed for the maintainer in §8)

1. A separate function, since the population, the comparator and the columns are not #2015's.
2. A harvest measured cut or unthreshed is not compared: section 9 Q7 records the condition,
   section 11 does not, and no conversion between conditions is held.
3. `harvest_kg`'s price-ratio `inferred` rung is not used on either side.
4. Zero uses against a harvest is a comparison (ratio 0): each use was asked and answered 0.
   Not for a harvest measured cut or unthreshed, which rule 2 leaves out whatever was used
   (coordinator, 2026-12-23).
5. A catch-all unit ("Other (Specify)") is never the same unit as itself.
6. A shipped factor equal to the unit's stated mass is counted as the stated mass, to one part
   in 10^6, as is the equality of two sums (the World Bank factors are 32-bit).
7. "The same table" is checked by a digest in the valuation record, over the join keys as the
   ladder compares them and the usable factors, after `_scoped_shipped_factors` (a table whose
   `country` does not match exactly serves nothing, so it says nothing).  A frame without a record is refused.  The new
   key is the only change to a valued call's `attrs`, and only when a table is passed.
8. A frame valued with `holdout=` (PR #2332) is refused rather than matched: the record holds
   counts, never ids, so this report cannot leave the same sales out.  An empty holdout passes.
9. Two extensions of ruling 6, not part of it: its text is read in W5 too (2 lines), and so is
   the one W4 line that says it in Amharic, beside the same question.  Every value label and
   write-in of sections 9 and 11 was searched; what is not read, with counts and reasons, is
   the table in `CONTENTS.org`.
10. The line guard compares quantities as well as counts.
11. A listed condition written in words beside "other" (`s9q07_os`, W4) is read as that
    condition: 4 lines cut and 7 not yet threshed (now ruling 7), and 22 threshed (still a
    choice made here).  Decision 2 then
    applies to the eleven, which move ten household-crops out of the comparison (eight without
    the table); the 22 change no comparison.

## §6 Open

- Section 11 Q3 (`s11q03a1` / `a2`, "total amount harvested in last 12 months") is a second
  harvest figure at the crop's own grain.  Not served, not used.

## §7 Measurements

On this branch with development `aa96ade8b` merged, after the reviews of `8299f4066`,
`0e25a3f91` and `805145158`, n0022 and n0128, private roots, 2026-12-23.

| | 2018-19 | 2021-22 |
|---|---|---|
| household-crops | 10,330 | 8,241 |
| known unfinished | 518 | 345 |
| compared, no table / table | 4,861 / 6,190 | 3,999 / 5,191 |
| no common unit, no table / table | 2,167 / 838 | 1,911 / 719 |
| cut or unthreshed | 1,437 | 454 |

- Each reading switched on in turn (2018-19): the table in §8; two 2021-22 lines move 343 to
  345 and no comparison.  All agree with the figures of the review of `805145158`.
- Changed since the review confirmed them: 2018-19 storage goes from 304 household-crops, 68
  (63) compared, to 306, 69 (63).  Two more lines, "dug, not removed", are now in the row "on
  the field or in the ground".
- The raw files, recounted without the module's reader, give the same count for every reason
  that needs no conversion and the same less / equal / more for the one-unit comparisons.  One
  difference: 2018-19 has two section 11 lines with no crop code and nothing reported, which
  no table serves (83 use-only household-crops in the file, 81 here).
- #2313 moves only 2021-22 with the table (759 had no common unit before).
- Against development: 14 of 14 frames equal, with `attrs` and warnings (Mali, Burkina Faso,
  Ethiopia), except that a call passed a table gains `table_digest` in its `attrs`; hashes
  0 of 575 / 2,411 / 48 / 38.  At `8299f4066` a no-op statement in `harvest_kg_factors` moved
  26 / 130 / 0 / 1, all Ethiopia's.
- Tests: 132 pass on served data (this branch's and `test_gh2015`).  77 of 77 mutants fail a
  test: 47 at `669c37283`, 5 at `69b9faa6c`, 20 at `805145158` and 5 here (the threshed
  write-in, a missing write-in column, the two refusals, the record's rulings).  One, a filled
  value reaching Site Q's judgement of the sales, cannot arise today: the valuation fills no
  sale and the screen judges each use by itself.  Its test plants one.
- Merged in a scratch clone with `sweep/crop-valuation-checks-20261223` (PR #2332, `50b4fa008`, which
  holds development `da7d36234`): 225 tests pass.
  On real data a frame valued with `holdout=` ids is refused without naming one, an empty
  `holdout=` gives the frame it gives without, and `gross_output_check` (Country and Feature
  frames) serves no Ethiopia summary and says why in `attrs`.
- Not verified: the converted comparisons were not recounted outside the module; the 2018-19
  questionnaire was read from labels and earlier `CONTENTS.org` quotes, not from the PDF.

## §8 PR body

For Ethiopia 2018-19 and 2021-22, this reports whether a household's recorded uses of a crop add up to its recorded harvest. It is a report only: no served value, default or table changes.

Resolves #2298.

`ethiopia_gross_output.household_crop_check(crop_disposition, crop_production)` returns one row per household and crop, in every wave. `gross_output_check` carries the counts in `attrs`, beside those for Mali and Burkina Faso, when it is given `crop_production`.

### The rulings (2026-12-23)

1. **The check uses household-crops "not known unfinished", never "finished".** Section 9 asks why less was harvested than planted, by field, and only where less was; "not ready / not finished" is one answer. Rulings 5 and 6 add what was written beside two other questions.
2. **2011-12 is not checked.** It records consumption as a share, and a share is not a gross output.
3. **2013-14 and 2015-16 are left out for now.** Their questions include planned uses. #2338 tracks them.
4. **All recorded uses are summed, not only those with a price.** Each row also says whether its uses are fully, partly or not valued.
5. **"NOT READY/NOT FINISHED" written beside the damage question counts as known unfinished.** It is on ten 2018-19 lines, in ten household-crops. 2021-22 has no such text.
6. **"Not harvested/ Still on the field/will be harvested until yekatit 30" counts as known unfinished.** It is written beside the condition of the harvested crop.
7. **"Cut" or "not yet threshed" written in words counts as that condition.** Eleven 2018-19 lines say so beside "other". The table under "What each reading moves" has the effect.

Rows for the three waves left out say "not checked" and why.

### What it finds

Every household-crop is counted once:

| | 2018-19 | 2021-22 |
|---|---|---|
| **All household-crops** | **10,330** | **8,241** |
| Known unfinished | 518 | 345 |
| Listed only among the uses (section 11) | 81 | 69 |
| Nothing harvested | 1,111 | 1,038 |
| Harvested, amount not recorded | 0 | 4 |
| Listed only in the harvest (section 9) | 154 | 416 |
| A use has no usable amount | 1 | 5 |
| Harvest measured cut or unthreshed | 1,437 | 454 |
| No common unit, with the World Bank factor table (without it) | 838 (2,167) | 719 (1,911) |
| **Compared, with the table (without it)** | **6,190 (4,861)** | **5,191 (3,999)** |

What the comparisons rest on, with the table:

| | compared | uses less than harvest | equal | more | median uses / harvest |
|---|---|---|---|---|---|
| **2018-19** | | | | | |
| Both recorded in kilograms | 1,116 | 108 | 791 | 217 | 1.00 |
| Both in one other unit | 3,031 | 223 | 2,362 | 446 | 1.00 |
| The unit states a weight | 483 | 97 | 167 | 219 | 1.00 |
| World Bank factor | 1,554 | 739 | 10 | 805 | 1.01 |
| Weight inferred from sale prices | 6 | 1 | 0 | 5 | 2.79 |
| **2021-22** | | | | | |
| Both recorded in kilograms | 1,370 | 188 | 926 | 256 | 1.00 |
| Both in one other unit | 1,982 | 186 | 1,538 | 258 | 1.00 |
| The unit states a weight | 451 | 148 | 136 | 167 | 1.00 |
| World Bank factor | 1,355 | 713 | 10 | 632 | 0.98 |
| Weight inferred from sale prices | 33 | 17 | 0 | 16 | 0.88 |

Where a comparison needs several conversions, it is counted under the weakest one. There is no threshold, and a difference does not say which answer is wrong.

#2313's unit names changed only 2021-22 with the table. Before it, 759 had no common unit.

Of the household-crops with nothing harvested, 184 and 147 still record a use above zero. It may come from an earlier harvest or be an error; the report counts them.

### What each reading moves

Counts for 2018-19 as each reading is added. "Compared" and "no common unit" are with the World Bank factor table, and without it in brackets.

| 2018-19 | known unfinished | compared | cut or unthreshed | no common unit | listed only in the harvest |
|---|---|---|---|---|---|
| The reason "not ready / not finished", coded or written in | 286 | 6,378 (5,005) | 1,440 | 868 (2,241) | 160 |
| Ruling 5: ten lines beside the damage question | 296 | 6,373 (5,001) | 1,440 | 868 (2,240) | 160 |
| Ruling 7: eleven lines that say "cut" or "not yet threshed" | 296 | 6,363 (4,993) | 1,450 | 868 (2,238) | 160 |
| Ruling 6: 370 lines, one of them with 31 for 30 | 517 | 6,191 (4,862) | 1,437 | 838 (2,167) | 154 |
| Our extension of ruling 6: one line in Amharic | 518 | 6,190 (4,861) | 1,437 | 838 (2,167) | 154 |

Two readings extend ruling 6 and are not part of it. They say the same in answer to the same question:
- one 2018-19 line in Amharic: "on the field, to be gathered until Yekatit 30" (my reading). Yekatit 30 is about 9 March;
- two 2021-22 lines with the ruled text. Known unfinished goes from 343 to 345, and no comparison changes.

### How it is built

1. **A harvest measured cut or unthreshed is not compared, even with no uses.** Section 9 records the crop's condition, section 11 does not, and we hold no conversion between them. The alternative is to compare them and report them apart. The harvests that are compared were recorded as threshed (3,916 and 2,839 in the two waves, with the table), picked (1,768 and 2,062), "other" (454 and 209), mixed (52 and 78) or with no condition (0 and 3). They are taken to be in the same condition as the uses, which nothing in the survey confirms. 326 and 365 of the compared household-crops also have a field where nothing was harvested.
2. **A condition written in words counts as that condition (ruling 7).** Eleven 2018-19 lines are coded "other" but say, in the form's own words, "cut (but not yet piled)" (4) or "not yet threshed" (7). Under item 1, ten household-crops leave the comparison because of them (eight without the table). Another 22 lines say "shelled/threshed". Reading them the same way is our choice, not part of the ruling, and changes no comparison.
3. **The harvest comes from section 9, as the issue proposed.** Section 11 also asks for the total harvested in the last 12 months. No table serves it; it could be a second comparison.
4. **`harvest_kg`'s weaker price-ratio weights are not used.** The alternative is to admit them as a further, weaker group.
5. **Amounts the implausible-value screen (Site Q) flags are counted, not dropped.** The alternative is to leave them out.
6. **Ethiopia has its own function.** Its rows stay out of `gross_output_check`, whose population needs a question Ethiopia does not ask.

### What "not known unfinished" can miss

- **2018-19 kept one reason of two.** The form allows two reasons per field; the released file has one. 2021-22 has an answer on each reason.
- **Fields with nothing harvested skip the question** in both waves, and their crop may not have been ready. 326 and 365 of the compared household-crops have such a field.
- **Write-ins that are not read.** I searched every value label and write-in of sections 9 and 11, in both waves, for a crop not ready, not finished, still standing or still to be gathered, and for planned uses. Besides those above, eight 2018-19 lines give "NOT READY/NOT FINISHED" as the reason for harvesting less than planted, and they count. No use is worded as planned. The main groups left out:
  - *Where the stored crop is kept (section 11).* In 2018-19, 306 household-crops have a stored amount described as on the field, on the tree, in the ground, or not yet gathered or ready, and 69 (63 without the table) are compared. 13 (11) of those say it was not yet picked, dug or cut. In 2021-22 it is 40, with 18 (10) compared. 13 of those say "on the tree" or "on the field" beside the unit of the stored amount, though they also say nothing is in storage; they are mango, chat, sugar cane, banana and lemon. I did not apply ruling 6 to them. They say where the stored part is, not what state the harvest was in; section 9 gives these crops a harvest and no sign that it was unfinished; and a cut crop can be kept on the field. Most are in Amharic, and the reading is mine and unchecked.
  - *Trees not yet bearing (2021-22).* 26 household-crops, 22 (10) compared, have a reason in Afaan Oromo that I read as "not yet bearing". There was no harvest to finish.
  - *Sold standing (2018-19).* 24 household-crops, 19 (15) compared. The buyer gathers the crop.
  - *"No transport (sold in the farm or house)".* 38 household-crops in 2021-22, 33 (27) compared, and 16 in 2018-19, 12 (10) compared. It says where the crop was sold.
  - *"Not harvested" as the unit of the year's harvest (2021-22, section 11).* 8 household-crops, none compared. Section 9 gives all eight a harvest amount.
  - *"Not harvested" as the reason for harvesting less (2021-22).* 3 household-crops, 1 compared. It does not say that more was to come.

  Ethiopia's `CONTENTS.org` has the full list with counts.

### What it refuses

Both sides must be converted alike, so it refuses:
- a factor table that is not the one the uses were valued with, or a frame valued before that was recorded. The valuation record now carries a digest of the table, and nothing else in it changes;
- a frame that has lost its valuation record;
- a frame valued with #2332's `holdout=`. The withheld sales could still weigh the harvest.

Pass the whole valued frame, not some of its households: the weights inferred from sales come from the sales in it. A sale is never given such a weight while a harvest in the same unit is, so a few household-crops have no common unit for that reason.

### Checks

- **Nothing served changes.** The default and valued results for Mali, Burkina Faso and Ethiopia, and `gross_output_check` for Mali and Burkina Faso, are identical to development's (`aa96ade8b`). A call that passes a factor table gains the table's digest in `attrs`.
- **Caches:** 0 of 575 tables and 0 of 2,411 wave tables move. A deliberate edit to `harvest_kg_factors` moves Ethiopia's, so the probe works.
- **Counts:** recounted from the raw files without this code. Every reason that needs no conversion agrees, and so do the comparisons made in one unit. The exception is two 2018-19 lines with no crop code and nothing reported, which no table serves. The converted comparisons were not checked that way.
- **Tests:** 132 pass, served data included. All 77 deliberate breakages are caught (72 of them were run on earlier commits of this branch).
- **With #2332 (`50b4fa008`, which holds development `da7d36234`):** the branches merge without conflict and 225 tests pass on them together. There, a real frame valued with `holdout=` is refused, and an empty `holdout=` changes nothing. #2332 should land first.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
