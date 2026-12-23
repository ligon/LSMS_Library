# Prior-Art Ledger — sweep-ethiopia-gross-output-20261223 (GH #2298)

**Search tier used:** ripgrep + git (GitNexus is not available on Savio).

## §1 Task, restated

Report, for Ethiopia's `crop_disposition` (section 11) and `crop_production` (section 9),
whether a household-crop's recorded uses add up to its harvest.  Report only.

Rulings (@ligon 2026-12-23, the three recommendations of issue 2298):

1. From 2013-14 on, the check uses household-crops not known to be unfinished, under exactly
   that label: "not known unfinished", never "finished".
2. 2011-12: no check.  A consumption share is not a gross output.
3. 2013-14 and 2015-16 are left out for now, because their uses include planned ones.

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
  (W4 `s9q12` = 7; W5 `s9q12g` = 1), asked only where less was harvested than planted.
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
6. A shipped factor equal to the unit's stated mass is counted as the stated mass.

## §6 Open

- Section 11 Q3 (`s11q03a1` / `a2`, "total amount harvested in last 12 months") is a second
  harvest figure at the crop's own grain.  Not served, not used.

## §7 Measurements

On this branch with development `aa96ade8b` merged, n0022, cold private roots, 2026-12-23.

| | 2018-19 | 2021-22 |
|---|---|---|
| household-crops | 10,330 | 8,241 |
| compared, no table / table | 5,007 / 6,381 | 3,999 / 5,191 |
| no common unit, no table / table | 2,247 / 873 | 1,911 / 719 |
| cut or unthreshed | 1,440 | 454 |

- The raw files, recounted without the module's reader, give the same count for every reason
  that needs no conversion and the same less / equal / more for the one-unit comparisons.
- #2313 moves only 2021-22 with the table (759 had no common unit before).
