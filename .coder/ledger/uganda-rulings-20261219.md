# Uganda rulings U1-U17, 2026-12-19 (@ligon, by AskUserQuestion)

The questions are section G of the sweep's decision packet
(`/global/scratch/users/ligon/tmp/sue-compute/backlog-20261218/packet/DECISIONS.org`),
which restates every Uganda question left open by PR #2170 (`cefc5faa7`). This file is the
tracked record of the answers. "OVERRIDE" marks an answer that departs from the recommendation
put to the maintainer.

## G1. Shipped in #2170 as defaults

- U1, #2142, 3 out-of-sample households (22 `plot_labor` rows, 332 days, `v` missing) ::
  Keep serving, warned and counted. The `LSMS_READ_STRICT` lever stays red for Uganda `plot_labor`.
- U2, #2142, one "Yes, worked" visit-B plot with no day count ::
  Leave it (built NA, then dropped by `dropna(how='all')`), documented.
- U3, #2142, the per-member day sum :: OVERRIDE. Register it as a derivation, framework-wide:
  a framework-level `plot_labor` entry, stamped country by country at each country's next
  re-warm. Needs `Derivation` declared optional for `plot_labor` in `lsms_library/data_info.yml`.
- U4, #1988, seed by visit :: OVERRIDE. Drop the visit-B copy, as a registered derivation: a
  planting reported in both visits with the same quantity, unit and planting month and year is
  counted once (467 such plantings with a full date; 68,357 kg counted twice today).
  Follow-up, ruled 2026-12-19: the copy leaves `plot_inputs` itself, as a registered deletion
  recoverable through `derivation_inputs`; `seed_kg` follows.
- U5 (i), #2122, the 2019-20 purchase-quantity unit :: Document only; no purchase-unit column.
- U5 (ii), cross-country :: Keep `volume_as_mass=True` (1 L = 1 kg) as the default for
  `nitrogen_kg` / `fertilizer_rate`; document it.
- U6, #2151, 2009-10 visit year :: First answer, verbatim: "See if possible to verify date by
  referencing interview date or similar." Checked (evidence below); then ruled: map 2009-10 as
  A = (2009, season 1), B = (2009, season 2).
- U7 (i), #637 :: Serve `Purchased` NA where merged seed rows disagree (3 groups).
- U7 (ii), #637 :: Fix: take the unit from the quantity-bearing row (2 rows of 2018-19 coffee).

## G2. Builder changes (one Uganda re-warm, same release as #2155)

- U8, #2129 :: Wire 2009-10 Q6d as `KgFactor`, on condition that the before/after shows the
  reported-factor screen and the Q5 ceiling reject the 138 reports that disagree by more than
  10x and the year-like ones; otherwise stop and report.
- U9, #2101 :: Optional `MeasuredArea` on `plot_features` (GPS only, NA when absent); `Area`
  unchanged; declared once in `data_info.yml`.
- U10, #2153 :: Optional `harvest_status` on existing `crop_production` rows; no status-only rows.
- U11, #2123 :: Optional `Value_purchased` (monetary) on `plot_inputs`; the purchase-above-use
  check goes into the shared sale/use diagnostic (A5).
- U12, #2146 :: 2015-16 sold kg factor as a raw `KgFactor_sold` column.
- U13, #2152 :: 2005-06 household-by-crop harvests (AGSEC7A/B) in `crop_production` with
  `plot_id='Farm-level'`, never joined to the plot roster.
- U14, #2068, 2011-12 ages of 99 :: OVERRIDE. Blank (serve NA) the 108 Age-99 rows whose birth
  year is blank or 9999; keep the 8 with a recorded birth year. No document names 99 as an
  unknown age (questionnaire: "IF LESS THAN ONE YEAR, WRITE 0"; manual T2Q5: estimate, never
  blank); the evidence is the distribution (116 at 99 against 0-3 at each of 94-98). A decode
  conditional on another column, so a registered derivation in the roster build.
- U15, #2126, 2018-19 parcels marked unchanged with no area :: OVERRIDE. Verbatim: "I think we
  go ahead and build a registered carry-forward; no additional clarification from WB required.
  We will want some checks if possible (are other plot features similar across visits?)"
  The `farm_size` coverage report (option b, every country) was not chosen.
  Follow-up, ruled 2026-12-19: an unchanged parcel that does not link, or links to an earlier
  parcel with no area, stays NA and is counted in a warning and `attrs`. Report the link rate
  and the feature-agreement checks before building.
- U16, #2108 :: A design note for one cross-country `crop_disposition` table (with #2015)
  before any code.

## G3. Cross-country

- U17 = A1, #2115, the hire gate (binds Tanzania and Uganda) :: (c). Reported days win; a No
  gate fills 0 only where every day field is blank; each gate-implied 0 carries a registered
  `Derivation` key; contradictions are counted (count first).

## G4. Tracker

- Close #1987, #1989, #2149, #2103 now, with a comment (fixed on `development`, ships in the
  next release). Narrow #2122, #2142, #2151, #2092, #1988; open one issue for the parallel-test
  `_UnprovedUgandaCropWave` errors; a one-line ruling note on each other ruled issue. Drafts
  shown and approved 2026-12-19.

## G5. Follow-up rulings, 2026-12-20 (@ligon, by AskUserQuestion)

Asked after the two implementation lanes reported. Each answer was the recommended option
unless marked OVERRIDE.

- U8, #2129 :: The condition failed: the screen rejects 92 of the 138 reports more than 10x
  from the unit's stated mass and passes 46 (16 report 1 kg per 100 kg sack). Ruled: serve
  2009-10 Q6d as a RAW column that the kg ladder does not read (no served kg moves), and file
  a separate issue for a screen rule rejecting a reported factor more than 10x from a stated
  mass, in every country, measured across the corpus before it lands.
- U15, #2126 :: The checks failed: the release has none of the preloaded parcel attributes for
  unchanged parcels; owned versus use rights disagrees on 16% of linked parcels (52% of
  use-rights ones); a parcel-ID match predicts no better than another parcel of the same
  household. OVERRIDE (recommended was "leave NA"): a HOUSEHOLD-level carry-forward instead of
  a parcel link. The construction is to be designed and counted before it is built.
- U14 side effect :: Serving Age NA drops 35 of the 108 people (28 households, 2011-12) from
  household size, because `roster_to_characteristics` leaves a person with no age out of every
  count. OVERRIDE (recommended was "accept and file a cross-country issue"): fix household
  size in the Uganda rulings PR, so an age-unknown member counts in size. A cross-country
  served-value change, measured in every country.
- 2005-06 crop visits :: Accept the lane's reading from the questionnaire headings,
  A = (2004, 2), B = (2005, 1).
- Labour lane, #2115 / #2142 (binds Tanzania and Uganda) ::
  - Q1: rule (c) applies to the Uganda FAMILY gate too (2009-10 and 2010-11 worker count):
    reported days win, gate-implied zeros keyed, contradictions keyed as overruled.
  - Q2: 2019-20 roster plots where every member answered "No" carry the gate key.
  - Keys renamed gate-neutral: `::plot_labor::gate-zero`, `::plot_labor::gate-overruled`.
  - Q3: the five hired rows with "No", no days and a wage stay as served.
  - Q4: the lane's three choices accepted (a third key counts contradictions; Tanzania fills a
    blank hired wage with 0 only on gate-zero rows; "No" then recorded zeros served 0 with no
    gate key).
  - Q5: Tanzania: add a family row of 0 days, keyed gate-zero, where all three task gates
    (`ag3a_72a` / `72e` / `72i`) say "No" (94 rows, 14 in 2019-20 and 80 in 2020-21).
  - Q6: the five Uganda 2019-20 roster plots served 0 from "No" members, with the other
    members blank, are keyed gate-zero too (five keys, no values).
- Process, rule 0a :: The tiered update-merge rule (`DECISIONS.org` 0a).

## Evidence for U6 (interview dates, read 2026-12-19)

- GSEC1 `h1bq2a/b/c` by `visit`: visit 1 2009-09 to 2010-02 (1,499 households); visit 2
  2010-03 to 2010-08 (1,432); visit 3, "Interviewed in Oct-Dec 2010 in 1 Visit", 44 households
  (26 in AGSEC5A, 25 in AGSEC5B).
- AGSEC1 `a2aq1`: "During the last completed cropping season (Jan - June. 2009)".
- AGSEC5A and 5B both label their harvest questions "the first season of 2009"; the DDI
  (pp. 103-110) says 5A "first season of 2010", 5B "second season of 2010".
- 2010-11, whose A = (2010, 1), B = (2010, 2) is verified from its own documents, interviewed
  2010-10 to 2011-09: the same design one year later.
- So the DDI's 5B season (July-December 2010) had not been harvested when 2,323 of the 2,348
  5B households were interviewed. Limit: no AGSEC file carries its own visit date.
