# Nigeria 2023-24 hired labour in `plot_labor` (GH #2005)

Base 864f6fc01.  Ruling (adopted): serve the hired days alone, once the
reference period is confirmed.

## What was reused
- `_mwc_days`, `_hired_cash` (`nigeria.py`): the workers x days and pay sums of
  W1-W4.  W5 has the same questions under indexed names.
- The derivation registry.  A value whose window is not what its name implies
  carries a key; an answer that is not served is an entry with `rows: 0`.  No
  new warning, attribute or index level.
- `::plot_labor::workers-times-days` (#2142) on all 3,434 rows, joined with
  `union_keys`.  Its entry spoke of a conflict with the printed form; for
  Nigeria there is none, and the entry now says so.  2010-11 to 2018-19 have
  the same product and get the key under #2142.
- `source` already says hired; no level says "partial".

## What the documents say
Quoted in `Nigeria/_/CONTENTS.org`, "2023-24 hired labour (GH #2005)" and in
`Nigeria/_/derivations.yml`.  Read: both agriculture forms, both interviewer
manuals, the BID (5.1 and its list of question changes), the 2010-11 to
2018-19 forms.

## Findings beyond the issue
1. The window differs by plot: 710 of 3,434 are counted from the last phone
   call: `mm_plot` = 1 (`secta1_harvestw5`) and a `last_interview_plot` that is not
   the planting visit (`ppVisitDate`, `secta_harvestw5`).  `mm_plot` alone gave
   712; household 189131, plots 1 and 2, shows the planting visit (review of e96b639e7).
2. `secta2b_harvestw5` holds only plots that hired, so its exchange block lacks
   the plots with exchange labour alone.  `other` is not served.
3. The BID lists the family question as re-numbered, not re-worded, although
   it changed from days in the period to days per week.

## Refused
- days per week x hours, or x an assumed number of weeks: no source for weeks.
- scaling the 710 plots up to the longer window.
- the planting visit (`sect11c1b_plantingw5`): no round serves it.

## Left open (drafted for the coordinator)
- family days per week under a name of their own;
- a warning, or the sources summed, from `total_labor_days` (also Uganda 2018-19);
- the planting visit's hired days.
