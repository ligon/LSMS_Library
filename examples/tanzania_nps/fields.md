# Field guide to the original agricultural questionnaires

[Examples and counts](README.md) · [All files and keys](coverage.tsv)

## Survey rounds and seasons

| Round and agriculture form | Native household ID | Roster member ID | Long rains | Last complete short rains for codes 1 / 2 | Year questions in 2 / 3A / 3B |
|---|---|---|---|---|---|
| [R1 XLS](https://microdata.worldbank.org/catalog/76/download/11559) | hhid | rosterid | 2008 | 2007 / 2008 | 5 (form) / 64 / 65 |
| [R2 PDF](https://microdata.worldbank.org/catalog/1050/download/30527) | y2_hhid | indidy2 | 2010 | 2009 / 2010 | 11 / 73 / 74 |
| [R3 PDF](https://microdata.worldbank.org/catalog/2252/download/34039) | y3_hhid | indidy3 | 2012 | 2011 / 2012 | 11 / 75 / 76 |
| [R4 PDF](https://microdata.worldbank.org/catalog/2862/download/46536) | y4_hhid | indidy4 | 2014 | 2013 / 2014 | 11 / 75 / 76 |

For sections 2–5, A covers long rains and B covers the last completed
short rains. The survey wave alone does not identify that short season.
Section 2A lists plots. Section 2B adds other plots. Check section 3B
against **both** rosters. Many continuing plots skip characteristics
already asked in 3A, including soil and decision questions.

Retain the plot selectors and compare with `ag2a_11` in `filter` in rounds
2–4. R1 uses `s3aq64` and `s3bq65` and has no separate filter member here.
In R4, the released [3B Q76 labels](https://microdata.worldbank.org/index.php/catalog/2862/variable/F7/V390?name=ag3b_76)
give 2011 and 2012. Both the [English](https://microdata.worldbank.org/catalog/2862/download/46536#page=16)
and [Kiswahili](https://microdata.worldbank.org/catalog/2862/download/46537#page=16)
forms give 2013 and 2014. Of 16 additional Refresh plots, 15 report Q76,
14 agreeing with the filter. Across 3A and 3B, 33 Refresh and 11 Extended
answers disagree with the household code. Keep the raw fields and flag
uncertain dates ([#2107](https://github.com/ligon/LSMS_Library/issues/2107)).
Some English labels also reuse the wrong season. Examples include the
R1 5B sale gate, R2 4B harvested area, and R3–4 3B hiring. In **both**
R4 releases even the 5B sale gate names the long rains of 2012. Use the
section and the corresponding form to interpret these fields.

## Plot characteristics and crop output

Read the entries below as question numbers. For example, 3A Q7 is
`s3aq7` in R1 and `ag3a_07` in later rounds. Groups of answers add suffixes.
Monetary amounts are in Tanzanian shillings.

| Measure and question order | R1 | R2 | R3 | R4 |
|---|---|---|---|---|
| 2A farmer / GPS area, both acres | 4 / area | 4 / 9 | 4 / 9 | 4 / 9 |
| 2B farmer / GPS area, both acres | 9 / area | 15 / 20 | 15 / 20 | 15 / 20 |
| 3 planting decision / input decision | 6 / — | 8 / — | 8 / 9 | 8 / 9 |
| 3 soil type / quality / slope / irrigation | 7 / 8 / 14 / 15 | 9 / 10 / 16 / 17 | 10 / 11 / 17 / 18 | 10 / 11 / 17 / 18 |
| 3 last fallow year / consecutive years / hypothetical sale value | 19 / 20 / 21 | 21 / 22 / 23 | 22 / 23 / 24 | 22 / 23 / 24 |
| 3 cultivated / household labor / hired gate / hired tasks | 36 / 61 / 62 / 63 | 38 / 70 / 71 / 72 | 40 / 72 / 73 / 74 | 40 / 72 / 73 / 74 |
| 4 entire plot / partial share / intercropped | 3 / 4 / 6 | 1 / 2 / 4 | 1 / 2 / 4 | 1 / 2 / 4 |
| 4 harvest gate / reason for no harvest / harvested area in acres | 1 / 2 / 8 | 6 / 7 / 8 | 19 / 20 / 21 | 19 / 20 / 21 |
| 4 harvest kg / estimated market value | 15 / 16 | 15 / 16 | 28 / 29 | 28 / 29 |

* **Decision makers.** Retain up to three household slots and the network
  reference. In R1 the latter uses `s3aq6_nr` or `s3bq6_list`. Later rounds
  use `ag3a_08_4` or `ag3b_08_4`. R3–4 also ask about input decisions.
* **Fallow.** At the last-year question, 0 means never and 98 means unknown.
  Both skip duration. Nonetheless, 780 R3, 203 Refresh and 114 Extended
  3A plots have duration with a missing year. One R3 plot reports both
  never and positive duration. Preserve the three fields independently
  ([#2120](https://github.com/ligon/LSMS_Library/issues/2120)).
* **Area.** R2–4 report GPS measurement status and reasons in 2A Q7–8 and
  2B Q18–19. In Refresh, 2,920 of 4,275 complete 2A plots have an
  affirmative measurement gate and 2,919 report GPS area. In Extended
  the corresponding counts are 894 and 893 among 1,359 plots. Keep
  measured status, missing acreage and reported zero separate.
  The harvested-area item moves from Q8 to Q21 and remains
  in acres on the forms. In each of the eight original round-season cells,
  the median harvested-to-reported acreage ratio is 1 among whole-plot
  harvests with the fraction skipped and both areas positive. Still, 171
  of 16,580 ratios reach 4 or more. A single unit correction is unwarranted.
* **Planted share.** Whole plot (1) skips the fraction. For a partial plot
  (2), codes 1, 2, 3 mean ¼, ½, ¾. In the four original releases five
  whole-plot answers include a fraction, five partial plots lack one and
  two give literal 0.25 in a coded field. The example withholds those 12
  estimates ([#2117](https://github.com/ligon/LSMS_Library/issues/2117)).
  R1 asks about harvest first, so failed harvests can lack planting detail.
* **Sales and perennial crops.** Section 5 Q1–3 gives sale gate, kg and
  receipts per household and crop. Keep non-sellers and repeated keys.
  Sections 6A/7A (fruit) and 6B/7B (other permanent crops) use separate
  12-month recall. Plot harvest kg is in 6 Q8 for R1–2 or Q9 for R3–4.
  Household sales are in 7 Q2–4. Use the section to distinguish fruit
  where the 6B metadata repeats 6A wording. Validate year and month
  separately. See [the date audit](../../bench/sentinel_audit/RESULTS.md)
  and [#2119](https://github.com/ligon/LSMS_Library/issues/2119).

## Family and hired work

Each family slot pairs `_idN` and `_N`. Attach age and sex from section 1
using the original household and roster IDs above. Q2 and Q3 give age and
sex (1 male, 2 female). Preserve respondent indicators at Q4 where asked.
The example retains repeated slots and withholds characteristics for
missing or ambiguous matches.

| Round | Family day suffixes by task | Hired suffixes by task, wage last |
|---|---|---|
| R1 | 1–12, 13–24, 25–36 | 1/2/3, 4/5/6, 7/8/9 |
| R2 | 1–6, 13–18, 37–42, 25–30 | 1/2/21/3, 4/5/51/6, 61/62/63/64, 7/8/81/9 |
| R3 | 1–6, 7–12, 13–18, 19–24 | 1–4, 5–8, 9–12, 13–16 |
| R4 | 1–6, 7–12, 13–18 | 1–4, 5–8, 13–16 |

The order is preparation and planting, maintenance, then harvest. R1 asks
about weeding. R2–3 separate weeding from ridging, fertilizing and other
maintenance. R4 combines maintenance and includes threshing with harvest.
R3 Q72 suffixes 25–28 give typical hours per day for four tasks. R4 uses
25, 26 and 28. Suffix 27 and the extra hired block 9–12 are blank or absent.

* R1 has **12 family slots per task**, even though the form prints six.
  The additional slots contain 153 long-rains and 40 short-rains positive
  day reports. The worker code 99 means missing in R1–2. A R1 report of
  99 **days** has no equivalent documented meaning. The example marks
  these 948 long and 801 short answers ([#2116](https://github.com/ligon/LSMS_Library/issues/2116)).
* R1 Q63 has six day fields across three tasks. The [English](https://microdata.worldbank.org/index.php/catalog/76/variable/F61/V2010?name=s3aq63_1)
  and [Kiswahili](https://microdata.worldbank.org/index.php/catalog/76/variable/F23/V698?name=s3aq63_1)
  labels reverse their sex assignments. The example keeps the two
  positions per task ([#2106](https://github.com/ligon/LSMS_Library/issues/2106)).
  Of **1,302** affirmative long-rains plots, 1,292 report positive days,
  nine only zeros and one no days. The 1,001 affirmative plots reported
  for the selected [replication data](https://doi.org/10.7910/DVN/JMGZ5D)
  in [#2097](https://github.com/ligon/LSMS_Library/issues/2097) have a
  different denominator. No attempt was made to reproduce that selection.
* R2–4 hired days are for women, men and children, except R2 ridging where
  suffix 61 is men and 62 is women. Wages cover the task, including in-kind
  payments in R2–4. Separate days, wages and the hire gate even where they
  disagree ([#2115](https://github.com/ligon/LSMS_Library/issues/2115)).

## Inputs at plot and crop level

| Plot inputs in 3A/B | R1 | R2 | R3 | R4 |
|---|---|---|---|---|
| Organic use / kg / purchased gate / purchased amount / value | 37–41 | 39–43 | 41–45 | 41–45 |
| First inorganic gate / kg / value | 43 / 45 / 46 | 45 / 47 / 49 | 47 / 49 / 51 | 47 / 49 / 51 |
| Second inorganic gate / kg / value | — | 52 / 54 / 56 | 54 / 56 / 58 | 54 / 56 / 58 |
| Pesticide or herbicide gate / quantity-unit / value | 49 / 51 / 52 | 58 / 60 / 61 | 60 / 62 / 63 | Herbicide 60 / 62 / 63, pesticide 65a / 65b / 65c |
| Inputs on credit | 55–60 | 64–69 | 66–71 | 66–71 |

R1 Q51 uses `_amount` and `_measure`. R2 Q42 has conflicting units.
The [form](https://microdata.worldbank.org/catalog/1050/download/30527#page=10)
gives kg and puts currency at Q43. The English dictionary mentions currency
at Q42 ([#2111](https://github.com/ligon/LSMS_Library/issues/2111)).
R4 Q59a asks about additional inorganic fertilizer. Q71a/b flag mechanization
and animal traction. Credit and purchases can refer to the same inputs.

The R4 3B labels conflate herbicide and pesticide at Q60/62/63. Both
instruments distinguish that block from pesticide at Q65a/b/c. Fourteen
Refresh short-rains plots report both. Retain each quantity, unit and value.

Seed belongs to section 4. R1–2 ask about purchase at Q19 and payment at
Q20 or Q21 respectively. R3–4 ask for total use at Q10 and payment at Q12.
R4 Q10a covers carry-over and Q10c purchases. Keep each quantity (`_1`)
with its own unit (`_2`), whether kg, 20-litre bucket, small or large cup,
or other. For 20 long and five short positive Refresh purchases the unit
differs from total use. Another long-rains purchase lacks a unit. Retain
voucher answers separately ([#2118](https://github.com/ligon/LSMS_Library/issues/2118)).

## Join checks and geography

The [UPD guide, p. 14](https://microdata.worldbank.org/catalog/3814/download/48979#page=14)
documents two R3 ID changes. Of 5,010 original interview keys, 5,008
match exactly. The two exceptions are exactly the old sides of those
changes and the two unmatched household geovariable keys. Both new
keys occur in the UPD only. The example preserves each original key.
Other missing links include 25 R1 short-season sales lines outside the
household cover ([#2113](https://github.com/ligon/LSMS_Library/issues/2113)).
Counts in [coverage.tsv](coverage.tsv) apply before any such correction.

R1–3 have household and plot geovariables. The alternative R2 files are
separate, with no automatic fallback ([#449](https://github.com/ligon/LSMS_Library/issues/449)).
The R4 Refresh archive has no equivalent tables. The [offset file](https://microdata.worldbank.org/catalog/2862/data-dictionary/F75?file_name=npsy4.ea.offset)
has 419 enumeration areas and no household or plot key, despite
[Table 5 of the guide](https://www.nbs.go.tz/uploads/statistics/documents/en-1705504301-TZNPS_2014-2015_BID.pdf#page=35).
It is outside this selection ([#2121](https://github.com/ligon/LSMS_Library/issues/2121)).
GPS acreage remains available in the two plot rosters.
