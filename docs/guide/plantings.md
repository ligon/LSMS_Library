# Planted area by crop and visit (`plantings`)

`plantings()` returns the crop lines that respondents listed on a plot or field.
A crop can appear here even if the household never harvested it. The questions
vary by survey. Start by checking whether the respondent reported an area,
a percentage or a category of coverage.

| Question | Columns to use | How to count |
|---|---|---|
| How many hectares were planted on this plot? | `PlotAreaPlanted` and the original `AreaUnit` | Count a known plot once per visit. Check for conflicting readings first. |
| How many hectares did the respondent give for a crop? | `CropAreaReported` and `CropAreaUnit` for the answer, `CropAreaPlanted` for hectares | Check for overlapping stands. The area of a plot cannot be recovered by summing overlapping crops. |
| Is the crop in a pure or a mixed stand? | `intercropped` and, where available, `StandCode` and `Stand` | Read each line. A plot can have several crops even when one is reported as pure. |
| Does the crop occupy the entire plot? | `EntirePlotCode` and `EntirePlot` | Use the direct answer. A blank leaves the question open. |
| What fraction does it occupy? | `percent_planted` for percentages, `ShareCode` and `ShareCategory` for categories | Keep the percentages as given, even if their sum exceeds 100. A category gives no exact percentage. |

Use the index level names when reading a single country. The order can vary.
`ll.Feature('plantings')` returns the levels in the order
`(country, t, v, i, plot_id, j, season, planting_obs)`. Include `country` in
cross-country groupings, even where household IDs look unique. The survey
defines the visit or season. `planting_obs` distinguishes repeated crop lines,
including two varieties with the same name. Leave `unknown_plot` out of
plot joins and `unknown_crop` out of crop-specific estimates.

Where present, `CropCode` belongs to the survey's own code list. Codes can
change meaning across countries, waves and even visits. In Ethiopia in
2011–12, code 86 is temporary grass on the planting roster and fallow land
on the harvest roster. From 2018–19, the Ethiopian `planting_obs`
identifies a roster line by its number, which can differ from `CropCode`.
Check both the label and the source question before linking crops.

## Planting rosters in Burkina Faso, Mali and Niger

Eleven waves contribute 173,212 crop lines, with 172,808 explicit
pure or mixed stands and 93,911 percentages. None of the three surveys
asks directly for whole-plot planted area. `PlotAreaPlanted` and `AreaUnit`
stay blank. Use `dropna=False` when grouping by cluster to include
69 lines in Burkina Faso and 146 in Niger outside the household samples.
For 26,132 lines from 2018–19 the reference periods disagree across
sources. The `season` key is `unknown_season` in these cases.

`percent_planted` records the reported share of the parcel. A pure
stand can legitimately skip this question. `BothStandTypes` identifies
plots with both pure and mixed answers. `RepeatedCropCode` marks a
repeated crop code. `SharesOver100` uses the sum of reported percentages,
including incomplete groups. `PartialShares` identifies a missing
percentage alongside a reported one. The library retains all the answers
without rescaling them. Compare within the same survey, sample component,
household, plot, season and visit.

**Burkina Faso.** In 2014, the ordinal recorded in the crop file cannot
identify the corresponding land record. In 2021–22 `SampleComponent`
distinguishes 8,476 panel lines and 16,697 cross-section lines. The
principal-crop list supplies names for codes 55, 58, 64 and 65 in both
samples. `CropLabelSource` identifies these 588 answers.

**Mali.** The two early surveys contribute 34,451 lines from the first
visits. In 2014–15, a change report and the second roster identify five
additional crops and one replacement. The six extra records have
`Visit=2`. Keep the visits separate when computing shares. To inspect
all follow-up answers, including repeat measurements, use
`ll.Country("Mali").derivation_inputs("Mali::plantings::later-crop")`.
Use `Source` to distinguish the first roster (1C), the changes (1D)
and the revised roster (1E).

**Niger.** The rainy-season interviews give 23,563 readings in square
metres, including 887 zeros. `CropAreaReported` keeps the original numbers.
`CropAreaPlanted` contains hectares for 3,810 pure stands.
`SharedStandAreaHa` refers to a whole association on 19,384 mixed lines.
Never add these repeated measurements across crops. Of the 349 readings
flagged as inferred missing in `AreaInferredMissing`, six have weaker
evidence (`AreaWeakInference`). Areas without a known planting system
remain in the original unit. In 2011–12 distinguish the rains from the
preceding dry season and keep dry-season subparcels separate.

### Checking plot links in Niger in 2021–22

Section 16C has 12,933 crop lines, including 38 extra copies of identical
answers. Joining on household, plot and crop yields 15,761 pairs. To
recover the individual source answers, use the original file position
and exclude sales with only a farm-level key.

```python
import lsms_library as ll

niger = ll.Country("Niger")
planted = niger.plantings(waves=["2021-22"]).reset_index()
production = niger.crop_production(waves=["2021-22"]).reset_index()
harvest = production.loc[production.plot_id.ne("Farm-level")]
pairs = planted.merge(
    harvest, left_on="SourceObservation", right_on="production_obs",
    how="outer", validate="one_to_one", indicator=True, suffixes=("", "_harvest")
)
assert len(pairs) == 12933 and pairs["_merge"].eq("both").all()
```

The source answers match one to one. Their [physical plot assignments
are uncertain](https://github.com/ligon/LSMS_Library/issues/2592).
On 554 reported plots the recorded shares exceed 100%, including 28
with incomplete answers. A sum of 100% can also hide a mismatch.
`CropCountMismatch` compares the number of coded lines with Section
16A.07. `PrincipalCropAbsent` checks whether the principal code in 16A.08
appears in the crop list. These two checks identify 1,204 additional
plots beyond the 683 flagged within 16C.

`HouseholdPlotConflict` marks 4,377 crop lines in all 772 affected
households. Four plots lack both comparisons with 16A. One household
has incomplete evidence and no confirmed conflict. Its five lines
have a blank household flag. For a sensitivity check on this round use
`planted.loc[planted.HouseholdPlotConflict.eq(False)]`. Passing the
checks cannot establish the physical location of a crop.

Use `derivation_inputs` to inspect 16C positions without a crop code.
The keys are `Niger::plantings::uncoded-16c` and
`Burkina_Faso::plantings::uncoded-16c`.

## Where crop stand and share are available

**Ethiopia** asks about the crop stand and the percentage of the field
in post-planting Section 4 of all five waves from 2011–12 to 2021–22.
Of 120,645 crop lines, 47,908 have a percentage, including 11 zeros.
The table keeps 303 lines with a disputed land use and marks them with
`LandUseConflict`. `CropCode` retains the survey code alongside the crop
name. The post-harvest visit repeats the roster. In 2021–22, 2,231 of
6,000 matched percentages differ between visits. The table uses the
post-planting answers once. Household Section 12C covers a different
roster and does not supply the holder and parcel keys for this comparison.

**Malawi** records crop stand and approximate coverage in the rainy
and dimba rosters from 2010–11 through 2024–25. Read `ShareCategory`
for the coverage group. The later harvest percentage describes how much
of the planting was harvested. It cannot supply the planted share of
the plot. IHS2 in 2004–05 has land records but lacks these planting
questions.

Malawi keeps 161,956 lines, including 60 with an unidentified crop.
`PlantingScreen` gives the household answer for the season.
`ScreenConflict` marks 2,296 lines retained alongside a No answer and
`OffRoute` marks 67,211 lines with an answer after a printed skip. A
line can have both flags. To inspect the 12,861 additional records with
neither a crop nor a planting measure, use
`ll.Country('Malawi').derivation_inputs('Malawi::plantings::empty-lines-left-out')`.

Neither survey asks for whole-plot planted hectares on these rosters.
`PlotAreaPlanted` and `AreaUnit` are blank throughout. A size measured
for a parcel the household holds can include unplanted land.

### Nigeria – field crops and trees

The five post-planting visits supply 62,011 lines, including trees planted
in earlier years. The first two harvest visits add 1,273 dry-season lines.
Use `Source` to distinguish the sections. Two questions on one line can
refer to different areas.

| Measurement | Original amount and unit | Hectares | Share of plot |
|---|---|---|---|
| Area planted to the named crop | `CropAreaReported` and `CropAreaUnit` | `CropAreaPlanted` | `percent_planted` |
| Early tree coverage | `TreeAreaReported` and `TreeAreaUnit` | `TreeAreaHa` | The later tree question uses `TreePercentPlanted` |

Coverage by trees can repeat for each species. The later surveys ask
for tree shares separately from field shares. Keep those answers apart,
including 32 tree shares recorded after a No to the orchard question.
`PlotAreaPlanted` and `AreaUnit` stay blank. The forms do not ask for the
total planted area of the plot.

Acres, square metres and hectares allow 7,089 conversions. Of the 52
readings above 100 ha, the table withholds 20 conversions above 1,000 ha.
The reported amounts and original unit codes remain available. The
following counts include zeros.

```python
import lsms_library as ll

ng = ll.Country("Nigeria").plantings()
assert ng[["CropAreaPlanted", "TreeAreaHa"]].count().tolist() == [6505, 564]
large = ng[["CropAreaOver100Ha", "TreeAreaOver100Ha"]].sum()
withheld = ng[["CropAreaWithheld", "TreeAreaWithheld"]].sum()
assert large.tolist() == [46, 6] and withheld.tolist() == [16, 4]
```

The 2010 and 2012 field and tree rosters share positions. At five
positions the codes disagree. Both lines survive with `CropCodeConflict`.
`UncodedPair` identifies nine pairs where both codes are missing.
`ScreenConflict` marks 170 lines beside a No to cultivation or planting.
`BothStandTypes` marks plots with both pure and mixed answers. Nine
“Other” stand answers retain their labels and have no binary classification.

### Tanzania – seasonal coverage

Use `season` to separate the long and short rains. The 42,844 lines
cover 26,716 plot-seasons. In 2014–15, `SourceMember` identifies the
Refresh and Extended files. Of that wave's Extended lines, 201 lack a
sampling cluster. Keep missing keys when counting the records.

`EntirePlot` asks whether the crop covered the whole plot. A crop can
cover the whole plot while growing together with another crop.
`intercropped` records the separate answer. The forms ask about fractions
of a plot using categories. Measured area stays blank. Tanzania's own
table omits `percent_planted`. When another survey supplies that column,
Tanzania's entries in the combined table are blank. `ShareReported`
contains codes and two literal readings of 0.25. Use `ShareCategory` to
read the categories. The two 2019–20 data
dictionaries identify 112 answers as three quarters (code 3), although
the printed list omits that choice.

`ShareIssue` marks five whole-plot answers with a fraction, six No
answers missing a fraction and the two unclassified readings.
`season_year` is available for 7,612 short-rains lines where the household
reported a single year. The question about new perennial plants covers
12 months, so the separate tree register is outside this seasonal roster.

## Counting planted hectares in Uganda

Uganda records the whole plot's area on each crop line. Summing those
lines counts a plot more than once. This example keeps a single distinct
reported value per plot and visit and sets aside conflicting readings.

```python
import lsms_library as ll

planted = ll.Country('Uganda').plantings()

plot_visit = ['t', 'i', 'plot_id', 'season']
known = planted[planted.index.get_level_values('plot_id') != 'unknown_plot']
areas = known['PlotAreaPlanted'].groupby(plot_visit)
plot_area = areas.first()[areas.nunique() == 1]   # hectares
uneven = areas.nunique() > 1                      # these plots have no single area

# Total by wave and visit, without the few plots recorded at 20 hectares or more.
total = plot_area[plot_area < 20].groupby(['t', 'season']).sum()
```

| unweighted hectares, plots under 20 hectares | one value per plot (`total`) | summed over crops, which is wrong | plots left out as uneven |
|---|---|---|---|
| 2005-06 A | 2,177 | 3,718 | 64 of 7,860 |
| 2005-06 B | 2,373 | 4,203 | 129 of 9,162 |
| 2009-10 A | 2,462 | 3,989 | 235 of 7,974 |
| 2009-10 B | 2,005 | 3,226 | 216 of 7,350 |
| 2010-11 A | 2,132 | 3,914 | 178 of 7,554 |
| 2010-11 B | 1,731 | 3,057 | 88 of 6,386 |
| 2011-12 A | 2,016 | 3,352 | 11 of 7,149 |
| 2011-12 B | 1,676 | 2,620 | 49 of 6,221 |
| 2013-14 A | 2,033 | 3,103 | 19 of 7,247 |
| 2013-14 B | 1,751 | 2,643 | 67 of 6,586 |
| 2015-16 A | 1,908 | 2,865 | 9 of 7,508 |
| 2015-16 B | 1,732 | 2,657 | 76 of 6,628 |
| 2018-19 A | 1,665 | 2,615 | 0 |
| 2018-19 B | 1,506 | 2,235 | 0 |
| 2019-20 A | 1,737 | 2,699 | 0 |
| 2019-20 B | 1,954 | 3,021 | 0 |

A household with a plot left out has an incomplete total. `uneven` finds those plots.

## Which countries and waves

To see how many crop lines are available, count the records by survey
and visit. A plot can appear on several lines.

```python
import lsms_library as ll

plants = ll.Feature("plantings")()
counts = plants.groupby(level=["country", "t", "season"], observed=True, dropna=False).size()
```

Use `ll.coverage(refresh="readiness", features=["plantings"])` to include
rounds with no records. This builds the table. The quicker
`refresh="coverage"` lists declarations, which can cover every visit
when one script reads the entire survey. The default `ll.coverage()`
reads a saved assessment and can lag newly added surveys.

| country | waves | source |
|---|---|---|
| Burkina Faso | 2014, 2018-19, 2021-22 | EMC Y and EHCVM 16C, crop stands and shares |
| Mali | 2014-15, 2017-18, 2018-19, 2021-22 | EAC-I 1C, changes from 1D and 1E, 11C, and EHCVM 16C |
| Niger | 2011-12, 2014-15, 2018-19, 2021-22 | ECVMA 2B and 3B, including rainy-season areas, and EHCVM 16C |
| Ethiopia | 2011-12, 2013-14, 2015-16, 2018-19, 2021-22 | Post-planting Section 4, crop stand and percentage of the field |
| Malawi | 2010-11, 2013-14, 2016-17, 2019-20, 2024-25 | G (rainy) and M (dimba), stand and coverage questions |
| Nigeria | 2010Q3, 2011Q1, 2012Q3, 2013Q1, 2015Q3, 2018Q3, 2023Q3 | 11F and 11G, including trees, and A1 dry-season crops |
| Tanzania | 2008-09, 2010-11, 2012-13, 2014-15, 2019-20, 2020-21 | 4A (long rains) and 4B (short rains), whole-plot coverage, fractions and intercropping |
| Uganda | 2005-06, 2009-10, 2010-11, 2011-12, 2013-14, 2015-16, 2018-19, 2019-20 | `AGSEC4A` (visit A), `AGSEC4B` (visit B): the area, the crop stand and the share |

### Uganda's visits and exclusions

The table holds land under crops. In 2005-06, 2009-10 and 2010-11 the survey also listed plots of fallow,
pasture, bush and natural forest. Those 5,229 lines are left out, and so are 13 lines of 2005-06 and
2011-12 that have no code or the code "Other Crop" and say in writing "fallow", "grass", "pasture" or "grazing land".
`ll.Country('Uganda').derivation_inputs('Uganda::plantings::land-use-lines-left-out')`
returns all of them. Plantation trees stay, and so does the code "Other forest trees"
(`j = 'Other Forest'`, 53 lines), though its wording does not say that the trees were planted.

**Uganda 2005-06 differs in four ways:**

* Its form asks "What is the total area of this plot?", where the later forms ask for the area
  planted. The interviewer manuals of 2005-06, 2009-10, 2010-11, 2011-12 and 2019-20 all
  describe the area in the same words, as "the holder's estimates of the size of the plots".
* Visit B asked for two measurements. `PlotAreaPlanted` keeps the farmer's estimate
  as in the other rounds. `PlotAreaPlantedGPS` holds the GPS area separately.
* The harvest has no plot (see the join below).
* On 558 lines of visit B the crop, both areas, the stand and the share are all blank. They are
  left out, though most of them say whether manure or fertilizer was used. 332 plots have
  no other line, so totals of visit B miss them.

**Match rounds by season, not by visit letter.** The visits changed places between rounds:

| wave | visit A asks about | visit B asks about |
|---|---|---|
| 2005-06 | second season of 2004 | first season of 2005 |
| 2009-10 | first season of 2009 | second season of 2009 |
| 2010-11 | first season of 2010 | second season of 2010 |
| 2011-12 | first season of 2011 | second season of 2011 |
| 2013-14 | first season of 2013 | second season of 2013 |
| 2015-16 | second season of 2014 | first season of 2015 |
| 2018-19 | second season of 2017 | first season of 2018 |
| 2019-20 | second season of 2018 | first season of 2019 |

To compare 2013-14 with 2015-16, set visit A of the one beside visit B of the other.

### Comparing GPS and farmer areas in Uganda

In 2005-06 visit B, 12,667 of the 15,408 crop lines have a GPS reading, including
25 without a farmer estimate. The table keeps all 71 recorded zeros and the original
precision before conversion. The two measurements refer to the same whole plot.
Keep them separate when calculating totals.

The `known` rows from the example above exclude lines without a plot identifier.
Of 9,181 identified plots, 7,297 have a GPS reading. The readings disagree across
crop lines on 144 plots. Farmer estimates disagree on 129 plots, including 67 of
those 144. To compare the two measures, require exactly one distinct recorded
value of each on the plot, then keep only positive pairs.

```python
visit_b = known.xs(('2005-06', 'B'), level=('t', 'season'), drop_level=False)
by_plot = visit_b.groupby(plot_visit)[['PlotAreaPlanted', 'PlotAreaPlantedGPS']]
distinct_areas = by_plot.nunique()
pairs = by_plot.first().loc[distinct_areas.eq(1).all(axis=1)]
pairs = pairs.loc[pairs.gt(0).all(axis=1)]
gps_ratio = pairs['PlotAreaPlantedGPS'] / pairs['PlotAreaPlanted']
gps_ratio.quantile([0.25, 0.5, 0.75])
```

This leaves 7,043 plots. The median ratio is 0.83 and the middle half lie
between 0.52 and 1.26.

## The table

The rest of this guide describes Uganda. Its key is
`(t, v, i, plot_id, j, season, planting_obs)`.

* `season` is the visit, `A` or `B` (see the table above). Do not add the two visits to
  get land: the same land can be planted in both.
* `planting_obs` holds the crop code, as `reported:crop_code:<n>`. It separates
  varieties that share a label: two kinds of coffee on one plot are two rows with
  `j = 'Coffee'`. A few plots list one code twice. Both lines are kept, and
  their `planting_obs` ends in the line's position in the file.
* A line without a parcel or plot number has `plot_id = 'unknown_plot'` (425 lines, 358 of
  them in 2009-10). `unknown_plot` is not one plot, so leave these lines out of totals per
  plot and out of joins. A line without a crop, or with a code
  that the crop list does not have, has `j = 'unknown_crop'` (98 lines, 94 of them in 2005-06).

To join `crop_production`, use `(t, i, plot_id, j, season)`. Both tables can have
several rows for one of these keys, so group each side to one row per key first.
**In 2005-06 the two tables join by household and crop only**, on `(t, i, j, season)`: that
round recorded the harvest without a plot (`plot_id = 'Farm-level'`). Add up each side by household,
crop and visit first: 5,564 of the 19,790 keys are on more than one `plantings` line, and a plain
merge would count their harvest once per line.

| column | what it holds |
|---|---|
| `PlotAreaPlanted` | the planted area of the whole plot at this visit, in hectares, repeated on each of its crops |
| `AreaUnit` | the unit the survey asked in, before conversion: `acres` |
| `intercropped` | the plot's stand: `True` mixed, `False` pure, `NA` not recorded |
| `percent_planted` | the crop's share of the plot, in percent |
| `PlotAreaPlantedGPS` | GPS area of the whole plot in hectares, available only in Uganda 2005-06 visit B |

**The area is in hectares**, and `AreaUnit` names the unit before conversion, both as
on `plot_features`. The survey asks for acres. To get the recorded acres back, divide
`PlotAreaPlanted` or `PlotAreaPlantedGPS` by 0.404685642. In Uganda, `plot_features`
describes parcels held or used by the household. A parcel can hold several plots.
`plantings` describes land under crops.

## Shares

A missing share is not a pure stand. Read the two columns together:

| `intercropped` | `percent_planted` | meaning |
|---|---|---|
| `True` | a number | the crop's reported share of a mixed plot |
| `True` | `NA` | a mixed plot whose share was not recorded |
| `False` | `NA` | a pure stand. The questionnaire skips the share |
| `False` | 100 | a pure stand on which 100 was recorded: every pure stand of 2013-14 visit A, nearly all of 2005-06 and of 2015-16 visit B, and most of 2018-19 visit B |
| `NA` | any | the stand was not recorded |

A plot recorded as a pure stand can still list several crops: 558 plots do. So a pure stand's crop does not always have the whole plot to
itself. On 203 plots the stand differs between crops.

The shares are not adjusted, and those of one plot need not add up to 100. Five shares are
above 100, the largest 850. Among the plots whose
every crop is marked mixed and has a share, the shares add up to exactly 100 on this many:

| | visit A | visit B |
|---|---|---|
| 2005-06 | 3,094 of 3,254 | 3,867 of 4,176 |
| 2009-10 | 2,554 of 2,880 | 2,013 of 2,265 |
| 2010-11 | 2,512 of 2,711 | 1,844 of 1,948 |
| 2011-12 | 2,650 of 2,673 | 1,876 of 2,066 |
| 2013-14 | 2,479 of 2,501 | 1,767 of 1,925 |
| 2015-16 | 2,407 of 2,413 | 2,103 of 2,179 |
| 2018-19 | 1,677 of 1,731 | 1,212 of 1,556 |
| 2019-20 | 1,863 of 1,904 | 2,145 of 2,224 |

`PlotAreaPlanted * percent_planted / 100` is
therefore an estimate of a crop's area, and it needs your own choice for the pure
stands without a share. The table does not serve it.

## Checks

These checks use the farmer's estimate in `PlotAreaPlanted`. The example above
checks the GPS readings separately.

The questionnaire says the area should not vary across the crops of a plot. In 2018-19
and 2019-20 it never does. Before that it does on 1,141 plots, 717 of them in 2009-10 and 2010-11, and on 575 of
them the largest answer is more than twice the smallest. The file does not say which
answer is right, so each crop keeps the area recorded for it. Reading the table raises an
`UnevenPlotAreaWarning` that counts these plots by wave.
`lsms_library.quantity_audit.quantity_reports(table='plantings')` lists them, with the
smallest area as `reference` and the largest as `value`.

A few areas in 2018-19 cannot be right, such as 2,017 and 2,018 acres (about 816
hectares). They are served converted but otherwise unchanged. Reading the table raises a
`QuantityImplausibleWarning` that counts the plots whose area is more than 100 times the 90th percentile of its wave and visit, or
more than 100 hectares where that percentile is under one hectare, as it is here,
counting a plot once however many crops it has.
The same list holds them.

**The screen flags four plots, and misses others.** Seven more plots of 2018-19 are
recorded at 60 to 100 acres (24 to 40 hectares), six in visit A and one in visit B. No
other plot of those households is above 4 acres, so these are probably errors too. They are served
and not flagged. Before 2018-19 it flags one plot, 260 acres (105 hectares) in
2010-11 visit B. Many more are doubtful: in 2009-10 visit A, 21 plots with one
consistent area are at 20 hectares or more, 17 of them between 60 and 100 acres. The totals above
leave out every plot of 20 hectares or more.
