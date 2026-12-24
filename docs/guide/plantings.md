# Planted area by crop and visit (`plantings`)

`plantings()` serves the planting roster: every crop a household listed on a plot
at a visit, with the plot's planted area, its crop stand and the crop's share of
the plot, as recorded (GH #2293). Crops with no harvest record are included.

**The planted area belongs to the plot, not the crop.** It is repeated on every
crop of the plot, so never sum it over crops. Take one value per plot and visit, and
leave out the few plots whose crops carry different areas:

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
| 2011-12 A | 2,018 | 3,355 | 11 of 7,153 |
| 2011-12 B | 1,676 | 2,620 | 49 of 6,222 |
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

| country | waves | source |
|---|---|---|
| Uganda | 2011-12, 2013-14, 2015-16, 2018-19, 2019-20 | `AGSEC4A` (visit A), `AGSEC4B` (visit B), questions 7 to 9 |

Uganda's earlier waves are not served. In 2005-06 the question is another one: the total
area of the plot, fallow included, and not the area planted. A wave without rows was not
left blank by the households, so do not fill it with zeros.

**Match rounds by season, not by visit letter.** The visits changed places between rounds:

| wave | visit A asks about | visit B asks about |
|---|---|---|
| 2011-12 | first season of 2011 | second season of 2011 |
| 2013-14 | first season of 2013 | second season of 2013 |
| 2015-16 | second season of 2014 | first season of 2015 |
| 2018-19 | second season of 2017 | first season of 2018 |
| 2019-20 | second season of 2018 | first season of 2019 |

To compare 2013-14 with 2015-16, set visit A of the one beside visit B of the other.

## The table

The index is `(t, v, i, plot_id, j, season, planting_obs)`.

* `season` is the visit, `A` or `B` (see the table above). Do not add the two visits to
  get land: the same land can be planted in both.
* `planting_obs` holds the crop code, as `reported:crop_code:<n>`. It separates
  varieties that share a label: two kinds of coffee on one plot are two rows with
  `j = 'Coffee'`. A few plots list one code twice. Both lines are kept, and
  their `planting_obs` ends in the line's position in the file.
* A line without a parcel or plot number has `plot_id = 'unknown_plot'` (14 lines). It
  is not one plot, so leave it out of totals per plot. A line without a crop has
  `j = 'unknown_crop'` (2 lines).

To join `crop_production`, use `(t, i, plot_id, j, season)`. Both tables can have
several rows for one of these keys, so group each side to one row per key first.

| column | what it holds |
|---|---|
| `PlotAreaPlanted` | the planted area of the whole plot at this visit, in hectares, repeated on each of its crops |
| `AreaUnit` | the unit the survey asked in, before conversion: `acres` |
| `intercropped` | the plot's stand: `True` mixed, `False` pure, `NA` not recorded |
| `percent_planted` | the crop's share of the plot, in percent |

**The area is in hectares**, and `AreaUnit` names the unit before conversion, both as
on `plot_features`. The survey asks for acres. To get the recorded acres back, divide
`PlotAreaPlanted` by 0.404685642. `plot_features` in Uganda describes parcels, which can hold several plots,
and is about land the household holds or uses. `plantings` is about land under crops.

## Shares

A missing share is not a pure stand. Read the two columns together:

| `intercropped` | `percent_planted` | meaning |
|---|---|---|
| `True` | a number | the crop's reported share of a mixed plot |
| `True` | `NA` | a mixed plot whose share was not recorded |
| `False` | `NA` | a pure stand. The questionnaire skips the share |
| `False` | 100 | a pure stand on which 100 was recorded: every pure stand of 2013-14 visit A, and nearly all of 2015-16 visit B and most of 2018-19 visit B |
| `NA` | any | the stand was not recorded |

A plot recorded as a pure stand can still list several crops: 280 plots do, most of them in
2011-12 and 2018-19 visit A. So a pure stand's crop does not always have the whole plot to
itself. On 62 plots the stand differs between crops.

The shares are not adjusted, and those of one plot need not add up to 100. Two shares of
2013-14 visit B are above 100 (125 and 609). Among the plots whose
every crop is marked mixed and has a share, the shares add up to exactly 100 on this many:

| | visit A | visit B |
|---|---|---|
| 2011-12 | 2,651 of 2,673 | 1,876 of 2,066 |
| 2013-14 | 2,479 of 2,501 | 1,767 of 1,925 |
| 2015-16 | 2,407 of 2,413 | 2,103 of 2,179 |
| 2018-19 | 1,677 of 1,731 | 1,212 of 1,556 |
| 2019-20 | 1,863 of 1,904 | 2,145 of 2,224 |

`PlotAreaPlanted * percent_planted / 100` is
therefore an estimate of a crop's area, and it needs your own choice for the pure
stands without a share. The table does not serve it.

## Checks

The questionnaire says the area should not vary across the crops of a plot. In 2018-19
and 2019-20 it never does. In the three earlier rounds it does on 231 plots, and on 99 of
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
and not flagged. In 2011-12 to 2015-16 nothing is flagged, though ten plots are recorded at
20 hectares or more, the largest at 125 acres (51 hectares) in 2013-14 visit B. The totals
above leave all of these out.
