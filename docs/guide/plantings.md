# Planted area by crop and visit (`plantings`)

`plantings()` serves the planting roster: every crop a household listed on a plot
at a visit, with the plot's planted area, its crop stand and the crop's share of
the plot, as recorded (GH #2293). Crops with no harvest record are included.

**The planted area belongs to the plot, not the crop.** It is repeated on every
crop of the plot, so never sum it over crops. Take one value per plot and visit:

```python
import lsms_library as ll

planted = ll.Country('Uganda').plantings()

plot_visit = ['t', 'i', 'plot_id', 'season']
plot_area = planted['PlotAreaPlanted'].groupby(plot_visit).first()   # hectares

# Total by wave and visit, without the few plots recorded at 20 hectares or more.
total = plot_area[plot_area < 20].groupby(['t', 'season']).sum()
```

| unweighted hectares, plots under 20 hectares | 2018-19 A | 2018-19 B | 2019-20 A | 2019-20 B |
|---|---|---|---|---|
| one value per plot (`total`) | 1,665 | 1,506 | 1,737 | 1,954 |
| summed over crops, which is wrong | 2,615 | 2,235 | 2,699 | 3,021 |

## Which countries and waves

| country | waves | source |
|---|---|---|
| Uganda | 2018-19, 2019-20 | `AGSEC4A` (visit A), `AGSEC4B` (visit B), questions 7 to 9 |

Uganda's earlier waves are not served here. A wave without rows was not left
blank by the households, so do not fill it with zeros.

## The table

The index is `(t, v, i, plot_id, j, season, planting_obs)`.

* `season` is the visit. Visit A asks about the second season of the year before
  (2017 for 2018-19, 2018 for 2019-20), and visit B about the first season of 2018
  or 2019. Do not add the two visits to get land: the same land can be planted in
  both.
* `planting_obs` holds the crop code, as `reported:crop_code:<n>`. It separates
  varieties that share a label: two kinds of coffee on one plot are two rows with
  `j = 'Coffee'`.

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
| `False` | 100 | a pure stand on which 100 was recorded. Most pure stands of 2018-19 visit B |
| `NA` | any | the stand was not recorded |

A plot recorded as a pure stand can still list several crops: 112 plots do, nearly all in
2018-19 visit A. On five plots of 2018-19 the stand differs between crops. So a pure
stand's crop does not always have the whole plot to itself.

The shares are not adjusted, and those of one plot need not add up to 100. Among the
mixed plots of 2018-19 with every share recorded, they do on 1,804 of 1,875 in visit A
and on 1,213 of 1,560 in visit B. `PlotAreaPlanted * percent_planted / 100` is
therefore an estimate of a crop's area, and it needs your own choice for the pure
stands without a share. The table does not serve it.

## Checks

The questionnaire says the area should not vary across the crops of a plot. In these
two waves it never does. To list plots that disagree:

```python
answers = planted['PlotAreaPlanted'].groupby(plot_visit).nunique()
disagree = answers[answers > 1]
```

A few areas in 2018-19 cannot be right, such as 2,017 and 2,018 acres (about 816
hectares). They are served converted but otherwise unchanged. Reading the table raises a
`QuantityImplausibleWarning` that counts the plots whose area is more than 100 times the 90th percentile of its wave and visit, or
more than 100 hectares where that percentile is under one hectare, as it is here,
counting a plot once however many crops it has.
`lsms_library.quantity_audit.quantity_reports(table='plantings')` lists them.

**The screen flags four plots, and misses others.** Seven more plots of 2018-19 are
recorded at 60 to 100 acres (24 to 40 hectares), six in visit A and one in visit B. No
other plot of those households is above 4 acres, so these are probably errors too. They are served
and not flagged. The totals above leave them out.
