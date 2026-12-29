#!/usr/bin/env python
"""Build item-level plot_labor for Nigeria GHS-Panel (GAP 3, grain 2).

Natural grain (t, i, plot, stage, source): one row per labor SOURCE used on
a plot, source in {family, hired, other}, and per STAGE of work the form
asks about:

  harvesting        2010-11, 2012-13 ("for harvesting only"); 2015-16 ("for
                    harvesting and threshing")
  field_management  2015-16 ("between planting and harvesting ... weeding,
                    ridging, fertilizing, etc.")
  Farm-level        2018-19, 2023-24: one question on all work since the
                    last interview, so the stage is not resolved

Source: the post-harvest plot
labor roster secta2_harvest{wN} (W1-W3 a single wide file; W4/W5 split it
into secta2a_harvest{wN} family + secta2b_harvest{wN} hired/other).  This
is the construct NGA_GHS{1..5}.do reads then collapses to the household
totals total_labor_days / total_family_labor_days / total_hired_labor_days
/ hired_labor_value.  We keep the PRE-collapse per-(plot, source) rows.

Stores reported item-level fields and the keys that explain them:
  PersonDays  reported person-days of that source on the plot
              (family = Sigma member slots weeks * days per week, W4 the
              member's days; hired = Sigma man/woman/child #workers*days;
              other = their days, W4 #workers*days; mirrors the WB per-group
              products BEFORE the rowtotal/total collapse).
  Derivation  the registry key of that construction (GH #2142), plus
              the shorter reporting window where it applies in W5.
  Wage        pay of hired labor (W5: with the estimated value of
              pay in kind) = Sigma man/woman/child of
              (reported daily wage * hired days).  NaN for family/other.
              2015-16: days * pay, because that form asks
              the pay per day of the whole group.
NO total_labor_days / total_family_labor_days / total_hired_labor_days /
hired_labor_value -- those are SUM / median-wage transformations over
these rows, NEVER stored here.

`source` (index) is a harmonize_labor_source Preferred Label; `v`
auto-joins from sample() at API time.  plot (= plotid, format_id) aligns
with crop_production / plot_inputs on (t, i, plot); t = PH_QUARTER[wave]
(post-harvest round, matching crop_production).

Per-wave source structure:

  W1 2010-11  secta2_harvestw1   wide sa2q* (family slots a-d, hired
              man/woman/child, other sa2q12a/b/c).
  W2 2012-13  secta2_harvestw2   wide sa2q* (same scheme as W1).
  W3 2015-16  secta2_harvestw3   wide sa2q* (same scheme as W1), but eight
              family slots, a-h, and a second set of questions (sa2q1b_*,
              sa2q1c-sa2q1k, sa2q1n_*) on the work before the harvest.
  W4 2018-19  secta2a_harvestw4  long family roster (sa2aq1b days);
              secta2b_harvestw4  plot-level hired/other (sa2bq* scheme).
  W5 2023-24  secta2b_harvestw5  plot-level hired block (sa2bq*_N, N = men,
              women, children), HIRED rows only (GH #2005).  The family
              file (secta2a_harvestw5) records days per WEEK and no number
              of weeks, so it gives no total and is never read here.  The
              exchange block (sa2bq7-sa2bq11) is released only for plots that
              also hired.  A W5 plot total is therefore hired labour alone.
              secta1_harvestw5 says from which date each plot's days are
              counted, and secta_harvestw5 when the planting visit was
              (nigeria.derive_w5_hired_labor).

PP-round plot labor (sect11c1_planting{wN}, W2-W5) is NOT included: it is
a second round of the same source on the same plot; folding it onto the
same (plot, source) row would need a PP+PH SUM (the forbidden total).
"""
import sys

sys.path.append('../../_/')
import pandas as pd

# LSMS_COUNTRY_FALLBACK: owned-output-v1
from lsms_library.local_tools import country_script_output, get_dataframe, to_parquet
from nigeria import (LABOR_ALL_STAGES, LABOR_FIELD, LABOR_HARVEST, PH_QUARTER,
                     W3_FAMILY_SLOTS, at_labor_stage, derive_w5_hired_labor,
                     plot_labor_split, plot_labor_w3_field, plot_labor_wide)

pieces = []

# ----------------------------- W1 2010-11 -----------------------------
t = PH_QUARTER['2010-11']
f = '../2010-11/Data/Post Harvest Wave 1/Agriculture/secta2_harvestw1.dta'
raw = get_dataframe(f, convert_categoricals=False)
pieces.append(at_labor_stage(plot_labor_wide(t, raw), LABOR_HARVEST))

# ----------------------------- W2 2012-13 -----------------------------
t = PH_QUARTER['2012-13']
f = '../2012-13/Data/Post Harvest Wave 2/Agriculture/secta2_harvestw2.dta'
raw = get_dataframe(f, convert_categoricals=False)
pieces.append(at_labor_stage(plot_labor_wide(t, raw), LABOR_HARVEST))

# ----------------------------- W3 2015-16 -----------------------------
t = PH_QUARTER['2015-16']
f = '../2015-16/Data/secta2_harvestw3.dta'
raw = get_dataframe(f, convert_categoricals=False)
pieces.append(at_labor_stage(plot_labor_wide(t, raw, W3_FAMILY_SLOTS, group_pay=True),
                             LABOR_HARVEST))
pieces.append(at_labor_stage(plot_labor_w3_field(t, raw), LABOR_FIELD))

# ----------------------------- W4 2018-19 -----------------------------
t = PH_QUARTER['2018-19']
fam = get_dataframe('../2018-19/Data/secta2a_harvestw4.dta',
                    convert_categoricals=False)
hire = get_dataframe('../2018-19/Data/secta2b_harvestw4.dta',
                     convert_categoricals=False)
pieces.append(at_labor_stage(plot_labor_split(t, fam, hire), LABOR_ALL_STAGES))

# ----------------------------- W5 2023-24 -----------------------------
hire = get_dataframe('../2023-24/Data/Post Harvest Wave 5/Agriculture/secta2b_harvestw5.dta',
                     convert_categoricals=False)
roster = get_dataframe('../2023-24/Data/Post Harvest Wave 5/Agriculture/secta1_harvestw5.dta',
                       convert_categoricals=False)
cover = get_dataframe('../2023-24/Data/Post Harvest Wave 5/Household/secta_harvestw5.dta',
                      convert_categoricals=False)
pieces.append(derive_w5_hired_labor(hire, roster, cover))

# ----------------------------- combine -------------------------------
df = pd.concat(pieces, axis=0)
df = df.sort_index()
df['Derivation'] = df['Derivation'].astype('string')

to_parquet(df, country_script_output('../var/plot_labor.parquet', sys.argv))
