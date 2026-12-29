#!/usr/bin/env python
"""Build item-level crop_production for Nigeria GHS-Panel (GAP 1).

Natural grain (t, i, plot_id, crop, production_obs): one row per harvest line of
the post-harvest crop module (secta3*).  Stores REPORTED item-level fields --
no yield, no main_crop, no value shares (those are transformations) -- plus
registered release-table harvest estimates in Quantity_kg for W1, W2 and W3
(GH #1518, below; W1 by ruling R32 (b), 2026-12-12).

production_obs (GH #1433) names the line, because harmonize_food folds several codes
onto one label (Yam--roots is 1120-1124) and the W1-W3 rosters can repeat a code on
a plot.  W1-W3 pass the roster's own `cropid` as `line`; W4/W5 ship none, and the
code names the line.  W1's `cropid` is blank on 6 labelled lines, hence its
`source_ref`.  See nigeria._crop_line_observations.

Per-wave source structure (post-harvest round):

  W1 2010-11  secta3_harvestw1.dta      single plot-crop file; sold +
              (Post Harvest Wave 1/Agriculture)   value at plot-crop grain,
                                        with the sale's OWN unit (sa3q11b).
  W2 2012-13  secta3_harvestw2.dta      single plot-crop file; sold +
              (Post Harvest Wave 2/Agriculture)   value at plot-crop grain,
                                        with the sale's OWN unit (sa3q11b).
  W3 2015-16  secta3i_harvestw3.dta     annual plot-crop harvest qty/unit.
  W4 2018-19  secta3i_harvestw4.dta     annual plot-crop harvest qty/unit;
              secta3iii_harvestw4.dta   perennial/tree plot-crop harvest.
  W5 2023-24  secta3i_harvestw5.dta     annual plot-crop harvest qty/unit;
              secta3iii_harvestw5.dta   perennial/tree plot-crop harvest.
              (Post Harvest Wave 5/Agriculture)
  W3-W5       secta3ii_harvestw{3,4,5}  the SALE, at hh-crop grain: no plot.
              Placed on the household's one row for that crop that states a
              harvest (positive Quantity), else on ONE plot_id='Farm-level' row
              with no harvest Quantity (GH #843; nigeria._attach_hh_crop_sales).

KgFactor (GH #859): the survey's own "Kg/L conversion factor" (`*_conv`),
asked BESIDE the harvest quantity and unit, carried per row.  Only W4 and W5
ship one at all; W1/W2/W3 have no `*_conv` column in any harvest file, so
KgFactor is legitimately all-NaN there (hence `optional: true`).  Wired, per
section, to the `*_conv` that pairs with the quantity/unit this build stores:

  W4 secta3i    sa3iq6_conv     (pairs with sa3iq6i  / sa3iq6ii)
  W4 secta3iii  sa3iiiq13_conv  (pairs with sa3iiiq13a / sa3iiiq13c)
  W5 secta3i    sa3iq9_conv     (pairs with sa3iq9a  / sa3iq9b)
  W5 secta3iii  sa3iiiq23_conv  (pairs with sa3iiiq23a / sa3iiiq23b)

Deliberately NOT wired: sa3iq6d_conv (W4) and sa3iq15_conv (W5) belong to the
"How much MORE [CROP] does HH expect to harvest" block, which has its OWN
unit/size/condition columns this build never reads -- their factor describes a
different container; and sa3iiq1_conv (secta3ii, W4/W5) rates the household's
TOTAL harvest, at hh-crop grain with no plot linkage, not this row's quantity.

KgFactor_sold (GH #843): that same sa3iiq1_conv DOES rate the W4/W5 sale, because
the form states the sale in the total harvest's unit (W5 interviewer manual
p. 99: "in the SAME UNIT AS THE QUANTITY HARVESTED").  It is kg per one sold unit,
arrives with hh_sales, and is a column apart from KgFactor.  W1-W3 ship none.

Unit_sold (GH #824): the A3 sale block asks q11 "How much did you sell to
or through this [BUYER]?" with its OWN quantity and PROD. UNIT CODE
(sa3q11b), distinct from the harvest unit q6b that `u` carries.  W1/W2 pass
it as `unit_sold`; it is canonicalised through the same `_canon_unit` as
`u`.  Identified by the survey's value-label vocabulary -- sa3q11b carries
the identical code->label set as the harvest unit column in both waves (W1
36 labels, W2 48) -- not by the variable label, whose W1 text reads
"(11a)...(unit)".  No sold-CONDITION column exists in W1/W2 A3.  W3 asks the
sale its own unit (sa3iiq5b); W4/W5 ask only a quantity "Of the [QTY] [UNIT]
[CONDITION] of [CROP] harvested", so the sale is in the unit of the household's
total harvest (sa3iiq1c / sa3iiq3b).  On a W3-W5 row `Unit_sold` can therefore
differ from `u`, and on a Farm-level row `u` is 'Unknown' beside a real
`Unit_sold`: that row has no harvest for `u` to describe (GH #843).

harvest_unit_code and sold_unit_code (GH #2218) retain the W1/W2 A3
answers behind `u` and `Unit_sold`. Use the code card for that visit only.
For example, code 21 describes a basket in W1 and a sack in W2.

Value_harvested (GH #844): the household's own Naira VALUATION of the
harvest the row's Quantity measures, asked on the same plot-crop row in every
wave -- never a transaction, so distinct from Value_sold.  The wording differs:

  W1/W2  sa3q18     "If you had sold all [CROP] harvested since the last
                    visit, what would be the total value?" (sale block)
  W3     sa3iq6a    "What is the estimated value of the [CROP] harvested
                    during this agricultural (rainy) season?"
  W4     sa3iq6a    (secta3i) / sa3iiiq14 (secta3iii) "What is the estimated
                    value of the [CROP] harvested from [PLOT] ...?"
  W5     sa3iq10    (secta3i) / sa3iiiq24 (secta3iii), same wording as W4.

Months (GH #1045, ruling @ligon 2026-12-11, A5), 'YYYY-MM' text from the
recorded month and year, NA where either is missing:

  harvest_month        the harvest END ("complete the harvest"): W3/W4 sa3iq6c1/2,
                       W4 sa3iiiq12a/b, W5 sa3iq14a/b, sa3iiiq22a/b.
  harvest_start_month  the harvest START, "When did household start the harvest
                       of [CROP]": W4 sa3iq4a1/a2 (secta3i), sa3iiiq8a/b
                       (secta3iii); W5 sa3iq5a/b, sa3iiiq18a/b.  These four
                       pairs were served as planting_month until the ruling.
                       W3 sa3iq4a1/a2 (secta3i), "WHEN DID YOU START HARVEST?"
                       (GH #1045 R5).  W1/W2 ask none.
  planting_month       no post-harvest file asks it.  W4/W5 ANNUAL lines take the
                       post-planting crop roster's answer (GH #1045 A5 "+"): W4
                       sect11f s11fq3_1/s11fq3_2, W5 s11fq11_month/_year, "When was
                       most of the [CROP] seeds planted on [PLOT] this agricultural
                       season?", joined on the wave's raw (hhid, plotid, cropcode);
                       NA where no post-planting line, or several that disagree,
                       answer it (nigeria._pp_planting_months).  NA on W1-W3, on
                       tree / permanent lines (asked only a planting YEAR) and on a
                       Farm-level row.

crop labels (j): cropcode -> Preferred Label via harmonize_food (shared
with food_acquired; reused food labels where the crop is a consumed food).
units (u): native production-unit label normalized to a base Preferred
Label registered in the `u` table.  `v` is added at API time by
_join_v_from_sample.  plot_id aligns with plot_features (format_id).
"""
import sys

sys.path.append('../../_/')
import pandas as pd

# LSMS_COUNTRY_FALLBACK: owned-output-v1
from lsms_library.local_tools import country_script_output, get_dataframe, source_fingerprint, to_parquet
from nigeria import (PH_QUARTER, W3_HARVEST_UNIT_OVERRIDE, crop_production_for_wave,
                     crop_production_w1, crop_production_w2,
                     _align_pp_planting_month, _crop_labels, _pp_planting_months,
                     format_id, hh_crop_sale_records)

crop_labels = _crop_labels()


def _intercropped_from_planting(planting_fn, method='s11fq2', intercropped_codes=range(2, 8)):
    """Derive a per-(i, plot, cropcode) intercropped flag from the
    post-planting crop roster (sect11f).  `method` names the roster's
    cropping question: W1-W3 `s11fq2` "What was the method of cropping?"
    (1 mono-cropping -> False; 2..7 inter/relay/mixed/alley/strip/other ->
    True); W4 `s11fq2a` and W5 `s11fq4` "Is the [CROP] on [PLOT] a purestand
    or inter-cropped with another crop?" (1 PURESTAND -> False, 2
    INTER-CROPPING -> True; GH #1045 R4).  Any other answer is NA.  Returns a
    frame keyed by (i, plot_id, crop_code).

    A roster that cannot be read, or lacks the key or the `method` column,
    RAISES: until GH #1045 R4 it returned None, and W4's roster, which has no
    `s11fq2`, served every line NA without a word."""
    df = get_dataframe(planting_fn, convert_categoricals=False)
    cols = {c.lower(): c for c in df.columns}
    missing = [c for c in ('hhid', 'plotid', 'cropcode', method) if c not in cols]
    if missing:
        raise KeyError(f'{planting_fn}: no {missing} column(s) for intercropped')
    cc, plot, hh, q2 = (cols[c] for c in ('cropcode', 'plotid', 'hhid', method))
    code = pd.to_numeric(df[q2], errors='coerce')
    inter = pd.Series(pd.NA, index=df.index, dtype='boolean')
    inter = inter.where(~(code == 1), False)
    inter = inter.where(~(code.isin(list(intercropped_codes))), True)
    key = pd.DataFrame({
        'i': df[hh].apply(format_id).values,
        'plot_id': df[plot].apply(format_id).values,
        'crop_code': pd.to_numeric(df[cc], errors='coerce').astype('Int64').values,
        'intercropped': inter.values,
    })
    key = key.dropna(subset=['intercropped']).drop_duplicates(['i', 'plot_id', 'crop_code'])
    return key


def _align_intercropped(raw, hhid, plot, cropcol, planting_fn, **question):
    """Build an intercropped Series aligned to `raw` rows by joining the
    planting-roster flag on (i, plot, cropcode); `question` passes the
    roster's cropping question to `_intercropped_from_planting`."""
    key = _intercropped_from_planting(planting_fn, **question)
    j = pd.DataFrame({
        'i': raw[hhid].apply(format_id).values,
        'plot_id': raw[plot].apply(format_id).values,
        'crop_code': pd.to_numeric(raw[cropcol], errors='coerce').astype('Int64').values,
    }, index=raw.index)
    merged = j.merge(key, on=['i', 'plot_id', 'crop_code'], how='left')
    return pd.Series(merged['intercropped'].values, index=raw.index, dtype='boolean')



def _align_percent_planted(raw, hhid, plot, cropcol, planting_fn, *, percent, field):
    """The post-planting roster's "Approximately what percent of [PLOT] is
    planted with [CROP]?" (W4 `s11fq1`, W5 `s11fq3`), as a float Series aligned
    to `raw` rows by joining on the key `_align_intercropped` uses, the wave's
    raw (hhid, plotid, cropcode) through `format_id` (GH #2179, ruling @ligon
    2026-12-21).

    Field crops only (W4 `s11fq0`, W5 `s11fq2` == 1); a tree crop is asked a
    different question (W4 `s11fq4`, W5 `s11fq14`), which is not served.
    Served as reported, never renormalised: the crops of one intercropped plot
    may sum past 100.  NA where the line has no roster partner, the partner is
    a tree crop, or the answer is blank.  A roster that cannot be read, lacks a
    column, or repeats a key RAISES."""
    df = get_dataframe(planting_fn, convert_categoricals=False)
    cols = {c.lower(): c for c in df.columns}
    missing = [c for c in ('hhid', 'plotid', 'cropcode', percent, field) if c not in cols]
    if missing:
        raise KeyError(f'{planting_fn}: no {missing} column(s) for percent_planted')
    hh, pl, cc, pc, fc = (cols[c] for c in ('hhid', 'plotid', 'cropcode', percent, field))
    key = pd.DataFrame({
        'i': df[hh].apply(format_id).values,
        'plot_id': df[pl].apply(format_id).values,
        'crop_code': pd.to_numeric(df[cc], errors='coerce').astype('Int64').values,
        'percent_planted': pd.to_numeric(df[pc], errors='coerce').astype('float64').values,
    })
    repeated = key.duplicated(['i', 'plot_id', 'crop_code'])
    if repeated.any():
        raise ValueError(f'{planting_fn}: {int(repeated.sum())} repeated (hhid, plotid, '
                         'cropcode) key(s); percent_planted selects no line')
    is_field = (pd.to_numeric(df[fc], errors='coerce') == 1).to_numpy()
    key['percent_planted'] = key['percent_planted'].where(is_field)
    j = pd.DataFrame({
        'i': raw[hhid].apply(format_id).values,
        'plot_id': raw[plot].apply(format_id).values,
        'crop_code': pd.to_numeric(raw[cropcol], errors='coerce').astype('Int64').values,
    }, index=raw.index)
    merged = j.merge(key, on=['i', 'plot_id', 'crop_code'], how='left', validate='m:1')
    return pd.Series(merged['percent_planted'].values, index=raw.index, dtype='float64')


pieces = []

# ----------------------------- W1 2010-11 -----------------------------
t = PH_QUARTER['2010-11']
f = '../2010-11/Data/Post Harvest Wave 1/Agriculture/secta3_harvestw1.dta'
raw = get_dataframe(f, convert_categoricals=False)
dec = get_dataframe(f, convert_categoricals=True)
# Required release lookup, declared literally for the managed build manifest
# (GH #1518, ruling R32 (b) 2026-12-12).  Only this wave's native crop and
# sized MASS unit (never a jerry can, never the sale unit); see
# nigeria._CROP_RELEASE.
w1_conv = get_dataframe('../2010-11/Data/w1agnsconversion.csv', convert_categoricals=False)
inter = _align_intercropped(
    raw, 'hhid', 'plotid', 'sa3q2',
    '../2010-11/Data/Post Planting Wave 1/Agriculture/sect11f_plantingw1.dta')
pieces.append(crop_production_w1(dict(
    df=raw, dec=dec, hhid='hhid', plot='plotid', crop='sa3q2',
    line='cropid', source_ref=source_fingerprint(f),
    qty='sa3q6a', unit='sa3q6b',
    qty_sold='sa3q11a', unit_sold='sa3q11b', value_sold='sa3q12', sold_on='plot',
    value_harvested='sa3q18',
    intercropped=inter, perennial=False), crop_labels, w1_conv))

# ----------------------------- W2 2012-13 -----------------------------
f = '../2012-13/Data/Post Harvest Wave 2/Agriculture/secta3_harvestw2.dta'
raw = get_dataframe(f, convert_categoricals=False)
dec = get_dataframe(f, convert_categoricals=True)
# Required release lookup, declared literally for the managed build manifest.
# Only this wave's native crop and named production unit, never the sale unit.
w2_conv = get_dataframe('../2012-13/Data/w2agnsconversion.csv', convert_categoricals=False)
inter = _align_intercropped(
    raw, 'hhid', 'plotid', 'cropcode',
    '../2012-13/Data/Post Planting Wave 2/Agriculture/sect11f_plantingw2.dta')
pieces.append(crop_production_w2(dict(
    df=raw, dec=dec, hhid='hhid', plot='plotid', crop='cropcode', line='cropid',
    qty='sa3q6a1', unit='sa3q6a2',
    qty_sold='sa3q11a', unit_sold='sa3q11b', value_sold='sa3q12', sold_on='plot',
    value_harvested='sa3q18',
    intercropped=inter, perennial=False), crop_labels, w2_conv))

# ----------------------------- W3 2015-16 -----------------------------
# secta3i: annual plot-crop harvest.  Sold/value are hh-crop grain (secta3ii);
# hh_sales places them per the GH #843 ruling.  GH #1518: the shipped
# ag_conv_w3.dta gives the line's Quantity_kg on its native (crop, sized unit,
# zone) key (nigeria.crop_conversion_table; never a KgFactor).
t = PH_QUARTER['2015-16']
f = '../2015-16/Data/secta3i_harvestw3.dta'
raw = get_dataframe(f, convert_categoricals=False)
dec = get_dataframe(f, convert_categoricals=True)
ag_conv = get_dataframe('../2015-16/Data/ag_conv_w3.dta', convert_categoricals=False)
inter = _align_intercropped(
    raw, 'hhid', 'plotid', 'cropcode',
    '../2015-16/Data/sect11f_plantingw3.dta')
pieces.append(crop_production_for_wave(t, [dict(
    df=raw, dec=dec, hhid='hhid', plot='plotid', crop='cropcode', line='cropid',
    qty='sa3iq6i', unit='sa3iq6ii', value_harvested='sa3iq6a',
    harv_start_m='sa3iq4a1', harv_start_y='sa3iq4a2',  # GH #1045 R5
    harv_m='sa3iq6c1', harv_y='sa3iq6c2', conversion=ag_conv, zone='zone',
    unit_override=W3_HARVEST_UNIT_OVERRIDE,
    intercropped=inter, perennial=False)], crop_labels,
    hh_sales=hh_crop_sale_records('2015-16', crop_labels)))

# ----------------------------- W4 2018-19 -----------------------------
# secta3i annual + secta3iii perennial, both plot-crop.
t = PH_QUARTER['2018-19']
frames = []
fa = '../2018-19/Data/secta3i_harvestw4.dta'
raw_a = get_dataframe(fa, convert_categoricals=False)
dec_a = get_dataframe(fa, convert_categoricals=True)
# W4's cropping question is s11fq2a (purestand / inter-cropping); the roster has
# no s11fq2 (GH #1045 R4).  Asked of field crops only: tree lines stay NA.
inter_a = _align_intercropped(
    raw_a, 'hhid', 'plotid', 'cropcode',
    '../2018-19/Data/sect11f_plantingw4.dta',
    method='s11fq2a', intercropped_codes=(2,))
# GH #1045 (ruling 2026-12-11, A5 "+"): the PLANTING month is asked only in the
# post-planting crop roster; attached to the annual lines on raw ids.
plant_a, _ = _align_pp_planting_month(raw_a, _pp_planting_months(
    get_dataframe('../2018-19/Data/sect11f_plantingw4.dta', convert_categoricals=False),
    month='s11fq3_1', year='s11fq3_2'))
# GH #2179 (ruling 2026-12-21): the reported percent of the plot planted to the
# field crop, s11fq1 (s11fq0 == 1), on the same key; never renormalised.
pct_a = _align_percent_planted(
    raw_a, 'hhid', 'plotid', 'cropcode',
    '../2018-19/Data/sect11f_plantingw4.dta', percent='s11fq1', field='s11fq0')
frames.append(dict(
    df=raw_a, dec=dec_a, hhid='hhid', plot='plotid', crop='cropcode',
    qty='sa3iq6i', unit='sa3iq6ii', kg_factor='sa3iq6_conv',
    value_harvested='sa3iq6a', planting=plant_a,
    harv_start_m='sa3iq4a1', harv_start_y='sa3iq4a2',
    harv_m='sa3iq6c1', harv_y='sa3iq6c2',
    intercropped=inter_a, percent_planted=pct_a, perennial=False))
fp = '../2018-19/Data/secta3iii_harvestw4.dta'
raw_p = get_dataframe(fp, convert_categoricals=False)
dec_p = get_dataframe(fp, convert_categoricals=True)
frames.append(dict(
    df=raw_p, dec=dec_p, hhid='hhid', plot='plotid', crop='cropcode',
    qty='sa3iiiq13a', unit='sa3iiiq13c', kg_factor='sa3iiiq13_conv',
    value_harvested='sa3iiiq14',
    harv_start_m='sa3iiiq8a', harv_start_y='sa3iiiq8b',
    harv_m='sa3iiiq12a', harv_y='sa3iiiq12b',
    perennial=True))
pieces.append(crop_production_for_wave(
    t, frames, crop_labels, hh_sales=hh_crop_sale_records('2018-19', crop_labels)))

# ----------------------------- W5 2023-24 -----------------------------
t = PH_QUARTER['2023-24']
frames = []
fa = '../2023-24/Data/Post Harvest Wave 5/Agriculture/secta3i_harvestw5.dta'
raw_a = get_dataframe(fa, convert_categoricals=False)
dec_a = get_dataframe(fa, convert_categoricals=True)
# W5's cropping question is s11fq4, worded as W4's s11fq2a; its s11fq2 is "field
# crop or tree crop", not the cropping method (GH #1045 R4; _/CONTENTS.org).
inter_a = _align_intercropped(
    raw_a, 'hhid', 'plotid', 'cropcode',
    '../2023-24/Data/Post Planting Wave 5/Agriculture/sect11f_plantingw5.dta',
    method='s11fq4', intercropped_codes=(2,))
# GH #1045 A5 "+", as W4.
plant_a, _ = _align_pp_planting_month(raw_a, _pp_planting_months(
    get_dataframe('../2023-24/Data/Post Planting Wave 5/Agriculture/sect11f_plantingw5.dta',
                  convert_categoricals=False),
    month='s11fq11_month', year='s11fq11_year'))
# GH #2179, as W4: s11fq3 where s11fq2 == 1 (field crop).
pct_a = _align_percent_planted(
    raw_a, 'hhid', 'plotid', 'cropcode',
    '../2023-24/Data/Post Planting Wave 5/Agriculture/sect11f_plantingw5.dta',
    percent='s11fq3', field='s11fq2')
frames.append(dict(
    df=raw_a, dec=dec_a, hhid='hhid', plot='plotid', crop='cropcode',
    qty='sa3iq9a', unit='sa3iq9b', kg_factor='sa3iq9_conv',
    value_harvested='sa3iq10', planting=plant_a,
    harv_start_m='sa3iq5a', harv_start_y='sa3iq5b',
    harv_m='sa3iq14a', harv_y='sa3iq14b',
    intercropped=inter_a, percent_planted=pct_a, perennial=False))
fp = '../2023-24/Data/Post Harvest Wave 5/Agriculture/secta3iii_harvestw5.dta'
raw_p = get_dataframe(fp, convert_categoricals=False)
dec_p = get_dataframe(fp, convert_categoricals=True)
frames.append(dict(
    df=raw_p, dec=dec_p, hhid='hhid', plot='plotid', crop='cropcode',
    qty='sa3iiiq23a', unit='sa3iiiq23b', kg_factor='sa3iiiq23_conv',
    value_harvested='sa3iiiq24',
    harv_start_m='sa3iiiq18a', harv_start_y='sa3iiiq18b',
    harv_m='sa3iiiq22a', harv_y='sa3iiiq22b',
    perennial=True))
pieces.append(crop_production_for_wave(
    t, frames, crop_labels, hh_sales=hh_crop_sale_records('2023-24', crop_labels)))

# ----------------------------- combine -------------------------------
df = pd.concat(pieces, axis=0)
df = df.sort_index()
# Concatenating all-NaN waves (W1-W3, no `*_conv` anywhere) with float waves
# can degrade the dtype; pin it so the parquet stores a float column.
df['KgFactor'] = pd.to_numeric(df['KgFactor'], errors='coerce').astype('float64')
# Same pin for the sale columns (W1/W2 read off the row, W3-W5 hh_sales) and
# the row's provenance; the parquet must store these types, not object.
df['Quantity_sold'] = pd.to_numeric(df['Quantity_sold'],
                                    errors='coerce').astype('float64')
df['Value_sold'] = pd.to_numeric(df['Value_sold'],
                                 errors='coerce').astype('float64')
df['Unit_sold'] = df['Unit_sold'].astype('string')
for col in ('harvest_unit_code', 'sold_unit_code'):
    df[col] = df[col].astype('Int64')  # W3–W5 have no plot-level A3 sale.
df['KgFactor_sold'] = pd.to_numeric(df['KgFactor_sold'],
                                    errors='coerce').astype('float64')
df['Derivation'] = df['Derivation'].astype('string')
# The three month columns are text (GH #1535); each is NA in some wave
# (planting_month W1-W3, harvest_start_month W1/W2, harvest_month W1/W2), so
# pin all three rather than trust the concat.
for col in ('planting_month', 'harvest_start_month', 'harvest_month'):
    df[col] = df[col].astype('string')
# A Farm-level row has no annual/perennial answer (GH #843), and a tree line or
# a Farm-level row no cropping answer.
df['perennial'] = df['perennial'].astype('boolean')
df['intercropped'] = df['intercropped'].astype('boolean')
# Reported percent planted (GH #2179): W4/W5 annual lines only; float elsewhere.
df['percent_planted'] = pd.to_numeric(df['percent_planted'],
                                      errors='coerce').astype('float64')
# And for Value_harvested (GH #844), present in every wave but pinned anyway.
df['Value_harvested'] = pd.to_numeric(df['Value_harvested'],
                                      errors='coerce').astype('float64')

to_parquet(df, country_script_output('../var/crop_production.parquet', sys.argv))
