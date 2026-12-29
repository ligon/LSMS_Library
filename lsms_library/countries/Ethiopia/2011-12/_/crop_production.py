#!/usr/bin/env python
"""Build crop_production for Ethiopia ESS 2011-12 (Wave 1; GAP 1).

Item-level harvest at (t, i, plot_id, j, u, production_obs) from §9 post-harvest
(sect9_ph_w1), with planting month from §4 (sect4_pp_w1), the plot-level
mixed-stand flag from §3 (sect3_pp_w1), and reported sale qty/value from
§11 (sect11_ph_w1), plus the §12 tree/fruit/root-crop sale module
(sect12_ph_w1; GH #820).

W1 specifics: the §9 harvest quantity is reported directly in KILOS
(ph_s9q12_a) plus GRAMS (ph_s9q12_b), so u='Kg' and no unit code exists.
Since GH #1959 (ruling A3, 2026-12-21) the served kilograms are KILOS +
GRAMS / 1000 where GRAMS is positive (a blank KILOS read as 0); the §11 sale quantity likewise
(ph_s11q03_a + ph_s11q03_b / 1000), and the §11 sale value is BIRR + BIRR
DECIMAL / 100 (ph_s11q04_a + ph_s11q04_b / 100).  Registered derivations
kilos-plus-grams and birr-plus-decimal (Ethiopia/_/derivations.yml).  §9 has no pure/mixed-stand item variable, so
intercropped comes from the §3 plot roster (pp_s3q03: 1=No, 2=Yes).
i = household_id (matches sample().i for W1).

§12 (GH #820): Q6 sold flag ph_s12q06, Q7 quantity sold ph_s12q07 (KG,
per the W1 questionnaire header and variable label), Q8 value ph_s12q08
(Birr).  W1 §9 EXCLUDES tree/root crops by its own header, so most §12
pairs have no §9 row to attach to; a SALE among them has a Farm-level row
(GH #1457), unless the §12 Q3 pass below moves it onto its field row -- see
ethiopia._attach_sect12_sales and Ethiopia/_/CONTENTS.org.

§12 Q3 harvest rows (GH #1570; rulings @ligon 2026-10-23 on PR #1257 and
2026-12-11, R31): a §12 line whose (household, holder, crop) is on exactly
one §4 field and has no §9 line, and that records Q3 (ph_s12q03, kg harvested
in the past 12 months), gets a row of its own on that field, Quantity = Q3,
stamped Ethiopia::crop_production::sect12-q3-harvest.  Its sale is Q6-Q8 (a
recorded No is 0 sold); a sale's Farm-level row is removed and its cells ride
on this row instead.  Every other line is held and counted
(Sect12HarvestWarning); see ethiopia._sect12_harvest_lines.  The §9
crop labels (convert_categoricals=True) tell the pass which §9 lines name no
crop the survey identifies.

production_obs (GH #1461): reported:crop_code:<n>; §9 ships no documented line
id.
"""
import sys

sys.path.append('../../_/')
sys.path.append('../../../_/')
from lsms_library.datetime_parse import wave_datetime_audit
from lsms_library.local_tools import get_dataframe, to_parquet
from ethiopia import crop_production_for_wave


harvest  = get_dataframe('../Data/sect9_ph_w1.dta',  convert_categoricals=False)
hcrop    = get_dataframe('../Data/sect9_ph_w1.dta',  convert_categoricals=True)['crop_code']
planting = get_dataframe('../Data/sect4_pp_w1.dta',  convert_categoricals=False)
intercrop = get_dataframe('../Data/sect3_pp_w1.dta', convert_categoricals=False)
sale     = get_dataframe('../Data/sect11_ph_w1.dta', convert_categoricals=False)
sale12   = get_dataframe('../Data/sect12_ph_w1.dta', convert_categoricals=False)

colmap = dict(
    hhid='household_id', holder_id='holder_id',
    parcel_id='parcel_id', field_id='field_id',
    crop_code='crop_code',
    quantity='ph_s9q12_a',         # reported harvest, KILOS (u = 'Kg')
    quantity_grams='ph_s9q12_b',   # ... plus GRAMS (GH #1959, kilos-plus-grams)
    harvest_month='ph_s9q13_b',    # harvest-end month
    # intercrop: §9 has none in W1 -> plot-roster fallback
    ic_holder_id='holder_id', ic_parcel_id='parcel_id',
    ic_field_id='field_id', ic_flag='pp_s3q03',
    pl_crop_code='crop_code', pl_month='pp_s4q12_a',
    s_crop_code='crop_code', s_sold_flag='ph_s11q01',
    s_qty='ph_s11q03_a', s_value='ph_s11q04_a',   # sale qty kilos, value Birr
    s_qty_grams='ph_s11q03_b',                     # + grams (GH #1959, kilos-plus-grams)
    s_value_decimal='ph_s11q04_b',                 # + Birr decimal (GH #1959, birr-plus-decimal)
    s12_crop_code='crop_code', s12_sold_flag='ph_s12q06',
    s12_qty='ph_s12q07', s12_value='ph_s12q08',     # §12 qty KG, value Birr
    s12_harvest='ph_s12q03',                         # §12 Q3 harvest, KG, past 12 months (GH #1570)
)

df = crop_production_for_wave('2011-12', harvest, planting, sale, colmap,
                              intercrop=intercrop, sale12=sale12,
                              harvest_crop_labels=hcrop, audit_months=True)

assert len(df) > 0, "crop_production 2011-12 produced no rows"
to_parquet(df, 'crop_production.parquet',
           datetime_audit=wave_datetime_audit('Ethiopia', 'crop_production', '2011-12'))
