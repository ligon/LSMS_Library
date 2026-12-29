#!/usr/bin/env python
"""Build crop_production for Ethiopia ESS 2013-14 (Wave 2; GAP 1).

Item-level harvest at (t, i, plot_id, j, u, production_obs) from §9
(sect9_ph_w2), with planting month from §4 (sect4_pp_w2) and reported sale
qty/value from §11
(sect11_ph_w2), plus the §12 tree/fruit/vegetable/root-crop sale module
(sect12_ph_w2; GH #820).

W2 specifics: §9 harvest qty ph_s9q04_a is in a NATIVE unit (code
ph_s9q04_b) — we carry the reported quantity and the native unit label
(no kg conversion).  intercropped from §9 ph_s9q01 (1=Pure->False,
2=Mixed->True).  §11 sale qty ph_s11q03_a is in KILOS (ph_s11q03_b is the
grams residual, added as GRAMS / 1000 since GH #1959, a blank KILOS read as 0:
registered derivation kilos-plus-grams), so the sale unit is 'Kg'; sale value
is ph_s11q04.
i = household_id2 (matches sample().i / plot_features for W2).

§12 (GH #820): Q6 sold flag ph_s12q06, Q7 quantity sold ph_s12q07 (KG, per
the W2 questionnaire header and variable label), Q8 value ph_s12q08 (Birr;
"IF SOLD IN-KIND, PLEASE RECORD THE CASH VALUE OF SALES").  §9 INCLUDES
tree/root crops in W2, so §12 only fills the sale columns §11 left empty --
see ethiopia._attach_sect12_sales.

production_obs (GH #1461): reported:crop_code:<n>; §9 ships no documented line
id.
This file lists 605 records twice, identical in every column; the builder
drops the repeats (ethiopia.py, "§9 REPEAT RECORDS").
"""
import sys

sys.path.append('../../_/')
sys.path.append('../../../_/')
from lsms_library.datetime_parse import wave_datetime_audit
from lsms_library.local_tools import get_dataframe, to_parquet
from ethiopia import crop_production_for_wave


harvest  = get_dataframe('../Data/sect9_ph_w2.dta',  convert_categoricals=False)
hlabels  = get_dataframe('../Data/sect9_ph_w2.dta',  convert_categoricals=True)
hunit    = hlabels['ph_s9q04_b']
hcf      = hlabels['ph_s9q04_b_cf']   # conversion-table unit code's label (GH #2194)
planting = get_dataframe('../Data/sect4_pp_w2.dta',  convert_categoricals=False)
sale     = get_dataframe('../Data/sect11_ph_w2.dta', convert_categoricals=False)
sale12   = get_dataframe('../Data/sect12_ph_w2.dta', convert_categoricals=False)

colmap = dict(
    hhid='household_id2', holder_id='holder_id',
    parcel_id='parcel_id', field_id='field_id',
    crop_code='crop_code',
    quantity='ph_s9q04_a', unit='ph_s9q04_b',
    kg_estimate='ph_s9q05',           # §9 field kg estimate, as recorded (GH #2124)
    kg_estimate_source='sect9_ph_w2.dta:ph_s9q05',
    unit_cf='ph_s9q04_b_cf',       # Crop_CF_Wave2 unit code, as recorded (GH #2194)
    harvest_month='ph_s9q07_b',
    intercrop='ph_s9q01',
    pl_crop_code='crop_code', pl_month='pp_s4q12_a',
    s_crop_code='crop_code', s_sold_flag='ph_s11q01',
    s_qty='ph_s11q03_a', s_value='ph_s11q04',     # sale qty kilos, value Birr
    s_qty_grams='ph_s11q03_b',                     # + grams (GH #1959, kilos-plus-grams)
    s12_crop_code='crop_code', s12_sold_flag='ph_s12q06',
    s12_qty='ph_s12q07', s12_value='ph_s12q08',     # §12 qty KG, value Birr
)

df = crop_production_for_wave('2013-14', harvest, planting, sale, colmap,
                              unit_labels=hunit, sale12=sale12, audit_months=True,
                              unit_cf_labels=hcf)

assert len(df) > 0, "crop_production 2013-14 produced no rows"
to_parquet(df, 'crop_production.parquet',
           datetime_audit=wave_datetime_audit('Ethiopia', 'crop_production', '2013-14'))
