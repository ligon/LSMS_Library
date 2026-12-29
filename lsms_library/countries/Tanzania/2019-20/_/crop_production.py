"""crop_production for Tanzania NPS 2019-20 (NPS-SDD, Extended Panel;
parity-loop GAP 1).

Item-level harvest at grain (t, i, plot_id, j, season, production_obs) -- one
row per crop code per module, production_obs = 'reported:<module>:<crop code>'
(GH #637) -- from three modules:
  AG_SEC_4A  seasonal/annual crops  (ag4a_27 kg; ag4a_19 harvested y/n;
             ag4a_04 intercrop; ag4a_24_2 harvest-end month)
  AG_SEC_6A  perennial FRUIT trees  (ag6a_09 kg; ag6a_06a harvested in the
             past 12 months y/n; ag6a_05; ag6a_07_4)
  AG_SEC_6B  perennial non-fruit    (ag6b_09 kg; ag6b_06a; ag6b_05; ag6b_07_4)
Reported sales (qty kg + value TSH) at (hhid, crop) grain are attached only
where the (hhid, crop) is on a single plot of the module its sale module asks
about: AG_SEC_5A seasonal -> 4A, 7A fruit -> 6A, 7B non-fruit -> 6B.
GH #2097: AG_SEC_4B (short rains: ag4b_28 kg; ag4b_19; ag4b_04; ag4b_24_2) and
its sale module 5B are added as ``short rains`` rows, and every row gains the
``season`` level and ``SourceMember`` (tanzania_nps_crops.modern_crop_production).
Emits raw sdd_hhid as ``i``; the country-level concatenator applies id_walk
and the framework joins ``v`` from sample().
"""
import sys
from lsms_library.datetime_parse import datetime_reports

sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from tanzania import crop_production_for_wave
import _hh_crop_sales
from lsms_library.countries.Tanzania._.tanzania_nps_crops import modern_crop_production


seas = get_dataframe('../Data/AG_SEC_4A.dta', convert_categoricals=False)
fruit = get_dataframe('../Data/AG_SEC_6A.dta', convert_categoricals=False)
peren = get_dataframe('../Data/AG_SEC_6B.dta', convert_categoricals=False)
s5 = get_dataframe('../Data/AG_SEC_5A.dta', convert_categoricals=False)
s7a = get_dataframe('../Data/AG_SEC_7A.dta', convert_categoricals=False)
s7b = get_dataframe('../Data/AG_SEC_7B.dta', convert_categoricals=False)

colmaps = dict(
    seasonal=dict(hhid='sdd_hhid', plot='plotnum', crop='cropid',
                  qty='ag4a_27', harvested='ag4a_19',
                  harvest_month='ag4a_24_2', intercrop='ag4a_04'),
    fruit=dict(hhid='sdd_hhid', plot='plotnum', crop='cropid',
               qty='ag6a_09', harvested='ag6a_06a',
               harvest_month='ag6a_07_4', intercrop='ag6a_05'),
    perennial=dict(hhid='sdd_hhid', plot='plotnum', crop='cropid',
                   qty='ag6b_09', harvested='ag6b_06a',
                   harvest_month='ag6b_07_4', intercrop='ag6b_05'),
    sales_seasonal=dict(hhid='sdd_hhid', crop='cropid',
                        qty='ag5a_02', value='ag5a_03'),
    sales_fruit=dict(hhid='sdd_hhid', crop='cropid',
                     qty='ag7a_03', value='ag7a_04'),
    sales_perennial=dict(hhid='sdd_hhid', crop='cropid',
                         qty='ag7b_03', value='ag7b_04'),
)

sales = dict(seasonal=s5, fruit=s7a, perennial=s7b)
df = crop_production_for_wave('2019-20', seas, fruit, peren, sales=sales, colmaps=colmaps)
# GH #1457: a sale of a code on two or more plots of its module, on ONE Farm-level row.
df = _hh_crop_sales.derive_hh_crop_sale_attachment(df, '2019-20', sales, colmaps)
assert df.index.is_unique, "crop_production 2019-20: (t,i,plot_id,j,production_obs) not unique"
# GH #2097: every row gains the season level and SourceMember; the short rains
# (4B, and its sale module 5B) are added as short-rains rows.
s4b = get_dataframe('../Data/AG_SEC_4B.dta', convert_categoricals=False)
s5b = get_dataframe('../Data/AG_SEC_5B.dta', convert_categoricals=False)
df, _report = modern_crop_production(
    df, '2019-20', 3885, s4b, s5b,
    dict(hhid='sdd_hhid', plot='plotnum', crop='cropid', qty='ag4b_28', harvested='ag4b_19',
         month='ag4b_24_2', intercrop='ag4b_04', sold_qty='ag5b_02', sold_value='ag5b_03'),
    {s: f'AG_SEC_{s}.dta'
     for s in ('4A', '4B', '5A', '5B', '6A', '6B', '7A', '7B')})
assert df.index.is_unique, "crop_production 2019-20: (t,i,plot_id,j,season,production_obs) not unique"
assert len(df) > 0
to_parquet(df, 'crop_production.parquet',
           datetime_audit=datetime_reports('Tanzania', 'crop_production'))
