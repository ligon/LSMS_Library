"""Build crop_production for Malawi IHS3/IHPS 2010-11 (GAP 1).

Item-level (t, i, plot, crop) harvest feature.  Sources (Full_Sample/
Agriculture):
  * ag_mod_g — seasonal harvest, plot=ag_g0b, crop=ag_g0d (codes 1-48).  Code
    48 OTHER (SPECIFY) carries its name on the row, ag_g0d_os; a line naming
    cowpea is served 'Cowpea (Khobwe)' (GH #1228).
  * ag_mod_p — perennial harvest, plot=ag_p0b, crop=ag_p0d (codes->+1000).
  * ag_mod_i — seasonal SALE (hh, crop): crop=ag_i0b, sold=ag_i01,
    qty=ag_i02a, unit=ag_i02b, S/U=ag_i02c, value=ag_i03.  No plot id.
  * ag_mod_q — perennial SALE (hh, crop): crop=ag_q0b, qty=ag_q02a,
    unit=ag_q02b, value=ag_q03.  NO S/U column in this wave (ag_q02c
    exists from 2016-17 only): every perennial sale is
    `unknown_condition` on the sale side and attaches on the wildcard
    (registered as Malawi::crop_production::sale-basis-unknown-wildcard).

i = format_id(case_id), aligning with plot_features 2010-11.  Sale is
attached only to single-plot (i, crop) rows (see malawi.assemble_
crop_production).  See lsms_library/countries/Malawi/_/malawi.py.
"""
import sys

sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet, format_id
from malawi import (_harvest_block, _sale_block, assemble_crop_production,
                    crop_source_fingerprint, drop_repeated_records)


WAVE = '2010-11'
BASE = '../Data/Full_Sample/Agriculture/'

g = get_dataframe('../Data/Full_Sample/Agriculture/ag_mod_g.dta', convert_categoricals=False)
p = get_dataframe('../Data/Full_Sample/Agriculture/ag_mod_p.dta', convert_categoricals=False)
i_mod = get_dataframe('../Data/Full_Sample/Agriculture/ag_mod_i.dta', convert_categoricals=False)
q = get_dataframe('../Data/Full_Sample/Agriculture/ag_mod_q.dta', convert_categoricals=False)

# IHS3 ships exact repeat RECORDS (every column equal, `visit` and `ea_id`
# included): G 9, P 1, I 61, Q 15.  A repeat is a duplicate entry, not a
# second harvest or sale, so it is dropped on the full raw record before any
# block projects it (GH #637 tail; malawi.drop_repeated_records).
g, p, i_mod, q = (drop_repeated_records(df) for df in (g, p, i_mod, q))

for df in (g, p, i_mod, q):
    df['hhid'] = df['case_id'].apply(format_id)

harvest = [
    _harvest_block(g, hhid='hhid', plotkey='ag_g0b', cropcode='ag_g0d',
                   qty='ag_g13a', unit='ag_g13b', condition='ag_g13c',
                   plant_m='ag_g05a', plant_y='ag_g05b', harv_m='ag_g12b',
                   intercrop='ag_g01', perennial=False, t=WAVE,
                   unit_text='ag_g13b_os', crop_text='ag_g0d_os',
                   source_ref=crop_source_fingerprint(
                       '../Data/Full_Sample/Agriculture/ag_mod_g.dta', script_path=__file__)),
    _harvest_block(p, hhid='hhid', plotkey='ag_p0b', cropcode='ag_p0d',
                   qty='ag_p09a', unit='ag_p09b', plant_y='ag_p04',
                   harv_m='ag_p06c', perennial=True, t=WAVE, unit_text='ag_p09b_os',
                   source_ref=crop_source_fingerprint(
                       '../Data/Full_Sample/Agriculture/ag_mod_p.dta', script_path=__file__)),
]

sale = [
    _sale_block(i_mod, hhid='hhid', cropcode='ag_i0b', sold_flag='ag_i01',
                qty_sold='ag_i02a', value_sold='ag_i03', unit_sold='ag_i02b',
                condition='ag_i02c',
                perennial=False, unit_sold_text='ag_i02b_os'),
    _sale_block(q, hhid='hhid', cropcode='ag_q0b', sold_flag='ag_q01',
                qty_sold='ag_q02a', value_sold='ag_q03', unit_sold='ag_q02b',
                condition='ag_q02c',
                perennial=True, unit_sold_text='ag_q02b_os'),
]

df = assemble_crop_production(WAVE, harvest, sale)

# GH #854: `u` and `condition` are declared index levels that ride as
# COLUMNS out of assemble_crop_production (the framework promotes them), so
# the uniqueness that matters is on the full declared grain, not on the
# 4-level index.  (t, i, plot, crop) is legitimately non-unique now: one
# plot-crop can be reported shelled AND unshelled; production_obs keeps
# distinct native crop codes apart (GH #637).
_GRAIN = ['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs']
assert not df.reset_index().duplicated(_GRAIN).any(), \
    f"Non-unique (t,i,plot,crop,u,condition,production_obs) in crop_production {WAVE}"
assert len(df) > 0, f"crop_production {WAVE} produced no rows"

to_parquet(df, 'crop_production.parquet')
