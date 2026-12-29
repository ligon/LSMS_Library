"""Build crop_production for Malawi IHS5 2019-20 (GAP 1).

IHS5 ships a Cross_Sectional half (cs-19-prefixed case_id, GH #1278) and a
Panel half (y4_hhid), concatenated into the single 2019-20 wave -- exactly
like plot_features.  Plot key is gardenid_plotid in both halves.

Seasonal modules (G, I) carry crop_code. The cross-sectional G release
also has unnamed code 49, retained verbatim (GH #1724); its I code range
ends at 48. Perennial modules (P, Q) carry the perennial crop code --
P uses ag_p0c, Q uses
crop_code -- offset +1000 in harmonize_crop.  Sale (I, Q) is at the
household-crop grain (no plot id); attached to single-plot (i, crop)
rows only.  See lsms_library/countries/Malawi/_/malawi.py.

Unit specify text (GH #856): this wave's G/I/Q unit code lists have no
3 (90 KG BAG) or 11 (BASKET (DENGU)), so those units arrive as 13 OTHER
(SPECIFY) + text; ``unit_text=`` hands the blocks the module's own specify
column so a plain restatement is served the coded unit's label.

Crop specify text (GH #1228, ruling 2026-11-12 "Join D, single-text only"):
Module G carries no crop name for code 48 OTHER (SPECIFY); Module D question
20's "Other Crop" text does (``ag_d20_oth``, and in the cross-section also
``ag_d20b_oth`` "Other Crop 2").  ``malawi.attach_module_d_text`` joins the
plot's text onto G on (household, gardenid, plotid) where the plot has
exactly one, and ``crop_text=`` hands it to the harvest block, so a line whose
text says COW PEAS is served ``Cowpea (Khobwe)`` (code 48 stays the recorded
code).  A plot with two texts keeps 'Other'.

Estimated value (GH #2011): ``ag_g13_1`` of Module G is served as
``Value_harvested``, as entered.  Modules I, P and Q ask no such question.
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet, format_id
from malawi import (_harvest_block, _sale_block, assemble_crop_production,
                    attach_module_d_text, cover_region, crop_unit_text_factors, D20_TEXT_COL, D20_REASON_COL,
                    keep_unmapped_seasonal_harvest_code, P_CONDITION_NATIVE,
                    p_condition_labels)


WAVE = '2019-20'
# GH #2457: this round's own crop factor files, for the units an OTHER (SPECIFY) text names.
UNIT_FACTORS = crop_unit_text_factors(
    get_dataframe('../Data/Cross_Sectional/ihs_seasonalcropconversion_factor_2020.dta'),
    get_dataframe('../Data/Cross_Sectional/ihs_treeconversion_factor_2020.dta'))


def _plotkey(df):
    return (df['gardenid'].apply(format_id) + '_'
            + df['plotid'].apply(format_id))


def _half(d, g, p, i_mod, q, hh_of, *, cover, hh_field, perennial_source, keep_other_slot=False):
    for df in (d, g, p, i_mod, q):
        df['hhid'] = hh_of(df)
        df['_region'] = cover_region(df, hh_field, cover)
    in_file = dict(region='_region', unit_factors=UNIT_FACTORS)
    attach_module_d_text(g, d, cropcode='crop_code')
    g['plotkey'] = _plotkey(g)
    p['plotkey'] = _plotkey(p)
    # Perennial crop code lives in ag_p0c (Cross_Sectional) or crop_code
    # (Panel) -- both in the 1-18 perennial namespace.
    p_crop = 'ag_p0c' if 'ag_p0c' in p.columns else 'crop_code'
    harvest = [
        _harvest_block(g, hhid='hhid', plotkey='plotkey', cropcode='crop_code',
                       qty='ag_g13a', unit='ag_g13b', condition='ag_g13c',
                       plant_m='ag_g05a', plant_y='ag_g05b', harv_m='ag_g12b',
                       intercrop='ag_g01', perennial=False, t=WAVE,
                       unit_text='ag_g13b_oth', crop_text=D20_TEXT_COL,
                       crop_text_reason=D20_REASON_COL, value='ag_g13_1', **in_file),
        _harvest_block(p, hhid='hhid', plotkey='plotkey', cropcode=p_crop,
                       qty='ag_p09a', unit='ag_p09b', plant_y='ag_p04',
                       harv_m='ag_p06c', perennial=True, t=WAVE,
                       unit_text='ag_p09b_oth', condition_native=P_CONDITION_NATIVE,
                       condition_native_labels=p_condition_labels('../Data/' + perennial_source),
                       **in_file),
    ]
    if keep_other_slot:
        # The IHS5 cross-sectional G dictionary reports 49 but no crop name.
        # Keep the native code without borrowing either Module D crop text.
        harvest[0] = keep_unmapped_seasonal_harvest_code(harvest[0], 49)
    sale = [
        _sale_block(i_mod, hhid='hhid', cropcode='crop_code', sold_flag='ag_i01',
                    qty_sold='ag_i02a', value_sold='ag_i03', unit_sold='ag_i02b',
                    condition='ag_i02c',
                    perennial=False, unit_sold_text='ag_i02b_oth', **in_file),
        _sale_block(q, hhid='hhid', cropcode='crop_code', sold_flag='ag_q01',
                    qty_sold='ag_q02a', value_sold='ag_q03', unit_sold='ag_q02b',
                    condition='ag_q02c',
                    perennial=True, unit_sold_text='ag_q02b_oth', **in_file),
    ]
    return harvest, sale


harvest_all, sale_all = [], []

# --- Cross-sectional half (cs-19 prefix) ---
d_xs = get_dataframe('../Data/Cross_Sectional/ag_mod_d.dta', convert_categoricals=False)
g_xs = get_dataframe('../Data/Cross_Sectional/ag_mod_g.dta', convert_categoricals=False)
p_xs = get_dataframe('../Data/Cross_Sectional/ag_mod_p.dta', convert_categoricals=False)
i_xs = get_dataframe('../Data/Cross_Sectional/ag_mod_i.dta', convert_categoricals=False)
q_xs = get_dataframe('../Data/Cross_Sectional/ag_mod_q.dta', convert_categoricals=False)
h, s = _half(d_xs, g_xs, p_xs, i_xs, q_xs,
             lambda df: 'cs-19-' + df['case_id'].apply(format_id),
             cover=get_dataframe('../Data/Cross_Sectional/hh_mod_a_filt.dta', convert_categoricals=False),
             hh_field='case_id', perennial_source='Cross_Sectional/ag_mod_p.dta', keep_other_slot=True)
harvest_all += h
sale_all += s

# --- Panel half (y4_hhid) ---
d_pn = get_dataframe('../Data/Panel/ag_mod_d_19.dta', convert_categoricals=False)
g_pn = get_dataframe('../Data/Panel/ag_mod_g_19.dta', convert_categoricals=False)
p_pn = get_dataframe('../Data/Panel/ag_mod_p_19.dta', convert_categoricals=False)
i_pn = get_dataframe('../Data/Panel/ag_mod_i_19.dta', convert_categoricals=False)
q_pn = get_dataframe('../Data/Panel/ag_mod_q_19.dta', convert_categoricals=False)
h, s = _half(d_pn, g_pn, p_pn, i_pn, q_pn,
             lambda df: df['y4_hhid'].apply(format_id),
             cover=get_dataframe('../Data/Panel/hh_mod_a_filt_19.dta', convert_categoricals=False),
             hh_field='y4_hhid', perennial_source='Panel/ag_mod_p_19.dta')
harvest_all += h
sale_all += s

df = assemble_crop_production(WAVE, harvest_all, sale_all)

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
