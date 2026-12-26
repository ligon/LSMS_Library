"""Build crop_production for Malawi IHS4 2016-17 (GAP 1).

IHS4 ships a Cross_Sectional half (cs-17-prefixed case_id) and a Panel
half (bare y3_hhid), concatenated into the single 2016-17 wave -- exactly
like plot_features.  Plot key is gardenid_plotid in both halves.

Module naming in IHS4: the seasonal modules (G, I) carry a harmonized
`crop_code` (codes 1-48); the perennial modules (P, Q) carry their own
crop code -- P uses ag_p0c, Q uses crop_code -- in the perennial
namespace (offset +1000 in harmonize_crop).  Sale (I, Q) is at the
household-crop grain (no plot id); attached to single-plot (i, crop)
rows only.  See lsms_library/countries/Malawi/_/malawi.py.

Unit specify text (GH #856): this wave's G/I/Q unit code lists have no
3 (90 KG BAG) or 11 (BASKET (DENGU)), so those units arrive as 13 OTHER
(SPECIFY) + text; ``unit_text=`` hands the blocks the module's own specify
column so a plain restatement is served the coded unit's label.

Crop specify text (GH #1228, ruling 2026-11-12 "Join D, single-text only"):
Module G carries no crop name for code 48 OTHER (SPECIFY); Module D question
20's "Other Crop" text ``ag_d20_oth`` does.  ``malawi.attach_module_d_text``
joins the plot's text onto G on (household, gardenid, plotid) where the plot
has exactly one, and ``crop_text=`` hands it to the harvest block, so a line
whose text says COWPEAS is served ``Cowpea (Khobwe)`` (code 48 stays the
recorded code).  The cross-sectional ag_mod_d.dta does not read whole (a
latin-1 byte in ag_d55_2oth), so it is read column-restricted.
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.datetime_parse import (
    _date_script_handoff, _date_strict, _record_empty_crop_month, _require_crop_month_reports,
    parse_datetime, wave_datetime_audit,
)
from lsms_library.local_tools import get_dataframe, to_parquet, format_id
from malawi import (_harvest_block, _sale_block, assemble_crop_production,
                    attach_module_d_text, crop_source_fingerprint, read_module_d_columns,
                    D20_COLUMNS, D20_TEXT_COL, D20_REASON_COL, P_CONDITION_NATIVE,
                    p_condition_labels)


WAVE = '2016-17'


def _plotkey(df):
    return (df['gardenid'].apply(format_id) + '_'
            + df['plotid'].apply(format_id))


def _month_columns(frame, source, columns):
    """Parse only the source's numeric month codes, not month names or years."""
    for column in columns:
        if column not in frame:
            continue  # no authority to report an unopened column
        values = pd.to_numeric(frame[column], errors='coerce').astype('Int64')
        operand = f'{source}::{column}'
        if values.empty:
            _record_empty_crop_month(values, WAVE, operand, 'Malawi')
        else:
            frame[column] = parse_datetime(
                values, calendar='gregorian', kind='month', country='Malawi',
                table='crop_production', wave=WAVE, column=operand,
            ).values


def _half(d, g, p, i_mod, q, hh_of, *, seasonal_source, perennial_source):
    """Build harvest + sale pieces for one XS/Panel half.

    ``hh_of`` maps each raw module DataFrame's hhid column to the
    canonical wave id string (cs-17 prefix for XS, bare y3_hhid for
    Panel)."""
    for df in (d, g, p, i_mod, q):
        df['hhid'] = hh_of(df)
    attach_module_d_text(g, d, cropcode='crop_code')
    g['plotkey'] = _plotkey(g)
    p['plotkey'] = _plotkey(p)
    # Perennial crop code lives in ag_p0c (Cross_Sectional) or crop_code
    # (Panel) -- both in the 1-18 perennial namespace.
    p_crop = 'ag_p0c' if 'ag_p0c' in p.columns else 'crop_code'
    _month_columns(g, seasonal_source, ('ag_g05a', 'ag_g12b'))
    _month_columns(p, perennial_source, ('ag_p06c',))
    harvest = [
        _harvest_block(g, hhid='hhid', plotkey='plotkey', cropcode='crop_code',
                       qty='ag_g13a', unit='ag_g13b', condition='ag_g13c',
                       plant_m='ag_g05a', plant_y='ag_g05b', harv_m='ag_g12b',
                       intercrop='ag_g01', perennial=False, t=WAVE,
                       unit_text='ag_g13b_oth', crop_text=D20_TEXT_COL,
                       crop_text_reason=D20_REASON_COL,
                       source_ref=crop_source_fingerprint('../Data/' + seasonal_source,
                                                         script_path=__file__)),
        _harvest_block(p, hhid='hhid', plotkey='plotkey', cropcode=p_crop,
                       qty='ag_p09a', unit='ag_p09b', plant_y='ag_p04',
                       harv_m='ag_p06c', perennial=True, t=WAVE,
                       unit_text='ag_p09b_oth',
                       source_ref=crop_source_fingerprint('../Data/' + perennial_source,
                                                         script_path=__file__),
                       condition_native=P_CONDITION_NATIVE,
                       condition_native_labels=p_condition_labels('../Data/' + perennial_source)),
    ]
    sale = [
        _sale_block(i_mod, hhid='hhid', cropcode='crop_code', sold_flag='ag_i01',
                    qty_sold='ag_i02a', value_sold='ag_i03', unit_sold='ag_i02b',
                    condition='ag_i02c',
                    perennial=False, unit_sold_text='ag_i02b_oth'),
        _sale_block(q, hhid='hhid', cropcode='crop_code', sold_flag='ag_q01',
                    qty_sold='ag_q02a', value_sold='ag_q03', unit_sold='ag_q02b',
                    condition='ag_q02c',
                    perennial=True, unit_sold_text='ag_q02b_oth'),
    ]
    return harvest, sale


harvest_all, sale_all = [], []

# --- Cross-sectional half (cs-17 prefix) ---
d_xs = read_module_d_columns('../Data/Cross_Sectional/ag_mod_d.dta', ['case_id', *D20_COLUMNS])
g_xs = get_dataframe('../Data/Cross_Sectional/ag_mod_g.dta', convert_categoricals=False)
p_xs = get_dataframe('../Data/Cross_Sectional/ag_mod_p.dta', convert_categoricals=False)
i_xs = get_dataframe('../Data/Cross_Sectional/ag_mod_i.dta', convert_categoricals=False)
q_xs = get_dataframe('../Data/Cross_Sectional/ag_mod_q.dta', convert_categoricals=False)
h, s = _half(d_xs, g_xs, p_xs, i_xs, q_xs,
             lambda df: 'cs-17-' + df['case_id'].apply(format_id),
             seasonal_source='Cross_Sectional/ag_mod_g.dta',
             perennial_source='Cross_Sectional/ag_mod_p.dta')
harvest_all += h
sale_all += s

# --- Panel half (bare y3_hhid) ---
d_pn = get_dataframe('../Data/Panel/ag_mod_d_16.dta', convert_categoricals=False)
g_pn = get_dataframe('../Data/Panel/ag_mod_g_16.dta', convert_categoricals=False)
p_pn = get_dataframe('../Data/Panel/ag_mod_p_16.dta', convert_categoricals=False)
i_pn = get_dataframe('../Data/Panel/ag_mod_i_16.dta', convert_categoricals=False)
q_pn = get_dataframe('../Data/Panel/ag_mod_q_16.dta', convert_categoricals=False)
h, s = _half(d_pn, g_pn, p_pn, i_pn, q_pn,
             lambda df: df['y3_hhid'].apply(format_id),
             seasonal_source='Panel/ag_mod_g_16.dta',
             perennial_source='Panel/ag_mod_p_16.dta')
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

reports = wave_datetime_audit('Malawi', 'crop_production', WAVE)
if _date_strict() and not _date_script_handoff('Malawi', 'crop_production', WAVE):
    # A paired Country reader must decide which of the physically opened
    # reports it needs, after replay from the same descriptor as the rows.
    _require_crop_month_reports(reports, {WAVE: WAVE}, 'Malawi')
to_parquet(df, 'crop_production.parquet', datetime_audit=reports)
