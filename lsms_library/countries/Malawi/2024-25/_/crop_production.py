"""Reported rainy (G/I) and perennial (P/Q) harvest and sales.

Use the IHS6 interview for shared refreshment households and keep the
distinct retained IHPS interviews. Dry season is not served. Only Q sales
enter the same-unit wildcard ladder; positive I sales remain Farm-level.
An explicit No in I or Q is served as 0/0 on every harvest row of the
household and crop, as in the four earlier waves (GH #2775).
Module G's ag_g13_1 is served as Value_harvested, as entered (GH #2011).
See ledger 1724-malawi-2024-perennial-reconstruction, secs. 2-5.
"""
import sys

import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet

sys.path.append('../../_/')
from malawi import (CS_24, _CROPS_2024, _crop_2024_covers, _crop_2024_ids,
                    _crop_2024_perennial_pieces, _crop_2024_reported_sales, _crop_2024_select,
                    _farm_level_sales, _harvest_block, _sale_block,
                    assemble_crop_production, attach_sold_kg, p_condition_labels,
                    with_sale_response)


WAVE = '2024-25'
_GRAIN = ['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs']
_HARVEST_KEY = ['hhid', 'gardenid', 'plotid', 'crop_code']
_SALE_KEY = ['hhid', 'crop_code']


def _native_key(frame, fields):
    keys = pd.DataFrame({field: _crop_2024_ids(frame, field) for field in fields})
    if keys.isna().any(axis=None) or keys.duplicated().any():
        raise ValueError('Malawi 2024-25 crop_production has a missing or repeated native key')
    return keys


def _label_modern_crops(frame):
    modern = frame['_crop_code'].map(_CROPS_2024).astype('string')
    for col in ('crop', 'crop_variety'):
        frame[col] = modern.where(modern.notna(), frame[col].astype('string'))
    return frame


def _harvest(frame):
    keys = _native_key(frame, _HARVEST_KEY)
    frame = frame.assign(plotkey=keys['gardenid'] + '_' + keys['plotid'])
    out = _harvest_block(
        frame, hhid='hhid', plotkey='plotkey', cropcode='crop_code',
        qty='ag_g13a', unit='ag_g13b', condition='ag_g13c', plant_m='ag_g05a',
        plant_y='ag_g05b', harv_m='ag_g12b', intercrop='ag_g01', t=WAVE,
        value='ag_g13_1', unit_text='ag_g13b_oth',
    )
    out = _label_modern_crops(out)
    if len(out) != len(frame) or out['crop'].isna().any():
        raise ValueError('Malawi 2024-25 crop_production has an unlabelled harvest record')
    return out


def _sales(frame):
    """Return ``(no, farm, lines)``: explicit No answers to match, Farm-level sales,
    and every I line for the gate rules (a Yes or a blank gate with no amount is
    marked on the harvest rows; a sibling Yes must be visible: GH #2847)."""
    # Every I line, for the gate rules: the filter below drops a blank gate and a Yes
    # with no amount (25 and 2 lines).
    every = _sale_block(
        frame, hhid='hhid', cropcode='crop_code', sold_flag='ag_i01',
        qty_sold='ag_i02a', value_sold='ag_i03', unit_sold='ag_i02b',
        condition='ag_i02c', unit_sold_text='ag_i02b_oth',
    )
    frame = _crop_2024_reported_sales(
        frame, 'ag_i02a', 'ag_i03', 'ag_i01',
        'Malawi 2024-25 crop_production has a positive I record without Sale Yes')
    _native_key(frame, _SALE_KEY)
    sale = _sale_block(
        frame, hhid='hhid', cropcode='crop_code', sold_flag='ag_i01',
        qty_sold='ag_i02a', value_sold='ag_i03', unit_sold='ag_i02b',
        condition='ag_i02c', unit_sold_text='ag_i02b_oth',
    )
    if len(sale) != len(frame):
        raise ValueError('Malawi 2024-25 crop_production lost an I record')
    # One line per household and crop: each admitted line is a sale (Yes) or a No.
    is_no = sale['Sale_gate'].eq('no').to_numpy(dtype=bool)
    no, sale = sale[is_no], sale[~is_no]
    # Use the established Farm-level shape and native quantity/value masks.
    # No plot-level attachment was attempted, so discard the old ladder's
    # disposition tally. The constructor's unset outcome adds no derivation.
    farm, _ = _farm_level_sales(WAVE, sale.assign(outcome=pd.NA))
    if len(farm) != len(sale):
        raise ValueError('Malawi 2024-25 crop_production lost a positive I record')
    farm = _label_modern_crops(farm)
    none = pd.Series(pd.NA, index=farm.index, dtype='string')
    return no, attach_sold_kg(
        farm.assign(t=WAVE, Derivation=none, Value_harvested_check=none), [sale]), every


def build_crop_production():
    xs_cover = get_dataframe('../Data/Cross_Sectional/hh_mod_a_filt.dta', convert_categoricals=False)
    pn_cover = get_dataframe('../Data/Panel/hh_mod_a_filt_24.dta', convert_categoricals=False)
    covers = _crop_2024_covers(xs_cover, pn_cover)
    xs_ids, pn_ids, refresh = covers

    xs_g = get_dataframe('../Data/Cross_Sectional/ag_mod_g.dta', convert_categoricals=False)
    pn_g = get_dataframe('../Data/Panel/ag_mod_g_24.dta', convert_categoricals=False)
    xs_i = get_dataframe('../Data/Cross_Sectional/ag_mod_i.dta', convert_categoricals=False)
    pn_i = get_dataframe('../Data/Panel/ag_mod_i_24.dta', convert_categoricals=False)
    harvest = [
        _harvest(_crop_2024_select(xs_g, 'case_id', xs_ids, prefix=CS_24)),
        _harvest(_crop_2024_select(pn_g, 'y5_hhid', pn_ids, omit=refresh)),
    ]
    no_sales, sales, gate_lines = zip(
        _sales(_crop_2024_select(xs_i, 'case_id', xs_ids, prefix=CS_24)),
        _sales(_crop_2024_select(pn_i, 'y5_hhid', pn_ids, omit=refresh)),
    )
    # Only the No answers reach the harvest rows. They hold no positive amount,
    # so no sale is allocated to a plot (#1724, GH #2775).
    plot_rows = assemble_crop_production(WAVE, harvest, list(no_sales),
                                         attach_other_unit_sales=False,
                                         gate_pieces=list(gate_lines)).reset_index()
    # Nothing about a rainy Farm-level record is a sale-ladder decision.
    # Country's historical diagnostics are left unchanged.
    plot_rows.attrs = {}
    # The Farm-level I sales are built beside the assembler, which marks its own rows
    # with Sale_response (GH #2847): mark these the same way.
    out = pd.concat([plot_rows, *(with_sale_response(s)[plot_rows.columns] for s in sales)],
                    ignore_index=True)
    if len(plot_rows) != sum(map(len, harvest)):
        raise ValueError('Malawi 2024-25 crop_production changed the native record grain')

    xs_p = get_dataframe('../Data/Cross_Sectional/ag_mod_p.dta', convert_categoricals=False)
    pn_p = get_dataframe('../Data/Panel/ag_mod_p_24.dta', convert_categoricals=False)
    xs_q = get_dataframe('../Data/Cross_Sectional/ag_mod_q.dta', convert_categoricals=False)
    pn_q = get_dataframe('../Data/Panel/ag_mod_q_24.dta', convert_categoricals=False)
    tree_harvest, tree_sales, _ = _crop_2024_perennial_pieces(
        xs_p, pn_p, xs_q, pn_q, covers,
        (p_condition_labels('../Data/Cross_Sectional/ag_mod_p.dta'),
         p_condition_labels('../Data/Panel/ag_mod_p_24.dta')))
    if any(not piece.empty for piece in [*tree_harvest, *tree_sales]):
        tree = assemble_crop_production(WAVE, tree_harvest, tree_sales,
                                        attach_other_unit_sales=False,
                                        preserve_attached_sale_masks=True).reset_index()
        # Check the full served-key projection after the shared reported-line
        # consolidation. Blank units are valid keys, and all-blank quantities
        # must stay blank (GH #637 A; #1724 ledger sec. 4).
        projected = (pd.concat(tree_harvest, ignore_index=True)
                     .astype({'condition': 'string'})
                     .groupby(_GRAIN, as_index=False, dropna=False)['Quantity'].sum(min_count=1))
        served = tree.loc[tree['production_obs'].str.startswith('reported:P:')]
        if not served.set_index(_GRAIN)['Quantity'].sort_index().equals(
                projected.set_index(_GRAIN)['Quantity'].sort_index()):
            raise ValueError('Malawi 2024-25 crop_production changed the consolidated P keys or amounts')
        out = pd.concat([out, tree[out.columns]], ignore_index=True)
        out.attrs['perennial_crop_production'] = tree.attrs
    if out.duplicated(_GRAIN).any():
        raise ValueError('Malawi 2024-25 crop_production changed the native record grain')
    return out.set_index(['t', 'i', 'plot_id', 'crop'])


if __name__ == '__main__':
    to_parquet(build_crop_production(), 'crop_production.parquet')
