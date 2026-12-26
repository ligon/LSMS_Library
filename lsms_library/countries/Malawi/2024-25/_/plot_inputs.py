"""Malawi 2024-25 rainy plot inputs (D/G), seed acquisition (H) and purchases (F, E; #2395).

Keep the IHS6 interview in full for shared IHPS refreshment households.
See ledger 1275-malawi-plot-inputs, sections 2-5, for the exact held v01
bindings and the conditional seed deletion replay. No dry-season input.
"""
from pathlib import Path
import sys

import numpy as np
import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet

sys.path.append(str(Path(__file__).resolve().parents[2] / '_'))
from malawi import (CS_24, _E_2024_FIELDS, _F_2024_FIELDS, _H_2024_FIELDS, _H_SLOTS_XS,
                    _append_input_purchases, _append_seed_acquisitions,
                    _input_unit_lines, _unit_columns, with_written_input_units,
                    _crop_2024_covers, _crop_2024_ids, _crop_2024_require_columns,
                    _crop_2024_seed_labels, _crop_2024_select, _fertilizer_block,
                    _input_purchase_block, _organic_block, _pesticide_block,
                    _seed_acquisition_block,
                    _seed_block, _seed_gift_block, _seed_purchase_block,
                    _seed_source_reference, assemble_plot_inputs, derive_seed_line_no_payload)


WAVE = '2024-25'
_D_COLUMNS = ('gardenid', 'plotid', 'ag_d36', 'ag_d37a', 'ag_d37b', 'ag_d38',
              'ag_d39a', 'ag_d39d', 'ag_d39g', 'ag_d39j', 'ag_d40',
              'ag_d41a', 'ag_d41b', 'ag_d41c', 'ag_d41e', 'ag_d41f', 'ag_d41g')
_G_COLUMNS = ('gardenid', 'plotid', 'crop_code', 'ag_g04a', 'ag_g04b', 'ag_g0f')
_DTA = (
    ('Cross_Sectional', 'case_id', '../Data/Cross_Sectional/ag_mod_d.dta',
     '../Data/Cross_Sectional/ag_mod_g.dta', '../Data/Cross_Sectional/ag_mod_h.dta',
     '../Data/Cross_Sectional/ag_mod_f.dta', '../Data/Cross_Sectional/ag_mod_e2.dta'),
    ('Panel', 'y5_hhid', '../Data/Panel/ag_mod_d_24.dta',
     '../Data/Panel/ag_mod_g_24.dta', '../Data/Panel/ag_mod_h_24.dta',
     '../Data/Panel/ag_mod_f_24.dta', '../Data/Panel/ag_mod_e2_24.dta'),
)
_GRAIN = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs']


def _read(relative):
    path = (Path(__file__).resolve().parent / relative).resolve()
    return get_dataframe(str(path), convert_categoricals=False)


def _owned(relative, id_field, columns, owner):
    raw = _read(relative)
    # Retain written answers here only. The published native H columns
    # and the disclosure of otherwise empty G records stay unchanged.
    texts = [c for c in _unit_columns(raw) if c.split('_oth')[0] in columns]
    fields = [id_field, *columns, *texts]
    _crop_2024_require_columns(raw, fields, relative)
    # Assign physical positions before discarding Panel duplicates.
    raw = raw.loc[:, fields].assign(_source_row=np.arange(len(raw)))
    cover, omit, prefix = owner
    return _crop_2024_select(raw, id_field, cover, omit=omit, prefix=prefix, table='plot_inputs')


def _plotkeys(frame):
    return _crop_2024_ids(frame, 'gardenid') + '_' + _crop_2024_ids(frame, 'plotid')


def _module_d(d):
    d = d.assign(plotkey=_plotkeys(d))
    # As in 2019-20, do not replace blank enumerator kg with native amounts,
    # recode blank D38 to No, or filter a typed second slot by its gate.
    fertilizer = _fertilizer_block(d, hhid='hhid', plotkey='plotkey', t=WAVE,
                                    type1='ag_d39a', qty1='ag_d39d', unit1=None,
                                    type2='ag_d39g', qty2='ag_d39j', unit2=None, gate='ag_d38')
    fertilizer['u'] = pd.Series('Kilogramme', index=fertilizer.index, dtype='string')
    organic = _organic_block(d, hhid='hhid', plotkey='plotkey', flag='ag_d36', t=WAVE)
    pesticides = _pesticide_block(d, hhid='hhid', plotkey='plotkey', gate='ag_d40', t=WAVE,
                                  slots=[('ag_d41a', 'ag_d41b', 'ag_d41c'),
                                         ('ag_d41e', 'ag_d41f', 'ag_d41g')])
    return [fertilizer, organic, pesticides]


def _prefinal(unit_lines=None):
    xs_cover = _read('../Data/Cross_Sectional/hh_mod_a_filt.dta')
    pn_cover = _read('../Data/Panel/hh_mod_a_filt_24.dta')
    xs_ids, pn_ids, refresh = _crop_2024_covers(xs_cover, pn_cover, table='plot_inputs')
    owners = ((xs_ids, (), CS_24), (pn_ids, refresh, ''))
    pieces, purchases, gifts, components, bought, lines = [], [], [], [], [], []
    for (half, id_field, d_file, g_file, h_file, f_file, e_file), owner in zip(_DTA, owners):
        d = _owned(d_file, id_field, _D_COLUMNS, owner)
        g = _owned(g_file, id_field, _G_COLUMNS, owner)
        h = _owned(h_file, id_field, _H_2024_FIELDS, owner)
        pieces.extend(_module_d(d))

        reference = _seed_source_reference(g_file, script_path=__file__)
        seed = _seed_block(g.assign(plotkey=_plotkeys(g)), hhid='hhid', plotkey='plotkey',
                           cropcode='crop_code', qty='ag_g04a', unit='ag_g04b', improved='ag_g0f',
                           t=WAVE, source_ref=reference, source_half=half,
                           row_positions=g['_source_row'].tolist())
        seed['crop'] = _crop_2024_seed_labels(seed['crop'], seed['_crop_code'])
        pieces.append(seed)
        lines.append(g.loc[:, [id_field, *_G_COLUMNS]].assign(
            t=WAVE, i=seed['i'].array, input_obs=seed['input_obs'].array,
            source=g_file.removeprefix('../')))

        # Both current halves use H07/H10, not the older Panel purchase slots.
        purchases.append(_seed_purchase_block(h, hhid='hhid', cropcode='crop_code',
                                             qty_cols=_H_SLOTS_XS['q'], unit_cols=_H_SLOTS_XS['u'],
                                             value_cols=_H_SLOTS_XS['v'], source_half=half))
        gifts.append(_seed_gift_block(h, hhid='hhid', cropcode='crop_code', source_half=half))
        components.append(_seed_acquisition_block(
            h, t=WAVE, source_half=half, row_positions=h['_source_row'].tolist(),
            source_ref=_seed_source_reference(h_file, script_path=__file__)))
        f = _owned(f_file, id_field, _F_2024_FIELDS, owner)
        if unit_lines is not None:
            unit_lines.append(_input_unit_lines(WAVE, half, d, g, h, f))
        bought.append(_input_purchase_block(
            f, t=WAVE, row_positions=f['_source_row'].tolist(), code=f['ag_f0c'],
            source_ref=_seed_source_reference(f_file, script_path=__file__)))
        e = _owned(e_file, id_field, _E_2024_FIELDS, owner)
        bought.append(_input_purchase_block(
            e, t=WAVE, row_positions=e['_source_row'].tolist(), code=e['input_id'], coupon=True,
            source_ref=_seed_source_reference(e_file, script_path=__file__)))

    plot = assemble_plot_inputs(WAVE, pieces, purchases, gifts)
    return plot, components, bought, pd.concat(lines, ignore_index=True)


def build_plot_inputs():
    unit_lines = []
    plot, components, bought, _ = _prefinal(unit_lines)
    out = _append_input_purchases(_append_seed_acquisitions(plot, components), bought)
    if list(out.index.names) != _GRAIN or not out.index.is_unique or out.empty:
        raise ValueError('Malawi 2024-25 plot_inputs has empty or non-unique source grain')
    return with_written_input_units(out, unit_lines)


def inputs_seed_deletions():
    """Return the original admitted G fields of unserved, owned seed lines."""
    plot, _, _, lines = _prefinal()
    gone = plot.loc[derive_seed_line_no_payload(plot)].index.get_level_values('input_obs')
    selected = lines.loc[lines['input_obs'].isin(gone)].set_index(['t', 'i', 'input_obs'])
    if len(selected) != len(gone):
        raise ValueError('Malawi 2024-25 seed deletion has no unique original source line')
    return selected


if __name__ == '__main__':
    to_parquet(build_plot_inputs(), 'plot_inputs.parquet')
