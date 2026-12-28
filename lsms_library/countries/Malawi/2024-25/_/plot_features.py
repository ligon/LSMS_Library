"""Build rainy-season plot_features for Malawi 2024-25 (IHS6 + retained IHPS).

IHS6 (Cross_Sectional, ``case_id``, ``cs-24-`` prefix) and the retained IHPS
2024 visits (Panel, ``y5_hhid``) are one wave.  IHS6 owns the 815 shared
refreshment interviews, so their IHPS Panel copies are omitted in full, as in
the 2024-25 crop, input and asset drivers.  Each record must belong to its own
cover.

Area follows the older-wave rule in ``plot_features_for_wave`` (GH #1275,
ruling R24 a, 2026-12-11): the GPS measurement ``ag_c04c`` (acres) is ``Area``
in hectares wherever it is recorded, so a recorded GPS zero is served as 0 ha;
the farmer estimate ``ag_c04a`` / ``ag_c04b`` is ``AreaSelfReported`` and fills
``Area`` only where GPS is blank.  This is the rule 2010-11 to 2019-20 use.

Module D supplies fallow status (D14), erosion control (D25a) and irrigation
systems (D28a/b).  In this wave only, a system in either slot counts even
when the other says rainfed (#1275, 2026-12-27).  Neither release includes
D21 or D03. SoilType, Tenure, TenureSystem and PlotOwned stay missing.

Plot key is (gardenid, plotid) -> 'gardenid_plotid', the 2024-25
``plot_inputs`` key.  See Malawi/_/CONTENTS.org, 2026-12-11.
"""
import importlib.util
from pathlib import Path

import pandas as pd

from lsms_library.local_tools import (_exec_declared_source_module,
                                      get_dataframe, to_parquet)

# Bind the plot helper to this Wave's configured source identity.
_COUNTRY_SOURCE = Path(__file__).absolute().parents[2] / '_' / 'malawi.py'
_spec = importlib.util.spec_from_file_location('_malawi_ihs6_plot_features_country', _COUNTRY_SOURCE)
_country = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, _country)
plot_features_for_wave = _country.plot_features_for_wave


WAVE = '2024-25'
XS_COVER = '../Data/Cross_Sectional/hh_mod_a_filt.dta'
PN_COVER = '../Data/Panel/hh_mod_a_filt_24.dta'
_MODULES = (
    ('../Data/Cross_Sectional/ag_mod_c.dta', '../Data/Cross_Sectional/ag_mod_d.dta', 'case_id'),
    ('../Data/Panel/ag_mod_c_24.dta', '../Data/Panel/ag_mod_d_24.dta', 'y5_hhid'),
)
_C_COLUMNS = ('ag_c04a', 'ag_c04b', 'ag_c04c')
_D_CODES = {'ag_d14': range(1, 9), 'ag_d25a': range(1, 10),
            'ag_d28a': range(1, 10), 'ag_d28b': range(1, 10)}

colmap = dict(
    area_est  = 'ag_c04a',
    area_unit = 'ag_c04b',
    area_gps  = 'ag_c04c',
    fallow = 'ag_d14',
    erosion = 'ag_d25a',
    water_source = 'irrigation_system',
)


def _read(relative):
    path = (Path(__file__).resolve().parent / relative).resolve()
    return get_dataframe(str(path), convert_categoricals=False)


def _plots(relative, id_field, owner, columns):
    raw = _read(relative)
    fields = [id_field, 'gardenid', 'plotid', *columns]
    _country._crop_2024_require_columns(raw, fields, relative)
    cover, omit, prefix = owner
    plots = _country._crop_2024_select(raw.loc[:, fields], id_field, cover,
                                       omit=omit, prefix=prefix, table='plot_features')
    plotkey = (_country._crop_2024_ids(plots, 'gardenid') + '_'
               + _country._crop_2024_ids(plots, 'plotid'))
    # The helper drops a blank key and keeps the first of a repeated one;
    # neither occurs in the held files, so either is a changed release.
    plots = plots.assign(plotkey=plotkey)
    if plotkey.isna().any() or plots.duplicated(['hhid', 'plotkey']).any():
        raise ValueError(f'Malawi {WAVE} plot_features: blank or repeated plot key in {relative}')
    return plots


def _component(c_path, d_path, id_field, owner):
    c = _plots(c_path, id_field, owner, _C_COLUMNS)
    d = _plots(d_path, id_field, owner, _D_CODES)
    keys = ['hhid', 'plotkey']
    if not c.set_index(keys).index.symmetric_difference(d.set_index(keys).index).empty:
        raise ValueError(f'Malawi {WAVE} plot_features: Module C and D plot keys differ in {d_path}')
    for field, codes in _D_CODES.items():
        if (d[field].notna() & ~d[field].isin(codes)).any():
            raise ValueError(f'Malawi {WAVE} plot_features: unrecognised {field} code in {d_path}')

    # The shared helper tests a single code against 7 (rainfed). Prefer
    # a reported system over 7 in either order, keeping two blanks blank.
    first, second = d['ag_d28a'], d['ag_d28b']
    use_second = (first.isna() | first.eq(7)) & second.notna()
    d['irrigation_system'] = first.mask(use_second, second)
    return plot_features_for_wave(WAVE, c, d, colmap)


def build_plot_features():
    xs_ids, pn_ids, refresh = _country._crop_2024_covers(_read(XS_COVER), _read(PN_COVER),
                                                           table='plot_features')
    owners = ((xs_ids, (), _country.CS_24), (pn_ids, refresh, ''))
    pieces = [_component(*paths, owner) for paths, owner in zip(_MODULES, owners)]
    df = pd.concat(pieces)
    if df.empty or not df.index.is_unique:
        raise ValueError(f'Malawi {WAVE} plot_features has empty or non-unique (t, i, plot_id)')
    return df


if __name__ == '__main__':
    to_parquet(build_plot_features(), 'plot_features.parquet')
