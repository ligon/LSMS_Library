"""Build plot_features for Malawi 2024-25 (IHS6 + retained IHPS): Module C area.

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

Module D attributes are not wired for this wave.  The ruling covers Module C
area only, and #1275 keeps Module D separate, so SoilType, Irrigated, Fallow
and ErosionProtection are NA here.  Tenure / TenureSystem / PlotOwned are NA
as in IHS4/IHS5 (no ``ag_d03``).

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
_MODULE_C = (
    ('../Data/Cross_Sectional/ag_mod_c.dta', 'case_id'),
    ('../Data/Panel/ag_mod_c_24.dta', 'y5_hhid'),
)
_C_COLUMNS = ('gardenid', 'plotid', 'ag_c04a', 'ag_c04b', 'ag_c04c')

colmap = dict(
    area_est  = 'ag_c04a',
    area_unit = 'ag_c04b',
    area_gps  = 'ag_c04c',
    # No Module D keys: those attributes stay NA for this wave (see above).
)


def _read(relative):
    path = (Path(__file__).resolve().parent / relative).resolve()
    return get_dataframe(str(path), convert_categoricals=False)


def _module_c(relative, id_field, owner):
    raw = _read(relative)
    fields = [id_field, *_C_COLUMNS]
    _country._crop_2024_require_columns(raw, fields, relative)
    cover, omit, prefix = owner
    c = _country._crop_2024_select(raw.loc[:, fields], id_field, cover,
                                   omit=omit, prefix=prefix, table='plot_features')
    plotkey = (_country._crop_2024_ids(c, 'gardenid') + '_'
               + _country._crop_2024_ids(c, 'plotid'))
    # The helper drops a blank key and keeps the first of a repeated one;
    # neither occurs in the held files, so either is a changed release.
    if plotkey.isna().any() or c.assign(plotkey=plotkey).duplicated(['hhid', 'plotkey']).any():
        raise ValueError(f'Malawi {WAVE} plot_features: blank or repeated plot key in {relative}')
    return c.assign(plotkey=plotkey)


def build_plot_features():
    xs_ids, pn_ids, refresh = _country._crop_2024_covers(_read(XS_COVER), _read(PN_COVER),
                                                           table='plot_features')
    owners = ((xs_ids, (), _country.CS_24), (pn_ids, refresh, ''))
    pieces = [plot_features_for_wave(WAVE, _module_c(relative, id_field, owner), None, colmap)
              for (relative, id_field), owner in zip(_MODULE_C, owners)]
    df = pd.concat(pieces)
    if df.empty or not df.index.is_unique:
        raise ValueError(f'Malawi {WAVE} plot_features has empty or non-unique (t, i, plot_id)')
    return df


if __name__ == '__main__':
    to_parquet(build_plot_features(), 'plot_features.parquet')
