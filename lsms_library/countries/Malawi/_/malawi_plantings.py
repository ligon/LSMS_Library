"""Malawi's rainy (G) and dimba (M) crop rosters, GH #2575.

Keep one observation per crop line. The crop's coverage category and
whole-plot answer are independent of the estimated size of the plot.
"""
import importlib.util
from pathlib import Path

import pandas as pd

from lsms_library._formatting_leaf import load_callable
from lsms_library.country import Country
from lsms_library.errors import WaveInputGenerationError
from lsms_library.local_tools import (
    _exec_declared_source_module, df_from_orgfile, format_id, get_dataframe,
)
from lsms_library.paths import countries_root


# Load the same declared country source as plot_features (GH #1288).
_spec = importlib.util.spec_from_file_location(
    '_malawi_plantings_country', Path(__file__).with_name('malawi.py'))
mw = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, mw)

_SEASONS = {'g': 'rainy', 'm': 'dimba'}
_INDEX = ['t', 'i', 'plot_id', 'j', 'season', 'planting_obs']
_COWPEA = 'Malawi::plantings::cowpea-from-crop-text'
_YES_NO = {1: True, 2: False}


def _read(path):
    return get_dataframe(str(path), convert_categoricals=False)


def _rosters(wave, sources):
    """Yield owned lines with the original zero-based position as their index."""
    folder = countries_root() / 'Malawi' / wave / '_'
    if wave == '2024-25':
        xs, panel, refresh = mw._crop_2024_covers(
            *(_read((folder / s['cover']).resolve()) for s in sources), table='plantings')
        owners = {'case_id': (xs, ()), 'y5_hhid': (panel, refresh)}
    for source in sources:
        hh, prefix = source['hh'], source['prefix']
        for module in _SEASONS:
            path = (folder / source[module]).resolve()
            raw = _read(path).reset_index(drop=True)
            if wave == '2010-11':
                # Full records only, before adding any identifiers (GH #637).
                raw = mw.drop_repeated_records(raw)
            if wave == '2024-25':
                cover, omit = owners[hh]
                owned = mw._crop_2024_select(raw, hh, cover, omit=omit,
                                             prefix=prefix, table='plantings')
                raw = raw.loc[owned.index].assign(_i=owned['hhid'])
            else:
                raw = raw.assign(_i=prefix + raw[hh].map(format_id).astype('string'))
            if raw['_i'].isna().any():
                raise ValueError(f'Malawi {wave} plantings {module} has a missing household')
            yield module, source, path, raw


def _crop_field(wave, module):
    if wave == '2010-11':
        return 'ag_' + module + '0d'
    if wave == '2013-14':
        return 'ag_g0b' if module == 'g' else 'ag_m0c'
    return 'crop_code'


def planting_lines_left_out(raw, wave, module):
    """A household screen alone identifies no planting on a particular plot."""
    crop = raw[_crop_field(wave, module)].astype('string').str.strip()
    answers = ['ag_' + module + k for k in ('01', '02', '03')]
    return (crop.isna() | crop.eq('')) & raw[answers].isna().all(axis=1)


def inputs_plantings_empty(wave):
    """Return excluded G/M lines including the screen and any secondary answers."""
    if wave not in ('2010-11', '2013-14', '2016-17', '2019-20', '2024-25'):
        raise ValueError(f'Malawi plantings has no roster for {wave!r}')
    script = countries_root() / 'Malawi' / wave / '_' / 'plantings.py'
    sources = load_callable(script, 'sources')()
    frames = []
    for module, source, _, raw in _rosters(wave, sources):
        rows = raw.loc[planting_lines_left_out(raw, wave, module)]
        frames.append(rows.rename(columns={'_i': 'i'}).assign(
            t=wave, season=_SEASONS[module], source=source[module].removeprefix('../'),
            source_row=rows.index))
    return pd.concat(frames).set_index(['t', 'i', 'season', 'source_row'])


def inputs_plantings_cowpea(wave):
    """The same rainy lines and D20 evidence used by harvests and seed inputs."""
    rows = mw.inputs_cowpea_from_crop_text(wave)
    return rows.rename_axis(index={'crop': 'j'}).assign(season='rainy')


def _plots(rows, wave, module):
    if wave in ('2010-11', '2013-14'):
        field = 'ag_' + module + ('0b' if wave == '2010-11' else '00')
        return mw._plot_ids(rows[field].map(format_id))
    garden = rows['gardenid'].map(format_id).astype('string')
    plot = rows['plotid'].map(format_id).astype('string')
    return mw._plot_ids(garden + '_' + plot)


def _crops(rows, wave, module, source):
    """Use the seed roster's native tokens, including the existing G-only inferences."""
    field = _crop_field(wave, module)
    labels, codes = mw._seed_crop_identity(rows[field])
    text = None
    if wave == '2024-25':
        labels = mw._crop_2024_seed_labels(labels, codes)
    elif module == 'g' and wave == '2010-11':
        text = 'ag_g0d_os'
    elif module == 'g' and wave in ('2016-17', '2019-20'):
        path = (countries_root() / 'Malawi' / wave / '_' / source['d']).resolve()
        hh = source['hh']
        # Restrict all four files to the plot keys and D20. This also
        # avoids the undecodable D55 text in the 2016–17 cross-section.
        d = mw.read_module_d_columns(path, [hh, *mw.D20_COLUMNS])
        d['_i'] = source['prefix'] + d[hh].map(format_id).astype('string')
        mw.attach_module_d_text(rows, d, cropcode=field, hhid='_i')
        text = mw.D20_TEXT_COL
    labels, named = mw.derive_cowpea_from_crop_text(
        labels, rows, field, text, t=wave, hhid='_i')
    return labels, codes, named


def _stand_column(wave, module, source):
    if wave in ('2010-11', '2013-14'):
        return 'Early'
    if module == 'm':
        return 'Dimba'
    if wave == '2016-17' and source['hh'] == 'y3_hhid':
        return 'IHPS 2016 G'
    return 'Preferred Label'


def _answers(rows, wave, module, source, stands, shares):
    question = 'ag_' + module
    screen = rows[question + '0a'].astype('Int64')
    stand = rows[question + '01'].astype('Int64')
    entire = rows[question + '02'].astype('Int64')
    share = rows[question + '03'].astype('Int64')
    stand_names = stands[_stand_column(wave, module, source)].dropna()
    valid_entire = (1, 2, 3) if (wave, module) == ('2013-14', 'g') else (1, 2)
    for answer, allowed in ((screen, _YES_NO), (stand, stand_names.index),
                            (entire, valid_entire), (share, shares)):
        unknown = answer.notna() & ~answer.isin(allowed)
        if unknown.any():
            raise ValueError(f'Malawi {wave} plantings: {unknown.sum()} unknown '
                             f'codes in {answer.name}')

    # A printed skip can coexist with an answer. Neither answer overrides the other.
    pure_skip = stand.eq(1).fillna(False) & (entire.notna() | share.notna())
    entire_skip = entire.eq(1).fillna(False) & share.notna()
    return pd.DataFrame({
        'PlotAreaPlanted': pd.Series(pd.NA, index=rows.index, dtype='Float64'),
        'AreaUnit': pd.Series(pd.NA, index=rows.index, dtype='string'),
        'intercropped': stand.ne(1),
        'StandCode': stand,
        'Stand': stand.map(stand_names).astype('string'),
        'EntirePlotCode': entire,
        'EntirePlot': entire.map(_YES_NO).astype('boolean'),
        'ShareCode': share,
        'ShareCategory': share.map(shares).astype('string'),
        'PlantingScreen': screen.map(_YES_NO).astype('boolean'),
        'ScreenConflict': screen.eq(2).fillna(False),
        'OffRoute': pure_skip | entire_skip,
    })


def plantings_for_wave(wave, sources):
    """Build both seasons independently of the availability of harvest and land data."""
    stands = df_from_orgfile(Path(__file__).with_name('categorical_mapping.org'),
                             name='harmonize_planting_stand').set_index('Code')
    shares = mw._malawi_code_map('harmonize_planting_share')
    pieces = []
    for module, source, path, raw in _rosters(wave, sources):
        rows = raw.loc[~planting_lines_left_out(raw, wave, module)].copy()
        j, code, named = _crops(rows, wave, module, source)
        ref = mw.crop_source_fingerprint(path, script_path=__file__)
        row = 'row:' + ref + ':' + rows.index.to_series().astype('string')
        obs = ('reported:crop_code:' + code).fillna('missing-id:' + row)
        answers = _answers(rows, wave, module, source, stands, shares)
        pieces.append(answers.assign(
            t=wave, i=rows['_i'], plot_id=_plots(rows, wave, module), j=j,
            season=_SEASONS[module], planting_obs=obs, _row=row, _named=named))

    result = pd.concat(pieces, ignore_index=True)
    if not result[['StandCode', 'EntirePlotCode', 'ShareCode']].notna().any().any():
        raise ValueError(f'Malawi {wave} plantings has no planting answers')
    # A write-in can give two occurrences of one crop code different
    # names. Resolve the source lines independently of the display name.
    coordinate = ['t', 'i', 'plot_id', 'season', 'planting_obs']
    repeated = result.duplicated(coordinate, keep=False)
    result.loc[repeated, 'planting_obs'] += '/' + result.loc[repeated, '_row']
    if result.duplicated(coordinate).any():
        raise ValueError(f'Malawi {wave} plantings has a repeated source coordinate')
    result['Derivation'] = pd.Series(pd.NA, index=result.index, dtype='string')
    result.loc[result['_named'], 'Derivation'] = _COWPEA
    return result.drop(columns=['_row', '_named']).set_index(_INDEX)


def build_plantings(wave, sources):
    """Bind the wave parquet stamp to the generation we actually read."""
    visit = Country('Malawi', preload_panel_ids=False)[wave]
    stamp = visit._input_hash('plantings')
    result = plantings_for_wave(wave, sources)
    if stamp is None or visit._input_hash('plantings') != stamp:
        raise WaveInputGenerationError(f'Malawi {wave} planting inputs changed during build')
    return result, stamp
