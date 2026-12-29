"""Planted crops of Nigeria's GHS-Panel, by visit (#2575).

Section 11F and the early 11G tree block use the same crop roster. The
first two harvest interviews add dry-season crops in A1. Neither land nor
harvest files define which crop lines survive. See CONTENTS.org and
.coder/ledger/2575-nigeria-plantings.md §§2–5.
"""
import sys

import pandas as pd

from lsms_library.countries.Nigeria._ import nigeria as ng
# LSMS_COUNTRY_FALLBACK: owned-output-v1
from lsms_library.local_tools import (code_label_map, country_script_output,
                                      format_id, get_dataframe, source_fingerprint,
                                      to_parquet)
from lsms_library.paths import countries_root


# Literal paths let the country cache track every input's sidecar (#1288).
# Each tuple names 11F, any 11G, and the separate plot cultivation question.
_PP = {
    '2010-11': (
        '../2010-11/Data/Post Planting Wave 1/Agriculture/sect11f_plantingw1.dta',
        '../2010-11/Data/Post Planting Wave 1/Agriculture/sect11g_plantingw1.dta',
        '../2010-11/Data/Post Planting Wave 1/Agriculture/sect11b_plantingw1.dta', 's11bq16'),
    '2012-13': (
        '../2012-13/Data/Post Planting Wave 2/Agriculture/sect11f_plantingw2.dta',
        '../2012-13/Data/Post Planting Wave 2/Agriculture/sect11g_plantingw2.dta',
        '../2012-13/Data/Post Planting Wave 2/Agriculture/sect11b1_plantingw2.dta', 's11b1q27'),
    '2015-16': ('../2015-16/Data/sect11f_plantingw3.dta', None,
                '../2015-16/Data/sect11b1_plantingw3.dta', 's11b1q27'),
    '2018-19': ('../2018-19/Data/sect11f_plantingw4.dta', None,
                '../2018-19/Data/sect11b1_plantingw4.dta', 's11b1q27'),
    '2023-24': (
        '../2023-24/Data/Post Planting Wave 5/Agriculture/sect11f_plantingw5.dta', None,
        '../2023-24/Data/Post Planting Wave 5/Agriculture/sect11a1_plantingw5.dta', 's11aq4'),
}
_DRY = {
    '2011Q1': '../2010-11/Data/Post Harvest Wave 1/Agriculture/secta1_harvestw1.dta',
    '2013Q1': '../2012-13/Data/Post Harvest Wave 2/Agriculture/secta1_harvestw2.dta',
}
_PLOT = ['hhid', 'plotid']
_LINE = [*_PLOT, 'cropid']
_INDEX = ['t', 'i', 'plot_id', 'j', 'season', 'planting_obs']
_FIELD = {'s11fq1a': 'CropAreaReported', 's11fq1b': 'CropAreaUnitCode', 's11fq2': 'StandCode'}
_TREE = {'s11gq1a': 'TreeAreaReported', 's11gq1b': 'TreeAreaUnitCode'}
_LATE = {
    '2018-19': {'s11fq0': 'CropTypeCode', 's11fq2a': 'StandCode', 's11fq1': 'percent_planted',
                's11fq4aa': 'Orchard', 's11fq4': 'TreePercentPlanted'},
    '2023-24': {'s11fq2': 'CropTypeCode', 's11fq4': 'StandCode', 's11fq3': 'percent_planted',
                's11fq13': 'Orchard', 's11fq14': 'TreePercentPlanted'},
}


def _path(relative):
    return (countries_root() / 'Nigeria' / '_' / relative).resolve()


def _read(path, columns, key):
    """Read only the answers in scope. Do not manufacture a native line."""
    raw = get_dataframe(_path(path), convert_categoricals=False, columns=columns)
    if raw.empty or raw[key].isna().any().any() or raw.duplicated(key).any():
        raise ValueError(f'Nigeria plantings: empty file, missing or repeated {key} in {path}')
    return raw


def _yes(code):
    if (code.notna() & ~code.isin([1, 2])).any():
        raise ValueError('Nigeria plantings: unrecognised Yes/No code')
    return code.astype('Int64').eq(1)


def _pair(field, tree, field_path, tree_path):
    """Pair 11F/11G on position *and* crop, including two missing codes (§4).

    Two different codes at one position retain both native coordinates.
    Capture the zero-based source row in each block before the outer join.
    """
    rows = field.assign(_f=range(len(field))).merge(
        tree.assign(_g=range(len(tree))), how='outer', on=[*_LINE, 'cropcode'],
        validate='one_to_one', indicator=True)
    rows['Source'] = rows.pop('_merge').map(
        {'left_only': '11F', 'right_only': '11G', 'both': '11F+11G'}).astype('string')
    rows['UncodedPair'] = rows.Source.eq('11F+11G') & rows.cropcode.isna()
    clash = rows['CropCodeConflict'] = rows.duplicated(_LINE, keep=False)
    rows['_suffix'] = ''
    for path, pos in [(field_path, '_f'), (tree_path, '_g')]:
        select = clash & rows[pos].notna()
        if select.any():
            ref = source_fingerprint(_path(path))
            if not ref.startswith('dvc:'):
                raise ValueError(f'Nigeria plantings: no sidecar for {path}')
            rows.loc[select, '_suffix'] = (
                '/row:' + ref + ':' + rows.loc[select, pos].astype('Int64').astype('string'))
    return rows.drop(columns=['_f', '_g'])


def _post_planting(folder):
    field_path, tree_path, plot_path, question = _PP[folder]
    keys = _PLOT if folder in _LATE else _LINE
    fields = dict(_LATE.get(folder, _FIELD))
    if folder == '2015-16':
        fields.update(s11fc5='CropTypeCode', s11fq4a='TreeAreaReported', s11fq4b='TreeAreaUnitCode')
    if folder == '2010-11':
        fields['s11fq1c'] = 'CropAreaWriteIn'
    rows = _read(field_path, [*keys, 'cropcode', *fields],
                 [*_PLOT, 'cropcode'] if folder in _LATE else _LINE).rename(columns=fields)
    if tree_path:
        tree_fields = dict(_TREE)
        if folder == '2010-11':
            tree_fields['s11gq1c'] = 'TreeAreaWriteIn'
        trees = _read(tree_path, [*_LINE, 'cropcode', *tree_fields], _LINE).rename(columns=tree_fields)
        rows = _pair(rows, trees, field_path, tree_path)
        if folder == '2010-11':
            for name in ['CropAreaWriteIn', 'TreeAreaWriteIn']:
                reported = rows.Source.ne('11G' if name == 'CropAreaWriteIn' else '11F')
                rows[name] = rows[name].astype('string').str.strip().fillna('').ne('').where(reported)
    else:
        rows['Source'] = '11F'
    if folder in _LATE:
        orchard = rows['Orchard'] = _yes(rows.Orchard)
        rows['TreeShareMissing'] = (orchard & rows.TreePercentPlanted.isna()).where(orchard.notna())
        rows['TreeShareAfterNo'] = (~orchard & rows.TreePercentPlanted.notna()).where(orchard.notna())
        # W4 11F Q4aa and W5 Q13 route a No past the percentage question.
        rows['OffRoute'] = rows.TreeShareAfterNo
    screen = _read(plot_path, [*_PLOT, question], _PLOT)
    # The separate plot file lacks some W1 and W2 records. Never inner join.
    rows = rows.merge(screen, on=_PLOT, how='left', validate='many_to_one', indicator=True)
    rows['ScreenFormPresent'] = rows.pop('_merge').eq('both')
    rows['PlantingScreen'] = _yes(rows.pop(question))
    return rows.assign(t=ng.PP_QUARTER[folder], season='post-planting')


def _dry_questions(t):
    """(screen, crop, area, unit, method) pairs and the five code-only slots."""
    suffix = 'a' if t == '2011Q1' else ''
    return [
        ('sa1q26', 'sa1q27', 'sa1q28a', 'sa1q28b', 'sa1q29' + suffix),
        ('sa1q32', 'sa1q33', 'sa1q34a', 'sa1q34b', 'sa1q35' + suffix),
        *[(None, 'sa1q38' + letter) for letter in 'abcde'],
    ]


def _dry_forms(t):
    columns = [name for block in _dry_questions(t) for name in block if name is not None]
    return _read(_DRY[t], [*_PLOT, *columns], _PLOT)


def _dry_slots(raw, t):
    """Keep Yes even when empty, and details even after No or a blank."""
    for slot, (screen, crop, *details) in enumerate(_dry_questions(t), start=1):
        cols = dict(zip([crop, *details], ['cropcode', 'CropAreaReported',
                                          'CropAreaUnitCode', 'StandCode']))
        answered = raw[list(cols)].notna().any(axis=1)
        keep = answered | raw[screen].eq(1) if screen else answered
        block = raw.loc[keep, [*_PLOT, 'sa1q26', 'sa1q32', *cols]].rename(columns=cols)
        block['_slot'] = f'slot:{slot}'
        if screen:
            block['DryYesWithoutDetail'] = ~answered[keep]
        yield block


def _dry_season(t):
    rows = pd.concat(_dry_slots(_dry_forms(t), t), ignore_index=True)
    # Slot order is the form order. Flag each repeat beyond the first.
    rows['RepeatedDryCrop'] = rows.cropcode.notna() & rows.duplicated([*_PLOT, 'cropcode'])
    rows['PlantingScreen'] = _yes(rows.pop('sa1q26'))
    rows['DryOtherScreen'] = _yes(rows.pop('sa1q32'))
    # Q26 and Q32 route No to Section A2. Q32 applies after the first crop.
    secondary = rows['_slot'].ne('slot:1')
    rows['OffRoute'] = ~rows.PlantingScreen | (secondary & ~rows.DryOtherScreen)
    return rows.assign(t=t, season='dry', Source='A1', ScreenFormPresent=True)


def dry_forms_without_plantings(raw, t):
    """A1 plots without a single retained slot, at the original form grain."""
    used = pd.concat(_dry_slots(raw, t)).index
    return raw.loc[~raw.index.isin(used)].copy()


def inputs_dry_forms_without_plantings(wave):
    t = ng.PH_QUARTER.get(wave, wave)
    omitted = dry_forms_without_plantings(_dry_forms(t), t)
    return omitted.assign(t=t, i=omitted.hhid.map(format_id),
                          plot_id=omitted.plotid.map(format_id)).drop(
                              columns=_PLOT).set_index(['t', 'i', 'plot_id']).sort_index()


def _identify(rows, labels):
    """Use Nigeria's harvest and seed conventions for native planting lines (§2)."""
    spec = dict(df=rows, hhid='hhid', plot='plotid', crop='cropcode',
                line='cropid' if 'cropid' in rows else None)
    keys = ng._crop_line_keys(spec, labels)
    missing_label = keys.crop.isna() & rows.cropcode.notna()
    if missing_label.any():
        raise ValueError(f'Nigeria plantings: {missing_label.sum()} unrecognised crop codes')
    rows['i'], rows['plot_id'] = keys.i, keys.plot_id
    rows['j'] = keys.crop.fillna('unknown_crop')
    token = rows.pop('_slot') if '_slot' in rows else keys.production_obs
    if '_suffix' in rows:
        token = token + rows.pop('_suffix')
    rows['planting_obs'] = token
    if 'cropid' in rows:
        rows = rows.drop(columns='cropid')
    return rows.rename(columns={'cropcode': 'CropCode'}).drop(columns=_PLOT)


def _areas(rows, prefix, column):
    """Use the estimate branch of the existing Nigeria rule, never a GPS area."""
    amount = prefix + 'AreaReported'
    code = prefix + 'AreaUnitCode'
    rows[amount] = rows[amount].astype('Float64')
    rows[code] = rows[code].astype('Int64')
    units = {k: ng._AREA_UNIT_LABEL[k] for k in range(1, 8)}
    units[8] = 'other specify'  # W1 is not the later plot-area card.
    rows[prefix + 'AreaUnit'] = ng._map_codes(rows[code], units)
    eligible = rows[amount].notna() & rows[code].isin(ng._AREA_UNIT_TO_HA)
    no_gps = pd.Series(pd.NA, dtype='Float64', index=rows.index)
    rows[column] = ng.derive_plot_area(no_gps, rows[amount], rows[code]).Area
    # An otherwise convertible pair can be withheld only by the 1,000 ha ceiling.
    withheld = rows[column].isna().astype('boolean').where(eligible)
    rows[prefix + 'AreaWithheld'] = withheld
    rows[prefix + 'AreaOver100Ha'] = withheld | rows[column].gt(100)


def _stands(rows):
    """Decode the method question. Keep Other distinct from any mixed method."""
    dirs = [str(countries_root() / 'Nigeria' / '_')]
    methods = code_label_map('harmonize_planting_method', dirs, value='Preferred Label')
    stands = code_label_map('harmonize_planting_stand', dirs, value='Preferred Label')
    code = rows['StandCode'] = rows.StandCode.astype('Int64')
    late = rows.t.isin([ng.PP_QUARTER[folder] for folder in _LATE])
    rows['Stand'] = ng._map_codes(code, methods).where(~late, ng._map_codes(code, stands))
    if (code.notna() & rows.Stand.isna()).any():
        raise ValueError('Nigeria plantings: unrecognised cropping method')
    rows['intercropped'] = code.ne(1).where(code.between(1, 6))
    groups = rows.groupby(['t', 'i', 'plot_id', 'season'])['intercropped']
    rows['BothStandTypes'] = groups.transform('nunique').gt(1)


def build():
    """One record per visit, plot and planting position, before the sample join."""
    labels = ng._crop_labels_from_anywhere()
    visits = [_identify(_post_planting(folder), labels) for folder in _PP]
    visits.extend(_identify(_dry_season(t), labels) for t in _DRY)
    rows = pd.concat(visits, ignore_index=True)
    if rows[_INDEX].isna().any().any() or rows.duplicated(_INDEX).any():
        raise ValueError('Nigeria plantings: missing key or repeated planting line')

    # Whole-plot planted area is absent. Field and tree answers need different
    # columns even when both questions were answered for one roster position.
    rows['PlotAreaPlanted'] = pd.Series(pd.NA, index=rows.index, dtype='Float64')
    rows['AreaUnit'] = pd.Series(pd.NA, index=rows.index, dtype='string')
    _areas(rows, 'Crop', 'CropAreaPlanted')
    _areas(rows, 'Tree', 'TreeAreaHa')
    _stands(rows)
    rows['ScreenConflict'] = ~rows.PlantingScreen
    rows['MissingScreen'] = rows.PlantingScreen.isna()
    for name in ['percent_planted', 'TreePercentPlanted']:
        rows[name] = rows[name].astype('Float64')
    for name in ['CropCode', 'CropTypeCode']:
        rows[name] = rows[name].astype('Int64')
    for name in ['PlantingScreen', 'ScreenConflict', 'MissingScreen', 'ScreenFormPresent', 'OffRoute',
                 'DryOtherScreen', 'DryYesWithoutDetail', 'RepeatedDryCrop', 'UncodedPair',
                 'CropCodeConflict', 'BothStandTypes', 'Orchard', 'TreeShareMissing',
                 'TreeShareAfterNo', 'CropAreaWriteIn', 'TreeAreaWriteIn']:
        rows[name] = rows[name].astype('boolean')
    rows['Source'] = rows.Source.astype('string')
    return rows.set_index(_INDEX).sort_index()


if __name__ == '__main__':
    to_parquet(build(), country_script_output('../var/plantings.parquet', sys.argv))
