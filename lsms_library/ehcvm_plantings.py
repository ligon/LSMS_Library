"""Planting rosters in Burkina Faso, Mali and Niger (GH #2575).

These countries share EHCVM 16C and the stand codes 1 and 2 even on their
earlier forms. Each country supplies its own household and crop encoders.
Keep the original observation before applying any eligibility test. See
.coder/ledger/2575-west-african-plantings.md §§3–5.
"""
from pathlib import Path

import pandas as pd

from lsms_library import local_tools as tools
from lsms_library.local_tools import format_id, get_dataframe, source_fingerprint
from lsms_library.paths import countries_root


INDEX = ['t', 'i', 'plot_id', 'j', 'season', 'planting_obs']


def source_rows(path, index):
    """The #1360 zero-based whole-file coordinate, including cover rows."""
    ref = source_fingerprint(Path(path).resolve())
    if not ref.startswith('dvc:'):
        raise ValueError('Planting observations require a declared source file')
    return 'row:' + ref + ':' + pd.Series(range(len(index)), index=index, dtype='string')


def read_roster(path, *, declared=None):
    """Original codes and labels, on the same complete file positions."""
    path = Path(path).resolve()
    codes = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    labels = get_dataframe(path, convert_categoricals=True, missing_codes=False)
    if not codes.index.is_unique or not codes.index.equals(labels.index):
        raise ValueError('Different positions on coded and labelled planting rosters')
    if declared is not None:
        # The YAML route declares the answered questions for source discovery
        # and the build hash. As in planned_crop_sales, take the unfiltered
        # positions on the numeric and labelled files. Check the declared
        # questions at every position before using either read.
        observed = declared.reset_index(drop=True)
        expected = codes[observed.columns].reset_index(drop=True)
        if not observed.astype('Float64').equals(expected.astype('Float64')):
            raise ValueError('Planting questions differ from the declared roster')
    codes = codes.assign(SourceObservation=source_rows(path, codes.index))
    return codes, labels


def parcel_ids(field, parcel):
    """Keep both native levels, including a recorded zero."""
    return field.map(format_id).astype('string') + '_' + parcel.map(format_id).astype('string')


def _observation(frame, line):
    """A line number is local to the form. A crop code is local to the plot."""
    if line is None:
        number = frame['CropCode']
        reported = 'reported:crop_code:' + number.astype('string')
        scope = ['i', 'plot_id']
    else:
        number = line.astype('Int64')
        reported = 'reported:' + frame['Source'] + ':' + number.astype('string')
        scope = ['i']
    repeated = frame[scope].assign(number=number).duplicated(keep=False)
    row = frame['SourceObservation']
    obs = reported.mask(repeated, reported + '/' + row)
    return obs.fillna('missing-id:' + row)


def _plot_checks(frame, *, subparcel=None):
    """Flags on every line of a reported key, within this visit and component."""
    by = [frame['i'], frame['plot_id']]
    if subparcel is not None:
        by.append(subparcel)
    code = frame['CropCode']
    stand = frame['intercropped']
    share = frame['percent_planted']

    def groups(series):
        return series.groupby(by, dropna=False, observed=True, sort=False)

    count = groups(code).transform('count')
    frame['RepeatedCropCode'] = (count > groups(code).transform('nunique')).astype('boolean')
    frame['BothStandTypes'] = groups(stand).transform('nunique').gt(1).astype('boolean')
    n = groups(share).transform('count')
    # A recorded excess is evidence even where additional shares are blank.
    frame['SharesOver100'] = groups(share).transform('sum', min_count=1).gt(100).astype('boolean')
    frame['PartialShares'] = n.lt(groups(share).transform('size')).astype('boolean').where(n.gt(0))


def planting_lines(codes, labels, *, wave, section, season, household, plot,
                   crop, crop_code, stand, share=None, line=None, subparcel=None):
    """Map one selected roster without grouping away crops, stands or reports."""
    out = pd.DataFrame(index=codes.index)
    out['t'] = wave
    out['i'] = household.astype('string')
    out['plot_id'] = plot.astype('string')
    out['j'] = crop.astype('string').fillna('unknown_crop')
    # Keep fixed campaigns and per-household answers on the same dtype,
    # including a stand-alone early wave on the Make backend.
    out['season'] = pd.Series(season, index=out.index, dtype='string')
    out['Source'] = pd.Series(section, index=out.index, dtype='string')
    out['SourceObservation'] = codes['SourceObservation']
    out['CropCode'] = codes[crop_code].astype('Int64')
    out['planting_obs'] = _observation(out, codes[line] if line else None)
    # No form used here asks for the whole plot's planted area. Even when
    # 2B.08 is present it refers to a crop or the group of associated crops.
    out['PlotAreaPlanted'] = pd.Series(pd.NA, index=out.index, dtype='Float64')
    out['AreaUnit'] = pd.Series(pd.NA, index=out.index, dtype='string')
    out['StandCode'] = codes[stand].astype('Int64')
    # A numeric code without a dictionary entry is not itself a label.
    text = labels[stand].astype('string').str.strip()
    out['Stand'] = text.where(pd.to_numeric(text, errors='coerce').isna())
    out['intercropped'] = out['StandCode'].map({1: False, 2: True}).astype('boolean')
    out['percent_planted'] = (codes[share].astype('Float64') if share else
                              pd.Series(pd.NA, index=out.index, dtype='Float64'))
    _plot_checks(out, subparcel=codes[subparcel] if subparcel else None)
    return out


# The direct YAML path preserves each wave's actual columns (#1742).
# Explicit typed blanks give a restricted request the same columns as a
# slice of the full country. Keep each survey's own distinctions.
_ROUTING = {
    'FieldworkGroup': 'Int64', 'PlantingScreenCode': 'Int64', 'PlantingScreen': 'boolean',
    'ScreenConflict': 'boolean', 'OffRoute': 'boolean',
}
_SURVEY = {
    'Burkina_Faso': {
        'SampleComponent': 'string', 'CropLabelSource': 'string', 'RosterComplete': 'boolean',
        'PlotOrdinal99': 'boolean', 'PassageCode': 'Int64',
    },
    'Mali': {
        'Visit': 'Int64', 'PassageCode': 'Int64', 'ChangeCode': 'Int64',
        'PreviousCropCode': 'Int64', 'Uncultivated': 'boolean', 'Derivation': 'string',
    },
    'Niger': {
        'SubparcelCode': 'Int64', 'Subparcel': 'Int64', 'CropAreaReported': 'Float64',
        'CropAreaUnit': 'string', 'CropAreaPlanted': 'Float64', 'SharedStandAreaHa': 'Float64',
        'AreaInferredMissing': 'boolean', 'AreaWeakInference': 'boolean', 'Derivation': 'string',
        'CropCountMismatch': 'boolean', 'PrincipalCropAbsent': 'boolean',
        'HouseholdPlotConflict': 'boolean',
    },
}


def finish(*rosters, country):
    """Only the source coordinate may distinguish otherwise identical entries."""
    frame = pd.concat(rosters, ignore_index=True)
    if frame[INDEX].isna().any().any() or frame.duplicated(INDEX).any():
        raise ValueError('Missing or repeated planting key')
    if not frame['SourceObservation'].is_unique:
        raise ValueError('Repeated planting source position')
    fields = _ROUTING | _SURVEY[country]
    common = [name for name in frame.columns if name not in fields]
    for name, dtype in fields.items():
        if name not in frame:
            frame[name] = pd.Series(pd.NA, index=frame.index, dtype=dtype)
    return frame[common + list(fields)].set_index(INDEX)


def uncoded_16c(codes):
    """An uncoded position with no stand or percentage is outside the crop roster."""
    empty = codes['s16cq04'].isna()
    if codes.loc[empty, ['s16cq07', 's16cq08']].notna().any().any():
        raise ValueError('Stand or percentage on a 16C line without a crop code')
    return empty


def _niger_2021_plot_checks(frame, rows, parcels):
    """Compare 16A.07–08 and 16C.04 on the original field and parcel.

    Only this wave has the combination of a verified common dictionary and
    the reviewed placement problem. A missing match supplies no comparison.
    No 16A answer may create, remove or move a planting line.
    """
    hh = ['grappe', 'menage']
    key = hh + ['s16cq02', 's16cq03']
    a = parcels.rename(columns={'s16aq02': 's16cq02', 's16aq03': 's16cq03'})
    expected = a.dropna(subset=key).set_index(key)[['s16aq07', 's16aq08']]
    actual = rows[key + ['s16cq04']].join(expected, on=key, validate='many_to_one')
    # Compare with every coded 16C line, including exact repeats.
    sizes = actual.groupby(key, sort=False)['s16cq04'].transform('size')
    count = actual.s16aq07
    valid = frame.PlantingScreen & count.gt(0) & count.mod(1).eq(0)
    frame['CropCountMismatch'] = sizes.ne(count).astype('boolean').where(valid)

    # The principal crop can be anywhere on the parcel's roster.
    principal = actual.s16aq08
    occurs = actual.s16cq04.eq(principal).groupby(
        [actual[k] for k in key], sort=False).transform('any')
    frame['PrincipalCropAbsent'] = (~occurs).astype('boolean').where(principal.notna())

    # A pure stand skips the percentage. There is no observed excess in
    # that case. An untestable 16A comparison instead carries through to
    # the household unless another test establishes a discrepancy.
    conflict = (frame.RepeatedCropCode | frame.BothStandTypes | frame.SharesOver100.fillna(False)
                | frame.CropCountMismatch | frame.PrincipalCropAbsent)
    frame['HouseholdPlotConflict'] = conflict.groupby(
        [actual[k] for k in hh], sort=False).transform('any', skipna=False)


def section16(codes, labels, parcels, *, country, wave, household, crop):
    """The original 16C answers, including coded lines following a 16A No.

    In 2018–19 the household screen uses 1/0 and the parcel variables
    include an uppercase A. In 2021–22 the screen uses 1/2. A parcel match
    is never required for a crop observation.
    """
    if country not in ('Burkina_Faso', 'Mali', 'Niger') or wave not in ('2018-19', '2021-22'):
        raise ValueError('No reviewed EHCVM planting roster for this country and wave')
    keep = ~uncoded_16c(codes)
    rows = codes.loc[keep]
    group = rows['vague'].astype('Int64')
    # Campaigns with conflicting released labels and printed forms stay
    # unresolved (#2211). A fieldwork group is not a second planting season.
    season = pd.Series('unknown_season', index=rows.index, dtype='string')
    if wave == '2021-22':
        season[:] = '2021/22'
    elif country != 'Burkina_Faso':
        season.loc[group.eq(1)] = '2017/18'
    frame = planting_lines(
        rows, labels.loc[keep], wave=wave, section='16C', season=season,
        household=household.loc[keep], plot=parcel_ids(rows.s16cq02, rows.s16cq03),
        crop=crop.loc[keep], crop_code='s16cq04', stand='s16cq07', share='s16cq08')
    frame['FieldworkGroup'] = group
    if 's16cq03_controle' in rows:
        frame['RosterComplete'] = rows.s16cq03_controle.map({1: True, 2: False}).astype('boolean')
    a = parcels.rename(columns=str.lower)
    hh = ['grappe', 'menage']
    gate = a[hh + ['s16aq00']].drop_duplicates().set_index(hh)
    if not gate.index.is_unique:
        raise ValueError('Conflicting household screens on the 16A roster')
    frame['PlantingScreenCode'] = rows[hh].join(gate, on=hh, validate='many_to_one')['s16aq00'].astype('Int64')
    no = 0 if wave == '2018-19' else 2
    frame['PlantingScreen'] = frame['PlantingScreenCode'].map({1: True, no: False}).astype('boolean')
    frame['ScreenConflict'] = frame['PlantingScreen'].eq(False)
    # No goes to section 17 (2018–19 workbooks, 16A C3). A pure stand
    # skips the percentage at 16C.08. Keep every off-route answer.
    frame['OffRoute'] = (frame.ScreenConflict
                         | (frame.StandCode.eq(1) & frame.percent_planted.notna()))
    if country == 'Niger' and wave == '2021-22':
        _niger_2021_plot_checks(frame, rows, a)
    return frame


def crop_map(country, wave):
    """The crop-production map from the corresponding survey directory."""
    root = countries_root() / country
    dirs = [str(root / wave / '_') + '/', str(root / '_') + '/']
    if country == 'Mali':
        reader, key = tools._get_packaged_categorical_mapping, 'Code'
    elif country == 'Niger':
        reader, key = tools.get_categorical_mapping, 'Original Label'
    else:
        raise ValueError('Unreviewed crop label table')
    return reader(tablename='harmonize_food', idxvars=key, dirs=dirs,
                  **{'Preferred Label': 'Preferred Label'})


def ehcvm_from_yaml(frame, country, wave):
    """Mali and Niger 16C. The declared household keys come from the wave formatter."""
    iso = {'Mali': 'mli', 'Niger': 'ner'}[country]
    base = countries_root() / country / wave / 'Data'
    name = f'me_{iso}{wave[:4]}.dta'
    codes, labels = read_roster(base / ('s16c_' + name), declared=frame)
    parcels = get_dataframe(base / ('s16a_' + name), convert_categoricals=False, missing_codes=False)
    table = crop_map(country, wave)
    if country == 'Mali':
        from lsms_library.countries.Mali._ import mali
        raw = labels.s16cq04.astype('string').str.strip()
        crop = mali._label_or_refuse(raw, raw.map(table), 'harmonize_food')
    else:
        from lsms_library.countries.Niger._ import niger
        crop = niger._crop_labels(codes.s16cq04, labels.s16cq04, table)
    household = pd.Series(frame.index.get_level_values('i'), index=codes.index)
    lines = section16(codes, labels, parcels, country=country, wave=wave,
                      household=household, crop=crop)
    return finish(lines, country=country)


def inputs_uncoded_16c(country, wave):
    """Omitted 2021–22 crop positions. The source coordinate precedes any filter."""
    if wave != '2021-22' or country not in ('Burkina_Faso', 'Niger'):
        raise ValueError('No uncoded 16C positions registered for this country and wave')
    base = countries_root() / country / wave / 'Data'
    if country == 'Burkina_Faso':
        sources = [('Panel', 's16c_me_bfa2021.dta'),
                   ('Cross_Section', 's16c_me_bfa2021.dta')]
    else:
        sources = [('', 's16c_me_ner2021.dta')]
    out = []
    for component, filename in sources:
        codes, _ = read_roster(base / component / filename)
        raw = codes.loc[uncoded_16c(codes),
                        ['grappe', 'menage', 'vague', 's16cq02', 's16cq03',
                         's16cq04', 's16cq07', 's16cq08', 'SourceObservation']].copy()
        if component:
            raw['SampleComponent'] = component
        raw['t'] = wave
        out.append(raw)
    # Some empty 16C forms in Niger bear a number reused as an approved
    # panel link target (#2425). There is no defensible household identity
    # to assign to these positions. Keep only the native components.
    return pd.concat(out).set_index(['t', 'SourceObservation'], verify_integrity=True)


def inputs_emc_covers(wave):
    """EMC household cover rows. The farmer's written crop name is excluded."""
    from lsms_library.countries.Burkina_Faso._.burkina_faso import emc_i

    if wave != '2014':
        raise ValueError('The EMC planting roster covers 2014 only')
    path = countries_root() / 'Burkina_Faso' / wave / 'Data' / 'emc2014_agri_caracteristiques_cultures.dta'
    codes, _ = read_roster(path)
    raw = codes.loc[codes.Y01.isna(),
                    ['zd', 'menage', 'A6', 'Y00', 'Y01', 'Y02', 'Y03', 'Y04B', 'Y05',
                     'SourceObservation']].copy()
    raw['t'] = wave
    raw['i'] = [emc_i(g, h) for g, h in zip(raw.zd, raw.menage)]
    return raw.set_index(['t', 'i', 'SourceObservation'], verify_integrity=True)
