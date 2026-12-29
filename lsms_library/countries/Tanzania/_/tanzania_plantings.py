"""Tanzania NPS Section 4 planting answers, in release order (GH #2575).

4A is long rains and 4B is short rains, including files with copied labels.
The roster includes a crop even if there is no harvest or plot-area record.
Its fractions are categories. No physical planted area or percent is asked.
"""
import pandas as pd

from lsms_library.countries.Tanzania._ import tanzania_nps_crops as crops
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as plots
from lsms_library.local_tools import code_label_map, source_fingerprint
from lsms_library.paths import countries_root


SECTIONS = ('4A', '4B')
INDEX = ['t', 'i', 'plot_id', 'j', 'season', 'planting_obs']
CORRECTION = 'Tanzania::plantings::y3-hhid-upd-correction'


def _questions(section, first):
    if first:
        return tuple(f's{section.lower()}q{n}' for n in (3, 4, 6))
    return tuple(f'ag{section.lower()}_{n:02d}' for n in (1, 2, 4))


def _labels():
    config_dir = countries_root() / 'Tanzania' / '_'
    dirs = [str(config_dir)]
    return (crops.crop_labels(config_dir=config_dir), code_label_map('nps_intercropping', dirs),
            code_label_map('nps_plot_fraction', dirs, value='Round 1'),
            code_label_map('nps_plot_fraction', dirs, value='Later rounds'))


def no_crop_code(raw, crop, questions):
    """Omit a line only when it lacks both a crop and the planting answers."""
    missing = crops._crop_code(raw[crop]).isna()
    if raw.loc[missing, list(questions)].notna().any().any():
        raise ValueError('Tanzania plantings: answer without a crop code')
    if 'zaoname' in raw and raw.loc[missing, 'zaoname'].astype('string').str.strip().ne('').any():
        raise ValueError('Tanzania plantings: crop name without a crop code')
    return missing


def _source_positions(raw, household, plot, crop):
    """Tag repeats within a file before filtering, correcting IDs or mapping codes."""
    raw = raw.reset_index(drop=True)
    raw['SourceRow'] = raw.index
    raw['_repeat'] = raw.duplicated([household, plot, crop], keep=False)
    return raw


def _answers(rows, section, wave, source, fingerprint, labels):
    """One keyed seasonal file. Use the original file position for every repeat."""
    crop_names, stands, first_shares, later_shares = labels
    code = rows['_code']
    repeated = rows['_repeat']
    obs = crops._token(section, code)
    if repeated.any():
        if not fingerprint.startswith('dvc:'):
            raise ValueError(f'plantings: missing source fingerprint for {source}')
        obs.loc[repeated] += '/row:' + fingerprint + ':' + rows.loc[repeated, 'SourceRow'].astype('string')

    first = wave == '2008-09'
    gate, fraction, stand = _questions(section, first)
    for column in (gate, stand):
        if (~rows[column].isin([1, 2]) & rows[column].notna()).any():
            raise ValueError(f'plantings: unrecognised answer in {source} {column}')
    whole = plots._yes_no(rows[gate])
    raw_share = rows[fraction].astype('Float64')
    listed = raw_share.isin([1, 2, 3])
    unlabelled = raw_share.notna() & ~listed
    # Only two R1 long-rains records have literal fractions in this coded field.
    if unlabelled.any() and not (first and section == '4A' and raw_share[unlabelled].eq(.25).all()):
        raise ValueError(f'plantings: unrecognised plot fraction in {source} {fraction}')
    share = raw_share.where(listed).astype('Int64')
    category = share.map(first_shares if first else later_shares).astype('string')
    stand_code = rows[stand].astype('Int64')
    stand_label = stand_code.map(stands).astype('string')
    if (listed & category.isna()).any() or (stand_code.notna() & stand_label.isna()).any():
        raise ValueError(f'plantings: missing response labels for {source}')

    off_route = whole.fillna(False) & raw_share.notna()
    issue = pd.Series(pd.NA, index=rows.index, dtype='string')
    issue.loc[off_route] = 'whole-and-fraction'
    issue.loc[whole.eq(False) & raw_share.isna()] = 'missing-fraction'
    issue.loc[unlabelled] = 'unlabelled-fraction'

    name = code.map(crop_names).astype('string')
    return pd.DataFrame({
        't': wave, 'i': rows.i, 'plot_id': rows.plot_id,
        'j': name.fillna('crop_' + code.astype('string')),
        'season': crops.SEASON[section], 'planting_obs': obs,
        'PlotAreaPlanted': pd.Series(pd.NA, index=rows.index, dtype='Float64'),
        'AreaUnit': pd.Series(pd.NA, index=rows.index, dtype='string'),
        'CropCode': code, 'StandCode': stand_code, 'Stand': stand_label,
        'intercropped': plots._yes_no(stand_code),
        'EntirePlotCode': rows[gate].astype('Int64'), 'EntirePlot': whole,
        'ShareReported': raw_share, 'ShareCode': share, 'ShareCategory': category,
        'OffRoute': off_route, 'ShareIssue': issue,
        'SourceMember': pd.Series(source, index=rows.index, dtype='string'),
        'Derivation': pd.Series(pd.NA, index=rows.index, dtype='string').mask(
            rows['_corrected'], CORRECTION),
        'season_year': pd.Series(pd.NA, index=rows.index, dtype='Int64'),
    }).set_index(INDEX)


def _combine(parts):
    out = pd.concat(parts)
    if not out.index.droplevel('j').is_unique:
        raise ValueError('Tanzania plantings: overlapping crop observations')
    return out


def _rosters(country, source, *, all_fields=False):
    """Read the original files, including the separate 2014–15 Extended sample."""
    from lsms_library.country import Wave

    study = (country[source.wave] if source.folder == '2008-15'
             else Wave(source.wave, source.folder, country))
    members = crops.members(source)
    for section in SECTIONS:
        member = members[section]
        questions = _questions(section, source.round == 1)
        columns = [source.household_key, source.plot_key, 'zaocode', *questions]
        if source.round >= 3:
            columns.append('zaoname')
        raw = _source_positions(plots._read(study, member, None if all_fields else columns),
                                source.household_key, source.plot_key, 'zaocode')
        yield section, member, raw, no_crop_code(raw, 'zaocode', questions)


def _original(country, source, cover, labels):
    """Link each coded line once to its interview before the household ID walk."""
    keys = plots._cover_keys(cover, source.round)
    ambiguous = plots._ambiguous(keys, country.updated_ids.get(source.wave, {}))
    for section, member, raw, omitted in _rosters(country, source):
        source_name = f'{source.catalog}/{member.name}'
        keyed, report = crops.key_records(raw, source, keys, ambiguous)
        if len(keyed) + omitted.sum() != len(raw):
            raise ValueError(f'plantings: unlinked crop lines in {source_name} ({report})')
        path = countries_root() / 'Tanzania' / source.folder / 'Data' / member.path
        output = _answers(keyed, section, source.wave, source_name, source_fingerprint(path), labels)
        yield source_name, keyed, output


def build_round_plantings(rosters, cover_member, year_members):
    """The four original NPS rounds, before the framework's household ID walk."""
    from lsms_library.country import Country

    expected = tuple(plots.script_path(s, crops.members(s)[sec])
                     for s in plots.SOURCES for sec in SECTIONS)
    if (tuple(rosters) != expected or cover_member != plots.COVER.path
            or tuple(year_members) != plots.year_manifest()):
        raise ValueError('Tanzania plantings: script sources disagree with the release manifest')
    country = Country('Tanzania', preload_panel_ids=False)
    if country.updated_ids is None:
        raise RuntimeError('Tanzania plantings: missing committed household ID map')
    cover = plots._read(country['2008-09'], plots.COVER, ('round', 'r_hhid'))
    labels = _labels()
    samples = []
    for source in plots.SOURCES:
        records = _original(country, source, cover, labels)
        frame = _combine([output for _, _, output in records])
        years = plots.read_season_years(source, country)
        samples.append(plots.add_season_year(frame, years)[0])
    return _combine(samples)


def modern_plantings(wave, rosters):
    """The SDD and Y5 files have direct plot and crop keys. Leave the year blank."""
    from lsms_library.country import Country

    catalog, household, plot = {
        '2019-20': (3885, 'sdd_hhid', 'plotnum'),
        '2020-21': (5639, 'y5_hhid', 'plot_id'),
    }[wave]
    survey = Country('Tanzania', preload_panel_ids=False)[wave]
    labels = _labels()
    pieces = []
    for section, name in zip(SECTIONS, rosters, strict=True):
        if name.lower() != f'ag_sec_{section.lower()}.dta':
            raise ValueError(f'plantings: unexpected file for {wave} {section}')
        questions = _questions(section, False)
        raw = survey.sources.read(f'Data/{name}', columns=[household, plot, 'cropid', *questions])
        raw = _source_positions(raw, household, plot, 'cropid')
        if any(raw[k].map(plots._missing).any() for k in (household, plot, 'cropid')):
            raise ValueError(f'plantings: missing roster key in {name}')
        rows, _ = crops.key_modern(raw, household, 'cropid', plot)
        path = countries_root() / 'Tanzania' / wave / 'Data' / name
        pieces.append(_answers(rows, section, wave, f'{catalog}/{name}',
                               source_fingerprint(path), labels))
    return _combine(pieces)


def inputs_no_crop_code(wave):
    """Original omitted lines, including the seed and harvest answers in Refresh."""
    sources, country, _, _ = crops._original_sources(wave)
    parts = []
    for source in sources:
        for section, member, raw, omitted in _rosters(country, source, all_fields=True):
            name = f'{source.catalog}/{member.name}'
            records = raw.loc[omitted].drop(columns='_repeat')
            records['i'] = records[source.household_key]
            if source.round == 3:
                records['i'] = records.i.map(plots.derive_corrected_y3_hhid)
            parts.append(records.assign(t=wave, season=crops.SEASON[section], SourceMember=name))
    return pd.concat(parts, ignore_index=True).set_index(['t', 'i'])


def inputs_y3_hhid_correction():
    """Planting lines with the original round 3 household key alongside the corrected i."""
    sources, country, cover, _ = crops._original_sources('2012-13')
    parts = []
    for name, keyed, output in _original(country, sources[0], cover, _labels()):
        raw = keyed.loc[keyed['_corrected'], ['y3_hhid', 'plotnum', 'zaocode', 'SourceRow']].copy()
        raw.index = output.index[keyed['_corrected']]
        raw['SourceMember'] = name
        parts.append(raw)
    return pd.concat(parts)
