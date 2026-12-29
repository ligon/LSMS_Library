"""Mali EAC-I crop rosters. Retain one primary observation per listed crop.

1C and 1E refer to the same 2014/15 campaign. Only explicit, corroborated
changes in 1D can add a new crop observation from 1E. See #2575.
"""
import pandas as pd

from lsms_library.countries.Mali._ import mali
from lsms_library.ehcvm_plantings import crop_map, finish, parcel_ids, planting_lines, read_roster
from lsms_library.paths import countries_root


CHANGES = {'s1dq06b': 4, 's1dq06d': 4, 's1dq07b': 3, 's1dq07d': 3}
LATER_CROP = 'Mali::plantings::later-crop'


def _inputs(first, changes, revised):
    """Original numeric answers and a check for a named code in each 1D slot."""
    frames = []
    for section, (codes, labels), fields in (
        ('1C', first, ['s1cq00', 's1cq01', 's1cq02', 's1cq03', 's1cq05', 's1cq06']),
        ('1D', changes, ['s1dq0a', 's1dq0b', 's1dq01', 's1dq02', 's1dq03b', 's1dq05', *CHANGES]),
        ('1E', revised, ['s1eq00', 's1eq01', 's1eq02', 's1eq03b', 's1eq07', 's1eq08']),
    ):
        raw = codes[['grappe', 'menage', 'SourceObservation', *fields]].copy()
        raw['Source'] = section
        raw['t'] = '2014-15'
        raw['i'] = raw[['grappe', 'menage']].apply(mali.eaci14_i, axis=1)
        if section == '1D':
            for slot in CHANGES:
                named = (labels[slot].notna()
                         & pd.to_numeric(labels[slot].astype('string'), errors='coerce').isna())
                raw[slot + '_named'] = (named & codes[slot].ne(999)).astype('boolean')
        frames.append(raw)
    return pd.concat(frames, ignore_index=True).set_index(
        ['t', 'i', 'SourceObservation'], verify_integrity=True)


def inputs_later_crop(wave=None):
    """Retrieve all 1C, 1D and 1E measurements, including repeated answers."""
    if wave not in (None, '2014-15'):
        return pd.DataFrame()
    base = countries_root() / 'Mali' / '2014-15' / 'Data'
    return _inputs(read_roster(base / 'EACICULTURE_p1.dta'),
                   read_roster(base / 'EACIS1D_p2.dta'),
                   read_roster(base / 'EACIS1E_p2.dta'))


def derive_later_crop(inputs):
    """Which 1E observations are new, and what 1D answer corroborates each?

    Check the previous and new crop on the same household, field and parcel.
    A change of line number alone supplies no evidence.
    """
    raw = inputs.reset_index()
    keys = ['i', 'field', 'parcel', 'crop']
    original = raw.loc[raw.Source.eq('1C'), ['i', 's1cq01', 's1cq02', 's1cq03']]
    first_keys = pd.MultiIndex.from_frame(original)
    changes = raw.loc[raw.Source.eq('1D')].rename(columns={
        's1dq01': 'field', 's1dq02': 'parcel', 's1dq03b': 'PreviousCropCode', 's1dq05': 'ChangeCode'})
    prior = pd.MultiIndex.from_frame(changes[keys[:-1] + ['PreviousCropCode']])
    changes = changes.loc[prior.isin(first_keys)]
    candidates = []
    for slot, answer in CHANGES.items():
        match = (changes.ChangeCode.eq(answer) & changes[slot + '_named']
                 & changes[slot].notna() & changes[slot].ne(changes.PreviousCropCode))
        candidates.append(changes.loc[match].assign(crop=changes.loc[match, slot]))
    added = pd.concat(candidates)
    new_keys = pd.MultiIndex.from_frame(added[keys])
    confirmed = added.loc[~new_keys.isin(first_keys), keys + ['ChangeCode', 'PreviousCropCode']]
    second = raw.loc[raw.Source.eq('1E')].rename(columns={
        's1eq01': 'field', 's1eq02': 'parcel', 's1eq03b': 'crop'})
    # 1E repeats a few crop keys. Each qualifying answer has its own source row.
    matched = second[keys + ['SourceObservation']].merge(
        confirmed, on=keys, how='inner', validate='many_to_one')
    return matched.set_index('SourceObservation')[['ChangeCode', 'PreviousCropCode']].astype('Int64')


def lines_2014(first, changes, revised):
    """The entire first visit and the supported additional observations only."""
    added = derive_later_crop(_inputs(first, changes, revised))
    initial, first_labels = first
    all_later, later_labels = revised
    keep = all_later.SourceObservation.isin(added.index)
    later = all_later.loc[keep]
    table = crop_map('Mali', '2014-15')
    out = []
    for visit, section, rows, labels, prefix, code, stand, share in (
        (1, '1C', initial, first_labels, 's1cq', 's1cq03', 's1cq05', 's1cq06'),
        (2, '1E', later, later_labels.loc[keep], 's1eq', 's1eq03b', 's1eq07', 's1eq08'),
    ):
        crop = labels[code].astype('string').str.strip()
        lines = planting_lines(
            rows, labels, wave='2014-15', section=section, season='2014/15',
            household=rows[['grappe', 'menage']].apply(mali.eaci14_i, axis=1),
            plot=parcel_ids(rows[prefix + '01'], rows[prefix + '02']),
            crop=crop.map(table).astype('string').fillna(crop), crop_code=code,
            stand=stand, share=share, line=prefix + '00')
        lines['Visit'] = pd.Series(visit, index=lines.index, dtype='Int64')
        lines['PassageCode'] = rows.passage.astype('Int64')
        lines['OffRoute'] = lines.StandCode.eq(1) & lines.percent_planted.notna()
        if visit == 2:
            lines = lines.join(added, on='SourceObservation', validate='one_to_one')
            lines['Derivation'] = pd.Series(LATER_CROP, index=lines.index, dtype='string')
        out.append(lines)
    return out


def eaci_2014(frame):
    """First interview and supported later crops from three declared sources."""
    base = countries_root() / 'Mali' / '2014-15' / 'Data'
    first = read_roster(base / 'EACICULTURE_p1.dta', declared=frame)
    changes = read_roster(base / 'EACIS1D_p2.dta')
    revised = read_roster(base / 'EACIS1E_p2.dta')
    return finish(*lines_2014(first, changes, revised), country='Mali')


def eaci_2017(frame):
    """The second interview has no repeated stand question."""
    path = countries_root() / 'Mali' / '2017-18' / 'Data' / 'eaci17_s11cp1.dta'
    codes, labels = read_roster(path, declared=frame)
    crop = labels.s11cq03.astype('string').str.strip()
    preferred = crop.map(crop_map('Mali', '2017-18')).astype('string')
    lines = planting_lines(
        codes, labels, wave='2017-18', section='11C', season='2017/18',
        household=pd.Series(frame.index.get_level_values('i'), index=codes.index),
        plot=parcel_ids(codes.s11cq01, codes.s11cq02),
        crop=preferred.fillna(crop), crop_code='s11cq03', stand='s11cq06', share='s11cq07')
    lines['Visit'] = pd.Series(1, index=lines.index, dtype='Int64')
    lines['PassageCode'] = codes.passage.astype('Int64')
    lines['Uncultivated'] = lines.CropCode.eq(999)
    lines['OffRoute'] = lines.StandCode.eq(1) & lines.percent_planted.notna()
    return finish(lines, country='Mali')
