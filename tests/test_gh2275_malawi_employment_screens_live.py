"""Reconcile Malawi's person-level work questions with both original modules."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.diagnostics import is_this_feature_sane
from lsms_library.local_tools import format_id, id_walk

pytestmark = pytest.mark.requires_s3

# B lines, E lines, E18 or E06_4 Yes, E32 Yes. Shared interviews count once.
_COUNTS = {
    '2004-05': (52707, 52702, 3961, 0),
    '2010-11': (56409, 56218, 3438, 60),
    '2013-14': (20220, 20219, 1399, 35),
    '2016-17': (66151, 66151, 3748, 59),
    '2019-20': (65125, 65125, 3883, 50),
    '2024-25': (64386, 64386, 3477, 58),
}
# File pattern, household field, current member field, cross-section prefix.
_FILES = {
    '2004-05': [('sec_{s}', 'case_id', 'memid', '')],
    '2010-11': [('Full_Sample/Household/hh_mod_{s}', 'case_id', 'id_code', '')],
    '2013-14': [('HH_MOD_{S}_13', 'y2_hhid', 'hh_{s}01', '')],
    '2016-17': [('Cross_Sectional/hh_mod_{s}', 'case_id', 'pid', 'cs-17-'),
                ('Panel/hh_mod_{s}_16', 'y3_hhid', 'id_code', '')],
    '2019-20': [('Cross_Sectional/HH_MOD_{S}', 'case_id', 'PID', 'cs-19-'),
                ('Panel/hh_mod_{s}_19', 'y4_hhid', 'id_code', '')],
    '2024-25': [('Cross_Sectional/hh_mod_{s}', 'case_id', 'PID', 'cs-24-'),
                ('Panel/hh_mod_{s}_24', 'y5_hhid', 'id_code', '')],
}


def _fields(wave, module, panel):
    """Questionnaire inventory independent of the table declarations."""
    if module == 'b':
        if wave == '2004-05':
            return {'b05a': 'MW_b05a'}
        names = {'hh_b05a': 'MW_hh_b05a'}
        if wave == '2010-11':
            names.update(visit='MW_B_visit', qx_type='MW_B_qx_type')
        if panel:
            names['hhmember'] = 'MW_hhmember'
            if wave <= '2016-17':
                names['hh_b06_3a'] = 'MW_hh_b06_3a'
            if wave < '2024-25':
                names['interview_status'] = 'MW_B_interview_status'
        return names

    names = {}
    numbers = '08 09 10 11 12 14 15 29'
    if wave <= '2013-14':
        numbers += ' 02 13 18'
    if wave <= '2016-17':
        numbers += ' 16 17'
    else:
        numbers += ' 07a_1 15_1 15_2 15_3 15_4 17_1 17_2 17_3 17_4 17_5 17_6 17_7 17_8 17_9 17_10'
        numbers += ' 66 67 68 70 71'
    if wave > '2004-05':
        numbers += ' 03 32 43 60'
        numbers += ' 07' if wave <= '2013-14' else ' 07a 07b 07c'
        if wave <= '2013-14':
            numbers += ' 46 55'
    if wave >= '2013-14':
        numbers += ' 06_2 06_3 06_4 06_5 06_6 06_8a 06_8b 13_1a 13_1b'
        numbers += ' 06_1 06_7' if wave == '2013-14' else ' 06_1a 06_1b 06_1c'
    if wave == '2010-11':
        names['visit'] = 'Visit'
    if panel and wave < '2024-25':
        names.update(interview_status='InterviewStatusCode', qx_type='QuestionnaireType')
    stem = 'e' if wave == '2004-05' else 'hh_e'
    names.update({stem + n: 'MW_' + stem + n for n in numbers.split()})
    return names


def _same(left, right):
    return bool((left.eq(right) | (left.isna() & right.isna())).fillna(False).all())


def _original(country, wave, module):
    reader = country[wave].sources
    components = []
    for pattern, household, line, prefix in _FILES[wave]:
        panel = household != 'case_id'
        file = pattern.format(s=module, S=module.upper())
        line = line.format(s=module)
        names = _fields(wave, module, panel)
        columns = [household, line, *names]
        if wave == '2024-25' and module == 'e':
            columns.extend(f'hh_e06_8__{n}' for n in range(6, 14))
        raw = reader.read(f'Data/{file}.dta', columns=columns)
        raw['i'] = prefix + raw[household].map(format_id)
        raw['pid'] = raw[line].map(format_id)
        raw['t'] = wave
        if wave == '2024-25' and module == 'e':
            # The additional position flags carry the same two rankings.
            for code in range(6, 14):
                rank = raw.hh_e06_8a.eq(code).astype(int) + 2 * raw.hh_e06_8b.eq(code)
                assert _same(rank.where(raw.hh_e06_8a.notna()), raw[f'hh_e06_8__{code}'])
        frame = raw.set_index(['t', 'i', 'pid'])[list(names)].rename(columns=names)
        assert frame.index.is_unique
        for col in {'MW_e02', 'MW_hh_e02'}.intersection(frame):
            frame[col] = frame[col].replace('', pd.NA)
        if wave == '2024-25' and panel:
            cover = reader.read('Data/Panel/hh_mod_a_filt_24.dta')
            fresh = cover.loc[cover.y4_hhid.map(format_id).isna()]
            ids = fresh.set_index(fresh.y5_hhid.map(format_id)).case_id.map(format_id)
            assert len(ids) == 815 and ids.index.is_unique and ids.is_unique
            shared = frame.index.get_level_values('i').isin(ids.index)
            copy = frame.loc[shared].reset_index()
            copy['i'] = 'cs-24-' + copy.i.map(ids)
            copy = copy.set_index(frame.index.names)
            match = components[0].reindex(copy.index)
            assert len(copy) == 3575 and copy.index.isin(components[0].index).all()
            for col in components[0].columns:
                assert _same(copy[col], match[col]), col
            frame = frame.loc[~shared]
            assert len(frame) == 8475
        components.append(frame)
    return id_walk(pd.concat(components), country.updated_ids, state='raw')


@pytest.fixture(scope='module')
def tables():
    country = ll.Country('Malawi')
    first = country.employment_screens(waves=['2019-20'])
    return country, country.employment_screens(), first


@pytest.mark.parametrize('wave', _COUNTS)
def test_every_member_and_answer(tables, wave):
    country, all_waves, _ = tables
    held = all_waves.xs(wave, level='t', drop_level=False).droplevel('v')
    actual = held.reorder_levels(['t', 'i', 'pid'])
    assert actual.index.is_unique
    b = _original(country, wave, 'b')
    e = _original(country, wave, 'e')
    assert actual.index.symmetric_difference(b.index.union(e.index)).empty
    for part, flag in ((b, 'OnRoster'), (e, 'SectionPresent')):
        assert part.index.is_unique
        assert actual[flag].notna().all()
        assert actual[flag].eq(actual.index.isin(part.index)).all()
        # Test blanks on unlinked rows too. Never infer one file from the other.
        expected = part.reindex(actual.index)
        for col in expected:
            assert _same(actual[col], expected[col]), col
    omitted = set(actual) - set(b) - set(e) - {'SampleComponent', 'OnRoster', 'SectionPresent'}
    assert actual[list(omitted)].isna().all().all()
    main = {'2004-05': 'MW_e18', '2010-11': 'MW_hh_e18'}.get(wave, 'MW_hh_e06_4')
    assert (actual.OnRoster.sum(), actual.SectionPresent.sum(), actual[main].eq(1).sum(),
            actual.MW_hh_e32.eq(1).sum()) == _COUNTS[wave]


def test_ihs3_full_release_includes_every_answer(tables):
    country, _, _ = tables
    reader = country['2010-11'].sources
    keys = ['case_id', 'id_code']
    columns = list(_fields('2010-11', 'e', False))
    full, panel = [reader.read(f'Data/{sample}/Household/hh_mod_e.dta').set_index(keys)[columns]
                   for sample in ('Full_Sample', 'Panel')]
    shared = panel.index.isin(full.index)
    assert shared.sum() == 15406
    assert (~shared).sum() == 191
    for field in columns:
        assert _same(full[field].reindex(panel.index[shared]), panel.loc[shared, field]), field
    assert panel.loc[~shared].replace('', pd.NA).isna().all().all()
    roster = [reader.read(f'Data/{sample}/Household/hh_mod_b.dta').set_index(keys)
              for sample in ('Full_Sample', 'Panel')]
    assert len(roster[1]) == 15597
    assert panel.index.symmetric_difference(roster[1].index).empty
    for field in ('hh_b05a', 'visit', 'qx_type'):
        assert _same(roster[0][field].reindex(roster[1].index), roster[1][field]), field


def test_api_and_repeated_subset_reads(tables):
    country, held, first = tables
    assert held.index.names == ['i', 't', 'v', 'pid']
    assert held.index.is_unique and len(held) == 325002
    assert not held.isna().all().any()
    assert is_this_feature_sane(held, 'Malawi', 'employment_screens').ok
    assert held.equals(country.employment_screens())
    assert first.equals(country.employment_screens(waves=['2019-20']))
    # The YAML path preserves the selected waves' columns (#1742).
    for requested in (['2019-20'], ['2004-05', '2013-14', '2024-25']):
        selected = country.employment_screens(waves=requested)
        expected = held.loc[held.index.get_level_values('t').isin(requested)]
        names = {'OnRoster', 'SectionPresent', 'SampleComponent'}
        for wave in requested:
            for _, household, _, _ in _FILES[wave]:
                for module in ('b', 'e'):
                    names.update(_fields(wave, module, household != 'case_id').values())
        assert set(selected) == names
        assert expected[list(set(held) - names)].isna().all().all()
        assert selected.equals(expected[selected.columns])
    pooled = ll.Feature('employment_screens')(['Malawi'])
    assert pooled.index.names == ['country', 't', 'v', 'i', 'pid']
    part = pooled.xs('Malawi').reorder_levels(held.index.names)
    assert part.index.is_unique and part.index.symmetric_difference(held.index).empty
    assert set(part) == set(held)
    part = part.reindex(held.index)
    for field in held:
        assert _same(part[field], held[field]), field


def test_roster_age_and_every_supported_job(tables):
    country, data, _ = tables
    roster = country.household_roster().reorder_levels(data.index.names)
    assert len(roster) == 324998
    assert data[data.OnRoster].index.symmetric_difference(roster.index).empty
    for col, count in [('MW_b05a', 52585), ('MW_hh_b06_3a', 32055)]:
        assert data[col].count() == count
    age = data.MW_b05a.fillna(data.MW_hh_b05a).fillna(data.MW_hh_b06_3a)
    assert _same(age.reindex(roster.index), roster.Age)
    missing = data.loc[~data.SectionPresent]
    assert len(missing) == 201 and missing.OnRoster.all()
    assert missing.Visit.isna().all()
    assert missing.MW_B_visit.value_counts().to_dict() == {1: 6, 2: 185}
    assert missing.groupby(level='t').size().to_dict() == {
        '2004-05': 9, '2010-11': 191, '2013-14': 1}
    unmatched = data.loc[~data.OnRoster]
    assert len(unmatched) == 4 and unmatched.SectionPresent.all()
    assert unmatched.index.get_level_values('t').unique().tolist() == ['2004-05']
    assert unmatched.droplevel('pid').index.isin(roster.droplevel('pid').index).all()
    no = unmatched[['MW_e16', 'MW_e17', 'MW_e18', 'MW_e29']].eq(2)
    assert no.sum().tolist() == [1, 1, 2, 1]
    assert no.any(axis=1).sum() == 3
    assert unmatched.filter(like='MW_e').count().sum() == 5

    jobs = country.labor().droplevel('job').reorder_levels(data.index.names)
    assert len(jobs) == 20180 and jobs.index.nunique() == 19930
    aligned = data.reindex(jobs.index)
    assert aligned.OnRoster.fillna(False).all() and aligned.SectionPresent.fillna(False).all()
    for col in ('SampleComponent', 'Visit', 'QuestionnaireType', 'InterviewStatusCode'):
        assert _same(aligned[col], jobs[col]), col
    no_job = data[data.OnRoster & ~data.index.isin(jobs.index)]
    assert len(no_job) == 305068
    annual = no_job.MW_hh_e06_4.where(
        no_job.index.get_level_values('t') >= '2013-14',
        no_job.MW_hh_e18.fillna(no_job.MW_e18))
    assert annual.eq(2).sum() == 264586
    assert (annual.isna() & no_job.SectionPresent).sum() == 40281


def test_keep_unusual_codes_and_routing_conflicts(tables):
    _, data, _ = tables
    early = data.xs('2010-11', level='t')
    assert early.MW_hh_e02.eq('X').sum() == 9070
    assert early.loc[early.MW_hh_e02.eq('X'), 'MW_hh_e18'].eq(2).all()
    after_no = early.loc[early.MW_hh_e18.eq(2)]
    assert after_no.MW_hh_e32.value_counts().to_dict() == {2: 43079, 1: 12}
    assert after_no.MW_hh_e32.isna().sum() == 9689
    checks = data.xs('2013-14', level='t')
    yes = checks.loc[checks.MW_hh_e06_4.eq(1), 'MW_hh_e18']
    assert yes.value_counts().to_dict() == {1: 1382, 2: 15}
    assert yes.isna().sum() == 2
    assert (checks.MW_hh_e06_5 != checks.MW_hh_e46).sum() == 7
    assert (checks.MW_hh_e06_6 != checks.MW_hh_e55).sum() == 79
    reasons = data.loc[data.MW_hh_e17_6.notna()]
    assert len(reasons) == 572
    assert reasons[['MW_hh_e17_1', 'MW_hh_e17_2']].eq(1).any(axis=1).all()
    assert data.MW_e02.eq('x').sum() == 87
    assert data.MW_e29.eq(0).sum() == 1
    assert data.MW_hh_e03.eq(0).sum() == 2
    assert data.MW_hh_e16.eq(5).sum() == 4
    assert data.MW_hh_e06_8b.eq(0).sum() == 2
    assert data.MW_hh_e07b.max() == 86333
    assert data.MW_hh_e07a_1.count() == 37415
    recent = data.loc[data.index.get_level_values('t') >= '2019-20']
    assert recent.MW_hh_e07a.gt(0).sum() == 37416
    assert recent.loc[recent.MW_hh_e07a_1.notna(), 'MW_hh_e07a'].gt(0).sum() == 37415
    assert data.MW_hh_e15_4.count() == 2570
    assert not (data.MW_hh_e07a_1.notna() & data.MW_hh_e15_4.notna()).any()
    assert data.MW_hh_e10.max() == 7000
    assert data.MW_hh_e06_8a.max() == 13
    assert data.MW_hh_e13_1a.max() == 5
    wage = data.MW_hh_e06_4.where(data.index.get_level_values('t') >= '2013-14',
                                  data.MW_hh_e18)
    assert (wage.eq(2) & data.MW_hh_e11.gt(0)).sum() == 1067
