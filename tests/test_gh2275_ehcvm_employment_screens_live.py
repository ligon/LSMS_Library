"""Reconstruct each member interview from the original EHCVM files."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.diagnostics import is_this_feature_sane
from lsms_library.local_tools import format_id, id_walk


KEY = ['t', 'v', 'i', 'pid']
WAVES = ['2018-19', '2021-22']
# Native member counts in fieldwork phases 1 and 2 of each sample.
SAMPLES = {
    'Burkina_Faso': ('bfa', [(22555, 23057), (13367, 13156), (24108, 22982)]),
    'Mali': ('mli', [(20951, 25063), (20951, 22521)]),
    'Niger': ('ner', [(17844, 17562), (22413, 21667)]),
}


def _native(country, iso, wave, arm, totals):
    first = wave == WAVES[0]
    member = 's01q00a' if first else ('pid' if iso == 'bfa' else 'membres__id')
    keys = ['vague', 'grappe', 'menage', member]
    files = country[wave].sources

    def read(section, columns):
        name = f'Data/{arm}{section}_me_{iso}{wave[:4]}.dta'
        return files.read(name, columns=keys + columns)

    source = read('s01', [] if first else ['s01q00aa'])
    complete = source[keys].notna().all().all() and not source.duplicated(keys).any()
    assert complete
    assert tuple(source.vague.value_counts().sort_index()) == totals
    people = source.set_index(keys)
    activity = '06 07 08 09 11 12 13 14 15 17 18 19 20 23 27 28a 28b'
    sections = ({'s04': activity + ' 50'} if first else {
        's04a': activity + ' 10 18a 23a', 's04b': '50 50a 50b', 's04c': ''})
    present = {}
    for section, questions in sections.items():
        answers = ['s04q' + q for q in questions.split()]
        work = read(section, answers).set_index(keys)
        linked = work.index.isin(people.index)
        if iso == 'ner' and not first and section == 's04a':
            outside = work.loc[~linked]
            assert len(outside) == 539
            assert outside.index.get_level_values(member).isna().sum() == 299
            assert outside.isna().all().all()
        else:
            assert linked.all()
        present[section] = people.index.isin(work.index)
        people = people.join(work.loc[linked], how='left', validate='one_to_one')

    result = people.add_prefix('EHCVM_').reset_index()
    result['SectionPresent'] = pd.DataFrame(present).any(axis=1)
    for letter in 'abc':
        result[f'Section4{letter.upper()}Present'] = present.get('s04' + letter, pd.NA)
    # Construct the same household and member keys independently of the
    # employment_screens YAML and formatting functions, then walk once.
    v, hh, pid = [result.pop(k).map(format_id).astype('string') for k in keys[1:]]
    i = v + '0' + hh.str.zfill(2)
    if iso == 'bfa' and first:
        pid = i + '0' + pid.str.zfill(2)
    elif iso == 'bfa':
        i = ('CS_' if arm == 'Cross_Section/' else '') + v + hh.str.zfill(3)
    elif iso == 'ner':
        i = 'E_' + i
    elif not first:
        i = 'EHCVM21_' + i
    return result.assign(t=wave, v=v, i=i, pid=pid).set_index(KEY)


def _compare(got, expected):
    same = (got.index.is_unique and expected.index.is_unique
            and len(got) == len(expected) and got.index.isin(expected.index).all())
    assert same
    assert set(got) == set(expected)
    expected = expected.reindex(got.index)
    for name in got:
        left, right = got[name], expected[name]
        # Combined-file waves contribute plain pd.NA to the independent
        # section flags. Compare the mask before the actual responses.
        present = left.notna()
        same = present.equals(right.notna()) and left[present].eq(right[present]).all()
        assert same, name


@pytest.mark.requires_s3
@pytest.mark.parametrize('name', SAMPLES)
def test_screens_match_sources_roster_and_jobs(name, monkeypatch):
    iso, totals = SAMPLES[name]
    country = ll.Country(name)
    early = country.employment_screens(waves=WAVES[:1])
    table = country.employment_screens().reorder_levels(KEY)
    assert is_this_feature_sane(table, name, 'employment_screens', stage='finalized').ok
    assert table.filter(regex='^EHCVM_').dtypes.astype(str).eq('Int64').all()
    samples = [(WAVES[0], ''), (WAVES[1], '')]
    if iso == 'bfa':
        samples[1:] = [(WAVES[1], 'Panel/'), (WAVES[1], 'Cross_Section/')]
    raw = pd.concat([_native(country, iso, wave, arm, count)
                     for (wave, arm), count in zip(samples, totals, strict=True)])
    want = id_walk(raw, country.updated_ids, state='raw')
    roster = country.household_roster(waves=WAVES).reorder_levels(KEY)
    want['OnRoster'] = want.index.isin(roster.index)
    assert want.OnRoster.sum() == len(roster)
    _compare(table, want)
    feature = ll.Feature('employment_screens')([name]).xs(name, level='country')
    _compare(feature.reorder_levels(KEY), table)
    _compare(early.reorder_levels(KEY), table.xs(WAVES[0], level='t', drop_level=False))
    for wave in WAVES:
        subset = country.employment_screens(waves=[wave])
        _compare(subset.reorder_levels(KEY), table.xs(wave, level='t', drop_level=False))

    jobs = country.labor()
    keys = jobs.index.droplevel('job').reorder_levels(KEY)
    matched = table.reindex(keys)
    assert matched.OnRoster.fillna(False).all()
    assert matched.SectionPresent.fillna(False).all()
    assert matched.vague.tolist() == jobs.vague.tolist()
    second = jobs.index.get_level_values('job') == 'secondary_12m'
    secondary = matched.loc[second]
    assert secondary.EHCVM_s04q50.eq(1).sum() == table.EHCVM_s04q50.eq(1).sum()
    assert secondary.EHCVM_s04q50.eq(2).sum() == 0
    assert secondary.EHCVM_s04q50.isna().sum() == (2 if iso == 'mli' else 0)
    recent = table.xs(WAVES[1], level='t')
    if iso == 'mli':
        assert (~recent.SectionPresent).sum() == 6335
        assert recent.Section4CPresent.sum() == 2061
        only = secondary[secondary.EHCVM_s04q50.isna()]
        assert only.Section4CPresent.all() and not only.Section4BPresent.any()
        assert only.EHCVM_s04q27.eq(2).sum() == 2
        yes = recent[['EHCVM_s04q0' + q for q in '6789']].eq(1).any(axis=1)
        assert (yes & recent.EHCVM_s04q10.eq(0)).sum() == 1
    if iso == 'ner':
        extra = recent[~recent.OnRoster]
        assert len(extra) == extra.EHCVM_s01q00aa.eq(2).sum() == 5326
        assert extra.filter(regex='^Section4').all().all()
        assert extra.filter(regex='^EHCVM_s04').isna().all().all()
        assert (recent.OnRoster & recent.EHCVM_s01q00aa.eq(2)).sum() == 1
        first = table.xs(WAVES[0], level='t')
        assert first.EHCVM_s04q28b.eq(6).sum() == 612
    if iso == 'bfa':
        assert (recent.OnRoster & recent.EHCVM_s01q00aa.eq(2)).sum() == 4161
        assert matched.EHCVM_s04q27.eq(2).sum() == 1

    # Reuse the cached screens with a different sample lookup. The cluster
    # must follow that lookup even though the source files have not changed.
    revised = country.sample()[['v']].assign(v='revised')
    monkeypatch.setattr(country, 'sample', lambda: revised)
    again = country.employment_screens(waves=WAVES[:1]).reorder_levels(KEY)
    assert (again.index.get_level_values('v') == 'revised').all()
    _compare(again.droplevel('v'), early.droplevel('v').reorder_levels(['t', 'i', 'pid']))
