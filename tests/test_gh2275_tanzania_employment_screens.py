"""Tanzania Section E questions, including people without a supported wage job."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Tanzania._ import tanzania_pay
from lsms_library.local_tools import format_id, id_walk


def test_annual_only_blank_and_absent_sections():
    def section(name, *rows):
        return pd.DataFrame(
            [dict(sdd_hhid='H', **row) for row in rows],
            columns=tanzania_pay.screen_columns('2019-20', name),
        )

    # Person 1 has two forms with different age and employee answers.
    # Person 2 has only E2. Person 3 has no form. Person 4 has a B key,
    # no served roster entry and an entirely blank E1 form.
    result = tanzania_pay.employment_screens(
        '2019-20',
        B=section('B', dict(sdd_indid=1, hh_b02=1), dict(sdd_indid=2, hh_b10=0),
                  dict(sdd_indid=3, hh_b04=0), dict(sdd_indid=4)),
        E1=section('E1', dict(sdd_indid=4), dict(sdd_indid=1, hh_e01_1=2, hh_e03=2)),
        E2=section('E2', dict(sdd_indid=1, hh_e201_1=1, hh_e203=1),
                   dict(sdd_indid=2, hh_e203=2)),
    ).sort_index()
    assert result.OnRoster.tolist() == [True, True, True, False]
    assert result.SectionPresent.tolist() == [True, True, False, True]
    assert result.TZ_hh_e203.iloc[:2].tolist() == [1, 2]
    assert result.TZ_hh_e03.iloc[0] == result.TZ_hh_e01_1.iloc[0] == 2
    assert result.TZ_hh_e201_1.iloc[0] == 1
    assert result.TZ_hh_e03.iloc[1:].isna().all()
    assert result[['TZ_hh_e06a', 'TZ_hh_e12a', 'TZ_he_24']].isna().all().all()
    assert result.filter(like='TZ_').iloc[2:].isna().all().all()


def test_reject_duplicate_unidentified_and_unsupported_people():
    b = pd.DataFrame([dict(round=1, r_hhid='H', UPI=1)])
    e = b.reindex(columns=tanzania_pay.screen_columns('2008-15', 'E'))
    for bad in (pd.concat([e, e]), e.assign(UPI=None), e.assign(UPI=2), e.assign(round=7)):
        with pytest.raises(tanzania_pay.TanzaniaLaborError):
            tanzania_pay.employment_screens('2008-15', B=b, E=bad)


# Independent projection of the three Section E releases. An absent
# question is missing in the pooled country table, even on older forms
# sharing a question number with a different modern name.
_UPD = ['he_' + q for q in (
    '01 02 04 05 06 07 08 09 10 11 12 15 17 18 19 20 21 22 23 24 25 26 '
    '30 31 33 34 36_1 36_2 37 38 39 46 49 61 62 68 71 82 83 91 92 '
    '112 113 115 116 118 119 120 121 126 127 130'
).split()]
_E1 = ['hh_e' + q for q in (
    '01_1 01 03 05 07 09 10 11 12 13 15 16 17 18 19 20 22 25 26 28 33 36 45 49 52 58 59'
).split()]
_E2 = ['hh_e' + q for q in '201_1 201 203 204 205 206'.split()]
_KEY = ['t', 'i', 'pid']


def _raw_answers(tz):
    read = tz['2008-09'].sources.read
    keys = ['round', 'r_hhid', 'UPI']
    e = read('Data/upd4_hh_e.dta', columns=keys + _UPD)
    b = read('Data/upd4_hh_b.dta', columns=keys)
    assert len(b) == len(e) == 83706
    assert e.set_index(keys, verify_integrity=True).index.isin(
        b.set_index(keys, verify_integrity=True).index).all()
    rounds = {1: '2008-09', 2: '2010-11', 3: '2012-13', 4: '2014-15'}
    early = e.assign(t=e['round'].map(rounds), i=e.r_hhid.map(format_id),
                     pid=e.UPI.map(format_id)).set_index(_KEY)[_UPD]
    parts = [early]
    for wave, prefix, hh, person in [
        ('2019-20', 'Data/HH_SEC_', 'sdd_hhid', 'sdd_indid'),
        ('2020-21', 'Data/hh_sec_', 'y5_hhid', 'indidy5'),
    ]:
        # Include the interview key in this independent check. It is
        # unnecessary for the production join and never leaves this test.
        keys = ['interview__key', hh, person]

        def form(name, fields):
            suffix = name.upper() if wave == '2019-20' else name
            df = tz[wave].sources.read(prefix + suffix + '.dta', columns=keys + fields)
            return df.set_index(keys, verify_integrity=True)

        b = form('b', ['hh_b02', 'hh_b04', 'hh_b05', 'hh_b10'])
        e1 = form('e1', _E1 + (['hh_e06a', 'hh_e12a'] if wave == '2020-21' else []))
        e2 = form('e2', _E2)
        assert len(e1) == len(e2) == len(b)
        assert e1.index.isin(b.index).all() and e2.index.isin(b.index).all()
        assert b.isna().all(axis=1).sum() == int(wave == '2019-20')
        both = e1.join(e2, validate='one_to_one').reset_index()
        parts.append(both.assign(t=wave, i=both[hh].map(format_id),
                                 pid=both[person].map(format_id)).set_index(_KEY).drop(columns=keys))
    native = pd.concat(parts, verify_integrity=True).add_prefix('TZ_')
    return id_walk(native, tz.updated_ids, state='raw')


@pytest.mark.requires_s3
def test_complete_person_source_and_job_coverage():
    tz = ll.Country('Tanzania')
    sdd = tz.employment_screens(waves=['2019-20'])
    screens = tz.employment_screens()
    assert screens.index.is_unique and len(screens) == 112885
    assert screens.index.names == ['i', 't', 'v', 'pid']
    assert screens.groupby(level='t', observed=True).size().to_dict() == {
        '2008-09': 16709, '2010-11': 20558, '2012-13': 25412,
        '2014-15': 21027, '2019-20': 5587, '2020-21': 23592,
    }
    assert screens.SectionPresent.eq(True).sum() == len(screens)
    assert screens.OnRoster.notna().all() and screens.OnRoster.sum() == 112884
    extra = screens.loc[~screens.OnRoster]
    assert extra.index.get_level_values('t').item() == '2019-20'
    assert extra.filter(like='TZ_').isna().all().all()
    people = screens.index[screens.OnRoster]
    roster = tz.household_roster().index.reorder_levels(people.names)
    assert roster.is_unique and len(people) == len(roster) and people.isin(roster).all()
    jobs = tz.labor().index.droplevel('job').reorder_levels(people.names)
    assert len(jobs) == 16443 and jobs.isin(people).all()
    no_cluster = people[people.get_level_values('v').isna()]
    assert len(no_cluster) == 392 and (no_cluster.get_level_values('t') == '2014-15').all()
    assert jobs.isin(no_cluster).sum() == 79

    want = _raw_answers(tz)
    got = screens.droplevel('v').reorder_levels(_KEY)
    assert got.index.is_unique and want.index.is_unique
    assert len(got) == len(want) and got.index.isin(want.index).all()
    assert set(got) == set(want) | {'OnRoster', 'SectionPresent'}
    want = want.reindex(got.index)
    for name in want:
        assert pd.api.types.is_integer_dtype(got[name]), name
        same = got[name].astype('Int64').equals(want[name].astype('Int64'))
        assert same, name
    assert got.TZ_he_04.eq(9).sum() == 4
    assert (got.TZ_hh_e03.eq(2) & got.TZ_hh_e203.eq(1)).sum() == 2219
    assert (got.TZ_hh_e03.eq(1) & got.TZ_hh_e203.eq(2)).sum() == 233

    same = tz.employment_screens().equals(screens)
    assert same
    same = tz.employment_screens(waves=['2019-20']).sort_index().equals(sdd.sort_index())
    assert same
    selected = ['2014-15', '2019-20']
    subset = tz.employment_screens(waves=selected)
    expected = screens.loc[screens.index.get_level_values('t').isin(selected)]
    same = subset.sort_index().equals(expected.sort_index())
    assert same
    pooled = ll.Feature('employment_screens')(['Tanzania'])
    assert pooled.index.names == ['country', 't', 'v', 'i', 'pid']
    served = pooled.xs('Tanzania', level='country').reorder_levels(screens.index.names)
    assert set(served) == set(screens)
    same = served[screens.columns].sort_index().equals(screens.sort_index())
    assert same
