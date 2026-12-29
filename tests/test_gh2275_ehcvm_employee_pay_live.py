"""Reconstruct each annual job from section 4 and check both public readers."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe, id_walk
from lsms_library.paths import countries_root


# Main and second jobs, positive employee pay, positive with a period, zeros,
# coded nonresponses, and entries in conflict with employee status.
ROUNDS = {
    'Mali': ('mli', [(14694, 2224, 1939, 1939, 121, 0, 0),
                     (14605, 2058, 1731, 1731, 509, 1485, 0)]),
    'Niger': ('ner', [(15441, 5307, 1890, 1890, 1, 130, 0),
                      (18832, 7351, 2309, 2308, 304, 191, 3)]),
    'Burkina_Faso': ('bfa', [(23856, 6010, 2899, 2899, 108, 130, 0),
                             (23315, 6252, 3937, 3937, 41, 1272, 1)]),
}


def _native(country, wave, iso, arm):
    root = countries_root() / country / wave / 'Data' / arm
    first = wave == '2018-19'
    person = 's01q00a' if first else ('pid' if iso == 'bfa' else 'membres__id')
    key = ['grappe', 'menage', person]

    def read(section, cols):
        file = root / f's04{section}_me_{iso}{wave[:4]}.dta'
        raw = get_dataframe(file, columns=key + cols, missing_codes=False,
                            convert_categoricals=False)
        unique = not raw.duplicated(key).any()
        assert unique
        return raw.set_index(key)

    main = read('' if first else 'b', [
        'vague', 's04q37', 's04q39', 's04q43', 's04q43_unite', 's04q50'])
    other = read('' if first else 'c', ['vague', 's04q57', 's04q58', 's04q58_unite'])
    other = other.join(main[['vague', 's04q50']], how='outer', rsuffix='_main')
    other['vague'] = other.vague.fillna(other.vague_main)

    def ids(series):
        return series.map(format_id).astype('string')

    for slot, source, status, pay, extra in (
            ('main_12m', main, 's04q39', 's04q43', main.s04q37.notna()),
            ('secondary_12m', other, 's04q57', 's04q58', other.s04q50.eq(1))):
        rows = source.loc[extra | source[status].notna() | source[pay].notna()].reset_index()
        v, hh, pid = ids(rows.grappe), ids(rows.menage), ids(rows[person])
        # Both Burkina Faso samples use three digits in 2021. The baseline
        # has a literal separator, including for household numbers over 99.
        i = v + '0' + hh.str.zfill(2)
        if iso == 'bfa' and first:
            pid = i + '0' + pid.str.zfill(2)
        elif iso == 'bfa':
            i = ('CS_' if arm == 'Cross_Section' else '') + v + hh.str.zfill(3)
        elif iso == 'ner':
            i = 'E_' + i
        elif not first:
            i = 'EHCVM21_' + i
        eligible = rows[status].between(1, 6) & rows[pay].ne(9999)
        yield pd.DataFrame({
            't': wave, 'v': v, 'i': i, 'pid': pid, 'job': slot,
            'vague': rows.vague, 'EmploymentStatusCode': rows[status],
            'Earnings': rows[pay].where(eligible), 'EarningsUnitCode': rows[pay + '_unite'],
            'JobScreen': (rows.s04q50.map({1: 'Yes', 2: 'No'})
                          if slot == 'secondary_12m' else pd.NA),
            'coded': rows[pay].eq(9999),
        })


def _check(frame, expected, columns):
    # Limit any diagnostic output to the name of the failed column.
    same_keys = frame.index.is_unique and expected.index.is_unique and (
        len(frame) == len(expected) and frame.index.isin(expected.index).all())
    assert same_keys
    expected = expected.reindex(frame.index)
    for name in columns:
        left, right = frame[name], expected[name]
        same = (left.eq(right).fillna(False) | (left.isna() & right.isna())).all()
        assert same, name


@pytest.mark.requires_s3
def test_jobs_and_pay_match_both_sections_and_the_roster(monkeypatch):
    pooled = ll.Feature('labor')(list(ROUNDS))
    assert len(pooled) == 139945 and pooled.index.is_unique
    for name, (iso, counts) in ROUNDS.items():
        country = ll.Country(name)
        jobs = country.labor()
        feature = pooled.xs(name, level='country').reorder_levels(jobs.index.names)
        _check(jobs, feature, jobs.columns)
        waves = ['2018-19', '2021-22']
        roster = country.household_roster(waves=waves)
        person = ['t', 'v', 'i', 'pid']
        members = pd.MultiIndex.from_frame(roster.index.to_frame(index=False)[person])
        linked = jobs.index.droplevel('job').reorder_levels(person).isin(members)
        assert linked.all()
        for wave, totals in zip(waves, counts):
            arms = ['Panel', 'Cross_Section'] if iso == 'bfa' and wave == '2021-22' else ['']
            raw = pd.concat([part for arm in arms for part in _native(name, wave, iso, arm)])
            want = id_walk(raw.set_index(list(jobs.index.names)), country.updated_ids, state='raw')
            got = jobs.loc[jobs.index.get_level_values('t') == wave]
            _check(got, want, want.columns.drop('coded'))
            coded = want.coded.reindex(got.index)
            assert got.EarningsResponse[coded].eq('no-answer').all()
            assert got.Currency.eq('XOF').all()
            slot = got.index.get_level_values('job')
            positive = got.Earnings.gt(0)
            assert ((slot == 'main_12m').sum(), (slot == 'secondary_12m').sum(),
                    positive.sum(), (positive & got.EarningsUnit.notna()).sum(),
                    got.Earnings.eq(0).sum(), coded.sum(),
                    got.EarningsResponse.eq('status-conflict').sum()) == totals

        # A cached job must follow the current household sample. Change
        # only the cluster lookup and check every job and every answer.
        sample = country.sample()[['v']].assign(v='revised')
        with monkeypatch.context() as patch:
            patch.setattr(country, 'sample', lambda: sample)
            again = country.labor()
        assert (again.index.get_level_values('v') == 'revised').all()
        _check(again.droplevel('v'), jobs.droplevel('v'), jobs.columns)
