"""Ages that a source file delivers as text are served as ages, not as missing.

Four rosters label some ages, or the birth month an age is computed from.  The
label arrives as text, and the numeric cast made it missing without a warning:
Niger 2021-22 (every birth month), Niger 2011-12 (95 and over), Cambodia 2019-20
(under one year) and Timor-Leste 2007-08 (under one year; 98 and over).
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root, data_root

MONTHS = ['Janvier', 'Février', 'Mars', 'Avril', 'Mai', 'Juin', 'Juillet', 'Août',
          'Septembre', 'Octobre', 'Novembre', 'Décembre']


@pytest.fixture
def serve(monkeypatch, tmp_path, request):
    """Build one wave's roster from the frames given, in an empty data root."""
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    data_root.cache_clear()
    request.addfinalizer(data_root.cache_clear)

    def run(country, wave, files):
        monkeypatch.setattr(local_tools, 'get_dataframe',
                            lambda path, **_: files[Path(path).name].copy())
        roster = Country(country, preload_panel_ids=False)[wave].grab_data('household_roster')
        roster = roster.reset_index()
        roster['pid'] = roster['pid'].astype(str)
        return pd.to_numeric(roster.set_index('pid')['Age'])
    return run


CASES = {
    ('Niger', '2011-12'): (
        'ecvmaind_p1p2_en.dta', dict(i='hid', pid='ms01q00', sex='ms01q01', age='ms01q06a',
                                     rel='ms01q02', months='ms01q19'),
        {'95 ans & plus': 95, 'nsp': None, 'manquant': None}),
    ('Cambodia', '2019-20'): (
        'hh_sec_2.dta', dict(i='HHID', pid='PID', sex='s02q03', age='s02q05a', rel='s02q06',
                             months='s02q14', marital='s02q09'),
        {'Less than one year of age': 0}),
    ('Timor-Leste', '2007-08'): (
        'indiv.dta', dict(i='hh_id', pid='pid', sex='q01a01', age='q01a05y', rel='q01a02'),
        {'Less than 1 year': 0, '98 years and more': 98}),
}


@pytest.mark.parametrize('country, wave', CASES)
def test_a_labelled_age_is_served_as_its_number(serve, country, wave):
    name, cols, labels = CASES[country, wave]
    given = [*labels, 1.0, 34.0, 94.0, None]
    want = [*labels.values(), 1, 34, 94, None]
    n = len(given)
    source = pd.DataFrame({cols['i']: [1] * n, cols['pid']: range(1, n + 1),
                           cols['age']: pd.Series(given, dtype=object)})
    for role, value in [('sex', 'Male'), ('rel', 'head'), ('months', 1.0), ('marital', None)]:
        if role in cols:
            source[cols[role]] = value
    age = serve(country, wave, {name: source})
    got = [None if pd.isna(age[str(p)]) else age[str(p)] for p in range(1, n + 1)]
    assert got == want


def _niger_2021(months, years, visit='2022-07-10T09:00:00', stated=None):
    n = len(months)
    person = pd.DataFrame({
        'grappe': [1] * n, 'menage': [1] * n, 'membres__id': range(1, n + 1),
        's01q01': 'Masculin', 's01q02': 'Fils, Fille', 's01q12': 'Oui',
        's01q04a': stated if stated is not None else [float('nan')] * n,
        's01q03a': ['5'] * n, 's01q03b': pd.Series(months, dtype=object), 's01q03c': years})
    cover = pd.DataFrame({'grappe': [1], 'menage': [1], 's00q23a': [visit]})
    return {'s01_me_ner2021.dta': person, 's00_me_ner2021.dta': cover}


def test_niger_2021_22_uses_the_birth_month(serve):
    """Seen on 10 July 2022: born by then in 2012 is 10, later in the year is 9."""
    age = serve('Niger', '2021-22', _niger_2021(MONTHS, ['2012'] * 12))
    assert [int(age[str(m)]) for m in range(1, 13)] == [10] * 7 + [9] * 5
    assert age.nunique() == 12


def test_niger_2021_22_babies_born_in_the_second_year_have_an_age(serve):
    age = serve('Niger', '2021-22', _niger_2021(MONTHS[:7], ['2022'] * 7))
    assert age.between(0, 0.999).all()


def test_niger_2021_22_missing_and_unknown_months(serve):
    """No month: the stated age, else the wave's year minus the birth year, as before."""
    age = serve('Niger', '2021-22', _niger_2021(
        [None, 'Ne sait pas', None, 6.0], ['.', '2000', '.', '2012'],
        stated=[41.0, float('nan'), float('nan'), float('nan')]))
    assert age['1'] == 41 and age['2'] == 21 and pd.isna(age['3']) and int(age['4']) == 10


def test_niger_2021_22_an_unreadable_month_is_not_silent():
    hook = Country('Niger', preload_panel_ids=False)['2021-22'].formatting_functions['household_roster']
    frame = pd.DataFrame({'Age': [[None, '5', 'Brumaire', '2012']],
                          'interview_date': [pd.Timestamp('2022-07-10')]})
    with pytest.raises(ValueError):
        hook(frame)


def test_niger_2021_22_an_unreadable_month_stops_the_build(serve):
    with pytest.raises(ValueError):
        serve('Niger', '2021-22', _niger_2021(['Mars', 'Brumaire'], ['2012'] * 2))


def _raw(path, **kwargs):
    return get_dataframe(str(countries_root() / path), convert_categoricals=False, **kwargs)


@pytest.mark.requires_s3
@pytest.mark.parametrize('country, wave, path, column, codes', [
    ('Niger', '2011-12', 'NER_2011_ECVMA_v01_M_Stata8/ecvmaind_p1p2_en.dta', 'ms01q06a', {95: 18}),
    ('Cambodia', '2019-20', 'hh_sec_2.dta', 's02q05a', {0: 109}),
    ('Timor-Leste', '2007-08', 'indiv.dta', 'q01a05y', {0: 736, 98: 1}),
])
def test_every_age_on_file_is_served(country, wave, path, column, codes):
    raw = _raw(f'{country}/{wave}/Data/{path}')[column]
    assert {k: int(raw.eq(k).sum()) for k in codes} == codes
    age = Country(country).household_roster(waves=[wave])['Age']
    assert len(age) == len(raw)
    assert not age.isna().any()
    assert age.astype(float).value_counts().to_dict() == raw.astype(float).value_counts().to_dict()


@pytest.mark.requires_s3
def test_niger_2021_22_agrees_with_the_surveys_own_age():
    """``ehcvm_individu`` carries the producer's age in completed years."""
    own = _raw('Niger/2021-22/Data/ehcvm_individu_ner2021.dta')[['grappe', 'menage', 'numind', 'age']]
    key = lambda f, p: ('E_' + f['grappe'].astype(int).astype(str) + '0'
                        + f['menage'].astype(int).map('{:02d}'.format), f[p].astype(int).astype(str))
    own = own.assign(**dict(zip(['i', 'pid'], key(own, 'numind'))))
    served = Country('Niger', preload_panel_ids=False)['2021-22'].grab_data('household_roster')
    served = served.reset_index()[['i', 'pid', 'Age']].astype({'i': str, 'pid': str})
    both = own.merge(served, on=['i', 'pid'])
    both = both.dropna(subset=['age', 'Age'])
    assert len(both) == 38_749
    gap = both['Age'].astype(float) // 1 - both['age']
    # Without the birth month 14,578 differed.  Of the 594, 580 are one year
    # younger here than the producer has them, and 14 one year older.
    assert gap.value_counts().to_dict() == {0: 38_155, -1: 580, 1: 14}
