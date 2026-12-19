"""GH #1917 (ruling A2): the shock's calendar year and month, Malawi and Tanzania.

Malawi IHS5 and IHS6 record when a shock last happened (``hh_u01_2a`` month,
``hh_u01_2b`` year); Tanzania's UPD records when it occurred (``hr_05_1`` year,
``hr_05_2`` month; recorded in rounds 1-3).  Both are served as recorded, as
``Year`` and ``Month`` (Int64): a month label or 1-12, a four-digit year no
later than the wave's last calendar year.  Don't-know is NA; any other value is
NA and counted in a ``ShockDateWarning``; an unrecognised label raises.  Never
rolled, never imputed.
"""
import warnings

import pandas as pd
import pytest

import lsms_library._formatting_leaf as _leaf
from lsms_library import Country
from lsms_library.paths import countries_root
from tests.test_gh1834_unranked_shocks import (  # noqa: F401  (fixtures)
    _labels, _mw_module, _public, _short, _tz_section_r, malawi_wave, run_tz)

RULES = {c: countries_root() / c / '_' / f'{c.lower()}_shocks.py' for c in ('Malawi', 'Tanzania')}


def _rule(country):
    return (_leaf.load_callable(RULES[country], 'experienced_shocks'),
            _leaf.load_callable(RULES[country], 'ShockDateWarning'))


def _frame(t, years, months):
    n = len(years)
    index = pd.MultiIndex.from_arrays(
        [[t] * n, [f'h{k}' for k in range(n)], ['Drought'] * n], names=['t', 'i', 'Shock'])
    return pd.DataFrame({'Experienced': ['YES'] * n, 'Rank': [None] * n,
                         'Year': years, 'Month': months}, index=index)


def _values(series):
    return [None if pd.isna(v) else v for v in series.astype(object)]


@pytest.mark.parametrize('country', list(RULES))
def test_dates_are_served_as_recorded(country):
    rule, warning = _rule(country)
    years = [2019.0, 9999.0, 1905.0, None, 2016.0, 2020.0, '2018']
    months = ['JANUARY', "DON'T KNOW", 12.0, 'March', None, 7, ' ']
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always', warning)
        out = rule(_frame('2019-20', years, months))
    # GH #1957: IHS5 U01 (p. 74) asks about three years. Tanzania's
    # 2019-20 form supplies no event-date question or corresponding window.
    messages = [str(w.message) for w in caught if issubclass(w.category, warning)]
    if country == 'Malawi':
        assert len(messages) == 1
        assert '1 recorded year(s) precede' in messages[0] and '2016' in messages[0]
    else:
        assert not messages
    assert out['Year'].dtype == 'Int64' and out['Month'].dtype == 'Int64'
    # 9999 and "don't know" are NA; an old year is implausible, not impossible.
    assert _values(out['Year']) == [2019, None, 1905, None, 2016, 2020, 2018]
    assert _values(out['Month']) == [1, None, 12, 3, None, 7, None]
    assert len(out) == len(years)


@pytest.mark.parametrize('country', list(RULES))
def test_an_impossible_date_is_na_and_counted(country):
    rule, warning = _rule(country)
    with pytest.warns(warning) as record:
        out = rule(_frame('2010-11', [2090.0, 2011.0, 2010.5], ['JUNE', 13.0, 0]))
    messages = [str(w.message) for w in record if issubclass(w.category, warning)]
    assert any('2 recorded year(s) cannot be one' in m for m in messages)
    assert any('2 recorded month(s) cannot be one' in m for m in messages)
    assert _values(out['Year']) == [None, 2011, None]
    assert _values(out['Month']) == [6, None, None]


@pytest.mark.parametrize('country', list(RULES))
def test_an_unknown_date_label_raises(country):
    rule, _ = _rule(country)
    with pytest.raises(ValueError, match='unrecognised month'):
        rule(_frame('2019-20', [2019.0], ['SMARCH']))
    with pytest.raises(ValueError, match='unrecognised year'):
        rule(_frame('2019-20', ['last year'], [None]))


@pytest.mark.parametrize('country', list(RULES))
def test_no_date_columns_no_date(country):
    rule, _ = _rule(country)
    out = rule(_frame('2016-17', [None], [None]).drop(columns=['Year', 'Month']))
    assert not {'Year', 'Month'} & set(out.columns)


def test_malawi_2019_dates_through_the_wave(malawi_wave):
    raw = _mw_module('2019-20')
    drought = raw['hh_u0a'].eq('Drought') & raw['case_id'].eq('a')
    for col in ('hh_u01_2a', 'hh_u01_2b'):
        raw[col] = raw[col].astype(object)
    raw.loc[drought, 'hh_u01_2a'] = 'FEBRUARY'
    raw.loc[drought, 'hh_u01_2b'] = 2019.0
    built = malawi_wave('2019-20', raw)
    assert not [c for c in built.columns if c.startswith('_followup_')]
    public = _public('Malawi', built)
    assert public['Year'].dtype == 'Int64' and public['Month'].dtype == 'Int64'
    row = public[[(_short(i), s) == ('a', 'Drought') for _, i, s in public.index]].iloc[0]
    assert row['Year'] == 2019 and row['Month'] == 2
    assert public['Year'].notna().sum() == 1 and public['Month'].notna().sum() == 1


def test_tanzania_upd_dates_through_the_script(run_tz):
    raw = _tz_section_r('2008-15', *_labels('2008-15'))
    raw['round'] = 3
    for col in ('hr_05_1', 'hr_05_2'):
        raw[col] = raw[col].astype(object)
    h1 = raw['r_hhid'].eq('h1')
    raw.loc[h1 & raw['hr_00'].eq('Drought'), ['hr_05_1', 'hr_05_2']] = [2011.0, 'MAY']
    raw.loc[h1 & raw['hr_00'].eq('Theft'), ['hr_05_1', 'hr_05_2']] = [9999.0, "DON'T KNOW"]
    built = run_tz('2008-15', raw)
    assert built['Year'].dtype == 'Int64' and built['Month'].dtype == 'Int64'
    assert _values(built.loc[('2012-13', 'h1', 'Drought'), ['Year', 'Month']]) == [2011, 5]
    assert _values(built.loc[('2012-13', 'h1', 'Theft'), ['Year', 'Month']]) == [None, None]
    public = _public('Tanzania', built)
    assert public.loc[('2012-13', 'h1', 'Drought'), 'Year'] == 2011


def test_year_and_month_are_declared_optional():
    for country in RULES:
        scheme = Country(country, preload_panel_ids=False).resources['Data Scheme']['shocks']
        for column in ('Year', 'Month'):
            assert scheme[column] == {'type': 'int', 'optional': True}


# Measured 2026-12-11 (cold, private root), keyed against the raw exports with
# 0 mismatches: the served counts per dated wave, and the range each spans.
# Tanzania's 685 "DON'T KNOW" months, its one 9999 year (2012-13) and its one
# impossible year (2090, 2010-11) are among the NA.
SERVED_DATES = [
    # country, wave, rows, with Year, with Month, (min Year, max Year)
    ('Malawi', '2019-20', 44757, 39213, 39213, (2016, 2020)),
    ('Malawi', '2024-25', 100328, 96072, 96119, (2019, 2025)),
    ('Tanzania', '2008-09', 10241, 7388, 7379, (1904, 2009)),
    ('Tanzania', '2010-11', 10216, 7454, 7199, (1990, 2011)),
    ('Tanzania', '2012-13', 10741, 8244, 7823, (2000, 2013)),
]


@pytest.mark.requires_s3
@pytest.mark.parametrize('country, wave, rows, years, months, span', SERVED_DATES)
def test_served_shock_dates_on_the_release(country, wave, rows, years, months, span):
    out = Country(country).shocks(waves=[wave])
    assert len(out) == rows
    assert out['Year'].dtype == 'Int64' and out['Month'].dtype == 'Int64'
    assert (int(out['Year'].notna().sum()), int(out['Month'].notna().sum())) == (years, months)
    assert (int(out['Year'].min()), int(out['Year'].max())) == span
    assert out['Month'].dropna().between(1, 12).all()
