"""GH #2151 -- Uganda's crop ``season`` is the VISIT, and its reference season varies.

``season`` 'A' / 'B' in crop_production, plot_inputs and plot_labor is the
first / second visit module (AGSEC3A/4A/5A vs 3B/4B/5B), not a calendar
cropping season.  In 2010-11 and 2013-14 visit A asks about the first cropping
season of the year; from 2015-16 on it asks about the SECOND season of the
previous year.  ``uganda.CROP_VISIT_REFERENCE`` records (year, season) per
wave and visit where verified, and ``crop_visit_reference`` refuses the rest.

Tiers: the mapping itself (always run); harvest-end months on the held
AGSEC5A / 5B (credential gated): a first-season visit's harvests end mostly in
May-Aug, a second-season visit's in Oct-Jan.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pandas as pd
import pytest

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2151', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC5A/5B')


def test_2013_14_and_2015_16_visit_a_are_different_seasons():
    """The reversal this mapping exists to stop."""
    assert ug.crop_visit_reference('2013-14', 'A') == (2013, 1)
    assert ug.crop_visit_reference('2013-14', 'B') == (2013, 2)
    assert ug.crop_visit_reference('2015-16', 'A') == (2014, 2)
    assert ug.crop_visit_reference('2015-16', 'B') == (2015, 1)


@pytest.mark.parametrize('wave', sorted(ug.CROP_VISIT_REFERENCE))
def test_visit_a_precedes_visit_b(wave):
    a, b = (ug.crop_visit_reference(wave, v) for v in 'AB')
    assert a < b and {a[1], b[1]} == {1, 2}


def test_every_crop_wave_is_either_recorded_or_explained():
    assert set(ug.CROP_VISIT_REFERENCE) | set(ug.CROP_VISIT_UNVERIFIED) == set(ug.CROP_COLMAPS)
    assert not set(ug.CROP_VISIT_REFERENCE) & set(ug.CROP_VISIT_UNVERIFIED)


@pytest.mark.parametrize('wave, visit', [('2009-10', 'A'), ('2011-12', 'B'),
                                         ('2005-06', 'A'), ('2013-14', 'C')])
def test_no_guess(wave, visit):
    with pytest.raises(KeyError):
        ug.crop_visit_reference(wave, visit)


# 2015-16's harvest month is a running index, not a calendar month (GH #1987).
CALENDAR_MONTH_WAVES = ('2010-11', '2013-14', '2018-19', '2019-20')


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', CALENDAR_MONTH_WAVES)
@pytest.mark.parametrize('visit', ['A', 'B'])
def test_held_harvest_end_months_agree(wave, visit):
    from lsms_library.local_tools import get_dataframe
    base = countries_root() / 'Uganda' / wave / 'Data'
    path = (base / 'Agric' / f'agsec5{visit.lower()}.dta' if wave == '2019-20'
            else base / f'AGSEC5{visit}.dta')
    col = ug.CROP_COLMAPS[wave][visit]['conditions'][0]['month']
    month = pd.to_numeric(get_dataframe(str(path), convert_categoricals=False)[col],
                          errors='coerce')
    month = month[month.between(1, 12)]
    assert len(month) > 1000
    window = {1: [5, 6, 7, 8], 2: [10, 11, 12, 1]}[ug.crop_visit_reference(wave, visit)[1]]
    assert month.isin(window).mean() > 0.5


# Harvest START year recorded in AGSEC5A / 5B, where the release carries one.
HARVEST_START_YEAR = {
    '2013-14': {'A': ('AGSEC5A', 'a5aq6e_1'), 'B': ('AGSEC5B', 'a5bq6e_1')},
    '2015-16': {'A': ('AGSEC5A', 'a5aq6e_1'), 'B': ('AGSEC5B', 'a5bq6e_1')},
    '2018-19': {'A': ('AGSEC5A', 's5aq06e_1_1'), 'B': ('AGSEC5B', 's5bq06e_1_1')},
    '2019-20': {'A': ('Agric/agsec5a', 's5aq06e_1_1'), 'B': ('Agric/agsec5b', 's5bq06e_1_1')},
}


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', sorted(HARVEST_START_YEAR))
@pytest.mark.parametrize('visit', ['A', 'B'])
def test_held_harvest_start_year_is_the_reference_year(wave, visit):
    """The modal recorded harvest-start year is the mapped reference year.

    This is what settles 2018-19, whose AGSEC3A labels name 2016 while AGSEC5A
    names 2017: the harvests themselves start in 2017.
    """
    from lsms_library.local_tools import get_dataframe
    name, col = HARVEST_START_YEAR[wave][visit]
    path = countries_root() / 'Uganda' / wave / 'Data' / f'{name}.dta'
    year = pd.to_numeric(get_dataframe(str(path), convert_categoricals=False)[col],
                         errors='coerce')
    year = year[year.between(1990, 2030)]
    want = ug.crop_visit_reference(wave, visit)[0]
    assert len(year) > 1000
    assert (year == want).mean() > 0.8
