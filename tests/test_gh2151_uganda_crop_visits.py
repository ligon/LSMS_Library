"""GH #2151 -- Uganda's crop ``season`` is the VISIT, and its reference season varies.

``season`` 'A' / 'B' in crop_production, plot_inputs and plot_labor is the
first / second visit module (AGSEC3A/4A/5A vs 3B/4B/5B), not a calendar
cropping season.  From 2009-10 to 2013-14 visit A asks about the first
cropping season of the year; in 2005-06 and from 2015-16 on it asks about the
SECOND season of the previous year.  ``uganda.CROP_VISIT_REFERENCE`` records (year, season) per
wave and visit where verified, and ``crop_visit_reference`` refuses the rest.
2009-10, whose labels and DDI disagree on the year, was mapped by ruling on
2026-12-19 (U6) from the fieldwork dates; ``CROP_VISIT_UNVERIFIED`` is empty.
2005-06's two household-by-crop modules (AGSEC7A / 7B, GH #2152) are recorded
from the UNHS agriculture questionnaire's section headings.

Tiers: the mapping itself (always run, pinned literally); on the held files
(credential gated): a first-season visit's harvests end mostly in May-Aug and a
second-season visit's in Oct-Jan, the recorded harvest start year is the
reference year, and 2011-12's crops are planted in that visit's season.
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


def test_the_mapping_is_pinned():
    """Each value rests on evidence recorded in CONTENTS.org; moving one (say
    2018-19 back a year) must be a deliberate edit of this pin too."""
    assert ug.CROP_VISIT_REFERENCE == {
        '2005-06': {'A': (2004, 2), 'B': (2005, 1)},
        '2009-10': {'A': (2009, 1), 'B': (2009, 2)},
        '2010-11': {'A': (2010, 1), 'B': (2010, 2)},
        '2011-12': {'A': (2011, 1), 'B': (2011, 2)},
        '2013-14': {'A': (2013, 1), 'B': (2013, 2)},
        '2015-16': {'A': (2014, 2), 'B': (2015, 1)},
        '2018-19': {'A': (2017, 2), 'B': (2018, 1)},
        '2019-20': {'A': (2018, 2), 'B': (2019, 1)},
    }
    assert ug.CROP_VISIT_UNVERIFIED == {}


@pytest.mark.parametrize('wave', sorted(ug.CROP_VISIT_REFERENCE))
def test_visit_a_precedes_visit_b(wave):
    a, b = (ug.crop_visit_reference(wave, v) for v in 'AB')
    assert a < b and {a[1], b[1]} == {1, 2}


def test_every_crop_wave_is_either_recorded_or_explained():
    crop_waves = set(ug.CROP_COLMAPS) | set(ug.FARM_CROP_COLMAPS)
    assert not set(ug.CROP_COLMAPS) & set(ug.FARM_CROP_COLMAPS)
    assert set(ug.CROP_VISIT_REFERENCE) | set(ug.CROP_VISIT_UNVERIFIED) == crop_waves
    assert not set(ug.CROP_VISIT_REFERENCE) & set(ug.CROP_VISIT_UNVERIFIED)


@pytest.mark.parametrize('wave, visit', [('2004-05', 'A'), ('2005-06', 'C'),
                                         ('2013-14', 'C')])
def test_no_guess(wave, visit):
    with pytest.raises(KeyError):
        ug.crop_visit_reference(wave, visit)


# 2015-16's harvest month is a running index, not a calendar month (GH #1987).
CALENDAR_MONTH_WAVES = ('2010-11', '2011-12', '2013-14', '2018-19', '2019-20')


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


# Planting month and year recorded in AGSEC4A / 4B (2011-12 only; the
# year columns are coded, so they are read through their value labels).
PLANTING = {'2011-12': {'A': ('AGSEC4A', 'Crop_Planted_Month', 'Crop_Planted_Year'),
                        'B': ('AGSEC4B', 'Crop_Planted_Month2', 'Crop_Planted_Year2')}}


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', sorted(PLANTING))
@pytest.mark.parametrize('visit', ['A', 'B'])
def test_held_planting_months_are_the_reference_season(wave, visit):
    """Crops planted in the reference year are planted in that season.

    This is what settles 2011-12, whose AGSEC5B labels say "first season of
    2011": 77% of visit B's 2011 plantings are in Jul-Sep (95% of visit A's in
    Jan-May).
    """
    from lsms_library.local_tools import get_dataframe
    name, mcol, ycol = PLANTING[wave][visit]
    path = str(countries_root() / 'Uganda' / wave / 'Data' / f'{name}.dta')
    month = pd.to_numeric(get_dataframe(path, convert_categoricals=False)[mcol],
                          errors='coerce')
    year = get_dataframe(path)[ycol].astype(str)
    want_year, want_season = ug.crop_visit_reference(wave, visit)
    month = month[(year == str(want_year)) & month.between(1, 12)]
    assert len(month) > 5000
    window = {1: [1, 2, 3, 4, 5], 2: [7, 8, 9]}[want_season]
    assert month.isin(window).mean() > 0.7


def test_2009_10_is_the_2009_seasons():
    """Ruling 2026-12-19 (U6): the fieldwork dates, not the DDI, settle 2009-10."""
    assert ug.crop_visit_reference('2009-10', 'A') == (2009, 1)
    assert ug.crop_visit_reference('2009-10', 'B') == (2009, 2)


def test_an_unverified_wave_still_raises_with_its_reason(monkeypatch):
    """The refusal path survives the empty dict: a wave recorded there raises."""
    monkeypatch.setitem(ug.CROP_VISIT_UNVERIFIED, '2009-10', 'test reason')
    with pytest.raises(KeyError, match='test reason'):
        ug.crop_visit_reference('2009-10', 'A')


@pytest.mark.requires_s3
@needs_data
def test_held_2009_10_fieldwork_precedes_the_ddi_b_season():
    """The evidence behind U6, re-derived on the held files.

    GSEC1's date of full administration (h1bq2b / h1bq2c) puts every visit-1
    household in Sep 2009 - Feb 2010 and every visit-2 household in Mar - Aug
    2010; only ``visit`` 3 ("Interviewed in Oct-Dec 2010 in 1 Visit") is later.
    So the DDI's "second season of 2010" (Jul - Dec 2010) for AGSEC5B had not
    been harvested when nearly all 5B households were interviewed.
    """
    from lsms_library.local_tools import get_dataframe
    base = countries_root() / 'Uganda' / '2009-10' / 'Data'
    g = get_dataframe(str(base / 'GSEC1.dta'), convert_categoricals=False)
    # The release stores these as int16, where year * 100 overflows.
    ym = (pd.to_numeric(g['h1bq2c'], errors='coerce').astype('float64') * 100
          + pd.to_numeric(g['h1bq2b'], errors='coerce').astype('float64'))
    visit = pd.to_numeric(g['visit'], errors='coerce')
    assert ym[visit == 1].between(200909, 201002).all()
    assert ym[visit == 2].between(201003, 201008).all()
    assert ym[visit == 3].between(201010, 201012).all()
    b = get_dataframe(str(base / 'AGSEC5B.dta'), convert_categoricals=False)
    hh = pd.Series(b['HHID'].unique())
    when = hh.map(dict(zip(g['HHID'], ym)))
    assert len(hh) == 2348
    assert int((when <= 201008).sum()) == 2320
    assert int((when > 201008).sum()) == 25
    assert int(when.isna().sum()) == 3
