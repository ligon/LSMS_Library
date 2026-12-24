"""Niger 2021-22 ``people_last7days.working_age`` tests the age ``household_roster`` serves.

It used 2021 minus the birth year, which disagreed with the served age for 552 people
and left babies born in 2022 with no flag, and so no row.
"""
from __future__ import annotations

from pathlib import Path
import runpy
import sys

import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.paths import countries_root

WAVE = countries_root() / 'Niger' / '2021-22' / '_'


@pytest.fixture
def build(monkeypatch):
    """Run the wave script on the frames given; return what it writes."""
    for name in ('mapping', 'niger'):
        monkeypatch.delitem(sys.modules, name, raising=False)
    monkeypatch.setattr(sys, 'path', [str(WAVE), str(WAVE.parents[1] / '_'), *sys.path])

    def run(files):
        written = []
        monkeypatch.setattr(local_tools, 'get_dataframe',
                            lambda path, **_: files[Path(path).name].copy())
        monkeypatch.setattr(local_tools, 'to_parquet', lambda df, *_, **__: written.append(df))
        runpy.run_path(str(WAVE / 'people_last7days.py'))
        table, = written
        return table.reset_index().set_index('pid')
    yield run
    for name in ('mapping', 'niger'):
        sys.modules.pop(name, None)


def _files(people, visit):
    """``people``: (stated age, day, month code, year, farm-work answer)."""
    key = {'grappe': 1.0, 'menage': 1.0}
    lines = [float(n) for n in range(1, len(people) + 1)]
    stated, day, month, year, farm = zip(*people)
    return {
        's00_me_ner2021.dta': pd.DataFrame([{**key, 's00q23a': visit}]),
        's01_me_ner2021.dta': pd.DataFrame({
            **key, 'membres__id': lines, 's01q04a': stated, 's01q03a': day,
            's01q03b': month, 's01q03c': year}),
        's04a_me_ner2021.dta': pd.DataFrame({
            **key, 'membres__id': lines, 's04q06': farm, 's04q07': farm, 's04q08': farm}),
    }


NONE = float('nan')


def test_the_flag_follows_the_age_on_the_day_of_the_visit(build):
    table = build(_files([
        (NONE, '5', 3.0, '2016', 1.0),    # six since March; 2021 - 2016 is five
        (NONE, '5', 9.0, '2016', 2.0),    # six in September
        (6.0, '.', NONE, '.', 2.0),       # stated ages are taken as given
        (5.0, '.', NONE, '.', 2.0),
        (NONE, '.', NONE, '.', 2.0),      # nothing known
    ], '2022-07-10T09:00:00'))
    assert table['working_age'].tolist() == [True, False, True, False, pd.NA]
    assert table['farm_work'].tolist() == [True, False, False, False, False]


def test_a_visit_in_2021_before_the_birthday(build):
    """2021 - 2015 is six, but the child is five until December."""
    table = build(_files([(NONE, '5', 12.0, '2015', 2.0)], '2021-11-20T09:00:00'))
    assert table['working_age'].tolist() == [False]


def test_a_baby_born_in_the_second_year_is_under_age_not_unknown(build):
    table = build(_files([(NONE, '5', 3.0, '2022', NONE)], '2022-07-10T09:00:00'))
    assert table['working_age'].tolist() == [False]
    assert table['farm_work'].isna().all()


@pytest.mark.requires_s3
def test_every_served_flag_agrees_with_the_served_age():
    niger = Country('Niger')
    people = niger.people_last7days(waves=['2021-22']).reset_index()
    roster = niger.household_roster(waves=['2021-22']).reset_index()
    both = roster[['i', 'pid', 'Age']].merge(
        people[['i', 'pid', 'working_age']], on=['i', 'pid'], how='outer', indicator='where')
    # Only the four people with no usable age and no answer have no row.
    assert both.loc[both['where'].ne('both'), 'Age'].isna().all()
    assert both['where'].value_counts().to_dict() == {'both': 38_750, 'left_only': 4, 'right_only': 0}
    both = both[both['where'].eq('both')]
    assert both['working_age'].astype(bool).equals(both['Age'].astype(float).ge(6))
