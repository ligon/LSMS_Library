"""Nigeria's nominal-year roster route must not parse unused DOB parts."""
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pandas.testing as pdt
import pytest


helper = (Path(__file__).resolve().parents[1] / 'lsms_library' / 'countries'
          / 'Nigeria' / '_' / '_age_helpers.py')
spec = importlib.util.spec_from_file_location('_nigeria_nominal_age_test', helper)
producer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(producer)


def roster(rows):
    frame = pd.DataFrame(rows, columns=['Age', 'Day', 'Month', 'Year'])
    frame['Sex'] = ['Male'] * len(frame)
    frame['Relationship'] = ['Head'] * len(frame)
    frame.index = pd.MultiIndex.from_tuples(
        [(101, '2012Q3' if n % 2 else '2013Q1', 5, n + 1)
         for n in range(len(frame))],
        names=['i', 't', 'v', 'pid'],
    )
    return frame


def apply(frame):
    return producer.apply_age_handler(
        frame, day_col='Day', month_col='Month', year_col='Year',
        interview_year=2012,
    )


@pytest.mark.parametrize('bad', ['Inf', '-Inf', np.inf, -np.inf, '1e999'])
def test_unused_birth_parts_do_not_abort_or_change_age(bad):
    control = roster([(22, 4, 'May', 1981), (np.nan, 30, '2. February', 1990)])
    exposed = control.astype({'Day': object, 'Month': object})
    exposed.iloc[0, exposed.columns.get_loc('Day')] = bad
    exposed.iloc[1, exposed.columns.get_loc('Month')] = bad
    expected = control.drop(columns=['Day', 'Month', 'Year'])
    expected['Age'] = [22, 22]
    pdt.assert_frame_equal(apply(exposed), expected, check_exact=True)
    assert {'Day', 'Month', 'Year'} <= set(exposed.columns)


def test_only_nonfinite_age_or_year_acts_as_unusable():
    frame = roster([
        (22, 4, 'May', 'Inf'),
        ('Inf', 1, 1, 1996),
        (None, 1, 1, -np.inf),
        (None, 2, 2, '1990.75'),
        ('29.75', 2, 2, 1980),
        (None, 2, 2, 9999),
        (None, 2, 2, 2013),
        (None, 2, 2, 1899),
        (0, 2, 2, None),
        (120, 2, 2, None),
        (121, 2, 2, 1900),
    ])
    expected = frame.drop(columns=['Day', 'Month', 'Year'])
    expected['Age'] = [22., 16., np.nan, 22., 29., np.nan, np.nan, np.nan,
                       0., 120., 112.]
    pdt.assert_frame_equal(apply(frame), expected, check_exact=True)


def test_year_only_signature_keeps_legacy_columns_and_empty_behavior():
    frame = roster([(np.nan, 18, 'March', 2012)]).drop(columns=['Day', 'Month'])
    got = producer.apply_age_handler(frame, year_col='Year', interview_year=2012)
    expected = frame.drop(columns=['Year'])
    expected['Age'] = [0]
    pdt.assert_frame_equal(got, expected, check_exact=True)
    empty = producer.apply_age_handler(frame.iloc[:0], year_col='Year', interview_year=2012)
    assert empty.index.equals(expected.iloc[:0].index)
    assert list(empty.columns) == list(expected.columns)
