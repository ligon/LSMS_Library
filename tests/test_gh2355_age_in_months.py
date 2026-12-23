"""anthropometry.Age_months is years x 12 + months in Malawi and Ethiopia (GH #2355)."""
import numpy as np
import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.local_tools import age_in_months

NONE = float('nan')


@pytest.mark.parametrize('dtype', ['float64', 'Float64', 'object'])
def test_years_and_months_are_added_and_a_lone_answer_stands(dtype):
    # (years, months, age)
    cases = [(2, 7, 31), (0, 8, 8), (0, 0, 0), (3, 0, 36),
             (4, NONE, 48), (0, NONE, 0), (NONE, 30, 30), (NONE, NONE, NONE),
             # rounded up to a whole year; a baby's whole age in months
             (2, 12, 36), (0, 12, 12), (0, 14, 14),
             # not the months beyond two years
             (2, 30, 24)]
    years, months, age = zip(*cases)
    index = [7] * len(cases)            # a raw file's index means nothing
    served = age_in_months(pd.Series(years, index=index, dtype=dtype),
                           pd.Series(months, index=index, dtype=dtype))
    assert served.dtype == 'float64' and list(served.index) == index
    np.testing.assert_array_equal(served, age)


def _served_counts(country, table_wave):
    age = Country(country).anthropometry(waves=[table_wave])['Age_months'].astype('float64')
    known = age.dropna()
    return len(age), len(known), int((known == 0).sum()), int((known % 12 != 0).sum()), int(known.sum())


# Measured, with an age, aged 0 months, not a whole number of years, sum of the ages.
SERVED = {}


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
@pytest.mark.parametrize('country, wave', sorted(SERVED))
def test_served_ages(country, wave):
    counts = _served_counts(country, wave)
    assert counts == SERVED[country, wave]
