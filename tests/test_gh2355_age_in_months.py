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


def _served_counts(country, wave):
    age = Country(country).anthropometry(waves=[wave])['Age_months'].astype('float64')
    known = age.dropna()
    return len(age), len(known), int((known == 0).sum()), int((known % 12 != 0).sum()), int(known.sum())


# Measured, with an age, aged 0 months, not a whole number of years, sum of the ages.
# Recounted from the raw files without the country modules.
SERVED = {
    ('Malawi', '2010-11'): (7788, 7788, 0, 7157, 257182),
    ('Malawi', '2013-14'): (2534, 2534, 0, 2346, 78604),
    ('Malawi', '2016-17'): (8712, 8712, 2, 7285, 338867),
    ('Malawi', '2019-20'): (12004, 12004, 67, 7949, 679967),
    # Years are blank for these children: the months answer is the whole age.
    ('Ethiopia', '2011-12'): (2493, 2483, 0, 2222, 79737),
    ('Ethiopia', '2013-14'): (4175, 4174, 11, 3534, 192487),
    ('Ethiopia', '2015-16'): (5355, 5355, 2, 4606, 320206),
    ('Ethiopia', '2018-19'): (3081, 3081, 0, 2589, 98638),
    ('Ethiopia', '2021-22'): (3660, 3660, 0, 3130, 187113),
}


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
@pytest.mark.parametrize('country, wave', sorted(SERVED))
def test_served_ages(country, wave):
    counts = _served_counts(country, wave)
    assert counts == SERVED[country, wave]
