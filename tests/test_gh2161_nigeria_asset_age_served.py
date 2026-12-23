"""Nigeria asset ages 97-99 as served, after item I of 2026-12-22 (GH #2161).

Maintainer ruling 2026-12-22 (item I): in the three asset files of waves 1-3,
``s5q3`` (the item's age) is decoded at 99 everywhere and at 98 only where the
owner code ``s5q2`` is also 98; any other 97 or 98 is served.  The decisions
and their held cells are pinned in ``test_gh2161_census_code_values.py``; this
pins what ``assets`` serves.  The W1/W2 roster is per unit and the collapse
to (t, i, j) keeps the most complete unit's ``Age``, so a household can serve
another unit's age where one unit's was decoded: the served counts are not the
held-cell counts.

Measured cold (2026-12-22, follow-up branch), served ``Age`` = 97 / 98 / 99:
base 2010Q3 1/10/3, 2012Q3 0/15/3, 2015Q3 0/2/6; after item I the counts below.
"""
import warnings

import pandas as pd
import pytest

SERVED = {'2010Q3': (1, 8, 0), '2012Q3': (0, 3, 0), '2015Q3': (0, 1, 0)}


@pytest.mark.requires_s3
def test_asset_ages_97_to_99_as_served():
    from lsms_library.country import Country
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        df = Country('Nigeria').assets().reset_index()
    age = pd.to_numeric(df['Age'], errors='coerce')
    got = {t: tuple(int((df['t'].eq(t) & age.eq(v)).sum()) for v in (97, 98, 99))
           for t in SERVED}
    assert got == SERVED
    assert not age.eq(99).any()
