"""Burkina Faso EMC 2014 asset amounts of 9,999,999 (GH #2059).

Maintainer ruling 2026-12-21: exactly 9,999,999 in ``pm4`` (purchase price)
and ``pm5`` (resale value) is missing, tier B; ``pm3`` (years) and ``pm2``
(quantity) are left alone.  Burkina_Faso/_/missing_codes.yml.  A later ruling
the same day put ``pm2`` under GH #2161, which decodes its 999 (40 cells).
``pm3`` = 99 is decoded by the asset-age ruling of 2026-12-22 (85 cells;
tests/test_gh2161_census_code_values.py).
"""
import numpy as np
import pandas as pd
import pytest

from lsms_library import missing_codes as mc
from lsms_library.paths import countries_root

FILE = '2014/Data/emc2014_p1_biensdurables_27022015.dta'


@pytest.fixture(autouse=True)
def _fresh_specs():
    mc._load_country.cache_clear()
    yield
    mc._load_country.cache_clear()


def _items():
    return pd.DataFrame({
        'pm1': [1, 2, 3, 4, 5, 6],
        'pm2': [999., 1., 999., 2., 1., 3.],
        'pm3': [99., 99., 3., 5., 99., 2.],
        'pm4': [9999999., 9999999., 999999., 9999998., 10000000., 9999999.],
        'pm5': [9999999., 50000., 9999999., 9999., np.nan, 10000000.],
    })


def test_exactly_9999999_in_the_two_amounts_is_decoded():
    raw = _items()
    out, _, reports = mc.decode(raw, 'Burkina_Faso', FILE)
    # pm4's 999,999 is decoded too, by the GH #2161 ruling (2026-12-21); pm5's
    # 9,999 is not a listed code and stays.
    assert out.pm4.isna().tolist() == [True, True, True, False, False, True]
    assert out.pm5.isna().tolist() == [True, False, True, False, True, False]
    # Neighbours stay.  The quantity's 999 is GH #2161's (maintainer ruling
    # 2026-12-21: #2161 governs pm2); the age's 99 is the asset-age ruling's
    # (2026-12-22).  Their other values stay.
    assert out.pm4[3:5].tolist() == [9999998., 10000000.]
    assert out.pm5[3] == 9999.
    pd.testing.assert_series_equal(out['pm1'], raw['pm1'])
    assert out.pm3.isna().tolist() == [True, True, False, False, True, False]
    assert out.pm3[~out.pm3.isna()].tolist() == [3., 5., 2.]
    assert out.pm2.isna().tolist() == [True, False, True, False, False, False]
    assert out.pm2[~out.pm2.isna()].tolist() == [1., 2., 1., 3.]
    got = sorted((r['variable'], r['code'], r['cells'], r['tier']) for r in reports)
    assert got == [('pm2', 999, 2, 'B'), ('pm3', 99, 3, 'B'), ('pm4', 999999, 1, 'B'),
                   ('pm4', 9999999, 3, 'B'), ('pm5', 9999999, 2, 'B')]
    pd.testing.assert_frame_equal(raw, _items())


def test_no_other_burkina_file_is_touched():
    raw = _items()
    out, _, reports = mc.decode(raw, 'Burkina_Faso', '2014/Data/no_such_file.dta')
    assert out is raw and reports == []


def test_the_decision_names_the_ruling():
    ds = [d for d in mc.load_decisions(countries_root() / 'Burkina_Faso' / '_' / mc.CURATED_FILE)
          if d.file == FILE and 9999999 in d.codes]
    assert sorted(d.variable for d in ds) == ['pm4', 'pm5']
    for d in ds:
        assert d.codes == (9999999,) and d.tier == 'B' and d.when is None
        assert any(e['kind'] == 'issue' and '#2059' in e['locator'] for e in d.evidence)


@pytest.mark.requires_s3
def test_held_file_counts():
    from lsms_library.local_tools import get_dataframe
    path = countries_root() / 'Burkina_Faso' / FILE
    native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    served = get_dataframe(path, convert_categoricals=False)
    # The shorter all-nine amounts are GH #2161's (2026-12-21), not this ruling's.
    shorter = {'pm4': [999999, 9999, 999], 'pm5': [999999, 999]}
    for col, n in (('pm4', 186), ('pm5', 306)):
        hit = native[col].eq(9999999)
        assert int(hit.sum()) == n
        assert served[col][hit].isna().all()
        other = ~hit & ~native[col].isin(shorter[col])
        pd.testing.assert_series_equal(served[col][other], native[col][other])
    assert int((native.pm4.eq(9999999) & native.pm5.eq(9999999)).sum()) == 155
    # pm3 = 99 is the asset-age ruling's (2026-12-22, 85 cells); every other
    # age is served as stored.
    aged = native['pm3'].eq(99)
    assert int(aged.sum()) == 85
    assert served['pm3'][aged].isna().all()
    pd.testing.assert_series_equal(served['pm3'][~aged], native['pm3'][~aged])
    # pm2 = 999 is GH #2161's (40 cells); every other quantity is served as stored.
    coded = native['pm2'].eq(999)
    assert int(coded.sum()) == 40
    assert served['pm2'][coded].isna().all()
    pd.testing.assert_series_equal(served['pm2'][~coded], native['pm2'][~coded])
