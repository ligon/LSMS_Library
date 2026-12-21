"""Burkina Faso EMC 2014 asset amounts of 9,999,999 (GH #2059).

Maintainer ruling 2026-12-21: exactly 9,999,999 in ``pm4`` (purchase price)
and ``pm5`` (resale value) is missing, tier B; ``pm3`` (years) and ``pm2``
(quantity) are left alone.  Burkina_Faso/_/missing_codes.yml.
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
    assert out.pm4.isna().tolist() == [True, True, False, False, False, True]
    assert out.pm5.isna().tolist() == [True, False, True, False, True, False]
    # Neighbours, the shorter all-nine amounts, the quantity and the age stay.
    assert out.pm4[2:5].tolist() == [999999., 9999998., 10000000.]
    for col in ('pm1', 'pm2', 'pm3'):
        pd.testing.assert_series_equal(out[col], raw[col])
    got = sorted((r['variable'], r['code'], r['cells'], r['tier']) for r in reports)
    assert got == [('pm4', 9999999, 3, 'B'), ('pm5', 9999999, 2, 'B')]
    pd.testing.assert_frame_equal(raw, _items())


def test_no_other_burkina_file_is_touched():
    raw = _items()
    out, _, reports = mc.decode(raw, 'Burkina_Faso', '2014/Data/no_such_file.dta')
    assert out is raw and reports == []


def test_the_decision_names_the_ruling():
    ds = [d for d in mc.load_decisions(countries_root() / 'Burkina_Faso' / '_' / mc.CURATED_FILE)
          if d.file == FILE]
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
    for col, n in (('pm4', 186), ('pm5', 306)):
        hit = native[col].eq(9999999)
        assert int(hit.sum()) == n
        assert served[col][hit].isna().all()
        pd.testing.assert_series_equal(served[col][~hit], native[col][~hit])
    assert int((native.pm4.eq(9999999) & native.pm5.eq(9999999)).sum()) == 155
    for col in ('pm2', 'pm3'):
        pd.testing.assert_series_equal(served[col], native[col])
