"""EHCVM Section 12 asset amounts of 9,999 (GH #2062).

Maintainer ruling 2026-12-21, overriding the recommendation to keep them:
``s12q08`` (purchase price) and ``s12q09`` (resale value) of exactly 9,999
are missing, each field on its own, in Benin 2021-22, both Burkina Faso
2021-22 components and Niger 2018-19.
"""
import numpy as np
import pandas as pd
import pytest

from lsms_library import missing_codes as mc
from lsms_library.paths import countries_root

RULED = [
    ('Benin', '2021-22/Data/s12_me_ben2021.dta'),
    ('Burkina_Faso', '2021-22/Data/Panel/s12_me_bfa2021.dta'),
    ('Burkina_Faso', '2021-22/Data/Cross_Section/s12_me_bfa2021.dta'),
    ('Niger', '2018-19/Data/s12_me_ner2018.dta'),
]


@pytest.fixture(autouse=True)
def _fresh_specs():
    mc._load_country.cache_clear()
    yield
    mc._load_country.cache_clear()


def _grid():
    return pd.DataFrame({
        's12q01': [1, 2, 3, 4, 5, 6, 7],
        's12q03': [1., 2., 1., 3., 1., 1., 2.],
        's12q07': [4., 2., 1., 7., 3., 5., 6.],
        's12q08': [9999., 9999., 250., 10000., 9998., np.nan, 99999.],
        's12q09': [9999., 150., 9999., 10000., 9999.5, 9999., 999.],
    })


@pytest.mark.parametrize('country, file', RULED, ids=[f'{c}-{f.split("/")[-2]}' for c, f in RULED])
def test_each_field_on_its_own(country, file):
    raw = _grid()
    out, _, reports = mc.decode(raw, country, file)
    assert out.s12q08.isna().tolist() == [True, True, False, False, False, True, False]
    assert out.s12q09.isna().tolist() == [True, False, True, False, False, True, False]
    for col in ('s12q01', 's12q03', 's12q07'):
        pd.testing.assert_series_equal(out[col], raw[col])
    got = sorted((r['variable'], r['code'], r['cells'], r['tier']) for r in reports)
    assert got == [('s12q08', 9999, 2, 'B'), ('s12q09', 9999, 3, 'B')]


def test_the_ruling_is_recorded_on_every_decision():
    for country, file in RULED:
        ds = [d for d in mc.load_decisions(countries_root() / country / '_' / mc.CURATED_FILE)
              if d.file == file and d.variable in ('s12q08', 's12q09')]
        assert sorted(d.variable for d in ds) == ['s12q08', 's12q09'], (country, file)
        for d in ds:
            assert d.codes == (9999,) and d.when is None and d.tier == 'B'
            assert any(e['kind'] == 'issue' and '#2062' in e['locator'] for e in d.evidence)


@pytest.mark.requires_s3
@pytest.mark.parametrize('country, file, counts', [
    ('Benin', RULED[0][1], (65, 23)),
    ('Burkina_Faso', RULED[1][1], (130, 170)),
    ('Burkina_Faso', RULED[2][1], (118, 148)),
    ('Niger', RULED[3][1], (7, 5)),
], ids=['Benin', 'Burkina-Panel', 'Burkina-Cross_Section', 'Niger'])
def test_held_files(country, file, counts):
    from lsms_library.local_tools import get_dataframe
    path = countries_root() / country / file
    native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    served = get_dataframe(path, convert_categoricals=False)
    for col, n in zip(('s12q08', 's12q09'), counts):
        hit = native[col].eq(9999)
        assert int(hit.sum()) == n, (col, int(hit.sum()))
        assert served[col][hit].isna().all()
        pd.testing.assert_series_equal(served[col][~hit], native[col][~hit])
        assert int(native[col].eq(10000).sum()) == int(served[col].eq(10000).sum())
