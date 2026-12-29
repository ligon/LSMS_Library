"""Niger ECVMA asset amounts decoded only in pairs (GH #2060).

Maintainer ruling 2026-12-21: 99,999,999 (2011-12 ms07q05/ms07q06) and
9,999,999,999 (2014-15 MS07Q05/MS07Q06) are missing only where purchase and
resale on the same line both carry the wave's code.  Each decision names
the other field in ``when:``, which ``decode`` reads before any mask.
"""
import numpy as np
import pandas as pd
import pytest

from lsms_library import missing_codes as mc
from lsms_library.paths import countries_root

W1 = ('2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaactif_p1_en.dta',
      'ms07q05', 'ms07q06', 99999999)
W2 = ('2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_MS07P1.dta',
      'MS07Q05', 'MS07Q06', 9999999999)
OTHER = {'ms07q05': ('ms07q03', 'ms07q04'), 'MS07Q05': ('MS07Q03', 'MS07Q04')}


@pytest.fixture(autouse=True)
def _fresh_specs():
    mc._load_country.cache_clear()
    yield
    mc._load_country.cache_clear()


def _lines(buy, sell, code):
    qty, age = OTHER[buy]
    return pd.DataFrame({
        qty: [1., 1., 2., 3., 1., 1.],
        age: [4., 2., 1., 7., 3., 5.],
        buy: [code, code, 5000., np.nan, code - 1, code],
        sell: [code, 2500., code, code, code - 1, np.nan],
    })


@pytest.mark.parametrize('file, buy, sell, code', [W1, W2], ids=['2011-12', '2014-15'])
def test_only_a_pair_is_decoded(file, buy, sell, code):
    raw = _lines(buy, sell, code)
    out, _, reports = mc.decode(raw, 'Niger', file)
    # Line 0 is the pair; lines 1-3 and 5 carry the code on one side only.
    assert out[buy].isna().tolist() == [True, False, False, True, False, False]
    assert out[sell].isna().tolist() == [True, False, False, False, False, True]
    assert out[buy][[1, 5]].tolist() == [code, code]
    assert out[sell][[2, 3]].tolist() == [code, code]
    for col in OTHER[buy]:
        pd.testing.assert_series_equal(out[col], raw[col])
    got = sorted((r['variable'], r['cells'], r['tier']) for r in reports)
    assert got == [(buy, 1, 'B'), (sell, 1, 'B')]


def test_the_codes_do_not_cross_waves():
    file, buy, sell, _ = W1
    raw = _lines(buy, sell, 9999999999)
    out, _, reports = mc.decode(raw, 'Niger', file)
    assert reports == [] and out is raw


def test_every_pair_decision_names_its_partner():
    ds = [d for d in mc.load_decisions(countries_root() / 'Niger' / '_' / mc.CURATED_FILE)
          if d.variable.lower() in ('ms07q05', 'ms07q06')]
    assert len(ds) == 4
    for d in ds:
        assert d.when is not None and d.when['equals'] == d.codes[0]
        assert {d.variable.lower(), d.when['variable'].lower()} == {'ms07q05', 'ms07q06'}
        assert any(e['kind'] == 'issue' and '#2060' in e['locator'] for e in d.evidence)


@pytest.mark.requires_s3
@pytest.mark.parametrize('file, buy, sell, code, pairs', [W1 + (42,), W2 + (2,)],
                         ids=['2011-12', '2014-15'])
def test_held_files_decode_every_pair(file, buy, sell, code, pairs):
    from lsms_library.local_tools import get_dataframe
    path = countries_root() / 'Niger' / file
    native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    served = get_dataframe(path, convert_categoricals=False)
    both = native[buy].eq(code) & native[sell].eq(code)
    one = native[buy].eq(code) ^ native[sell].eq(code)
    assert int(both.sum()) == pairs and int(one.sum()) == 0
    for col in (buy, sell):
        assert served[col][both].isna().all()
        pd.testing.assert_series_equal(served[col][~both], native[col][~both])
