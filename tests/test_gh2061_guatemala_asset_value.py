"""Guatemala ENCOVI 2000 asset resale value 999,999 (GH #2061).

Decoded at the read by the tier-B decision in ``Guatemala/_/missing_codes.yml``
(``2000/Data/ECV17E14.DTA`` ``p14a05`` = 999,999, maintainer ruling
2026-12-21 under GH #2161).  #2061 asks for the exact maximum only, a complete
household/item key, every access path, and the round amounts the float32
field also holds (10,000 and 100,000) left as answered.
"""
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import missing_codes as mc
from lsms_library.paths import countries_root

FILE = '2000/Data/ECV17E14.DTA'
CODE = 999_999


@pytest.fixture(autouse=True)
def _fresh_specs():
    mc._load_country.cache_clear()
    yield
    mc._load_country.cache_clear()


def test_only_the_exact_maximum_is_listed():
    # The file's other decision, p14a03 (years of possession) = 99, is the
    # asset-age ruling of 2026-12-22 (tests/test_gh2161_census_code_values.py).
    spec = mc.country_specs('Guatemala')[FILE]
    assert sorted((d.variable, sorted(d.codes)) for d in spec.decisions) == [
        ('p14a03', [99]), ('p14a05', [CODE])]
    raw = pd.DataFrame({'p14a05': pd.array([CODE, 10_000, 100_000, 999_998, 9_999, 99_999],
                                           dtype='float32'),
                        'p14a03': pd.array([5, 99, 10, 98, 1, 50], dtype='float32')})
    out, _, _ = mc.decode(raw, 'Guatemala', FILE)
    assert out['p14a05'].isna().tolist() == [True, False, False, False, False, False]
    assert out['p14a03'].isna().tolist() == [False, True, False, False, False, False]


@pytest.mark.requires_s3
def test_the_held_file_decodes_the_maximum_and_keeps_the_round_amounts():
    from lsms_library.local_tools import get_dataframe
    path = countries_root() / 'Guatemala' / FILE
    native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    served = get_dataframe(path, convert_categoricals=False)
    assert len(served) == len(native)
    code = native['p14a05'].eq(CODE)
    assert int(code.sum()) == 138
    assert served.loc[code, 'p14a05'].isna().all()
    for value, n in ((10_000, 141), (100_000, 10)):
        hit = native['p14a05'].eq(value)
        assert int(hit.sum()) == n
        assert served.loc[hit, 'p14a05'].eq(value).all()
    rest = ~code
    pd.testing.assert_series_equal(served.loc[rest, 'p14a05'], native.loc[rest, 'p14a05'])


def _served(frame):
    v = pd.to_numeric(frame['Value'], errors='coerce')
    return len(frame), int(v.eq(CODE).sum()), int(v.eq(10_000).sum()), int(v.eq(100_000).sum())


@pytest.mark.requires_s3
def test_every_access_path_serves_no_code_and_every_row():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        first = ll.Country('Guatemala').assets()
        again = ll.Country('Guatemala').assets()          # warm
        pooled = ll.Feature('assets')(['Guatemala'])
    pooled = pooled.droplevel('country') if 'country' in pooled.index.names else pooled
    for frame in (first, again, pooled):
        rows, code, ten, hundred = _served(frame)
        assert rows == 37_995 and frame.index.is_unique
        assert code == 0
        assert (ten, hundred) == _served(first)[2:]
    assert ten > 0 and hundred > 0
    pd.testing.assert_frame_equal(first, again)
