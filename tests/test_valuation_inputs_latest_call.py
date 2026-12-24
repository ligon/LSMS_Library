"""``derivation_inputs`` of a crop valuation entry returns one call's rows: the latest's.

The rows are kept in memory between calls.  They used to be replaced wave by
wave, so a call for one wave left the other waves of an earlier call behind.
No test here reads microdata.
"""
import warnings

import pandas as pd
import pytest

from lsms_library import crop_valuation as V
from lsms_library.country import Country
from lsms_library.derivations import ATTRS_KEY
from tests.test_gh2015_crop_valuation import INDEX, FakeCountry, _geo, frame, row, sellers

GEO = _geo({'A': ('R1', 'D1')})
W1, W2 = '2018-19', '2021-22'
OWN = V.DERIVATION_KEYS['own_sale_unit']


@pytest.fixture(autouse=True)
def nothing_stored(monkeypatch):
    monkeypatch.setattr(V, '_INPUTS', {})


def table(*waves, price=10.0):
    """In each wave: 12 sellers, each eating some of what they sold, and one buyer."""
    rows = [dict(r, t=t) for t in waves
            for r in (sellers(12, price=price)
                      + [row(f's{k}', 'consumed', 3.0, 'Tas') for k in range(12)]
                      + [row('buyer', 'consumed', 2.0, 'Tas')])]
    return frame(rows)


def valued(df, name='Ethiopia', **kw):
    # A holdout id is found or not by wave; the warnings are not what is tested.
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return V.value_disposition(FakeCountry(name=name, geo=GEO), df, **kw)


def stored(name='Ethiopia'):
    """Through the public accessor: every key of the country, as one frame."""
    return Country(name).derivation_inputs(OWN)


def agrees(out, name='Ethiopia'):
    """The stored rows are the ones *out* serves and counts, key by key."""
    got = stored(name)
    counts = (out.attrs.get(ATTRS_KEY) or {}).get(name, {})
    for source, key in V.DERIVATION_KEYS.items():
        column = 'KgSource' if source in V._KG_DERIVED else 'ValuationSource'
        mine = got[got[column] == source] if len(got) else got
        assert len(mine) == counts.get(key, {}).get('rows', 0), key
        if len(mine):
            served = out.loc[pd.MultiIndex.from_frame(mine[INDEX])]
            assert (served[column] == source).all(), key
            assert (served['Value'].to_numpy(dtype=float) == mine['Value'].to_numpy(dtype=float)).all()
    return got


def test_a_call_for_one_wave_leaves_only_that_wave():
    assert set(agrees(valued(table(W1, W2)))['t']) == {W1, W2}
    one = agrees(valued(table(W2)))
    assert set(one['t']) == {W2} and (one['ValuationSource'] == 'own_sale_unit').any()
    assert set(agrees(valued(table(W1)))['t']) == {W1}


def test_no_withheld_household_is_returned_as_priced_by_its_own_sale():
    withheld = ['s0', 's1']
    before = agrees(valued(table(W1, W2)))
    own = before[before['ValuationSource'] == 'own_sale_unit']
    assert set(withheld) <= set(own['i'])                       # so the check below can fail
    after = agrees(valued(table(W2), holdout=withheld))
    own = after[after['ValuationSource'] == 'own_sale_unit']
    assert len(own) and not set(withheld) & set(own['i'])


def test_a_call_that_serves_no_rows_leaves_none():
    valued(table(W1, W2))
    assert len(stored())
    out = valued(table(W1).iloc[0:0])
    assert len(out) == 0 and not (out.attrs.get(ATTRS_KEY) or {}).get('Ethiopia')
    assert agrees(out).empty


@pytest.mark.parametrize('breaks', ['_record', '_file_inputs', 'settle_derivations'])
def test_a_valuation_that_raises_leaves_the_previous_rows(monkeypatch, breaks):
    first = valued(table(W1, W2))
    want = stored()

    def fail(*a, **kw):
        raise ZeroDivisionError('half-way')
    with monkeypatch.context() as m:
        m.setattr(V, breaks, fail)
        with pytest.raises(ZeroDivisionError):
            valued(table(W2, price=99.0))
    pd.testing.assert_frame_equal(stored(), want)
    agrees(first)


def test_a_call_without_rows_that_raises_leaves_the_previous_rows(monkeypatch):
    """The rows are replaced last on this route too, after `settle_derivations`."""
    valued(table(W1, W2))
    want = stored()

    def fail(*a, **kw):
        raise ZeroDivisionError('half-way')
    with monkeypatch.context() as m:
        m.setattr(V, 'settle_derivations', fail)
        with pytest.raises(ZeroDivisionError):
            valued(table(W1).iloc[0:0])
    assert len(want)
    pd.testing.assert_frame_equal(stored(), want)


def test_two_countries_keep_their_own_rows():
    mali, ethiopia = valued(table(W1, W2), 'Mali'), valued(table(W1, W2, price=7.0))
    agrees(mali, 'Mali')
    ethiopia = valued(table(W2, price=7.0))
    assert set(agrees(ethiopia)['t']) == {W2}
    assert set(agrees(mali, 'Mali')['t']) == {W1, W2}


@pytest.fixture
def served_without_data(monkeypatch):
    """The public calls, over the made-up table in place of the built one."""
    real = V.value_disposition

    def on_a_fake(country, df, **kw):
        return real(FakeCountry(name=country.name, geo=GEO), df, **kw)
    monkeypatch.setattr(V, 'value_disposition', on_a_fake)
    monkeypatch.setattr(Country, '_aggregate_wave_data', lambda self, waves=None, *a, **kw:
                        table(*(waves or [W1, W2])))


def _quiet(call):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return call()


def test_a_call_without_valuation_leaves_the_rows_alone(served_without_data):
    mali = Country('Mali')
    out = _quiet(lambda: mali.crop_disposition(valuation='sale_price'))
    want = stored('Mali')
    assert len(want)
    _quiet(lambda: mali.crop_disposition(waves=[W2]))
    pd.testing.assert_frame_equal(stored('Mali'), want)
    agrees(out, 'Mali')


def test_feature_over_two_countries(served_without_data):
    import lsms_library as ll
    pair = ['Mali', 'Burkina_Faso']
    _quiet(lambda: Country('Mali').crop_disposition(valuation='sale_price'))
    out = _quiet(lambda: ll.Feature('crop_disposition')(
        pair, valuation='sale_price', holdout={'Mali': ['s0']}))
    for name in pair:
        got = stored(name)
        assert set(got['country']) == {name}
        own = got[got['ValuationSource'] == 'own_sale_unit']
        assert len(own) == out.attrs[ATTRS_KEY][name][OWN]['rows'] == (22 if name == 'Mali' else 24)
        assert ('s0' in set(own['i'])) == (name != 'Mali')
