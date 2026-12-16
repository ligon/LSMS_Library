"""GH #2001. The sample owns v. A food cluster may resolve an absent link."""

from collections import Counter

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.country import SampleUnavailableWarning


EARLY = '2018-19'
LATE = '2021-22'


def _row(household, cluster, value, unit='Kg', wave=EARLY, source='purchased'):
    return (wave, cluster, household, 'Grain', unit, source, value)


@pytest.fixture
def serve(monkeypatch):
    """Use live derivation, sample join and Feature assembly on invented rows."""
    calls = Counter()
    monkeypatch.setattr(ll.Feature, 'countries', property(lambda self: ['Mali']))
    monkeypatch.setattr(ll.Country, 'categorical_mapping', property(lambda self: {}))
    monkeypatch.setattr(ll.Country, '_legacy_can_build', lambda *args: False)

    def install(rows, *, acquisition_v=True, sample_v=True):
        fields = ['t', 'v', 'i', 'j', 'u', 's', 'Expenditure']
        acquisition = pd.DataFrame(rows, columns=fields).assign(Quantity=1.0)
        acquisition = acquisition.set_index(fields[:-1])
        if not acquisition_v:
            acquisition = acquisition.reset_index('v')
        sample = pd.DataFrame({
            't': [EARLY, LATE], 'i': ['covered', 'covered'], 'v': ['004', '005'],
            'weight': [1.0, 1.0],
        }).set_index(['i', 't'])
        if not sample_v:
            sample = sample.drop(columns='v')

        def read(self, waves, table, **kwargs):
            calls[table] += 1
            if table == 'sample':
                return sample.copy()
            assert table == 'food_acquired'
            if waves is None:
                return acquisition.copy()
            return acquisition.loc[acquisition.index.get_level_values('t').isin(waves)].copy()

        monkeypatch.setattr(ll.Country, '_aggregate_wave_data', read)
        return calls
    return install


@pytest.mark.parametrize('feature', [False, True])
@pytest.mark.parametrize('basis', ['purchased', 'total'])
def test_sample_first_then_one_complete_wave_household_cluster(serve, feature, basis):
    calls = serve([
        _row('covered', 'different', 3),
        _row('covered', 'different', 4, wave=LATE),
        _row('absent', '007', 5),
        _row('absent', '007', 6, unit='Bag'),
        _row('absent', '008', 7, wave=LATE),
        _row('unknown', None, 8),
        _row('mixed', '010', 9),
        _row('mixed', None, 10, unit='Bag'),
        _row('conflicting', '011', 11),
        _row('conflicting', '012', 12, unit='Bag'),
        # Even an unpriced nonpurchase can contradict the proposed cluster.
        _row('other-source', '013', 13),
        _row('other-source', '014', None, source='produced'),
    ])
    opts = dict(basis=basis, currency='index')
    if feature:
        out = ll.Feature('food_expenditures')(['Mali'], **opts)
    else:
        out = ll.Country('Mali').food_expenditures(**opts)
    assert calls == {'food_acquired': 1, 'sample': 1}
    assert out.index.is_unique
    assert set(out.index.get_level_values('currency')) == {'XOF'}
    frame = out.reset_index().set_index(['i', 't']).sort_index()
    assert len(frame) == 8
    assert frame.loc[('covered', EARLY), 'v'] == '004'
    assert frame.loc[('covered', LATE), 'v'] == '005'
    assert frame.loc[('absent', EARLY), 'v'] == '007'
    assert frame.loc[('absent', LATE), 'v'] == '008'
    unresolved = ['unknown', 'mixed', 'conflicting', 'other-source']
    assert frame.loc[unresolved, 'v'].isna().all()
    assert frame.Expenditure.to_dict() == {
        ('covered', EARLY): 3, ('covered', LATE): 4,
        ('absent', EARLY): 11, ('absent', LATE): 7,
        ('unknown', EARLY): 8, ('mixed', EARLY): 19,
        ('conflicting', EARLY): 23, ('other-source', EARLY): 13,
    }
    if basis == 'total':
        assert 'food_expenditure_coverage' in out.attrs


def test_empty_cluster_codes_do_not_supply_a_key(serve):
    serve([_row('covered', '004', 3), _row('blank', ' ', 4),
           _row('dot', '.', 5), _row('empty', '', 6)])
    out = ll.Country('Mali').food_expenditures(waves=[EARLY])
    assert out.index.get_level_values('v').isna().sum() == 3
    assert out.Expenditure.sum() == 18


def test_v_as_a_column_does_not_establish_an_acquisition_cluster(serve):
    serve([_row('covered', 'x', 5), _row('absent', 'text', 6)], acquisition_v=False)
    out = ll.Country('Mali').food_expenditures(waves=[EARLY]).reset_index().set_index('i')
    assert out.loc['covered', 'v'] == '004'
    assert pd.isna(out.loc['absent', 'v'])
    assert out.Expenditure.sum() == 11


def test_unavailable_sample_v_preserves_warning_and_output_shape(serve):
    serve([_row('absent', '007', 6)], sample_v=False)
    with pytest.warns(SampleUnavailableWarning):
        out = ll.Country('Mali').food_expenditures(waves=[EARLY])
    assert 'v' not in out.index.names
    assert out.Expenditure.tolist() == [6]


def test_only_expenditures_use_the_fallback(serve):
    serve([_row('covered', '004', 5), _row('absent', '007', 6)])
    c = ll.Country('Mali')
    sample = c.sample()
    out = c.food_expenditures(waves=[EARLY])
    assert out.index.get_level_values('v').notna().all()
    assert isinstance(out.index.get_level_values('v').dtype, pd.StringDtype)
    prices = c.food_prices(waves=[EARLY], units='unitvalue')
    assert prices.index.get_level_values('v').isna().sum() == 1
    pd.testing.assert_frame_equal(sample, c.sample())
