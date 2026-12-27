"""The two acquisition units use the served vocabulary, not one another's card."""
import runpy
import sys

import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.paths import countries_root
from tests.test_gh1696_burkina_s16a import wide_s16a


@pytest.mark.parametrize(('year', 'source_name'), [
    ('2018-19', '../Data/s16b_me_bfa2018.dta'),
    ('2021-22', '../Data/Panel/s16b_me_bfa2021.dta'),
], ids=['2018-19', '2021-22'])
@pytest.mark.parametrize('with_parcel', [False, True], ids=['household-only', 'two-grains'])
def test_own_role_labels_in_the_served_vocabulary(year, source_name, with_parcel, monkeypatch):
    root = countries_root() / 'Burkina_Faso'
    wave = root / year / '_'
    numbers = pd.DataFrame({
        'grappe': [3] * 5, 'menage': [1, 2, 3, 4, 5], 'vague': [1] * 5,
        's16bq01': [3] * 5, 's16bq02': [1, 1, 1, 1, 2],
        's16bq03a': [10, 11, 12, None, 100], 's16bq03b': [5, 2, 5, None, 2],
        's16bq05': [1, 1, 2, None, 1],
        's16bq07a': [20, 21, 22, None, 200], 's16bq07b': [4, 2, 5, None, 2],
        's16bq08': [1, 2, 1, None, 1],
        's16bq09a': [30, 31, 32, None, 300], 's16bq09b': [2, 4, 5, None, 2],
        's16bq09c': [400, 410, 420, None, 4000],
    })
    numbers.attrs['invented'] = True
    labels = numbers.copy()
    # These three dictionaries emulate the separate 2018 value labels. In
    # 2021 the real adapter decodes the invented numbers from its own cards.
    labels['s16bq01'] = 'Engrais inorganiques - Ur\u00e9e'
    labels['s16bq03b'] = numbers['s16bq03b'].map({2: 'Kilogramme', 5: 'Charrett\u00e9e'})
    for name in ('s16bq07b', 's16bq09b'):
        labels[name] = numbers[name].map({2: 'Kilogramme', 4: 'Litre', 5: 'Charrette'})
    for name in ('s16bq05', 's16bq08'):
        labels[name] = numbers[name].map({1: 'Oui', 2: 'Non'})

    reads, writes = [], []

    def invented_reader(filename, *, convert_categoricals):
        reads.append((filename, convert_categoricals))
        if filename == source_name.replace('s16b', 's16a'):
            assert not convert_categoricals
            if with_parcel:
                return wide_s16a(dict(grappe=3, menage=1, s16aq03=3, s16aq27=1,
                                      s16aq29a1=7, s16aq29a2=1))
            return wide_s16a()
        assert filename == source_name
        return (labels if convert_categoricals else numbers).copy(deep=True)

    def writer(frame, filename):
        assert filename == 'plot_inputs.parquet'
        writes.append(frame.copy(deep=True))

    from tests.s16b_oracle import invented_s16b
    invented_s16b(monkeypatch, 'Burkina_Faso', year)
    monkeypatch.setattr(local_tools, 'get_dataframe', invented_reader)
    monkeypatch.setattr(local_tools, 'to_parquet', writer)
    monkeypatch.chdir(wave)
    monkeypatch.syspath_prepend(str(root / '_'))
    for name in ('burkina_faso', 's16b_2021'):
        monkeypatch.delitem(sys.modules, name, raising=False)
    try:
        runpy.run_path(str(wave / 'plot_inputs.py'))
    finally:
        for name in ('burkina_faso', 's16b_2021'):
            sys.modules.pop(name, None)

    expected_reads = ([True, False] if year == '2018-19' else [False])
    assert reads == [(source_name, flag) for flag in expected_reads] + [
        (source_name.replace('s16b', 's16a'), False)]
    assert len(writes) == 1
    combined = writes[0]
    assert combined.index.is_unique
    wanted_plots = {'Farm-level', '2_3'} if with_parcel else {'Farm-level'}
    assert set(combined.index.get_level_values('plot_id')) == wanted_plots
    native = combined.loc[combined.index.get_level_values('plot_id') == 'Farm-level']
    if with_parcel:
        parcel = combined.xs('2_3', level='plot_id')
        assert len(parcel) == 2
        assert parcel.index.get_level_values('i').unique().tolist() == ['3001']
        assert parcel.index.get_level_values('input').tolist() == ['Inorganic Fertilizer?', 'Urea']
        assert parcel['Applied'].iloc[0] and pd.isna(parcel['Applied'].iloc[1])
        assert pd.isna(parcel['Quantity'].iloc[0]) and parcel['Quantity'].iloc[1] == 7
        assert parcel[['Purchased', 'Quantity_purchased', 'Unit_purchased',
                       'Received_as_gift', 'Unit_received_as_gift']].isna().all(axis=None)
    cart = 'Charrett\u00e9e' if year == '2018-19' else 'Charrette'
    assert native.index.get_level_values('u').tolist() == [cart, 'Kilogramme', cart, 'Unknown']
    served = Country('Burkina_Faso')._apply_categorical_mappings(native)
    assert served.index.get_level_values('u').tolist() == [cart, 'Kg', cart, 'Unknown']

    expected = pd.DataFrame({
        'Quantity': pd.array([10, 11, 12, pd.NA], dtype='Float64'),
        'Purchased': pd.array([True, False, True, pd.NA], dtype='boolean'),
        'Quantity_purchased': pd.array([30, 31, 32, pd.NA], dtype='Float64'),
        'Unit_purchased': pd.array(['Kg', 'Litre', 'Charrette', pd.NA], dtype='string'),
        'Received_as_gift': pd.array([True, True, False, pd.NA], dtype='boolean'),
        'Quantity_received_as_gift': pd.array([20, 21, 22, pd.NA], dtype='Float64'),
        'Unit_received_as_gift': pd.array(['Litre', 'Kg', 'Charrette', pd.NA], dtype='string'),
    })
    for frame in (native, served):
        pd.testing.assert_frame_equal(frame[expected.columns].reset_index(drop=True),
                                      expected, check_exact=True)
    if year == '2021-22':
        raw = native[numbers.columns].reset_index(drop=True)
        if with_parcel:
            # Household values remain unchanged; parcel NA is represented
            # without promoting native integer carriers to floating point.
            ints = [col for col in numbers if numbers[col].dtype.kind in 'iu']
            assert all(str(raw[col].dtype) == 'Int64' for col in ints)
            raw = raw.astype(numbers.dtypes)
        pd.testing.assert_frame_equal(raw, numbers.iloc[:4], check_exact=True)
        assert native.attrs['invented'] is True
        assert native.attrs['s16b_2021_candidate']['excluded_explicit_nonuse'] == 1
