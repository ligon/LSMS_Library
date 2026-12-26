"""Malawi plot inputs. Written units describe an answer that already exists."""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.missing_codes import decode
from lsms_library.countries.Malawi._ import malawi as mw
from lsms_library.transformations import KNOWN_METRIC, _parse_explicit_metric

KEY = 'Malawi::plot_inputs::written-unit'
OTHER = 'Other (Specify)'
GRAIN = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs']


def _factor(s):
    if pd.isna(s):
        return None
    return KNOWN_METRIC.get(s.lower()) or _parse_explicit_metric(s)


@pytest.mark.parametrize('text,expected,kg', [
    ('  12 Kg BAG ', '12 kg Bag', 12),
    ('400G packet', '400 g Packet', .4),
    ('2.5 kg', '2.5 kg', 2.5),
    ('GRAMS', 'Gram', .001),
    ('1 Kilogram', 'Kilogramme', 1),
    ('1 kg bag', '1 kg Bag', 1),
    ('1 KG BAG.', '1 kg Bag', 1),
    ('1 gram packet', '1 g Packet', .001),
    ('1 g packet', '1 g Packet', .001),
    ('1 g', 'Gram', .001),
    ('1 kilogramme plate', '1 kg Plate', 1),
    ('1 20 kg bag', '20 kg Bag', 20),
    ('1 5 g packet', '5 g Packet', .005),
    ('tonnes', 'Tonne', 1000),
    ('1 pail (small)', 'Pail (Small)', None),
    ('OX CART', 'Ox-Cart', None),
    ('Pieces', 'Piece', None),
    ('1 No 12 plate', 'No 12 Plate', None),
])
def test_the_label_supplies_only_the_weight_that_was_stated(text, expected, kg):
    label = mw._written_unit_label(text, 'ag_g04b')
    assert label == expected
    assert _factor(label) == kg


@pytest.mark.parametrize('answer', [
    pd.NA, '', 'Other', 'N/A', 'Dipper', '200', '2kg and 4 tins',
    '7 litre pail', '15Lbucket', '9 kg + 2 plates', '3 tonnes truck', '6 kg car',
])
def test_ambiguous_words_do_not_become_mass(answer):
    assert mw._written_unit_label(answer, 'ag_h38b') is None


def test_a_harvest_name_is_specific_to_seed():
    for field in ['ag_d37b', 'ag_f07b']:
        assert mw._written_unit_label('Pail Large', field) is None
    assert mw._written_unit_label('1 pail', 'ag_g04b') == mw._written_unit_label('pail', 'ag_g04b')


def test_a_repeated_plot_record_does_not_move_the_following_exception(monkeypatch):
    d = pd.DataFrame({'hhid': 'farm', 'ag_d00': [1, 1, 2], 'ag_d36': 1, 'ag_d37a': 2,
                      'ag_d37b': 13, 'ag_d37b_os': '10 kg bag'}, index=[10, 12, 13])
    g = pd.DataFrame({'hhid': ['farm'], 'ag_g0d': [1]})
    h = pd.DataFrame({'hhid': ['farm'], 'ag_h0b': [1]})
    f = pd.DataFrame({'hhid': ['farm']})
    positions = np.flatnonzero(~d.duplicated())
    lines = mw._input_unit_lines('2010-11', 'Full_Sample', mw.drop_repeated_records(d), g, h, f,
                                 positions={'d': positions})
    assert lines.Source_row.tolist() == [0, 2]
    digest = lines.Reference.iloc[0].rsplit(':', 1)[-1]
    monkeypatch.setattr(mw, '_REVIEWED_INPUT_EXCEPTIONS',
                        {('2010-11', 'Full_Sample', 'ag_d37b'): (digest, {2})})
    assert mw.derive_written_input_unit(lines).dropna().to_dict() == {0: '10 kg Bag'}


def test_the_code_wins_over_text_and_the_review_belongs_to_one_source(monkeypatch):
    rows = pd.DataFrame({
        'Wave': 'invented', 'Source_half': 'A', 'Source_row': range(5),
        'Reference': 'survey:verified', 'Unit_field': 'ag_d37b',
        'Text_field': 'ag_d37b_oth', 'ag_d37b_oth': '12 kg bag',
        'ag_d36': [1, 1, 2, 1, 1], 'ag_d37b': [2, 13, 13, 13, pd.NA]})
    monkeypatch.setattr(mw, '_REVIEWED_INPUT_EXCEPTIONS',
                        {('invented', 'A', 'ag_d37b'): ('verified', {1})})
    out = mw.derive_written_input_unit(rows)
    assert out.dropna().to_dict() == {3: '12 kg Bag'}
    # Same quantity and text on another source line is not an exception.
    assert mw.derive_written_input_unit(rows.assign(Source_half='B')).notna().sum() == 2
    for ref in ['survey:changed', pd.NA]:
        with pytest.raises(ValueError, match='reviewed source'):
            mw.derive_written_input_unit(rows.assign(Reference=ref))


def _answers():
    # Two seed purchases and a planted amount, all with independent units.
    data = pd.DataFrame({
        'Wave': 'invented', 'Source_half': 'A', 'Source_row': range(6), 'Reference': 'survey',
        'i': 'home', 'plot_id': ['one', 'two', 'Farm-level', 'Farm-level', 'Farm-level', 'three'],
        'input_obs': ['g', 'empty', 'h', 'free', 'f', 'unresolved_observation'],
        'Seed_copy': [None, None, 'g', 'g', None, None],
        'Amount': [3., np.nan, 2., 7., 5., 1.],
        'Unit_field': ['ag_g04b', 'ag_g04b', 'ag_h07b', 'ag_h38b', 'ag_f07b', 'ag_d37b'],
    })
    data['Text_field'] = data.Unit_field + '_oth'
    for row, answer in enumerate(['8 kg bag', 'Piece', '2 kg Bag', 'Pail (Small)', '20 kg', '25 kg bag']):
        data.loc[row, data.loc[row, 'Unit_field']] = 9 if row < 4 else 13
        data.loc[row, data.loc[row, 'Text_field']] = answer
    data['ag_d36'] = 1
    return data


def _frame():
    entries = [
        ('one', 'Seed', OTHER, 'g'), ('two', 'Seed', OTHER, 'empty'),
        ('Farm-level', 'Seed', 'Unknown', 'h'), ('Farm-level', 'Seed', 'Unknown', 'free'),
        ('Farm-level', 'Organic Fertilizer', 'Unknown', 'f'),
        ('three', 'Organic Fertilizer', OTHER, 'unresolved_observation'),
        ('Farm-level', 'Organic Fertilizer', 'Unknown', 'later'),
    ]
    index = pd.MultiIndex.from_tuples(
        [('invented', 'home', plot, name, 'crop', unit, obs)
         for plot, name, unit, obs in entries], names=GRAIN)
    frame = pd.DataFrame(index=index)
    for column, values in {
        'Quantity': [3, None, None, None, None, 1, None],
        'Acquisition_quantity': [None, None, 2, 7, None, None, None],
        'Quantity_purchased': [2, None, None, None, 5, None, 6],
        'Quantity_received_as_gift': [7, None, None, None, None, None, None],
        'Value_purchased': [None, None, 60, None, 500, None, 30],
    }.items():
        frame[column] = pd.array(values, dtype='Float64')
    for column, positions in {'Acquisition_unit': [2, 3], 'Unit_purchased': [0, 4, 6],
                              'Unit_received_as_gift': [0]}.items():
        frame[column] = pd.array([OTHER if i in positions else None for i in range(len(frame))],
                                 dtype='string')
    frame['Derivation'] = pd.array(['A::prior::answer'] + [None] * 6, dtype='string')
    return frame


def test_independent_units_on_one_seed_observation_and_its_sources():
    original = _frame()
    out = mw.with_written_input_units(original, [_answers()])
    d = out.reset_index().set_index('input_obs')
    assert d.loc['g', ['u', 'Unit_purchased', 'Unit_received_as_gift']].tolist() == [
        '8 kg Bag', '2 kg Bag', 'Pail (Small)']
    assert d.loc['g', 'Derivation'] == 'A::prior::answer+' + KEY
    assert d.loc[['h', 'free'], 'Acquisition_unit'].tolist() == ['2 kg Bag', 'Pail (Small)']
    assert d.loc[['f', 'later'], 'Unit_purchased'].tolist() == ['20 kg', OTHER]
    assert d.loc['unresolved_observation', 'u'] == '25 kg Bag'
    assert d.loc[['h', 'free', 'f', 'unresolved_observation'], 'Derivation'].eq(KEY).all()
    assert pd.isna(d.loc['later', 'Derivation'])
    assert out.loc[out.index.get_level_values('input_obs') == 'empty'].isna().all(axis=None)
    pd.testing.assert_frame_equal(original, _frame())
    pd.testing.assert_frame_equal(original.select_dtypes('number').reset_index(drop=True),
                                  out.select_dtypes('number').reset_index(drop=True), check_exact=True)


@pytest.mark.parametrize('change', ['quantity', 'household', 'duplicate', 'listed', 'absent'])
def test_an_unmatched_or_ambiguous_recovery_is_loud(change):
    a = _answers()
    frame = _frame()
    if change == 'quantity':
        a.loc[0, 'Amount'] += 1
    elif change == 'household':
        a.loc[0, 'i'] = 'elsewhere'
    elif change == 'duplicate':
        a = pd.concat([a, a.iloc[[0]]], ignore_index=True)
    elif change == 'listed':
        frame.iloc[4, frame.columns.get_loc('Unit_purchased')] = 'Kilogramme'
    else:
        a.loc[4, 'input_obs'] = 'lost'
    with pytest.raises(ValueError, match='Malawi written unit'):
        mw.with_written_input_units(frame, [a])


@pytest.mark.requires_s3
def test_all_released_written_units_and_their_coverage():
    c = Country('Malawi')
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        served = c.plot_inputs().reset_index()
    marked = served.Derivation.str.contains(KEY, regex=False, na=False)
    assert served.loc[marked, 't'].value_counts().to_dict() == {
        '2010-11': 83, '2016-17': 720, '2019-20': 1035, '2024-25': 1043}
    assert int(served.loc[marked, 'Derivation'].str.contains('cowpea-from-crop-text').sum()) == 10
    lines = pd.concat([c.derivation_inputs(KEY, wave=w) for w in
                       ['2010-11', '2016-17', '2019-20', '2024-25']])
    assert len(lines) == 14765 and lines.index.is_unique
    v = c.derivations()[KEY].resolve('function')(lines)
    assert v.notna().sum() == 2831
    rows = lines.assign(label=v).reset_index()
    rows['kg'] = rows['label'].map(_factor).astype(float)
    rows['module'] = rows['Unit_field'].str[3]
    assert rows.loc[rows.kg.notna(), 'module'].value_counts().to_dict() == {
        'd': 1877, 'g': 148, 'h': 54, 'f': 17}
    masses = (rows.kg * rows.Amount.astype(float)).groupby(rows.module).sum()
    assert masses.to_dict() == pytest.approx(
        {'d': 619684.5, 'g': 27495.407, 'h': 8811.501, 'f': 26360.})
    tonnes = rows[rows.module.eq('d') & rows.kg.eq(1000)]
    assert len(tonnes) == 47 and tonnes.Amount.sum() == 189
    for field, part in rows.groupby('Text_field'):
        assert part[field].notna().all()
    assert rows.loc[rows.kg.isna() & rows.label.notna(), 'module'].isin(['g', 'h']).all()
    # Unreadable units remain unweighted. One named G line has no payload
    # anywhere and stays absent even though a name could be recovered.
    for module, unit, missing in [('g', 'u', 1), ('d', 'u', 0),
                                  ('h', 'Acquisition_unit', 0), ('f', 'Unit_purchased', 0)]:
        keys = ['t', 'i', 'input_obs', 'plot_id']
        x = rows[rows.module.eq(module)]
        y = served
        if module == 'd':
            y = y[y.input.eq('Organic Fertilizer') & y.input_obs.eq('unresolved_observation')]
        else:
            y = y[y.input_obs.ne('unresolved_observation')]
        joined = x.merge(y[keys + [unit]], how='left', on=keys, validate='one_to_one', indicator=True)
        gone = joined._merge.eq('left_only')
        assert int(gone.sum()) == missing
        if missing:
            # derivation_inputs deliberately presents the original code.
            # Decode it exactly as the wave builder does before checking #1174.
            absent = joined.loc[gone]
            assert absent['Wave'].eq('2019-20').all() and absent['Source_half'].eq('Panel').all()
            assert absent['ag_g04a'].notna().all() and absent['label'].notna().all()
            decoded, _, _ = decode(absent, 'Malawi', '2019-20/Data/Panel/ag_mod_g_19.dta')
            assert decoded['ag_g04a'].isna().all()
        assert joined.loc[~gone, unit].eq(joined.loc[~gone, 'label'].fillna(OTHER)).fillna(False).all()

    # H quantities may also be attached to a G line. Each new label in
    # these columns must agree with the corresponding H quantity and unit.
    for gift, kind, n in [(True, 'received_as_gift', 95), (False, 'purchased', 106)]:
        unit, quantity = 'Unit_' + kind, 'Quantity_' + kind
        h = rows[rows.module.eq('h') & rows.Unit_field.eq('ag_h38b').eq(gift)]
        copy = h.dropna(subset=['Seed_copy', 'label']).copy()
        copy['input_obs'] = copy['Seed_copy']
        g = served[served['input'].eq('Seed') & served.Carrier_role.isna()]
        on = ['t', 'i', 'input_obs']
        pairs = copy.merge(g[on + [quantity, unit, 'Derivation']], on=on, validate='one_to_one')
        attached = pairs.loc[pairs[quantity].notna()]
        assert len(attached) == n
        assert attached[unit].eq(attached.label).fillna(False).all()
        assert attached[quantity].eq(attached.Amount).fillna(False).all()
        assert attached.Derivation.str.contains(KEY, regex=False, na=False).all()
