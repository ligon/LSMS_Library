"""GH #2214. Check the reviewed operations independently of the released data."""
from __future__ import annotations

from functools import lru_cache
import re
import warnings

import pandas as pd
import pytest

from lsms_library import s16b_corrections as sc
from lsms_library.derivations import framework_records, resolve_callable
from lsms_library.paths import countries_root

#: The approved lines, counted by wave and operation, written out here and not read from the lists.
COUNTS = {
    ('Benin', '2018-19', 'purchase-in-50kg-sacks'): 10,
    ('Benin', '2018-19', 'purchase-tonne-read-as-litre'): 2,
    ('Benin', '2018-19', 'purchase-unit-read-as-kilogram'): 1,
    ('Benin', '2018-19', 'use-in-50kg-sacks'): 10,
    ('Benin', '2018-19', 'use-tonne-read-as-litre'): 7,
    ('Benin', '2018-19', 'use-unit-read-as-kilogram'): 2,
    ('Benin', '2021-22', 'purchase-in-50kg-sacks'): 11,
    ('Benin', '2021-22', 'purchase-tonne-read-as-litre'): 11,
    ('Benin', '2021-22', 'purchase-unit-read-as-kilogram'): 1,
    ('Benin', '2021-22', 'use-from-plot-sacks'): 2,
    ('Benin', '2021-22', 'use-in-50kg-sacks'): 4,
    ('Benin', '2021-22', 'use-tonne-read-as-litre'): 6,
    ('Benin', '2021-22', 'use-unit-read-as-kilogram'): 3,
    ('Burkina_Faso', '2018-19', 'purchase-in-50kg-sacks'): 39,
    ('Burkina_Faso', '2018-19', 'purchase-tonne-read-as-litre'): 19,
    ('Burkina_Faso', '2018-19', 'purchase-unit-read-as-kilogram'): 7,
    ('Burkina_Faso', '2018-19', 'use-in-50kg-sacks'): 34,
    ('Burkina_Faso', '2018-19', 'use-tonne-read-as-litre'): 5,
    ('Burkina_Faso', '2018-19', 'use-unit-read-as-kilogram'): 4,
    ('Burkina_Faso', '2021-22', 'use-unit-read-as-kilogram'): 1,
    ('CotedIvoire', '2018-19', 'purchase-in-50kg-sacks'): 30,
    ('CotedIvoire', '2018-19', 'purchase-tonne-read-as-litre'): 38,
    ('CotedIvoire', '2018-19', 'purchase-unit-read-as-kilogram'): 2,
    ('CotedIvoire', '2018-19', 'use-in-50kg-sacks'): 8,
    ('CotedIvoire', '2018-19', 'use-tonne-read-as-litre'): 26,
    ('CotedIvoire', '2018-19', 'use-unit-read-as-kilogram'): 3,
    ('CotedIvoire', '2021-22', 'payment-hundredfold'): 1,
    ('CotedIvoire', '2021-22', 'purchase-in-50kg-sacks'): 22,
    ('CotedIvoire', '2021-22', 'purchase-tonne-read-as-litre'): 14,
    ('CotedIvoire', '2021-22', 'purchase-unit-read-as-kilogram'): 1,
    ('CotedIvoire', '2021-22', 'use-in-50kg-sacks'): 23,
    ('CotedIvoire', '2021-22', 'use-tonne-read-as-litre'): 8,
    ('Guinea-Bissau', '2018-19', 'use-tonne-read-as-litre'): 1,
    ('Guinea-Bissau', '2018-19', 'use-unit-read-as-kilogram'): 1,
    ('Mali', '2018-19', 'purchase-in-50kg-sacks'): 68,
    ('Mali', '2018-19', 'purchase-prices-no-other-household'): 1,
    ('Mali', '2018-19', 'use-from-plot-sacks'): 4,
    ('Mali', '2018-19', 'use-in-50kg-sacks'): 54,
    ('Mali', '2018-19', 'use-tonne-read-as-litre'): 7,
    ('Mali', '2018-19', 'use-unit-read-as-kilogram'): 3,
    ('Mali', '2021-22', 'purchase-in-50kg-sacks'): 15,
    ('Mali', '2021-22', 'purchase-prices-no-other-household'): 1,
    ('Mali', '2021-22', 'purchase-tonne-read-as-litre'): 8,
    ('Mali', '2021-22', 'purchase-unit-read-as-kilogram'): 2,
    ('Mali', '2021-22', 'use-from-plot-sacks'): 1,
    ('Mali', '2021-22', 'use-in-50kg-sacks'): 13,
    ('Mali', '2021-22', 'use-unit-read-as-kilogram'): 2,
    ('Senegal', '2018-19', 'purchase-in-50kg-sacks'): 9,
    ('Senegal', '2018-19', 'purchase-unit-read-as-kilogram'): 2,
    ('Senegal', '2018-19', 'use-in-50kg-sacks'): 1,
    ('Senegal', '2018-19', 'use-unit-read-as-kilogram'): 1,
    ('Senegal', '2021-22', 'purchase-in-50kg-sacks'): 6,
    ('Senegal', '2021-22', 'purchase-unit-read-as-kilogram'): 1,
    ('Senegal', '2021-22', 'use-from-plot-sacks'): 2,
    ('Togo', '2018', 'purchase-in-50kg-sacks'): 22,
    ('Togo', '2018', 'purchase-tonne-read-as-litre'): 6,
    ('Togo', '2018', 'purchase-unit-read-as-kilogram'): 4,
    ('Togo', '2018', 'use-in-50kg-sacks'): 7,
    ('Togo', '2018', 'use-tonne-read-as-litre'): 5,
    ('Togo', '2018', 'use-unit-read-as-kilogram'): 1,
    ('Togo', '2021-22', 'purchase-in-50kg-sacks'): 10,
    ('Togo', '2021-22', 'purchase-tonne-read-as-litre'): 6,
    ('Togo', '2021-22', 'purchase-unit-read-as-kilogram'): 5,
    ('Togo', '2021-22', 'use-from-plot-sacks'): 1,
    ('Togo', '2021-22', 'use-in-50kg-sacks'): 8,
    ('Togo', '2021-22', 'use-tonne-read-as-litre'): 5,
    ('Togo', '2021-22', 'use-unit-read-as-kilogram'): 1,
}
COUNTRIES = sorted({c for c, _, _ in COUNTS})
WAVES = sorted({(c, w) for c, w, _ in COUNTS})
def _codes(**kw):
    frame = pd.DataFrame({'grappe': [1, 1, 4], 'menage': [2, 2, 5], 's16bq01': [3, 5, 3],
                          's16bq02': [1, 1, 1], 's16bq03a': [2.0, 4.0, 1.0], 's16bq03b': [2.0, 2.0, 3.0],
                          's16bq08': [1.0, 1.0, 1.0], 's16bq09a': [2.0, 4.0, 1.0],
                          's16bq09b': [2.0, 2.0, 2.0], 's16bq09c': [30000.0, 60000.0, 400.0]})
    for k, v in kw.items():
        frame.loc[0, k] = v
    return frame


def _labels(codes):
    unit = {1: 'Gramme', 2: 'Kilogramme', 3: 'Tonne', 4: 'Litre'}
    out = codes.copy()
    for col in ('s16bq03b', 's16bq09b'):
        out[col] = pd.Categorical(codes[col].map(unit), categories=list(unit.values()))
    return out


def _served(**kw):
    frame = pd.DataFrame({'t': ['2018-19'] * 3, 'i': ['1002', '1002', '4005'],
                          'input': ['Urea', 'NPK', 'Urea'], 'crop': ['(not crop-specific)'] * 3,
                          'u': ['Kilogramme'] * 3, 'Quantity': [2.0, 4.0, 1.0],
                          'Unit_purchased': ['Kg'] * 3,
                          'Quantity_purchased': [100.0, 4.0, 1.0], 'Value_purchased': [30000.0, 60000.0, 400.0]})
    for k, v in kw.items():
        frame.loc[0, k] = v
    return frame.set_index(['t', 'i', 'input', 'crop', 'u'])



def test_frozen_scope():
    """Each approved operation has exactly its reviewed country-wave counts."""
    got = {}
    for (country, wave), (_, grouped) in sc.REVIEWED.items():
        for (op, *_), positions in grouped.items():
            k = country, wave, op
            got[k] = got.get(k, 0) + len(positions)
    assert got == COUNTS and sum(got.values()) == 639
    assert set(sc.SOURCES) == set(sc.REVIEWED) == set(WAVES)


def test_registry_and_pricing():
    from lsms_library.crop_expenditures import PAYMENT_CLASSES, _payment_may_price
    registry = framework_records()
    for op, (side, *_) in sc.OPERATIONS.items():
        key = sc.correction_key(op)
        record = registry[key]
        assert set(record['countries']) == {c for c, w, operation in COUNTS if operation == op}
        assert callable(resolve_callable(record.function))
        assert callable(resolve_callable(record.inputs))
        assert key in PAYMENT_CLASSES
        assert (side == 'used') == (PAYMENT_CLASSES[key] == 'not-a-payment')
    suspicious = sc.correction_key('purchase-prices-no-other-household')
    use = sc.correction_key('use-from-plot-sacks')
    own = sc.correction_key('purchase-in-50kg-sacks')
    series = pd.Series([use, own, own + '+' + use, suspicious, suspicious + '+' + use])
    assert _payment_may_price(series).tolist() == [True, True, True, False, False]


def test_uses_keep_their_distinct_keys():
    assert {op for op, (side, *_) in sc.OPERATIONS.items() if side == 'used'} == {
        'use-in-50kg-sacks', 'use-from-plot-sacks', 'use-unit-read-as-kilogram',
        'use-tonne-read-as-litre'}


def _review(monkeypatch, frame, *groups):
    operations = {key: (1,) for key in groups or [BUY]}
    manifest = (sc._fingerprint(frame, operations), operations)
    monkeypatch.setitem(sc.REVIEWED, ('Xland', '2018-19'), manifest)
    return operations


BUY = ('purchase-in-50kg-sacks', 'Urea', '(not crop-specific)', 2, 'Kilogramme')
USE = ('use-in-50kg-sacks', *BUY[1:])
WHERE = dict(country='Xland', wave='2018-19')


def test_replay_checks_decoded_data_and_returns_original_codes(monkeypatch):
    from lsms_library import local_tools, missing_codes
    missing = _codes(s16bq03a=float('nan'))
    raw = _codes(s16bq03a=999)
    _review(monkeypatch, missing)
    monkeypatch.setitem(sc.SOURCES, ('Xland', '2018-19'), ('Data/b.dta', 'Data/a.dta'))

    def read(path, **kw):
        assert kw['missing_codes'] is False
        return raw

    def decode(source, country, file):
        assert source is raw and country == 'Xland' and file == '2018-19/Data/b.dta'
        return missing, None, []

    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setattr(missing_codes, 'decode', decode)
    result = sc.inputs_for('Xland', '2018-19', BUY[0])
    assert result.s16bq03a.tolist() == [999]
    assert result.s16bq09a.tolist() == [2]


def test_apply_then_stamp(monkeypatch):
    codes = _codes()
    _review(monkeypatch, codes, BUY, USE)
    out, labels, lines = sc.correct_s16b(codes, _labels(codes), **WHERE)
    for col in ('s16bq03a', 's16bq09a'):
        assert out.loc[0, col] == labels.loc[0, col] == 100
        assert codes.loc[0, col] == 2
    pd.testing.assert_frame_equal(out.iloc[1:], codes.iloc[1:])
    assert out.s16bq09c.equals(codes.s16bq09c)
    frame = _served(Quantity=100, Derivation='Xland::plot_inputs::existing')
    stamped = sc.stamp_s16b(frame, lines, **WHERE)
    entry = stamped.iloc[0].Derivation.split('+')
    assert entry == sorted(['Xland::plot_inputs::existing',
                            sc.correction_key(BUY[0]), sc.correction_key(USE[0])])
    assert stamped.Derivation.iloc[1:].isna().all()
    assert frame.iloc[0].Derivation == 'Xland::plot_inputs::existing'


def test_misaligned_labels_and_wrong_served_unit_are_refused(monkeypatch):
    raw = _codes()
    _review(monkeypatch, raw)
    mixed = _labels(raw).iloc[[1, 0, 2]].reset_index(drop=True)
    with pytest.raises(sc.S16bCorrectionError, match='labels do not match'):
        sc.correct_s16b(raw, mixed, **WHERE)
    _, lines = sc.correct_s16b(raw, **WHERE)
    with pytest.raises(sc.S16bCorrectionError, match='Unit_purchased'):
        sc.stamp_s16b(_served(Unit_purchased='Tonne'), lines, **WHERE)


def test_uncovered_earlier_wave_does_not_read_a_later_round():
    inputs = sc.inputs_purchase_in_50kg_sacks('Mali', wave='2014-15')
    assert inputs.empty and inputs.index.names == ['t', 'i', 'input', 'crop']


def test_use_unit_comes_from_the_local_label(monkeypatch):
    raw = _codes(s16bq03b=3)
    _review(monkeypatch, raw, ('use-unit-read-as-kilogram', *BUY[1:]))
    result, labels, _ = sc.correct_s16b(raw, _labels(raw), **WHERE)
    assert result.loc[0, 's16bq03b'] == 2
    assert labels.loc[0, 's16bq03b'] == 'Kilogramme'


@pytest.mark.parametrize('field', sc._CHECK)
def test_change_in_any_selected_answer_stops_the_build(monkeypatch, field):
    raw = _codes()
    _review(monkeypatch, raw)
    raw.loc[0, field] += 1
    with pytest.raises(sc.S16bCorrectionError, match='changed'):
        sc.correct_s16b(raw, **WHERE)


def test_reordered_repeated_absent_or_unapplied(monkeypatch):
    raw = _codes()
    instructions = _review(monkeypatch, raw)
    with pytest.raises(sc.S16bCorrectionError, match='changed'):
        sc.correct_s16b(raw.iloc[::-1], **WHERE)
    with pytest.raises(sc.S16bCorrectionError, match='outside'):
        sc.correct_s16b(raw.iloc[:0], **WHERE)
    with pytest.raises(sc.S16bCorrectionError, match='2 lines'):
        sc.correct_s16b(pd.concat([raw, raw.iloc[:1]]), **WHERE)
    instructions[BUY] = (2,)
    with pytest.raises(sc.S16bCorrectionError, match='changed'):
        sc.correct_s16b(raw, **WHERE)
    raw = _codes(s16bq02=2)
    _review(monkeypatch, raw)
    with pytest.raises(sc.S16bCorrectionError, match='applied'):
        sc.correct_s16b(raw, **WHERE)


def test_invalid_operation_or_unit(monkeypatch):
    raw = _codes()
    for op, message in [(('unknown', *BUY[1:]), 'unknown'),
                        ((*BUY[:-1], 'Litre'), 'target unit'),
                        (('purchase-tonne-read-as-litre', *BUY[1:3], 4, 'Litre'), 'Tonne')]:
        _review(monkeypatch, raw, op)
        with pytest.raises(sc.S16bCorrectionError, match=message):
            sc.correct_s16b(raw, **WHERE)
    _review(monkeypatch, raw, BUY, ('purchase-unit-read-as-kilogram', *BUY[1:]))
    with pytest.raises(sc.S16bCorrectionError, match='two operations'):
        sc.correct_s16b(raw, **WHERE)


@pytest.mark.parametrize('op,factor', [('payment-hundredfold', .01),
                                       ('purchase-prices-no-other-household', 1.)])
def test_payment_or_mark(monkeypatch, op, factor):
    raw = _codes()
    _review(monkeypatch, raw, (op, *BUY[1:3], 0, ''))
    out, lines = sc.correct_s16b(raw, **WHERE)
    assert out.loc[0, 's16bq09c'] == raw.loc[0, 's16bq09c'] * factor
    frame = _served(Value_purchased=out.loc[0, 's16bq09c'])
    assert sc.stamp_s16b(frame, lines, **WHERE).iloc[0].Derivation == sc.correction_key(op)


@pytest.mark.parametrize('amount,code,unit,gift,valid', [
    (2., 3, 'Sac', 2, True), (2., 3, '3. Sac', 2, True),
    (3., 3, 'Sac', 2, False), (2., 3, 'Sachet', 2, False),
    (2., 3, 'Sacoche', 2, False), (2., 3, 'Sac de 25 kg', 2, False),
    (2., 1, 'Sac', 2, False), (2., 3, 'Sac', 1, False),
])
def test_plot_sacks_require_agreement(monkeypatch, amount, code, unit, gift, valid):
    from lsms_library import local_tools
    raw = _codes(s16bq05=gift)
    _review(monkeypatch, raw, ('use-from-plot-sacks', *BUY[1:]))
    monkeypatch.setitem(sc.SOURCES, ('Xland', '2018-19'), ('b', 'a'))
    plots = pd.DataFrame({'grappe': [1], 'menage': [2], 's16aq29a1': [amount], 's16aq29a2': [code]})

    def read(path, convert_categoricals):
        return plots.assign(s16aq29a2=unit) if convert_categoricals else plots

    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    if valid:
        out, _ = sc.correct_s16b(raw, **WHERE)
        assert out.loc[0, 's16bq03a'] == 100
    else:
        with pytest.raises(sc.S16bCorrectionError, match='plot sacks'):
            sc.correct_s16b(raw, **WHERE)


@pytest.mark.parametrize('field', ['grappe', 'menage', 's16aq29a1'])
def test_plot_sacks_require_the_same_plot_order(monkeypatch, field):
    from lsms_library import local_tools
    numbers = pd.DataFrame({'grappe': [1, 2], 'menage': [3, 4], 's16aq29a1': [1., 2.]})
    labels = numbers.copy()
    labels[field] = labels[field].iloc[::-1].to_numpy()

    def read(path, convert_categoricals):
        return labels if convert_categoricals else numbers

    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    with pytest.raises(sc.S16bCorrectionError, match=field):
        sc._plot_pair('a', ['a'])


def test_only_the_household_row_is_stamped_and_keeps_raw_transport(monkeypatch):
    raw = _codes()
    _review(monkeypatch, raw)
    _, lines = sc.correct_s16b(raw, **WHERE)
    frame = _served(s16bq09a=100)
    frame = pd.concat([frame, frame], keys=['Farm-level', 'plot-1'], names=['plot_id'])
    stamped = sc.stamp_s16b(frame, lines, **WHERE)
    assert stamped.Derivation.notna().sum() == 1
    assert stamped.s16bq09a.iloc[0] == 2
    assert stamped.xs('plot-1').Derivation.isna().all()
    assert stamped.s16bq09a.iloc[3] == 100


def test_fail_closed_at_serve(monkeypatch):
    raw = _codes()
    _review(monkeypatch, raw)
    _, lines = sc.correct_s16b(raw, **WHERE)
    for frame in (_served(Quantity_purchased=2), _served().iloc[1:],
                  pd.concat([_served(), _served()])):
        with pytest.raises(sc.S16bCorrectionError):
            sc.stamp_s16b(frame, lines, **WHERE)



@lru_cache(maxsize=None)
def _reviewed(country, wave):
    return sc.corrections(country, wave)


def _all_lines():
    return pd.concat([_reviewed(c, w).assign(country=c) for c, w in WAVES], ignore_index=True)


_BUILT = {}


def _plot_inputs(country):
    if country not in _BUILT:
        import lsms_library as ll
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            c = ll.Country(country)
            _BUILT[country] = (c, c.plot_inputs())
    return _BUILT[country]


def _keys(served):
    return served['Derivation'].astype('string').fillna('').str.split('+')


@pytest.mark.requires_s3
class TestReleased:


    def test_the_ten_sack_totals_and_two_exclusions(self):
        lines = _all_lines()
        ten = lines[lines.operation == 'use-from-plot-sacks']
        assert len(ten) == 10
        assert (ten.corrected_number == 50 * ten.plot_sacks).all()
        assert (ten.plot_sacks == ten.s16bq09a).all()
        mark = lines[lines.operation == 'purchase-prices-no-other-household']
        assert sorted(mark.wave) == ['2018-19', '2021-22']
        assert (mark.country == 'Mali').all()
        # Leave the general Sac Gros question in Senegal to GH #2485.
        sen = _reviewed('Senegal', '2021-22')
        use = sen[sen.operation.str.startswith('use')]
        assert len(use) == 2 and use.s16bq03b.eq(2).all()
        assert use.corrected_unit.eq(1).all()

    def test_every_number_is_the_operation_of_the_filed_answers(self):
        lines = _all_lines()
        for op, frame in lines.groupby('operation'):
            if op in ('purchase-in-50kg-sacks',):
                assert (frame['corrected_number'] == 50 * frame['s16bq09a']).all()
            elif op == 'use-in-50kg-sacks':
                assert (frame['corrected_number'] == 50 * frame['s16bq03a']).all()
            elif op in ('purchase-unit-read-as-kilogram', 'purchase-tonne-read-as-litre'):
                assert (frame['corrected_number'] == frame['s16bq09a']).all()
            elif op in ('use-unit-read-as-kilogram', 'use-tonne-read-as-litre'):
                assert (frame['corrected_number'] == frame['s16bq03a']).all()
            elif op == 'payment-hundredfold':
                assert (frame['corrected_number'] == frame['s16bq09c'] / 100).all()
            # the litre operations act on a "Tonne", code 3, only
            if op.endswith('read-as-litre'):
                side = 's16bq09b' if op.startswith('purchase') else 's16bq03b'
                assert (frame[side] == 3).all()

    def test_no_cote_d_ivoire_line_is_a_2463_pin(self):
        names = resolve_callable(
            'lsms_library.countries.CotedIvoire._.cotedivoire:derive_fertilizer_payment_at_sack_price').__globals__
        pins = {(w, g, m, c) for table in (names['HERBICIDE_PURCHASES'], names['SACK_PRICE_PAYMENTS'])
                for w, lines in table.items() for g, m, c, *_ in lines}
        lines = _all_lines()
        civ = lines[lines['country'] == 'CotedIvoire']
        assert not pins & set(zip(civ['wave'], civ['grappe'], civ['menage'], civ['s16bq01']))

    @pytest.mark.parametrize('country,wave', WAVES)
    def test_the_listed_lines_hold_their_filed_answers(self, country, wave):
        from lsms_library.local_tools import get_dataframe
        path = str(countries_root() / country / wave / sc.SOURCES[(country, wave)][0])
        codes = get_dataframe(path, convert_categoricals=False)
        labels = get_dataframe(path, convert_categoricals=True)
        out, out_labels, lines = sc.correct_s16b(codes, labels, country=country, wave=wave)
        changed = (out[list(sc.FILED)].fillna(-1) != codes[list(sc.FILED)].fillna(-1)).any(axis=1)
        moving = lines[lines['operation'] != 'purchase-prices-no-other-household']
        assert int(changed.sum()) == moving[['grappe', 'menage', 's16bq01']].drop_duplicates().shape[0]
        # no new unit label: every corrected unit label is one the column already carries
        for unit in ('s16bq03b', 's16bq09b'):
            assert set(out_labels[unit].dropna().astype(str)) <= set(labels[unit].dropna().astype(str))

    @pytest.mark.parametrize('country', COUNTRIES)
    def test_exactly_the_listed_rows_carry_the_keys(self, country):
        _, served = _plot_inputs(country)
        keys = _keys(served)
        got = {}
        for t, k in zip(served.index.get_level_values('t'), keys):
            for key in k:
                if key.startswith('::plot_inputs::') and key.split('::')[-1] in sc.OPERATIONS:
                    op = key.split('::')[-1]
                    got[(country, t, op)] = got.get((country, t, op), 0) + 1
        assert got == {k: v for k, v in COUNTS.items() if k[0] == country}

    @pytest.mark.parametrize('country', COUNTRIES)
    def test_the_served_rows_hold_the_corrected_values(self, country):
        """Each listed line, located through derivation_inputs (which walks i to the served id),
        is one served row carrying its key, with the corrected number and unit."""
        c, served = _plot_inputs(country)
        flat = served.reset_index()
        if 'plot_id' in flat:
            flat = flat[flat['plot_id'] == 'Farm-level']
        keys = flat['Derivation'].astype('string').fillna('').str.split('+') if 'Derivation' in flat else pd.Series([[]] * len(flat), index=flat.index)
        lines = pd.concat([_reviewed(country, w) for cc, w in WAVES if cc == country])
        for op in sorted(set(lines['operation'])):
            key = sc.correction_key(op)
            with warnings.catch_warnings():
                warnings.simplefilter('ignore')
                inputs = c.derivation_inputs(key).reset_index()
            want = lines[lines['operation'] == op].set_index(['wave', 'grappe', 'menage', 's16bq01'])
            candidates = flat[keys.map(lambda k: key in k)]
            for row in inputs.itertuples(index=False):
                hit = candidates[(candidates.t == row.t) & (candidates.i == row.i)
                                 & (candidates.input == row.input) & (candidates.crop == row.crop)]
                assert len(hit) == 1, (country, op, len(hit))
                served_row = hit.iloc[0]
                listed = want.loc[(row.t, int(row.grappe), int(row.menage), int(row.s16bq01))]
                target = sc.OPERATIONS[op][1]
                if target is not None:
                    assert served_row[sc.SERVED[target]] == pytest.approx(float(listed['corrected_number']))
                if op.startswith('use') and not op.endswith('as-litre'):
                    assert re.match(r'(?i)^(\d+\.\s*)?(kg|kilogramme|quilograma)$', str(served_row['u'])), served_row['u']
                if op.startswith('purchase') and op.endswith('as-kilogram') or op == 'purchase-in-50kg-sacks':
                    assert re.match(r'(?i)^(\d+\.\s*)?(kg|kilogramme|quilograma)$',
                                    str(served_row['Unit_purchased'])), served_row['Unit_purchased']
                if op.endswith('as-litre'):
                    unit = served_row['u' if op.startswith('use') else 'Unit_purchased']
                    assert re.match(r'(?i)^(litre|litro)$', str(unit)), unit

    @pytest.mark.parametrize('op', sorted(sc.OPERATIONS))
    def test_derivation_inputs_return_the_filed_answers(self, op):
        for country in COUNTRIES:
            lines = pd.concat([_reviewed(c, w) for c, w in WAVES if c == country])
            lines = lines[lines['operation'] == op]
            if lines.empty:
                continue
            c, _ = _plot_inputs(country)
            with warnings.catch_warnings():
                warnings.simplefilter('ignore')
                inputs = c.derivation_inputs(sc.correction_key(op))
            assert list(inputs.index.names) == ['t', 'i', 'input', 'crop']
            assert set(framework_records()[sc.correction_key(op)]['raw_variables']) <= set(inputs.columns)
            assert len(inputs) == len(lines)
            # the operated answer as filed (inputs are read natively, codes included)
            col = sc.OPERATIONS[op][1] or 's16bq09c'
            got = sorted(zip(inputs['grappe'].astype(int), inputs['menage'].astype(int),
                             inputs['s16bq01'].astype(int), inputs[col].astype(float)))
            want = sorted(zip(lines['grappe'].astype(int), lines['menage'].astype(int), lines['s16bq01'].astype(int),
                              lines[col].astype(float)))
            assert got == want, (country, op)

    def test_replay_the_ten_plot_sums_from_all_filed_answers(self):
        from lsms_library.local_tools import get_dataframe

        key = '::plot_inputs::use-from-plot-sacks'
        cases = [(c, w) for c, w, op in COUNTS if op == 'use-from-plot-sacks']
        count, plots, positives = 0, 0, 0
        for country, wave in cases:
            c, table = _plot_inputs(country)
            flat = table.reset_index()
            if 'plot_id' in flat:
                flat = flat[flat.plot_id == 'Farm-level']
            inputs = c.derivation_inputs(key, wave=wave)
            source = countries_root() / country / wave / sc.SOURCES[country, wave][1]
            raw = get_dataframe(str(source), convert_categoricals=False, missing_codes=False)
            for (t, i, name, crop), row in inputs.iterrows():
                assert t == wave and row.s16bq05 == 2
                hit = raw.grappe.eq(row.grappe) & raw.menage.eq(row.menage)
                positions = [k for k, yes in enumerate(hit, 1) if yes]
                assert tuple(positions) == row.s16a_record
                for x in 'abcd':
                    for j in (1, 2):
                        field = f's16aq29{x}{j}'
                        want = raw.loc[hit, field].reset_index(drop=True)
                        pd.testing.assert_series_equal(pd.Series(row[field]), want, check_dtype=False,
                                                       check_names=False, check_exact=True)
                x = {3: 'a', 4: 'b', 5: 'c', 6: 'd'}[row.s16bq01]
                used = [n for n, u in zip(row[f's16aq29{x}1'], row[f's16aq29{x}2'])
                        if pd.notna(n) and n > 0 and u == 3]
                assert sum(used) == row.s16bq09a
                match = flat.t.eq(t) & flat.i.eq(i) & flat.input.eq(name) & flat.crop.eq(crop)
                assert flat.loc[match, 'Quantity'].tolist() == [50 * sum(used)]
                count += 1
                plots += len(positions)
                positives += len(used)
        assert (count, plots, positives) == (10, 24, 14)
