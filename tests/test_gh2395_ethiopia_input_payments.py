"""GH #2395 step 1 -- Ethiopia ``plot_inputs.Value_purchased``: what the ESS records was paid.

Seed (section 5 Q8, Q7 from 2018-19) in all five waves; Urea, DAP, NPS and other inorganic
fertilizer (section 3, per field) from 2013-14.  In Birr: a blank is NA, a recorded 0 is 0, an
answer that is not a number is NA.  A payment is not masked by the purchase flag.  A fertilizer
payment above 0 is served even with nothing beside it; a seed payment admits no plot row.  A 2013-14-and-later seed purchase is per (holder, crop) with no field.  It is
on the plot row where that holder grows the crop on exactly one plot, and otherwise on one
``Farm-level`` row per household and crop (ruling of 2026-12-24).  Payments 100 times too
large, fertilizer in three waves and seed in 2015-16, are divided by 100 and keyed.

``TestConfig`` and ``TestSynthetic`` read no survey file.  ``TestReleased``
(``requires_s3``) recomputes every served payment of every wave from the released files,
without the builder: the one-plot rule and the row it lands on are derived again here.
"""
from __future__ import annotations

import ast
import importlib.util
import os
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ROOT = countries_root() / 'Ethiopia'

# wave -> (section 5 crop, payment, field-level?), (section 4 crop, dropped-row column),
# {fertilizer: (used, kg, purchased kg, payment)}.  Typed from the questionnaires.
SEED = {'2011-12': ('crop_code', 'pp_s5q08', True),
        '2013-14': ('crop_code', 'pp_s5q08', False),
        '2015-16': ('crop_code', 'pp_s5q08', False),
        '2018-19': ('s5q0B', 's5q07', False),
        '2021-22': ('s5q0B', 's5q07', False)}
PLANTED = {'2013-14': ('crop_code', None), '2015-16': ('crop_code', None),
           '2018-19': ('s4q01b', 's4q15'), '2021-22': ('s4q01b', 's4q15')}
OTHER = 'Other Inorganic Fertilizer'
_LATE = {name: (f's3q{n}', f's3q{n}a', f's3q{n}c', f's3q{n}d')
         for name, n in (('Urea', 21), ('DAP', 22), ('NPS', 23), (OTHER, 24))}
FERTILIZER = {
    '2011-12': {},
    '2013-14': {'Urea': ('pp_s3q15', 'pp_s3q16_a', 'pp_s3q16c', 'pp_s3q16d'),
                'DAP': ('pp_s3q18', 'pp_s3q19_a', 'pp_s3q19c', 'pp_s3q19d')},
    '2015-16': {'Urea': ('pp_s3q15', 'pp_s3q16', 'pp_s3q16c', 'pp_s3q16d'),
                'DAP': ('pp_s3q18', 'pp_s3q19', 'pp_s3q19c', 'pp_s3q19d'),
                'NPS': ('pp_s3q20a_1', 'pp_s3q20a_2', 'pp_s3q20a_4', 'pp_s3q20a_5'),
                OTHER: ('pp_s3q20a', 'pp_s3q20a_7', 'pp_s3q20b_1', 'pp_s3q20c')},
    '2018-19': _LATE, '2021-22': _LATE}
WAVES = list(SEED)
# 2018-19 ships s3q21d as text; these five answers are not numbers.
NOT_NUMBERS = {'21o', '6o', '15o', '6,3', '2o'}
KEY = 'Ethiopia::plot_inputs::payment-hundredfold'
# Payments divided by 100: (wave, input) -> (lines, Birr as released).
HUNDREDFOLD = {('2013-14', 'Urea'): (7, 145600.0), ('2013-14', 'DAP'): (1, 6400.0),
               ('2015-16', 'Urea'): (19, 385834.0), ('2015-16', 'DAP'): (1, 4646.68),
               ('2015-16', 'NPS'): (56, 1272106.0), ('2018-19', 'DAP'): (4, 28320.0)}
SEED_KEY = 'Ethiopia::plot_inputs::seed-payment-hundredfold'
GRAMS_KEY = 'Ethiopia::plot_inputs::seed-purchase-grams-tenfold'
# Seed payments of 2015-16 divided by 100: (holder, crop code, Birr as released).
SEED_HUNDREDFOLD = {
    ('0103010020403201', 8, 10800.0), ('0401130050103201', 2, 66000.0), ('0401130050103201', 15, 2400.0),
    ('0401130050106201', 2, 17068.0), ('0401130050106201', 3, 6000.0), ('0401130050106201', 7, 19200.0),
    ('0401130050106201', 25, 4000.0), ('0401160010303001', 38, 350.0), ('0403020180307901', 2, 7250.0),
    ('0404100070100201', 2, 19475.0), ('0404100070102302', 2, 66302.0), ('0404100070102302', 8, 44400.0),
    ('0404100070109101', 2, 11250.0), ('0404100070114901', 64, 1200.0), ('0404100070117005', 2, 8170.0),
    ('0405120010425301', 1, 300.0), ('0414050190609301', 7, 12768.0), ('0414050190609301', 19, 375.0),
    ('0417030190117301', 2, 6960.0), ('0417030190122301', 2, 4624.0), ('0710030100107101', 6, 1350.0)}
# Also priced above 30 times the usual, and served as recorded: {(wave, input, plot): Birr}.
LEFT = {('2013-14', 'DAP', '0303030240403701_2_1'): 472.0,
        ('2015-16', 'DAP', '0302040090601301_3_1'): 163.0,
        ('2018-19', 'NPS', '07160108880490406001_1_5'): 1240.0,
        ('2021-22', 'Urea', '13010308880021109901_2_6'): 1300.0,
        ('2021-22', 'NPS', '07030208880070100601_2_3'): 9000.0}
# Section 5: household, purchase answer, kg bought (and grams).
SECTION5 = {'2011-12': ('household_id', 'pp_s5q03', 'pp_s5q05_a', 'pp_s5q05_b'),
            '2013-14': ('household_id2', 'pp_s5q03', 'pp_s5q05_a', 'pp_s5q05_b'),
            '2015-16': ('household_id2', 'pp_s5q03', 'pp_s5q05_a', 'pp_s5q05_b'),
            '2018-19': ('household_id', 's5q02', 's5q04', None),
            '2021-22': ('household_id', 's5q02', 's5q04', None)}


def _module():
    spec = importlib.util.spec_from_file_location('_eth2395', ROOT / '_' / 'ethiopia.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TestConfig:

    def test_declared_optional_float(self):
        spec = load_yaml(ROOT / '_' / 'data_scheme.yml')['Data Scheme']['plot_inputs']
        assert spec['Value_purchased'] == {'type': 'float', 'optional': True}

    def test_monetary(self):
        from lsms_library import currency
        assert 'Value_purchased' in currency._DEFAULT_MONETARY['plot_inputs']

    @pytest.mark.parametrize('wave', WAVES)
    def test_each_driver_names_exactly_these_payments(self, wave):
        tree = ast.parse((ROOT / wave / '_' / 'plot_inputs.py').read_text(encoding='utf-8'))
        named = {k.arg: k.value.value for n in ast.walk(tree) if isinstance(n, ast.Call)
                 for k in n.keywords if k.arg and k.arg.endswith('purch_value')}
        want = {f'{name.split()[0].lower()}_purch_value': v[3] for name, v in FERTILIZER[wave].items()}
        assert named == {'p_purch_value': SEED[wave][1], **want}

    def test_the_correction_table_and_the_registry_name_the_same_waves(self):
        table = _module().PAYMENT_HUNDREDFOLD
        assert {(w, k): n for w, x in table.items() for k, n in x.items()} == {
            k: n for k, (n, _) in HUNDREDFOLD.items()}
        entry = load_yaml(ROOT / '_' / 'derivations.yml')[KEY]
        assert set(entry['waves']) == set(table) and entry['columns'] == ['Value_purchased']
        assert KEY == _module().PAYMENT_HUNDREDFOLD_KEY
        entry = load_yaml(ROOT / '_' / 'derivations.yml')[SEED_KEY]
        assert entry['waves'] == ['2015-16'] and entry['columns'] == ['Value_purchased']
        assert _module().SEED_PAYMENT_HUNDREDFOLD == {'2015-16': len(SEED_HUNDREDFOLD)}
        assert SEED_KEY == _module().SEED_PAYMENT_HUNDREDFOLD_KEY

    @pytest.mark.parametrize('wave', WAVES)
    def test_every_wave_with_fertilizer_payments_is_checked(self, wave):
        # A driver that named a payment and not the EA would skip the check without a word.
        tree = ast.parse((ROOT / wave / '_' / 'plot_inputs.py').read_text(encoding='utf-8'))
        named = {k.arg: ast.unparse(k.value) for n in ast.walk(tree) if isinstance(n, ast.Call)
                 for k in n.keywords if k.arg}
        eth = _module()
        want = {}
        if FERTILIZER[wave]:
            want['ea_id'] = repr('ea_id2' if wave == '2013-14' else 'ea_id')
        for arg, table in (('hundredfold', 'PAYMENT_HUNDREDFOLD'), ('hundredfold_left', 'PAYMENT_HUNDREDFOLD_LEFT')):
            if wave in getattr(eth, table):
                want[arg] = f"{table}.get('{wave}')"
        if wave == '2015-16':
            want['seed_hundredfold'] = "SEED_PAYMENT_HUNDREDFOLD['2015-16']"
        assert {k: v for k, v in named.items() if k == 'ea_id' or 'hundredfold' in k} == want


@pytest.fixture
def eth(monkeypatch):
    mod = _module()
    monkeypatch.setattr(mod, '_eth_crop_label_map_for_wave', lambda t: {1: 'Maize', 2: 'Teff'})
    return mod


def _seed(eth, lines, fields=(1,), planted=True, direct=False):
    """``lines`` = [(flag, kg, paid)] of holder 7's crop 1; planted on ``fields``."""
    n = len(lines)
    planting = pd.DataFrame({'hh': ['H'] * len(fields), 'holder_id': [7] * len(fields),
                             'parcel_id': 1, 'field_id': list(fields), 'crop': 1,
                             'qty': 4.0 if planted else np.nan})
    seeds = pd.DataFrame({'hh': ['H'] * n, 'holder_id': 7, 'parcel_id': 1,
                          'field_id': range(1, n + 1), 'crop': 1,
                          'bought': [x[0] for x in lines], 'kg': [x[1] for x in lines],
                          'paid': [x[2] for x in lines]})
    cm = dict(hhid='hh', holder_id='holder_id', parcel_id='parcel_id', field_id='field_id',
              seed_src='planting', seed_crop_code='crop', seed_qty='qty',
              p_holder_id='holder_id', p_crop_code='crop', p_purch_flag='bought',
              p_purch_qty='kg', p_purch_value='paid')
    if direct:
        cm.update(p_field_id='field_id', p_parcel_id='parcel_id')
    return eth.plot_inputs_for_wave('2013-14', None, planting, seeds, cm)


def _fertilizer(eth, used, kg, bought, paid):
    roster = pd.DataFrame({'hh': ['H'], 'holder_id': [7], 'parcel_id': [1], 'field_id': [1],
                           'used': [used], 'kg': [kg], 'bought': [bought], 'paid': [paid]})
    return eth.plot_inputs_for_wave('2013-14', roster, _planting(), None, dict(
        hhid='hh', holder_id='holder_id', parcel_id='parcel_id', field_id='field_id',
        seed_src='planting', seed_crop_code='crop', seed_qty='qty',
        urea_used='used', urea_kg='kg', urea_purch_kg='bought', urea_purch_value='paid'))


def _planting():
    return pd.DataFrame({'hh': ['H'], 'holder_id': [7], 'parcel_id': [1], 'field_id': [1],
                         'crop': [1], 'qty': [4.0]})


class TestSynthetic:

    def test_only_corroborated_grams_are_scaled(self):
        from lsms_library.derivations import records_for, resolve_callable

        entry = records_for('Ethiopia', 'plot_inputs')[GRAMS_KEY]
        infer = resolve_callable(entry.function)
        with pytest.raises(ValueError, match='2011-12'):
            resolve_callable(entry.inputs)(wave='2013-14')
        base = dict(pp_s5q03=1, pp_s5q05_a=3, pp_s5q05_b=25,
                    pp_s5q13=2, pp_s5q14_a=0, pp_s5q14_b=None,
                    pp_s5q17=2, pp_s5q18_a=None, pp_s5q18_b=0,
                    pp_s5q19_a=3, pp_s5q19_b=250)
        positives = [base, dict(base, pp_s5q05_a=None, pp_s5q19_a=0),
                     dict(base, pp_s5q05_a=0, pp_s5q19_a=None),
                     dict(base, pp_s5q05_a=None, pp_s5q19_a=None)]
        # Matching grams do not imply an equal purchase if another source
        # contributed, the sourcing answers are unknown, or the kg differ.
        exclusions = [
            {k: answer} for k, answers in [('pp_s5q03', [None, 2]),
                                          ('pp_s5q13', [None, 1]), ('pp_s5q17', [None, 1])]
            for answer in answers
        ] + [{k: 1} for k in ('pp_s5q14_a', 'pp_s5q14_b', 'pp_s5q18_a', 'pp_s5q18_b')] + [
            {'pp_s5q05_a': None}, {'pp_s5q19_a': 4}, {'pp_s5q19_b': None},
            {'pp_s5q05_b': None}, {'pp_s5q19_b': 25}, {'pp_s5q19_b': 249},
            {'pp_s5q05_b': 0, 'pp_s5q19_b': 0}, {'pp_s5q05_b': 100, 'pp_s5q19_b': 1000},
            {'pp_s5q05_b': 2.5, 'pp_s5q19_b': 25},
        ]
        raw = pd.DataFrame(positives + [dict(base, **r) for r in exclusions], dtype='Float64')
        raw.index += 100
        before = raw.copy()
        result = infer(raw)
        assert result.index.equals(raw.index)
        assert result.iloc[:4].tolist() == [3.25, 0.25, 0.25, 0.25]
        assert result.iloc[4:].isna().all()
        pd.testing.assert_frame_equal(raw, before)

    @pytest.mark.parametrize('lines,want', [
        ([(1, 5.0, 60.0)], 60.0),
        ([(1, 5.0, 0.0)], 0.0),                       # a recorded zero is a zero
        ([(1, 5.0, None)], None),                     # a blank is not
        ([(1, 5.0, None), (1, 2.0, None)], None),
        ([(1, 5.0, 60.0), (1, 2.0, 30.0)], 90.0),     # two varieties, one plot
        ([(1, None, 60.0)], 60.0),                    # no quantity: still what was paid
        ([(2, 5.0, 60.0)], 60.0),                     # a contradicting No does not blank it
        ([(1, 5.0, 9999.0)], 9999.0),                 # nor does a value look like a code
    ])
    def test_seed_payment(self, eth, lines, want):
        got = _seed(eth, lines)['Value_purchased']
        assert got.dtype == pd.Float64Dtype() and len(got) == 1
        assert (pd.isna(got.iloc[0]) if want is None else got.iloc[0] == want)

    def test_a_purchase_for_several_plots_is_served_once(self, eth):
        out = _seed(eth, [(1, 5.0, 60.0), (1, 2.0, None)], fields=(1, 2))
        farm = out.index.get_level_values('plot_id') == 'Farm-level'
        assert farm.tolist().count(True) == 1 and len(out) == 3
        assert out[~farm][['Purchased', 'Quantity_purchased', 'Value_purchased']].isna().all(axis=None)
        row = out[farm].iloc[0]
        assert (row['Purchased'], row['Quantity_purchased'], row['Value_purchased'], row['u']) == (
            True, 7.0, 60.0, 'Kg')
        assert row[['Quantity', 'Improved', 'Applied', 'Derivation']].isna().all()

    @pytest.mark.parametrize('line,served', [
        ((2, None, None), None), ((2, None, 0.0), None), ((2, 0.0, 0.0), None),    # did not buy: no row
        ((None, None, None), None), ((None, 0.0, 0.0), None),
        ((2, None, 60.0), (False, 0.0, 60.0)),              # a payment beside a No is kept
        ((2, 5.0, 60.0), (False, 5.0, 60.0)),               # and so are the kilograms
        ((2, 5.0, None), (False, 5.0, None)), ((2, 5.0, 0.0), (False, 5.0, 0.0)),
        ((None, 5.0, None), (None, 5.0, None)),
        ((1, None, None), (True, None, None)),              # bought, amounts missing
        ((1, 0.0, 0.0), (True, 0.0, 0.0)),
    ])
    def test_which_lines_make_a_farm_level_row(self, eth, line, served):
        out = _seed(eth, [line], fields=(1, 2))
        farm = out[out.index.get_level_values('plot_id') == 'Farm-level']
        got = [tuple(None if pd.isna(x) else x for x in row) for row in
               farm[['Purchased', 'Quantity_purchased', 'Value_purchased']].itertuples(index=False)]
        assert got == ([] if served is None else [served])

    def test_a_yes_and_a_no_for_one_crop_are_a_yes(self, eth):
        out = _seed(eth, [(1, 5.0, 60.0), (2, None, 9.0)], fields=(1, 2)).xs('Farm-level', level='plot_id')
        assert out[['Purchased', 'Quantity_purchased', 'Value_purchased']].iloc[0].tolist() == [True, 5.0, 69.0]

    @pytest.mark.parametrize('direct', [False, True])
    @pytest.mark.parametrize('kg,served', [(5.0, 5.0), (0.0, 0.0), (None, 0.0)])
    def test_kilograms_beside_a_no_are_served_on_a_plot_row_too(self, eth, kg, served, direct):
        row = _seed(eth, [(2, kg, None)], direct=direct)
        assert row[['Purchased', 'Quantity_purchased']].values.tolist() == [[False, served]]

    def test_two_holders_of_a_household_share_one_farm_level_row(self, eth):
        planting = pd.DataFrame({'hh': 'H', 'holder_id': [7, 7, 8, 8], 'parcel_id': 1,
                                 'field_id': [1, 2, 3, 4], 'crop': 1, 'qty': 4.0})
        seeds = pd.DataFrame({'hh': 'H', 'holder_id': [7, 8], 'crop': 1, 'bought': 1,
                              'kg': [5.0, 2.0], 'paid': [60.0, 30.0]})
        out = eth.plot_inputs_for_wave('2013-14', None, planting, seeds, dict(
            hhid='hh', holder_id='holder_id', parcel_id='parcel_id', field_id='field_id',
            seed_src='planting', seed_crop_code='crop', seed_qty='qty', p_holder_id='holder_id',
            p_crop_code='crop', p_purch_flag='bought', p_purch_qty='kg', p_purch_value='paid'))
        farm = out.xs('Farm-level', level='plot_id')
        assert len(farm) == 1 and farm[['Quantity_purchased', 'Value_purchased']].iloc[0].tolist() == [7, 90]

    def test_a_purchase_with_no_plot_row_is_served(self, eth):
        seeds = pd.DataFrame({'hh': ['H'], 'holder_id': 7, 'crop': 2, 'bought': 1, 'kg': 5.0, 'paid': 60.0})
        out = eth.plot_inputs_for_wave('2013-14', None, _planting(), seeds, dict(
            hhid='hh', holder_id='holder_id', parcel_id='parcel_id', field_id='field_id',
            seed_src='planting', seed_crop_code='crop', seed_qty='qty', p_holder_id='holder_id',
            p_crop_code='crop', p_purch_flag='bought', p_purch_qty='kg', p_purch_value='paid'))
        assert out['Value_purchased'].dropna().to_dict() == {
            ('2013-14', 'H', 'Farm-level', 'Seed', 'Teff'): 60.0}

    @pytest.mark.parametrize('paid,bought,used,want', [
        (1450.0, 1.0, 1.0, 14.5),        # 100 times
        (145.0, 1.0, 1.0, 145.0),        # 10 times: left
        (400.0, 1.0, 1.0, 400.0),        # 40 times: not near the usual price either way
        (3000.0, 1.0, 1.0, 3000.0),      # 300 times
        (140.0, 0.1, 10.0, 140.0),       # the kg bought are 100 times too small
        (0.0, 1.0, 1.0, 0.0), (None, 1.0, 1.0, None), (1450.0, 0.0, 1.0, 1450.0),
    ])
    def test_the_hundredfold_rule(self, eth, paid, bought, used, want):
        n = 9
        out, hit = eth.derive_payment_hundredfold(
            [10.0] * n + [paid], [1.0] * n + [bought], [1.0] * n + [used], ['a'] * n + ['b'],
            list(range(n + 1)))
        assert hit.tolist() == [False] * n + [want == 14.5] and list(out[:n]) == [10.0] * n
        assert pd.isna(out[n]) if want is None else out[n] == want

    @pytest.mark.parametrize('ea,holder,hit', [('a', 1, True), ('b', 1, False), ('a', 2, False)])
    def test_a_low_price_is_matched_in_the_ea_and_with_another_holder(self, eth, ea, holder, hit):
        # 4.1 after dividing, 0.41 of the usual price: divided only beside a 4 of the same EA.
        paid = [10.0] * 8 + [4.0, 410.0]
        out, got = eth.derive_payment_hundredfold(
            paid, [1.0] * 10, [1.0] * 10, ['z'] * 8 + ['a', ea], list(range(10, 18)) + [2, holder])
        assert got.tolist() == [False] * 9 + [hit] and out[9] == (4.1 if hit else 410.0)

    @pytest.mark.parametrize('other,hit', [(3.87, False), (3.91, True), (4.29, True), (4.33, False)])
    def test_within_5_percent_means_5(self, eth, other, hit):
        # 4.1 after dividing: 3.895 to 4.305 is within 5 percent.
        _, got = eth.derive_payment_hundredfold(
            [10.0] * 8 + [other, 410.0], [1.0] * 10, [1.0] * 10, ['z'] * 8 + ['a', 'a'], list(range(10)))
        assert got.tolist() == [False] * 9 + [hit]

    @pytest.mark.parametrize('others,hit', [
        ([14.0, 15.0, 1500.0], True),           # one other holder has the same slip: divided
        ([1450.0, 1300.0, 1600.0], False),      # it is what the village paid: left
        ([1700.0], True), ([1660.0], False),    # 15 percent of 1450 is 1232.5 to 1667.5
        ([1240.0], False), ([1200.0], True),
    ])
    def test_a_price_the_village_paid_is_not_divided(self, eth, others, hit):
        n = len(others)
        _, got = eth.derive_payment_hundredfold(
            [10.0] * 20 + others + [1450.0], [1.0] * (21 + n), [1.0] * (21 + n),
            ['z'] * 20 + ['a'] * (n + 1), list(range(21 + n)))
        assert got[-1] == hit

    def test_the_seed_rule_is_by_crop_and_needs_five_prices(self, eth):
        # Crop 1: usual price 10.  Crop 2: usual 1000, so 1000 is ordinary there.  Crop 3: four prices.
        crop = [1] * 6 + [2] * 6 + [3] * 4
        paid = [10.0] * 5 + [1000.0] + [1000.0] * 6 + [10.0] * 3 + [1000.0]
        out, hit = eth.derive_seed_payment_hundredfold(paid, [1.0] * 16, crop, ['a'] * 16, list(range(16)))
        assert np.flatnonzero(hit).tolist() == [5] and out[5] == 10.0
        assert [x for k, x in enumerate(out) if k != 5] == [x for k, x in enumerate(paid) if k != 5]
        # A fifth line without a price does not make five.
        _, hit = eth.derive_seed_payment_hundredfold(paid[-4:] + [0.0], [1.0] * 5, [3] * 5, ['a'] * 5, list(range(5)))
        assert not hit.any()

    @pytest.mark.parametrize('fields', [(1,), (1, 2)])
    def test_a_seed_payment_is_divided_before_the_lines_are_added(self, eth, fields):
        # Holder 7 has two lines for the crop, 60 and 6000 Birr; the other holders set the usual price.
        planting = pd.DataFrame({'hh': 'H', 'holder_id': 7, 'parcel_id': 1, 'field_id': list(fields),
                                 'crop': 1, 'qty': 4.0})
        seeds = pd.DataFrame({'hh': ['H', 'H', *'ABCDE'], 'holder_id': [7, 7, 1, 2, 3, 4, 5], 'crop': 1,
                              'bought': 1, 'kg': 6.0, 'paid': [60.0, 6000.0] + [60.0] * 5, 'ea': 'a'})
        cm = dict(hhid='hh', holder_id='holder_id', parcel_id='parcel_id', field_id='field_id', ea_id='ea',
                  seed_src='planting', seed_crop_code='crop', seed_qty='qty', p_holder_id='holder_id',
                  p_crop_code='crop', p_purch_flag='bought', p_purch_qty='kg', p_purch_value='paid')
        build = lambda k: eth.plot_inputs_for_wave('2015-16', None, planting, seeds, dict(cm, seed_hundredfold=k))
        row = build(1).xs('H', level='i')
        row = row[row['Value_purchased'].notna()]
        assert row[['Quantity_purchased', 'Value_purchased', 'Derivation']].values.tolist() == [[12.0, 120.0, SEED_KEY]]
        with pytest.raises(eth.PaymentScaleError):
            build(0)

    def test_the_build_stops_on_another_count(self, eth):
        n = 10
        roster = pd.DataFrame({'hh': 'H', 'holder_id': 7, 'parcel_id': 1, 'field_id': range(n),
                               'used': 1, 'kg': 1.0, 'paid': [10.0] * (n - 1) + [1000.0], 'ea': 'a'})
        cm = dict(hhid='hh', holder_id='holder_id', parcel_id='parcel_id', field_id='field_id',
                  seed_src='planting', seed_crop_code='crop', seed_qty='qty', ea_id='ea',
                  urea_used='used', urea_kg='kg', urea_purch_kg='kg', urea_purch_value='paid')
        build = lambda **k: eth.plot_inputs_for_wave(
            '2015-16', roster, _planting(), None, dict(cm, **k)).xs('Urea', level='input')
        out = build(hundredfold={'Urea': 1})
        assert out['Derivation'].notna().sum() == 1
        assert out.loc[out['Derivation'].eq(KEY), 'Value_purchased'].tolist() == [10.0]
        # Read and left: served as recorded, without a key.
        out = build(hundredfold_left={'Urea': 1})
        assert out['Derivation'].isna().all() and out['Value_purchased'].max() == 1000.0
        # Another count, or a line nobody has read, for any input and wave.
        for k in ({'hundredfold': {'Urea': 2}}, {'hundredfold_left': {'Urea': 2}}, {}, {'hundredfold': {'DAP': 1}}):
            with pytest.raises(eth.PaymentScaleError):
                build(**k)

    def test_a_blend_enters_neither_nitrogen_nor_the_product_rate(self, eth):
        from lsms_library import transformations as T
        roster = pd.DataFrame({'hh': 'H', 'holder_id': 7, 'parcel_id': 1, 'field_id': [1, 2],
                               'used': 1, 'kg': 10.0, 'urea': [1, 2], 'ukg': [5.0, None]})
        out = eth.plot_inputs_for_wave('2018-19', roster, _planting(), None, dict(
            hhid='hh', holder_id='holder_id', parcel_id='parcel_id', field_id='field_id',
            seed_src='planting', seed_crop_code='crop', seed_qty='qty', urea_used='urea',
            urea_kg='ukg', other_used='used', other_kg='kg'))
        assert out.xs(OTHER, level='input')['Quantity'].tolist() == [10.0, 10.0]
        area = pd.DataFrame({'Area': 1.0}, index=pd.MultiIndex.from_tuples(
            [('2018-19', 'H', f'7_1_{k}') for k in (1, 2)], names=['t', 'i', 'plot_id']))
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            n = T.nitrogen_kg(out)
            product = T.fertilizer_rate(out, area, nutrient='product', on='plot')
        assert n['Nitrogen_kg'].tolist() == [pytest.approx(5 * 0.46)]
        assert n.attrs['nitrogen_partial_plots']['lines_omitted']['no_share'] == 2
        assert product.iloc[:, 0].dropna().tolist() == [5.0]

    def test_use_without_a_quantity_question(self, eth):
        roster = pd.DataFrame({'hh': 'H', 'holder_id': 7, 'parcel_id': 1, 'field_id': [1, 2],
                               'used': [1, 2]})
        out = eth.plot_inputs_for_wave('2013-14', roster, _planting(), None, dict(
            hhid='hh', holder_id='holder_id', parcel_id='parcel_id', field_id='field_id',
            seed_src='planting', seed_crop_code='crop', seed_qty='qty', other_used='used'))
        row = out.xs(OTHER, level='input')
        assert len(row) == 1 and row['Applied'].iloc[0] and row['u'].iloc[0] == 'Unknown'
        assert row[['Quantity', 'Quantity_purchased', 'Value_purchased']].isna().all(axis=None)

    def test_a_field_level_purchase_joins_its_own_field(self, eth):
        out = _seed(eth, [(1, 5.0, 60.0), (1, 2.0, 30.0)], fields=(1, 2), direct=True)
        assert out['Value_purchased'].tolist() == [60.0, 30.0]

    def test_a_seed_payment_admits_no_plot_row(self, eth):
        # Purchase answer and quantity missing, nothing planted recorded: the plot has no row,
        # so the payment is on the Farm-level one.
        out = _seed(eth, [(None, None, 60.0)], planted=False)
        assert out.index.get_level_values('plot_id').tolist() == ['Farm-level']
        assert pd.isna(out['Purchased'].iloc[0]) and out['Value_purchased'].iloc[0] == 60.0

    @pytest.mark.parametrize('used,paid,served', [(None, 22.0, True), (2, 22.0, True), (None, 0.0, False),
                                                  (2, 0.0, False), (None, None, False)])
    def test_a_fertilizer_payment_alone_makes_a_row_unless_it_is_0(self, eth, used, paid, served):
        out = _fertilizer(eth, used, None, None, paid)
        assert ('Urea' in out.index.get_level_values('input')) == served
        if served:
            row = out.xs('Urea', level='input').iloc[0]
            assert row['Value_purchased'] == 22.0 and pd.isna(row['Applied']) == (used is None)
            assert row[['Quantity', 'Purchased', 'Quantity_purchased', 'Derivation']].isna().all()

    def test_text_that_is_not_a_number_is_missing(self, eth):
        paid = [_fertilizer(eth, 1, 5.0, 5.0, x).xs('Urea', level='input')['Value_purchased'].iloc[0]
                for x in ('60', '21o', '6,3', '')]
        assert paid[0] == 60.0 and all(pd.isna(x) for x in paid[1:])

    def test_a_misnamed_column_is_an_error(self, eth):
        with pytest.raises(KeyError):
            eth._purchase_value(pd.DataFrame({'a': [1.0]}), 'b')


# --------------------------------------------------------------------------- released files

def _raw(wave, section):
    from lsms_library.local_tools import get_dataframe
    n = WAVES.index(wave) + 1
    return get_dataframe(str(ROOT / wave / 'Data' / f'sect{section}_pp_w{n}.dta'),
                         convert_categoricals=False, missing_codes=False)


def _plot(df):
    return [f'{str(h).strip()}_{int(p)}_{int(f)}'
            for h, p, f in zip(df['holder_id'], df['parcel_id'], df['field_id'])]


def _numbers(col):
    """The recorded amounts; asserts that nothing but the five known texts is unreadable."""
    def one(x):
        if pd.isna(x) or (isinstance(x, str) and (not x.strip() or x.strip() in NOT_NUMBERS)):
            return np.nan
        return float(x)
    return np.array([one(x) for x in col], dtype=float)


def _seed_paid(wave, s5):
    """Section 5's payments as they should be served: the lines of SEED_HUNDREDFOLD, each once, by 100."""
    paid = _numbers(s5[SEED[wave][1]])
    if wave == '2015-16':
        lines = list(zip(s5['holder_id'], s5['crop_code'], paid))
        assert sorted(x for x in lines if x in SEED_HUNDREDFOLD) == sorted(SEED_HUNDREDFOLD)
        paid = np.array([v / 100 if (h, c, v) in SEED_HUNDREDFOLD else v for h, c, v in lines])
    return paid


def _seed_totals(wave, labels):
    """{(household, crop label): (kg, Birr, any No)} of the released section 5, kg as recorded."""
    from lsms_library.local_tools import format_id
    hh, flag, kg, grams = SECTION5[wave]
    crop, paid, _ = SEED[wave]
    s5 = _raw(wave, 5)
    q = pd.to_numeric(s5[kg])
    if grams:
        q = q.add(pd.to_numeric(s5[grams]) / 1000, fill_value=0)
    x = pd.DataFrame({'i': [format_id(v) for v in s5[hh]],
                      'j': [None if pd.isna(c) else labels.get(int(c)) for c in s5[crop]],
                      'kg': q, 'Birr': _seed_paid(wave, s5), 'no': s5[flag] == 2})
    total = lambda v: v.sum(min_count=1)
    return x.dropna(subset=['j']).groupby(['i', 'j']).agg({'kg': total, 'Birr': total, 'no': 'any'})


def _seed_gram_lines(labels):
    """Independently select #2432 purchases from the two amounts and three source answers."""
    from lsms_library.local_tools import format_id

    raw = _raw('2011-12', 5)
    b, u = raw.pp_s5q05_b, raw.pp_s5q19_b
    ten = b.gt(0) & u.eq(10 * b)
    same = ten & raw.pp_s5q05_a.fillna(0).eq(raw.pp_s5q19_a.fillna(0))
    assert (ten.sum(), same.sum()) == (1052, 1030)
    assert b[same].isin(range(1, 100)).all() and raw.pp_s5q03[same].eq(1).all()
    other = raw[['pp_s5q14_a', 'pp_s5q14_b', 'pp_s5q18_a', 'pp_s5q18_b']].max(axis=1).gt(0)
    yes = raw.pp_s5q13.eq(1) | raw.pp_s5q17.eq(1)
    no = raw.pp_s5q13.eq(2) & raw.pp_s5q17.eq(2)
    assert (other[same].sum(), (yes & ~other & same).sum(), (~yes & ~no & same).sum()) == (16, 17, 35)
    crop = raw.crop_code.map(labels)
    eligible = same & no & ~other
    assert eligible.sum() == 962 and crop[eligible].isna().sum() == 2
    take = eligible & crop.notna()
    lines = raw[take].copy()
    lines.index = pd.MultiIndex.from_arrays(
        [['2011-12'] * len(lines), lines.household_id.map(format_id), _plot(lines),
         ['Seed'] * len(lines), crop[take]], names=['t', 'i', 'plot_id', 'input', 'j'])
    assert lines.index.is_unique and len(lines) == 960
    return lines.sort_index()


def _expected(wave, labels):
    """{(plot_id, input, j): Birr} of every payment that has a served row to sit on."""
    out = {}
    crop, paid, by_field = SEED[wave]
    s5 = _raw(wave, 5)
    s5 = s5.assign(_paid=_seed_paid(wave, s5))
    if by_field:
        planted = s5.assign(_plot=_plot(s5), _code=s5[crop])
        lines = {(p, c): [v] for p, c, v in zip(planted['_plot'], planted['_code'], s5['_paid'])}
        where = lambda p, holder, c: lines.get((p, c), [])
    else:
        code, gate = PLANTED[wave]
        s4 = _raw(wave, 4)
        if gate:
            s4 = s4[s4[gate] != 1]
        planted = s4.assign(_plot=_plot(s4), _code=s4[code])
        lines, plots = {}, {}
        for h, c, v in zip(s5['holder_id'], s5[crop], s5['_paid']):
            lines.setdefault((h, c), []).append(v)
        for h, c, p in zip(planted['holder_id'], planted['_code'], planted['_plot']):
            plots.setdefault((h, c), set()).add(p)
        where = lambda p, holder, c: lines.get((holder, c), []) if len(plots[holder, c]) == 1 else []
    for p, h, c in zip(planted['_plot'], planted['holder_id'], planted['_code']):
        if pd.isna(c) or pd.isna(labels.get(int(c), np.nan)):
            continue
        v = [x for x in where(p, h, c) if x == x]
        out.setdefault((p, 'Seed', labels[int(c)]), []).append(sum(v) if v else np.nan)
    s3 = _raw(wave, 3) if FERTILIZER[wave] else None
    for name, (used, kg, bought, value) in FERTILIZER[wave].items():
        amount = _numbers(s3[value])
        if (wave, name) in HUNDREDFOLD:
            # Divided: 30 times the usual price or more, but for the lines listed in LEFT.
            price = pd.Series(amount) / pd.to_numeric(s3[bought]).to_numpy()
            price = price.where((amount > 0) & np.isfinite(price))
            big = price.ge(30 * price.median()).to_numpy()
            big = big & ~np.array([(wave, name, p) in LEFT for p in _plot(s3)])
            assert (big.sum(), amount[big].sum()) == (
                HUNDREDFOLD[wave, name][0], pytest.approx(HUNDREDFOLD[wave, name][1]))
            amount = np.where(big, amount / 100, amount)
        row = (s3[used] == 1) | s3[kg].notna() | s3[bought].notna() | (amount > 0)
        for p, v, ok in zip(_plot(s3), amount, row):
            if ok:
                out.setdefault((p, name, None), []).append(v)
    return out


@pytest.fixture(scope='module')
def served():
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return ll.Country('Ethiopia').plot_inputs()


@pytest.fixture(scope='module')
def built():
    """The five wave drivers' own frames, before the panel ids: the survey's household ids."""
    import runpy
    import sys
    from lsms_library import local_tools
    got, cwd, path, write = {}, os.getcwd(), list(sys.path), local_tools.to_parquet
    try:
        for wave in WAVES:
            sys.modules.pop('ethiopia', None)
            os.chdir(ROOT / wave / '_')
            local_tools.to_parquet = lambda df, fn, **k: got.__setitem__(wave, df)
            runpy.run_path('plot_inputs.py')
    finally:
        os.chdir(cwd)
        sys.path[:] = path
        sys.modules.pop('ethiopia', None)
        local_tools.to_parquet = write
    return got


@pytest.fixture(scope='module')
def crop_labels():
    cwd = os.getcwd()
    os.chdir(ROOT / '_')
    try:
        mod = _module()
        return {w: mod._eth_crop_label_map_for_wave(w) for w in WAVES}
    finally:
        os.chdir(cwd)


@pytest.mark.requires_s3
class TestReleased:

    @pytest.mark.parametrize('wave', WAVES)
    def test_every_served_payment_is_the_recorded_one(self, served, crop_labels, wave):
        flat = served.xs(wave, level='t').reset_index()
        flat = flat[flat['plot_id'] != 'Farm-level']        # held against the household totals
        got = {}
        for p, inp, j, v in zip(flat['plot_id'], flat['input'], flat['j'], flat['Value_purchased']):
            if pd.notna(v):
                key = (p, inp, j if inp == 'Seed' else None)
                assert key not in got                       # one payment, one row
                got[key] = float(v)
        want = _expected(wave, crop_labels[wave])
        assert len(got) > 1000
        # Where one plot has two crop codes under one label, one row is served: either
        # code's payment may be the one on it, and nothing else may be.
        for key, v in got.items():
            assert any(x == pytest.approx(v) for x in want[key] if x == x), key
        missing = [k for k, v in want.items() if k not in got and any(x == x for x in v)]
        assert all(len(want[k]) > 1 for k in missing), missing[:5]

    @pytest.mark.parametrize('wave', WAVES)
    def test_zeros_are_served_as_zeros_and_blanks_as_missing(self, served, crop_labels, wave):
        # On the rows with one candidate, zero, blank and amount all agree with the file.
        flat = served.xs(wave, level='t').reset_index()
        flat = flat[flat['input'].isin(['Seed', *FERTILIZER[wave]]) & flat['plot_id'].ne('Farm-level')]
        want = _expected(wave, crop_labels[wave])
        checked = 0
        for p, inp, j, v in zip(flat['plot_id'], flat['input'], flat['j'], flat['Value_purchased']):
            w = want.get((p, inp, j if inp == 'Seed' else None))
            if w is None:
                raise AssertionError(f'no source row for {(p, inp, j)}')
            elif len(w) == 1:
                checked += 1
                assert pd.isna(v) if w[0] != w[0] else (pd.notna(v) and float(v) == pytest.approx(w[0]))
        assert checked > 5000

    @pytest.mark.parametrize('wave', WAVES)
    def test_household_totals_are_the_released_ones(self, built, crop_labels, wave):
        # Every household and crop: what the seed rows add up to is what section 5 adds up to.
        raw = _seed_totals(wave, crop_labels[wave])
        rows = built[wave].xs('Seed', level='input')
        if wave == '2011-12':
            # Reverse only the independently identified gram adjustment and
            # require the same household totals as before the correction.
            original = _seed_gram_lines(crop_labels[wave]).droplevel('input')
            rows = rows.copy()
            rows.loc[original.index, 'Quantity_purchased'] -= original.pp_s5q05_b * 9 / 1000
        got = rows.astype({'Quantity_purchased': float, 'Value_purchased': float}).groupby(['i', 'j'])[
            ['Quantity_purchased', 'Value_purchased']].sum(min_count=1).set_axis(['kg', 'Birr'], axis=1)
        both = raw.join(got, how='outer', lsuffix='_file', rsuffix='_served')
        off = {}
        for col in ('kg', 'Birr'):
            a, b = both[f'{col}_file'], both[f'{col}_served']
            # A 0 of a household that did not buy, for a crop on several plots, makes no row.
            # A No without kilograms is served as 0 kg.
            zero = (a.eq(0) & b.isna()) | (a.isna() & b.eq(0) & both['no'].eq(True) & (col == 'kg'))
            bad = both[~(np.isclose(a, b) | (a.isna() & b.isna()) | zero)]
            off[col] = [(k, *v) for k, v in zip(bad.index, bad[[f'{col}_file', f'{col}_served']].values.tolist())]
        assert off['kg'] == []
        # 2011-12 asks per field; two crop codes share a label and a field, and one row is kept.
        assert off['Birr'] == ([(('04011600103030', 'Leafy Greens'), 12.0, 10.0)]
                               if wave == '2011-12' else [])

    def test_the_kilograms_beside_a_no_are_the_recorded_ones(self, built, crop_labels):
        from lsms_library.local_tools import format_id
        counts = {}
        for wave in WAVES:
            hh, flag, kg, grams = SECTION5[wave]
            s5 = _raw(wave, 5)
            q = pd.to_numeric(s5[kg])
            q = q.add(pd.to_numeric(s5[grams]) / 1000, fill_value=0) if grams else q
            x = s5[(s5[flag] == 2) & (q > 0)]
            counts[wave] = len(x), round(float(q[x.index].sum()), 1), int((_numbers(x[SEED[wave][1]]) > 0).sum())
            rows = built[wave].xs('Seed', level='input')
            rows = rows[rows['Purchased'].eq(False).fillna(False) & rows['Quantity_purchased'].gt(0).fillna(False)]
            got = rows['Quantity_purchased'].astype(float).groupby(['i', 'j']).sum()
            crop = s5[SEED[wave][0]].map(lambda c: None if pd.isna(c) else crop_labels[wave].get(int(c)))
            keys = pd.Series(list(zip(s5[hh].map(format_id), crop)), index=s5.index)
            want = q[x.index].groupby(keys[x.index]).sum()
            # One household-crop also has a line that was bought: one row, and it says so.
            mixed = want.index.isin(keys[s5[flag] == 1])
            assert mixed.sum() == (1 if wave == '2013-14' else 0)
            assert got.to_dict() == pytest.approx(want[~mixed].to_dict())
        assert counts == {'2011-12': (0, 0.0, 0), '2013-14': (63, 2367.5, 40), '2015-16': (0, 0.0, 0),
                          '2018-19': (0, 0.0, 0), '2021-22': (0, 0.0, 0)}

    def test_farm_level_rows(self, served):
        flat = served.reset_index()
        farm = flat[flat['plot_id'] == 'Farm-level']
        assert farm['t'].value_counts().to_dict() == {
            '2013-14': 1191, '2015-16': 994, '2018-19': 875, '2021-22': 774}
        assert set(farm['input']) == {'Seed'} and set(farm['u']) == {'Kg'}
        assert farm[['Quantity', 'Improved', 'Applied']].isna().all(axis=None)
        assert farm['Derivation'].dropna().value_counts().to_dict() == {SEED_KEY: 11}
        bought = (farm['Purchased'].eq(True).fillna(False) | farm['Quantity_purchased'].gt(0).fillna(False)
                  | farm['Value_purchased'].gt(0).fillna(False))
        assert bought.all()

    def test_the_divided_payments(self, served):
        assert set(served['Derivation'].dropna()) == {KEY, SEED_KEY, GRAMS_KEY}
        keyed = served[served['Derivation'].eq(KEY).fillna(False)]
        n = keyed.groupby(['t', 'input'])['Value_purchased'].agg(['size', 'sum'])
        assert {k: (v['size'], round(float(v['sum']) * 100, 2)) for k, v in n.iterrows()} == HUNDREDFOLD
        flat = served.reset_index()
        flat = dict(zip(zip(flat['t'], flat['input'], flat['plot_id']), flat['Value_purchased']))
        assert {k: float(flat[k]) for k in LEFT} == LEFT

    def test_corrected_seed_purchases_and_their_original_answers(self, served, crop_labels):
        import lsms_library as ll
        from lsms_library.derivations import records_for, resolve_callable

        raw = _seed_gram_lines(crop_labels['2011-12'])
        blanks = raw[['pp_s5q05_a', 'pp_s5q19_a']].isna().sum(axis=1)
        assert blanks.value_counts().to_dict() == {0: 875, 1: 43, 2: 42}
        keyed = served[served.Derivation.eq(GRAMS_KEY).fillna(False)]
        keyed = keyed.reset_index().set_index(list(raw.index.names)).sort_index()
        assert keyed.index.equals(raw.index) and keyed.Purchased.fillna(False).all()
        assert served.attrs['derivations']['Ethiopia'][GRAMS_KEY]['rows'] == 960
        before = raw.pp_s5q05_a.fillna(0) + raw.pp_s5q05_b / 1000
        use = raw.pp_s5q19_a.fillna(0) + raw.pp_s5q19_b / 1000
        assert np.allclose(keyed.Quantity_purchased, use)
        assert np.allclose(keyed.Quantity, use)
        assert np.allclose(keyed.Value_purchased.to_numpy(float), raw.pp_s5q08, equal_nan=True)
        assert (keyed.Quantity_purchased - before).sum() == pytest.approx(422.685)

        inputs = ll.Country('Ethiopia').derivation_inputs(GRAMS_KEY)
        assert inputs.index.equals(raw.index)
        for suffix in ('03', '05_a', '05_b', '13', '14_a', '14_b', '17', '18_a', '18_b', '19_a', '19_b'):
            col = 'pp_s5q' + suffix
            assert inputs[col].equals(raw[col])
        for col in ('household_id', 'holder_id', 'parcel_id', 'field_id', 'crop_code'):
            assert inputs[col].equals(raw[col])
        fn = records_for('Ethiopia', 'plot_inputs')[GRAMS_KEY].function
        assert np.allclose(resolve_callable(fn)(inputs), keyed.Quantity_purchased)
        assert np.allclose(inputs.Quantity_purchased, keyed.Quantity_purchased)

    @pytest.mark.parametrize('wave', ['2013-14', '2015-16', '2018-19'])
    def test_the_registry_gives_back_the_recorded_payments(self, served, wave):
        import lsms_library as ll
        lines = ll.Country('Ethiopia').derivation_inputs(KEY, wave=wave)
        keyed = served[served['Derivation'].eq(KEY).fillna(False)].reset_index()
        keyed = keyed[keyed['t'] == wave].set_index(list(lines.index.names))['Value_purchased']
        assert set(lines.index) == set(keyed.index) and lines.index.is_unique
        assert np.allclose(lines['Value_purchased'].astype(float), keyed.reindex(lines.index).astype(float))
        paid = lines[[FERTILIZER[wave][k][3] for k in sorted({x[1] for x in HUNDREDFOLD if x[0] == wave})]]
        assert np.allclose(paid.astype(float).sum(axis=1), 100 * lines['Value_purchased'].astype(float))

    def test_the_registry_gives_back_the_recorded_seed_payments(self, served):
        import lsms_library as ll
        lines = ll.Country('Ethiopia').derivation_inputs(SEED_KEY)
        keyed = served[served['Derivation'].eq(SEED_KEY).fillna(False)].reset_index()
        keyed = keyed.set_index(list(lines.index.names))
        assert set(lines.index) == set(keyed.index) and lines.index.is_unique
        assert set(zip(lines['holder_id'], lines['crop_code'], lines['pp_s5q08'])) == SEED_HUNDREDFOLD
        assert np.allclose(lines['pp_s5q08'].astype(float), 100 * lines['Value_purchased'].astype(float))
        # The row is the sum over the household's lines for the crop, so it is never less.
        assert keyed['Value_purchased'].reindex(lines.index).ge(lines['Value_purchased'] - 1e-6).all()

    def test_the_seed_rule_on_the_other_waves(self):
        # Listed in CONTENTS.org, not divided.  (2011-12 waits for #2432.)
        eth, named = _module(), {}
        for wave in WAVES[1:]:
            s5 = _raw(wave, 5)
            _, _, kg, grams = SECTION5[wave]
            q = pd.to_numeric(s5[kg])
            q = q.add(pd.to_numeric(s5[grams]) / 1000, fill_value=0) if grams else q
            ea = 'ea_id2' if 'ea_id2' in s5 else 'ea_id'
            paid = _numbers(s5[SEED[wave][1]])
            _, hit = eth.derive_seed_payment_hundredfold(paid, q, s5[SEED[wave][0]], s5[ea], s5['holder_id'])
            named[wave] = (int(hit.sum()), paid[hit].sum())
        assert named == {'2013-14': (10, 3589.0), '2015-16': (21, 310242.0), '2018-19': (8, 400.0),
                         '2021-22': (7, 100.0)}

    def test_the_urea_row_that_is_only_a_payment(self, served):
        row = served.xs(('2013-14', '0305130070202401_7_1', 'Urea'), level=('t', 'plot_id', 'input'))
        assert row['Value_purchased'].tolist() == [22.0]
        assert row.drop(columns=['Value_purchased', 'u']).isna().all(axis=None)

    def test_the_rule_on_every_wave_and_input(self):
        # Beside the lines corrected it names two of LEFT, and one of the five other-fertilizer
        # payments of 2015-16, where three of one Birr per kg are the usual price.
        eth, named = _module(), {}
        for wave in WAVES[1:]:
            s3 = _raw(wave, 3)
            ea = 'ea_id2' if 'ea_id2' in s3 else 'ea_id'
            for name, (_, kg, bought, value) in FERTILIZER[wave].items():
                _, hit = eth.derive_payment_hundredfold(s3[value], s3[bought], s3[kg], s3[ea], s3['holder_id'])
                if hit.any():
                    named[wave, name] = int(hit.sum())
        left = {('2018-19', 'NPS'): 1, ('2021-22', 'NPS'): 1, ('2015-16', OTHER): 1}
        assert named == {**{k: n for k, (n, _) in HUNDREDFOLD.items()}, **left}
        assert {(w, k): n for w, x in eth.PAYMENT_HUNDREDFOLD_LEFT.items() for k, n in x.items()} == left

    @pytest.mark.parametrize('wave', WAVES[1:])
    def test_the_other_fertilizer_rows_are_the_recorded_answers(self, served, wave):
        # The rows are new, so their kilograms are held against the file too, not only the payment.
        s3 = _raw(wave, 3)
        used, kg, bought, _ = FERTILIZER[wave].get(OTHER, ('pp_s3q20a', None, None, None))
        num = lambda c: pd.to_numeric(s3[c]).to_numpy(float) if c else np.full(len(s3), np.nan)
        want = pd.DataFrame({'Applied': s3[used].map({1: 1.0, 2: 0.0}).to_numpy(float),
                             'Quantity': num(kg), 'Quantity_purchased': num(bought)}, index=_plot(s3))
        want = want[want['Applied'].eq(1) | want[['Quantity', 'Quantity_purchased']].notna().any(axis=1)]
        want['Quantity'] = want['Quantity'].where(want['Quantity'] != 0)    # as for urea: 0 kg is no amount
        got = served.xs((wave, OTHER), level=('t', 'input')).reset_index().set_index('plot_id')[list(want)]
        pd.testing.assert_frame_equal(got.astype(float).sort_index(), want.sort_index(),
                                      check_names=False, check_index_type=False)
        assert len(want) == {'2013-14': 30, '2015-16': 8, '2018-19': 293, '2021-22': 1055}[wave]

    def test_the_other_fertilizer_payments_of_2013_are_the_dap_ones(self):
        # Why pp_s3q20c is not served: beside "did not use", each repeats the field's DAP payment.
        s3 = _raw('2013-14', 3)
        x = s3[s3['pp_s3q20c'].notna()]
        assert len(x) == 6 and (x['pp_s3q20a'] == 2).all() and (x['pp_s3q20c'] == x['pp_s3q19d']).all()

    def test_only_seed_and_bought_fertilizer_carry_a_payment(self, served):
        paid = served[served['Value_purchased'].notna()].reset_index()
        assert set(paid['input']) == {'Seed', 'Urea', 'DAP', 'NPS', OTHER}
        assert set(paid.loc[paid['t'] == '2011-12', 'input']) == {'Seed'}
        assert paid['Value_purchased'].ge(0).all()

    def test_the_unreadable_texts_are_the_known_five(self):
        col = _raw('2018-19', 3)['s3q21d'].dropna().map(str).str.strip()
        bad = col[col.ne('') & pd.to_numeric(col, errors='coerce').isna()]
        assert set(bad) == NOT_NUMBERS and len(bad) == 5
