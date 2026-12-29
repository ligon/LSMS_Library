"""GH #2395 step 1 -- Malawi ``plot_inputs.Value_purchased``: what a household paid.

Fertilizer, manure and chemicals bought without a coupon (Module F) and purchases with a
coupon, seed included (Module E), are ``Farm-level`` rows, one per recorded purchase: the
survey asks what the household bought, not for which plot.  A coupon purchase has a
``Carrier_role`` of its own, because its payment is a subsidised price.  ``Quantity`` is
missing there.  A blank payment is missing and a recorded 0 is 0.  A purchase recorded
after "No, did not buy" keeps that No and is marked.  Seed bought without a coupon (Module
H) already had rows; ``Value_purchased`` repeats their ``Acquisition_value``.

Payments are served as recorded but for two registered corrections: 55 entered in thousands of
kwacha (``THOUSANDS``) are served times 1,000, and a Module F purchase that repeats a coupon
purchase (20) keeps no payment, quantity or unit.

``TestConfig`` and ``TestSynthetic`` read no survey file.  ``TestReleased``
(``requires_s3``) finds every purchase in the released files again, without the builder,
and compares it with the served row that names its release row and field.
"""
from __future__ import annotations

import functools
import importlib.util
import re
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ROOT = countries_root() / 'Malawi'
ROLE, SEED_ROLE, COUPON = 'reported_F_purchase', 'reported_H_component', 'reported_E_coupon_purchase'
AFTER_NO = 'recorded_after_No_to_purchase'

# wave -> [(release file, household field, served prefix)].
FILES = {
    '2010-11': [('Full_Sample/Agriculture/ag_mod_f.dta', 'case_id', '')],
    '2013-14': [('AG_MOD_F_13.dta', 'y2_hhid', '')],
    '2016-17': [('Cross_Sectional/ag_mod_f.dta', 'case_id', 'cs-17-'),
                ('Panel/ag_mod_f_16.dta', 'y3_hhid', '')],
    '2019-20': [('Cross_Sectional/ag_mod_f.dta', 'case_id', 'cs-19-'),
                ('Panel/ag_mod_f_19.dta', 'y4_hhid', '')],
    '2024-25': [('Cross_Sectional/ag_mod_f.dta', 'case_id', 'cs-24-'),
                ('Panel/ag_mod_f_24.dta', 'y5_hhid', '')]}
WAVES = list(FILES)
COUPON_FILES = {
    '2010-11': [('Full_Sample/Agriculture/ag_mod_e.dta', 'case_id', '')],
    '2013-14': [('AG_MOD_E2_13.dta', 'y2_hhid', '')],
    '2016-17': [('Cross_Sectional/ag_mod_e2.dta', 'case_id', 'cs-17-'),
                ('Panel/ag_mod_e2_16.dta', 'y3_hhid', '')],
    '2019-20': [('Cross_Sectional/ag_mod_e2.dta', 'case_id', 'cs-19-'),
                ('Panel/ag_mod_e2_19.dta', 'y4_hhid', '')],
    '2024-25': [('Cross_Sectional/ag_mod_e2.dta', 'case_id', 'cs-24-'),
                ('Panel/ag_mod_e2_24.dta', 'y5_hhid', '')]}
SEED_FILES = {w: [(re.sub('ag_mod_e2?', 'ag_mod_h', f).replace('MOD_E2', 'MOD_H'), h, p) for f, h, p in v]
              for w, v in COUPON_FILES.items()}
# (quantity, unit, value) of each source a file can hold; the third has no value question.
SOURCES = [('ag_f07a', 'ag_f07b', 'ag_f10'), ('ag_f16a', 'ag_f16b', 'ag_f19'),
           ('ag_f26a', 'ag_f26b', 'ag_f29'), ('ag_f36a', 'ag_f36b', None)]
INPUTS = {0: 'Organic Fertilizer', 1: 'NPK 23:21:0+4S Fertilizer', 2: 'DAP Fertilizer',
          3: 'CAN Fertilizer', 4: 'Urea Fertilizer', 5: 'D Compound Fertilizer',
          6: 'Other Fertilizer', 7: 'Insecticide', 8: 'Herbicide', 9: 'Fungicide',
          10: 'Fumigant', 11: 'Other Pesticide'}
# Module E's own seed codes, and the four texts of the 2010-11 code 14.
COUPON_SEED = {12: 'Maize', 13: 'Cotton', 15: 'Maize', 16: 'Beans', 17: 'Groundnut', 18: 'Soyabean',
               19: 'Pigeon Pea (Nandolo)', 20: 'Rice', 22: 'Sorghum'}
SEED_TEXT = {'SOY BEANS SEED': 'Soyabean', 'GROUNDNUTS SEED': 'Groundnut', 'BEANS SEED': 'Beans',
             'PIGEON PEAS SEED': 'Pigeon Pea (Nandolo)'}
UNITS = {1: 'Gram', 2: 'Kilogramme', 3: '2 kg Bag', 4: '3 kg Bag', 5: '5 kg Bag',
         6: '10 kg Bag', 7: '50 kg Bag', 8: 'Liter', 9: 'Milliliter', 10: 'Bucket',
         11: 'Wheelbarrow', 12: 'Ox-Cart', 13: 'Other (Specify)'}
# wave -> (rows, rows with a payment, payments of 0, kwacha, "Yes" with nothing recorded,
#          recorded after a No).  Counted in the released files, not in the build, with the two
#          corrections; a repeated coupon purchase is not a "Yes" with nothing recorded.
COUNTS = {'2010-11': (6849, 6825, 0, 53328602.0, 0, 2),
          '2013-14': (2488, 2481, 33, 43168695.0, 3, 4),
          '2016-17': (9300, 8761, 103, 207626885.0, 524, 1558),
          '2019-20': (10593, 10589, 119, 269456792.0, 1, 0),
          '2024-25': (10061, 10057, 78, 893686343.0, 0, 0)}
COUPON_COUNTS = {'2010-11': (11092, 11088, 348, 5177990.0, 0, 0),
                 '2013-14': (3036, 3031, 590, 1041661.0, 0, 0),
                 '2016-17': (6215, 6213, 953, 11687554.0, 0, 73),
                 '2019-20': (3143, 3142, 1049, 12310065.0, 0, 0),
                 '2024-25': (3427, 3427, 327, 47406302.0, 0, 0)}
# Seed bought without a coupon (Module H), lines that had no row before 2026-12-24:
# wave -> (payment of 0, quantity and no payment, payment and no quantity).
SEED_ADDED = {'2010-11': (28, 13, 14), '2013-14': (22, 23, 2), '2016-17': (137, 1, 1),
              '2019-20': (141, 0, 3), '2024-25': (113, 2, 0)}
# Lines that record a purchase and name no input: wave -> (Module E, Module F).
NO_INPUT = {'2010-11': (34, 0), '2013-14': (27, 1), '2016-17': (1, 0), '2024-25': (39, 0)}
NO_INPUT_KEY = 'Malawi::plot_inputs::purchase-line-no-input'
TEXT_KEY = 'Malawi::plot_inputs::coupon-seed-from-text'
UNIT_KEY = 'Malawi::plot_inputs::written-unit'
SMALL_KEY = 'Malawi::plot_inputs::payment-in-thousands'
REPEATED_KEY = 'Malawi::plot_inputs::coupon-purchase-repeated'
# The 55 payments in thousands of kwacha: (wave, release file) -> {release row: payment as recorded}.
THOUSANDS = {
    ('2010-11', 'Full_Sample/Agriculture/ag_mod_f.dta'): {24783: 5, 24784: 5},
    ('2016-17', 'Cross_Sectional/ag_mod_f.dta'): {
        18349: 15, 48105: 52, 56171: 42, 56303: 29, 71370: 26, 83275: 11, 111451: 32},
    ('2016-17', 'Panel/ag_mod_f_16.dta'): {20718: 12},
    ('2019-20', 'Cross_Sectional/ag_mod_f.dta'): {
        5221: 21, 18733: 51, 22216: 6, 61333: 55, 77629: 63, 103045: 23, 104413: 69},
    ('2019-20', 'Panel/ag_mod_f_19.dta'): {22082: 23, 22685: 11},
    ('2024-25', 'Cross_Sectional/ag_mod_f.dta'): {
        16153: 40, 17761: 150, 17764: 150, 31600: 36, 33025: 86, 39529: 40, 52141: 8, 56641: 255,
        59536: 30, 64849: 24, 64852: 24, 69735: 223, 70420: 86, 76501: 330, 78880: 30, 82777: 80,
        82837: 16, 85552: 12, 90148: 140, 90400: 31, 109021: 96},
    ('2024-25', 'Panel/ag_mod_f_24.dta'): {5425: 65, 14197: 35, 14200: 30, 14404: 42, 15913: 16},
    ('2016-17', 'Cross_Sectional/ag_mod_h.dta'): {14684: 10},
    ('2019-20', 'Cross_Sectional/ag_mod_h.dta'): {2221: 12, 16132: 12},
    ('2024-25', 'Cross_Sectional/ag_mod_h.dta'): {
        5614: 21, 6876: 13, 16392: 7, 18637: 12, 20925: 8, 23199: 4},
    ('2024-25', 'Panel/ag_mod_h_24.dta'): {1146: 20}}
REPEATED = {'2010-11': 8, '2013-14': 0, '2016-17': 9, '2019-20': 1, '2024-25': 2}
KG = {'Gram': 0.001, 'Kilogramme': 1, '2 kg Bag': 2, '3 kg Bag': 3, '5 kg Bag': 5, '10 kg Bag': 10, '50 kg Bag': 50}


def _module():
    spec = importlib.util.spec_from_file_location('_mwi2395', ROOT / '_' / 'malawi.py')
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
    def test_each_driver_names_exactly_these_files(self, wave):
        text = (ROOT / wave / '_' / 'plot_inputs.py').read_text(encoding='utf-8')
        named = set(re.findall(r"'\.\./Data/([^']*(?:ag_mod_[ef]|AG_MOD_[EF])[^']*)'", text))
        assert named == {f for f, _, _ in FILES[wave] + COUPON_FILES[wave]}

    def test_make_rebuilds_2024_25_when_a_purchase_file_changes(self):
        text = (ROOT / '_' / 'Makefile').read_text(encoding='utf-8')
        block = text.split('inputs_2024_sidecars :=')[1].split('$(LSMS_DATA_ROOT)')[0]
        assert all(f'../2024-25/Data/{f}.dvc' in block for f, _, _ in
                   FILES['2024-25'] + COUPON_FILES['2024-25'])

    def test_the_note_says_that_a_coupon_payment_is_not_a_market_price(self):
        text = (ROOT / '_' / 'data_scheme.yml').read_text(encoding='utf-8')
        note = text.split('    Value_purchased:')[0].split('Unit_purchased:')[-1]
        assert COUPON in note and 'SUBSIDISED' in note and 'NOT A MARKET PRICE' in note


@pytest.fixture
def mwi(monkeypatch):
    mod = _module()
    table = {**{k: v for k, v in INPUTS.items() if k}, 20: INPUTS[0]}
    crops = {2: 'Maize', 3: 'Maize', 16: 'Groundnut', 26: 'Rice', 34: 'Beans', 35: 'Soyabean'}
    monkeypatch.setattr(mod, '_malawi_code_map', lambda name: crops if name == 'harmonize_crop' else table)
    return mod


def _purchases(mod, *lines, fields=('ag_f16a', 'ag_f16b', 'ag_f19', 'ag_f26a', 'ag_f26b', 'ag_f29')):
    """``lines`` = [(input code, F04, *fields)] of household H."""
    df = pd.DataFrame([dict(zip(('code', 'ag_f04', *fields), x)) for x in lines])
    df['hhid'] = 'H'
    return mod._input_purchase_block(df, t='2016-17', source_ref='f:0', code=df['code'],
                                     row_positions=range(10, 10 + len(df)))


def _coupons(mod, *lines, t='2016-17'):
    """``lines`` = [(input code, text, E06, quantity, unit, payment)] of household H."""
    df = pd.DataFrame(lines, columns=['ag_e07', 'ag_e07_os', 'ag_e06', 'ag_e08a', 'ag_e08b', 'ag_e15'])
    df = df.assign(hhid='H', ag_e04=77, ag_e14=88, ag_e15_1=99)     # the coupon, transport, bribes
    return mod._input_purchase_block(df, t=t, source_ref='e:0', code=df['ag_e07'], coupon=True,
                                     row_positions=range(10, 10 + len(df)))


class TestSynthetic:

    def test_one_row_per_recorded_purchase(self, mwi):
        out = _purchases(mwi, (4, 1, 50, 2, 9000, 1, 7, 9500)).reset_index()
        assert out['input_obs'].tolist() == ['row:f:0:10/field:ag_f16a', 'row:f:0:10/field:ag_f26a']
        assert out['Quantity_purchased'].tolist() == [50, 1]
        assert out['Unit_purchased'].tolist() == ['Kilogramme', '50 kg Bag']
        assert out['Value_purchased'].tolist() == [9000, 9500]
        assert out['plot_id'].eq('Farm-level').all() and out['input'].eq('Urea Fertilizer').all()
        assert out['u'].eq('Unknown').all() and out['crop'].eq('(not crop-specific)').all()
        assert 'Quantity' not in out and out['Purchased'].all() and out['Binding_status'].isna().all()

    def test_a_zero_payment_is_zero_and_a_blank_one_is_missing(self, mwi):
        out = _purchases(mwi, (4, 1, 50, 2, 0, None, None, None), (1, 1, 50, 2, None, None, None, None))
        assert out['Value_purchased'].iloc[0] == 0 and pd.isna(out['Value_purchased'].iloc[1])

    def test_a_payment_alone_is_a_row_without_quantity_or_unit(self, mwi):
        out, = _purchases(mwi, (4, 1, None, None, 700, None, None, None)).itertuples()
        assert pd.isna(out.Quantity_purchased) and pd.isna(out.Unit_purchased) and out.Value_purchased == 700

    def test_a_purchase_after_no_keeps_the_no_and_is_marked(self, mwi):
        out = _purchases(mwi, (4, 2, 50, 2, 9000, None, None, None), (1, 1, 50, 2, 9000, None, None, None),
                         (3, None, 50, 2, 9000, None, None, None), (2, 2, None, None, None, None, None, None))
        assert len(out) == 3                                 # a plain No is not a purchase
        assert out['Purchased'].tolist() == [False, True, pd.NA]
        assert out['Binding_status'].tolist() == [AFTER_NO, pd.NA, pd.NA]

    def test_yes_with_nothing_recorded_is_one_row(self, mwi):
        out = _purchases(mwi, (4, 1, None, None, None, None, None, None))
        assert len(out) == 1 and out['Purchased'].all()
        assert out[['Quantity_purchased', 'Unit_purchased', 'Value_purchased']].isna().all(axis=None)

    def test_input_and_unit_codes(self, mwi):
        out = _purchases(mwi, (0, 1, 2, 12, 5, None, None, None), (17, 1, 2, 2, 5, None, None, None),
                         (4, 1, 2, 0, 5, None, None, None), (4, 1, 2, None, 5, None, None, None)).reset_index()
        assert out['input'].tolist() == ['Organic Fertilizer', 'Urea Fertilizer', 'Urea Fertilizer']
        assert out['Unit_purchased'].tolist() == ['Ox-Cart', 'Input unit code 0', 'Unknown']

    def test_the_third_source_has_no_payment(self, mwi):
        out = _purchases(mwi, (4, 1, 50, 2, 9000, 5, 2), fields=('ag_f16a', 'ag_f16b', 'ag_f19',
                                                                 'ag_f36a', 'ag_f36b'))
        assert out['Value_purchased'].notna().tolist() == [True, False]

    def test_a_coupon_purchase_is_marked_and_holds_what_was_paid(self, mwi):
        out = _coupons(mwi, (4, '', 1, 50, 2, 3500), (15, '', 1, 1, 5, 0), (4, '', 1, 50, 2, None)).reset_index()
        assert out['Carrier_role'].eq(COUPON).all() and out['Purchased'].all()
        assert out[['input', 'crop']].values.tolist() == [
            ['Urea Fertilizer', '(not crop-specific)'], ['Seed', 'Maize'], ['Urea Fertilizer', '(not crop-specific)']]
        assert out['Unit_purchased'].tolist() == ['Kilogramme', '5 kg Bag', 'Kilogramme']
        assert out['Value_purchased'].iloc[:2].tolist() == [3500, 0] and pd.isna(out['Value_purchased'].iloc[2])
        assert out['input_obs'].tolist() == [f'row:e:0:{n}/field:ag_e08a' for n in (10, 11, 12)]
        assert 'Quantity' not in out and out[['Binding_status', 'Derivation']].isna().all(axis=None)

    def test_a_coupon_not_redeemed(self, mwi):
        # In 2010-11 the question is a number: 2 is two coupons, not a No.
        for wave, bought in (('2016-17', False), ('2019-20', False), ('2010-11', True)):
            out, = _coupons(mwi, (4, '', 2, 50, 2, 3500), t=wave).itertuples()
            assert out.Purchased == bought
            assert pd.isna(out.Binding_status) if bought else out.Binding_status == AFTER_NO

    @pytest.mark.parametrize('wave,code,served', [
        ('2024-25', 20, ('Seed', 'Rice')),                  # manure in harmonize_input
        ('2010-11', 10, ('Fumigant', '(not crop-specific)')),
        ('2013-14', 10, None), ('2013-14', 11, None),       # the coupon's type, not an input
        ('2013-14', 2, None), ('2024-25', 24, None), ('2016-17', None, None)])
    def test_a_code_is_read_on_its_own_waves_list(self, mwi, wave, code, served):
        out = _coupons(mwi, (code, '', None, 5, 2, 100), (4, '', None, 50, 2, 100), t=wave).reset_index()
        assert len(out) == (2 if served else 1)
        assert served is None or tuple(out.loc[0, ['input', 'crop']]) == served
        lost = mwi.derive_purchase_line_no_input(
            pd.DataFrame({'ag_e08a': [5, 50, None], 'ag_e15': [100] * 2 + [None]}), t=wave,
            code=[code, 4, None], coupon=True)
        assert lost.tolist() == [served is None, False, False]

    def test_the_2010_text_that_names_a_seed(self, mwi):
        out = _coupons(mwi, (14, ' Soy beans seed', 1, 1, 2, 0), (14, 'FLEX VOUCHER', 1, 1, 2, 0),
                       (14, '', 1, 1, 2, 0), (4, 'BEANS SEED', 1, 1, 2, 0), t='2010-11').reset_index()
        assert out[['input', 'crop']].values.tolist() == [
            ['Seed', 'Soyabean'], ['Urea Fertilizer', '(not crop-specific)']]
        assert out['Derivation'].tolist() == [TEXT_KEY, pd.NA]

    def test_appending_moves_no_row_value_or_dtype(self, mwi):
        new = _purchases(mwi, (4, 1, 50, 2, 9000, None, None, None))
        old = pd.DataFrame({'Quantity': [1.0], 'Purchased': pd.array([True], dtype='boolean'),
                            'Quantity_purchased': [2.0], 'Unit_purchased': pd.array(['Gram'], dtype='string'),
                            'Value_purchased': pd.array([3.0], dtype='Float64'),
                            'Carrier_role': pd.array([pd.NA], dtype='string'),
                            'Binding_status': pd.array([pd.NA], dtype='string'),
                            'Derivation': pd.array([pd.NA], dtype='string'),
                            'Acquisition_value': pd.array([3.0], dtype='Float64')},
                           index=pd.MultiIndex.from_tuples([('2016-17', 'H', 'p', 'Seed', 'Maize', 'kg', 'g')],
                                                           names=new.index.names))
        out = mwi._append_input_purchases(old, [new])
        pd.testing.assert_frame_equal(out.iloc[:1], old)
        assert pd.isna(out['Quantity'].iloc[1]) and out['Carrier_role'].iloc[1] == ROLE
        with pytest.raises(ValueError, match='colliding'):
            mwi._append_input_purchases(out, [new])

    def _frame(self, *lines):
        """``lines`` = [(household, input, crop, role, quantity, unit, payment)] of 2016-17."""
        df = pd.DataFrame(lines, columns=['i', 'input', 'crop', 'Carrier_role', 'Quantity_purchased',
                                          'Unit_purchased', 'Value_purchased'])
        df = df.assign(t='2016-17', plot_id='Farm-level', u='Unknown', Derivation=pd.NA, Purchased=True,
                       input_obs=[f'g{n}' for n in range(len(df))],
                       Acquisition_value=df['Value_purchased'].where(df['Carrier_role'].eq(SEED_ROLE)))
        text = ['i', 'input', 'crop', 'Carrier_role', 'Unit_purchased', 'Derivation']
        num = ['Quantity_purchased', 'Value_purchased', 'Acquisition_value']
        return df.astype({**dict.fromkeys(text, 'string'), **dict.fromkeys(num, 'Float64')}).set_index(
            ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs'])

    def test_a_named_payment_is_served_times_1000_and_no_other(self, mwi, monkeypatch):
        monkeypatch.setattr(mwi, 'PAYMENTS_IN_THOUSANDS', {'2016-17': {'Urea Fertilizer': {'H': 12}, 'Maize': {'H': 7}}})
        n = '(not crop-specific)'
        old = self._frame(('H', 'Urea Fertilizer', n, ROLE, 25, 'Kilogramme', 12),
                          ('H', 'Seed', 'Maize', SEED_ROLE, None, None, 7),
                          ('H', 'Urea Fertilizer', n, ROLE, 25, 'Kilogramme', 9000),      # another payment
                          ('H', 'Seed', 'Beans', SEED_ROLE, None, None, 7),               # another crop
                          ('J', 'Urea Fertilizer', n, ROLE, 25, 'Kilogramme', 12),        # another household
                          ('H', 'Urea Fertilizer', n, COUPON, 50, 'Kilogramme', 12))      # with a coupon
        out = mwi._correct_input_payments(old)
        assert out['Value_purchased'].tolist() == [12000, 7000, 9000, 7, 12, 12]
        assert out['Acquisition_value'].tolist() == [pd.NA, 7000, pd.NA, 7, pd.NA, pd.NA]
        assert out['Derivation'].tolist() == [SMALL_KEY] * 2 + [pd.NA] * 4
        moved = ['Value_purchased', 'Acquisition_value', 'Derivation']
        pd.testing.assert_frame_equal(out.drop(columns=moved), old.drop(columns=moved))
        with pytest.raises(mwi.InputPaymentError, match='1 rows of 2016-17, reviewed 2'):
            mwi._correct_input_payments(old.iloc[1:])
        assert not issubclass(mwi.InputPaymentError, (ValueError, RuntimeError, KeyError))

    def test_a_repeated_coupon_purchase_counts_once(self, mwi, monkeypatch):
        n = '(not crop-specific)'
        old = self._frame(('H', 'Urea Fertilizer', n, ROLE, 50, 'Kilogramme', 500),
                          ('H', 'Urea Fertilizer', n, COUPON, 1, '50 kg Bag', 500),
                          ('H', 'Urea Fertilizer', n, ROLE, 50, 'Kilogramme', 600),       # another payment
                          ('H', 'Urea Fertilizer', n, ROLE, 5, 'Kilogramme', 500),        # another quantity
                          ('H', 'DAP Fertilizer', n, ROLE, 50, 'Kilogramme', 500),        # another fertilizer
                          ('J', 'Urea Fertilizer', n, ROLE, 50, 'Kilogramme', 500),       # another household
                          ('K', 'Urea Fertilizer', n, ROLE, 50, 'Kilogramme', 0),         # nothing paid
                          ('K', 'Urea Fertilizer', n, COUPON, 50, 'Kilogramme', 0),
                          ('K', 'Urea Fertilizer', n, ROLE, None, None, 500),             # no quantity
                          ('K', 'Urea Fertilizer', n, COUPON, None, None, 500))
        with pytest.raises(mwi.InputPaymentError, match='1 rows of 2016-17, reviewed 9'):
            mwi._correct_input_payments(old)
        monkeypatch.setattr(mwi, '_COUPON_PURCHASES_REPEATED', {'2016-17': 1})
        out = mwi._correct_input_payments(old)
        moved = ['Quantity_purchased', 'Unit_purchased', 'Value_purchased']
        assert out.iloc[0][moved].isna().all() and out['Purchased'].iloc[0]
        assert out['Derivation'].tolist() == [REPEATED_KEY] + [pd.NA] * 9
        pd.testing.assert_frame_equal(out.iloc[1:].drop(columns='Derivation'), old.iloc[1:].drop(columns='Derivation'))


def _raw(wave, name):
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(str(ROOT / wave / 'Data' / name), convert_categoricals=False)


def _ids(col):
    from lsms_library.local_tools import format_id
    return col.map(format_id).astype(object)


def _num(df, col):
    return pd.to_numeric(df[col], errors='coerce') if col in df else pd.Series(np.nan, index=df.index)


def _held(wave, name):
    """(released lines, the ones the table answers for): 2010-11 repeats records exactly, and
    the 2024-25 panel files hold interviews that the cross-section also holds."""
    raw = _raw(wave, name)
    if wave == '2010-11':
        return raw, ~raw.duplicated()
    if wave == '2024-25' and name.startswith('Panel/'):
        cover = _raw(wave, 'Panel/hh_mod_a_filt_24.dta')
        again = set(_ids(cover.loc[_ids(cover['y4_hhid']).isna(), 'y5_hhid']))
        return raw, ~_ids(raw['y5_hhid']).isin(again)
    return raw, pd.Series(True, index=raw.index)


@functools.lru_cache(maxsize=None)
def _purchases_in_the_files(wave, role):
    """({(file, release row, quantity field): (household, input, crop, "did you buy", quantity,
    unit, value)}, the same with input None) -- named purchases, and those that name no input."""
    want, unnamed = {}, set()
    for name, hhid, prefix in (FILES if role == ROLE else COUPON_FILES)[wave]:
        raw, take = _held(wave, name)
        what = {}
        if role == ROLE:
            code = _num(raw, 'ag_f0c')
            if wave == '2013-14':
                code = _num(raw, 'ag_f0d').where(_num(raw, 'ag_f0b') != 101, 0)
            what = {k: (INPUTS[c], '(not crop-specific)') for k, c in code.items() if c in INPUTS}
            asked, slots = _num(raw, 'ag_f04').map({1: True, 2: False}), SOURCES
        else:
            for k, c in _num(raw, 'input_id' if wave == '2024-25' else 'ag_e07').items():
                text = raw['ag_e07_os'][k].strip().upper() if wave == '2010-11' else ''
                if c == 14 and text in SEED_TEXT:
                    what[k] = ('Seed', SEED_TEXT[text])
                elif c in COUPON_SEED:
                    what[k] = ('Seed', COUPON_SEED[c])
                elif c in INPUTS and not (wave == '2013-14' and c in (2, 3, 5, 10, 11)):
                    what[k] = (INPUTS[c], '(not crop-specific)')
            asked, slots = pd.Series(True, index=raw.index), [('ag_e08a', 'ag_e08b', 'ag_e15')]
            if wave == '2016-17':
                asked = _num(raw, 'ag_e06') != 2
        held = [s for s in slots if s[0] in raw]
        some = pd.concat([_num(raw, c) for s in held for c in (s[0], s[2]) if c], axis=1).notna().any(axis=1)
        for n, (q, u, v) in enumerate(held):
            qty, unit, paid = _num(raw, q), _num(raw, u), _num(raw, v or '')
            here = qty.notna() | paid.notna()
            if n == 0 and role == ROLE:
                here |= asked.eq(True) & ~some
            x = pd.DataFrame({'i': _ids(raw[hhid]).radd(prefix), 'asked': asked,
                              'q': qty, 'u': unit, 'v': paid})[here & take]
            for row in x.itertuples():
                if row.Index not in what:
                    unnamed.add((name, row.Index))
                    continue
                label = None if pd.isna(row.q) else UNITS.get(row.u, 'Unknown' if pd.isna(row.u) else row.u)
                want[name, row.Index, q] = (row.i, *what[row.Index], None if pd.isna(row.asked) else row.asked,
                                            row.q, label, row.v)
    return want, unnamed


def _entered_in_thousands(wave, key, paid):
    return THOUSANDS.get((wave, key[0]), {}).get(key[1]) == paid


@functools.lru_cache(maxsize=None)
def _repeated_in_the_files(wave):
    """{key of a Module F line: key of the coupon line with its household, input, kg and payment}."""
    def by_purchase(role):
        return {(i, what, crop, round(q * KG.get(u, np.nan), 6), v): key
                for key, (i, what, crop, _, q, u, v) in _purchases_in_the_files(wave, role)[0].items()
                if q > 0 and v > 0 and u in KG}
    coupon = by_purchase(COUPON)
    return {key: coupon[k] for k, key in by_purchase(ROLE).items() if k in coupon}


SEED_SLOTS = [('ag_h07a', 'ag_h10'), ('ag_h16a', 'ag_h19'), ('ag_h26a', 'ag_h29')]


def _seed_in_the_files(wave):
    """{(file, release row, quantity field): (household, crop code, quantity, value)} of Module H."""
    want = {}
    for name, hhid, prefix in SEED_FILES[wave]:
        raw, take = _held(wave, name)
        code = _num(raw, {'2010-11': 'ag_h0b', '2013-14': 'ag_h0c'}.get(wave, 'crop_code'))
        for q, v in SEED_SLOTS:
            x = pd.DataFrame({'i': _ids(raw[hhid]).radd(prefix), 'c': code, 'q': _num(raw, q), 'v': _num(raw, v)})
            for row in x[take & x[['q', 'v']].notna().any(axis=1)].itertuples():
                want[name, row.Index, q] = (row.i, row.c, row.q, row.v)
    return want


@pytest.fixture(scope='module')
def country():
    import lsms_library as ll
    return ll.Country('Malawi')


@pytest.fixture(scope='module')
def served(country):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return country.plot_inputs()


def _same(a, b):
    return (pd.isna(a) and pd.isna(b)) or (pd.notna(a) and pd.notna(b) and float(a) == float(b))


@pytest.fixture(scope='module')
def written(country):
    """A separate, source-bound lookup. A served key never decides its own expectation."""
    changes = {}
    record = country.derivations()[UNIT_KEY]
    for wave, n in [('2010-11', 0), ('2016-17', 6), ('2019-20', 4), ('2024-25', 7)]:
        native = country.derivation_inputs(UNIT_KEY, wave=wave)
        labels = record.resolve('function')(native)
        found = labels[native['Unit_field'].str.startswith(('ag_f', 'ag_h'))].dropna()
        assert found.index.is_unique
        assert int(native.loc[found.index, 'Unit_field'].str.startswith('ag_f').sum()) == n
        for obs, value in zip(found.index.get_level_values('input_obs'), found):
            assert obs not in changes
            changes[obs] = value
    assert len(changes) == 17 + 232
    return changes


@pytest.mark.requires_s3
class TestReleased:

    def _rows(self, served, country, wave, role):
        """{(file, release row, field): served row}; each purchase is on one row."""
        got = {}
        for r in served[served['Carrier_role'].eq(role).fillna(False)].xs(wave, level='t').reset_index().itertuples():
            path, row, field = re.fullmatch(
                rf'row:Malawi/{wave}/Data/(.+)@dvc:[^:]+:[0-9a-f]{{64}}:(\d+)/field:(\w+)', r.input_obs).groups()
            assert (path, int(row), field) not in got
            got[path, int(row), field] = r
        return got

    @pytest.mark.parametrize('role', [ROLE, COUPON])
    @pytest.mark.parametrize('wave', WAVES)
    def test_every_recorded_purchase_is_one_row_and_as_recorded(self, served, country, wave, role, written):
        moved, (want, _) = country.updated_ids.get(wave, {}), _purchases_in_the_files(wave, role)
        got, repeated = self._rows(served, country, wave, role), _repeated_in_the_files(wave)
        assert set(got) == set(want) and len(repeated) == REPEATED[wave]
        corrected = {}
        for key, (i, name, crop, asked, qty, unit, paid) in want.items():
            r = got[key]
            if role == ROLE and _entered_in_thousands(wave, key, paid):
                corrected[key], paid = SMALL_KEY, paid * 1000
            elif role == ROLE and key in repeated:
                corrected[key], qty, unit, paid = REPEATED_KEY, None, None, None
            if r.input_obs in written:
                assert role == ROLE and unit == 'Other (Specify)' and key not in corrected
                corrected[key], unit = UNIT_KEY, written[r.input_obs]
            assert corrected.get(key) == (None if pd.isna(r.Derivation) or r.Derivation == TEXT_KEY else r.Derivation), key
            assert (r.i, r.input, r.crop) == (moved.get(i, i), name, crop), key
            assert _same(r.Quantity_purchased, qty) and _same(r.Value_purchased, paid), key
            assert (pd.isna(r.Unit_purchased) if unit is None else
                    r.Unit_purchased == (unit if isinstance(unit, str) else f'Input unit code {unit:.0f}')), key
            assert pd.isna(r.Purchased) if asked is None else r.Purchased == asked, key
            assert (r.Binding_status == AFTER_NO) if asked is False else pd.isna(r.Binding_status), key
        named = {(f, n) for (w, f), rows in THOUSANDS.items() if w == wave and '_h' not in f for n in rows}
        assert {k[:2] for k, v in corrected.items() if v == SMALL_KEY} == (named if role == ROLE else set())

    @pytest.mark.parametrize('role', [ROLE, COUPON])
    @pytest.mark.parametrize('wave', WAVES)
    def test_counts(self, served, wave, role):
        rows = served[served['Carrier_role'].eq(role).fillna(False)].xs(wave, level='t')
        paid = rows['Value_purchased']
        nothing = (rows[['Quantity_purchased', 'Value_purchased']].isna().all(axis=1)
                   & ~rows['Derivation'].eq(REPEATED_KEY).fillna(False))
        assert (len(rows), int(paid.notna().sum()), int(paid.eq(0).sum()), float(paid.sum()), int(nothing.sum()),
                int(rows['Binding_status'].eq(AFTER_NO).sum())) == (COUNTS if role == ROLE else COUPON_COUNTS)[wave]

    def test_2016_payments_after_no_before_and_after_corrections(self, served, country):
        """GH #2006. A positive bill, a recorded zero and a missing bill are separate cases."""
        wave = '2016-17'
        rows = self._rows(served, country, wave, ROLE)
        panel, cross = 'Panel/ag_mod_f_16.dta', 'Cross_Sectional/ag_mod_f.dta'
        # Positive amounts in the file, then the subset after F04 No (including how
        # many have positive quantity), then payments on all flagged public rows.
        for path, qty, value, total, after_no, public in [
            (panel, 'ag_f16a', 'ag_f19', (1668, 40_312_407), (1222, 31_108_555, 1218),
             (1220, 31_097_055, 29, 4)),
            (panel, 'ag_f26a', 'ag_f29', (37, 338_100), (31, 252_450, 31), (31, 252_450, 0, 0)),
            (cross, 'ag_f07a', 'ag_f10', (6962, 166_789_497), (262, 3_005_172, 258),
             (262, 3_047_130, 9, 1)),
        ]:
            raw = _raw(wave, path)
            no, paid = raw.ag_f04.eq(2), raw[value].gt(0)
            assert (paid.sum(), raw.loc[paid, value].sum()) == total
            assert ((no & paid).sum(), raw.loc[no & paid, value].sum(),
                    raw.loc[no & paid, qty].gt(0).sum()) == after_no
            recorded = no & (raw[qty].notna() | raw[value].notna())
            flagged = [rows[path, pos, qty] for pos in raw.index[recorded]]
            assert all(not r.Purchased and r.Binding_status == AFTER_NO for r in flagged)
            amounts = pd.Series([r.Value_purchased for r in flagged], dtype='Float64')
            assert (amounts.gt(0).sum(), amounts.sum(), amounts.eq(0).sum(), amounts.isna().sum()) == public
            # Two panel amounts count on the coupon rows. One cross-section
            # amount was entered in thousands. None changes the F04 answer.
            changed = pd.Series([r.Derivation for r in flagged]).value_counts().to_dict()
            assert changed == {'ag_f16a': {REPEATED_KEY: 2}, 'ag_f26a': {}, 'ag_f07a': {SMALL_KEY: 1}}[qty]
        third = [r for (path, _, field), r in rows.items() if path == panel and field == 'ag_f36a']
        assert len(third) == 2
        assert all(r.Binding_status == AFTER_NO and pd.isna(r.Value_purchased) for r in third)

    def test_2016_panel_purchase_gate_by_input_and_visit(self):
        """The two dates in the metadata do not identify the visit of a released F row."""
        raw = _raw('2016-17', 'Panel/ag_mod_f_16.dta')
        assert raw.ag_f04.value_counts().to_dict() == {1: 787, 2: 1752}
        answers = raw.loc[raw.ag_f04.notna()]
        assert answers.ag_f0c.notna().all()
        assert not answers.duplicated(['y3_hhid', 'ag_f0c']).any()
        assert raw.loc[raw.ag_f04.eq(2) & raw.ag_f19.gt(0), 'y3_hhid'].nunique() == 710
        organic, details = raw.ag_f0c.eq(0), raw.ag_f16a.notna() | raw.ag_f19.notna()
        for group, want in [(organic, (471, 0, 83, 1)), (~organic, (1281, 1253, 704, 333))]:
            no, yes = group & raw.ag_f04.eq(2), group & raw.ag_f04.eq(1)
            assert (no.sum(), (no & details).sum(), yes.sum(), (yes & ~details).sum()) == want
        meta = _raw('2016-17', 'Panel/ag_meta_16.dta')
        meta = meta.loc[meta.y3_hhid.isin(raw.y3_hhid)]
        dates = pd.to_datetime(meta.ag_moduleF_start_date, format='%Y-%m-%d', errors='coerce')
        n = dates.groupby(meta.y3_hhid).nunique().reindex(raw.y3_hhid.unique())
        assert n.isna().sum() == 8
        assert n.value_counts().to_dict() == {0: 18, 1: 407, 2: 1485}
        cover = _raw('2016-17', 'Panel/hh_mod_a_filt_16.dta').set_index('y3_hhid')
        assert cover.index.is_unique
        matches = {}
        for col in ('interviewdate_v1', 'interviewdate_v2'):
            visit = pd.to_datetime(meta.y3_hhid.map(cover[col]), format='%Y-%m-%d', errors='coerce')
            matches[col] = dates.eq(visit).groupby(meta.y3_hhid).any()
        both = pd.DataFrame(matches).all(axis=1)
        assert both.sum() == 1149
        assert n.reindex(both.index)[both].eq(2).all()

    def test_2016_cross_section_gate_by_module_f_date(self):
        raw = _raw('2016-17', 'Cross_Sectional/ag_mod_f.dta')
        assert raw.ag_f04.value_counts().to_dict() == {1: 6949, 2: 3609}
        assert raw.loc[raw.ag_f04.notna(), 'ag_f0c'].notna().all()
        raw = raw.loc[raw.ag_f04.isin([1, 2]) & raw.ag_f0c.ne(0)]
        meta = _raw('2016-17', 'Cross_Sectional/ag_metadata.dta').set_index('case_id')
        assert meta.index.is_unique
        dates = pd.to_datetime(raw.case_id.map(meta.ag_moduleF_start_date), format='%Y-%m-%d')
        assert dates.notna().all() and len(dates) == 8204
        details = raw.ag_f07a.notna() | raw.ag_f10.notna()
        assert dates.min() >= pd.Timestamp('2016-04-01') and dates.max() < pd.Timestamp('2017-06-01')
        for period, want in [(dates < '2016-05-01', (212, 103, 107)),
                             (dates.between('2016-05-01', '2016-10-31'), (3429, 169, 83)),
                             (dates >= '2016-11-01', (4563, 0, 0))]:
            assert (period.sum(), (period & raw.ag_f04.eq(2) & details).sum(),
                    (period & raw.ag_f04.eq(1) & ~details).sum()) == want

    @pytest.mark.parametrize('role', [ROLE, COUPON])
    def test_purchase_rows_hold_nothing_else(self, served, role):
        rows = served[served['Carrier_role'].eq(role).fillna(False)]
        filled = {c for c in rows if rows[c].notna().any()}
        assert filled == {'Purchased', 'Quantity_purchased', 'Unit_purchased', 'Value_purchased',
                          'Carrier_role', 'Binding_status', 'Derivation'}
        flat = rows.index.to_frame(index=False)
        assert flat['plot_id'].eq('Farm-level').all() and flat['u'].eq('Unknown').all()
        assert (flat['crop'].eq('(not crop-specific)') == flat['input'].ne('Seed')).all() and served.index.is_unique

    @pytest.mark.parametrize('wave', WAVES)
    def test_every_seed_purchase_has_a_row(self, served, country, wave, written):
        # The payment as recorded, 0 included, beside its quantity; free seed is not a purchase.
        moved, want = country.updated_ids.get(wave, {}), _seed_in_the_files(wave)
        got = {k: r for k, r in self._rows(served, country, wave, SEED_ROLE).items() if k[2] in dict(SEED_SLOTS)}
        assert set(got) == set(want)
        for key, (i, code, qty, paid) in want.items():
            r, small = got[key], _entered_in_thousands(wave, key, paid)
            if r.input_obs in written:
                assert not small and r.Derivation == UNIT_KEY
                assert r.Acquisition_unit == written[r.input_obs]
            else:
                assert (r.Derivation == SMALL_KEY) if small else pd.isna(r.Derivation), key
            native = getattr(r, dict(SEED_SLOTS)[key[2]])
            assert _same(native, paid), key                  # the answer as recorded is on the row too
            paid = paid * 1000 if small else paid
            assert r.i == moved.get(i, i) and r.input == 'Seed' and r.plot_id == 'Farm-level', key
            assert _same(r.Acquisition_quantity, qty) and _same(r.Value_purchased, paid), key
            assert pd.isna(r.Acquisition_unit) == pd.isna(qty) and pd.isna(r.Quantity), key
            assert r.crop == 'unknown_crop' if pd.isna(code) else float(r.Native_crop) == code, key
        q, v = pd.Series([x[2] for x in want.values()]), pd.Series([x[3] for x in want.values()])
        assert (int(v.eq(0).sum()), int((q.notna() & v.isna()).sum()),
                int((q.isna() & v.gt(0)).sum())) == SEED_ADDED[wave]

    def test_the_seed_payment_is_the_acquisition_value(self, served):
        # The same money in two columns; free seed and the third source have none.
        module_waves = served.index.get_level_values('t').isin(WAVES)
        rows = served[module_waves & ~served['Carrier_role'].isin([ROLE, COUPON])]
        paid = rows['Value_purchased']
        assert paid.notna().sum() == 40670 + 441 + 20
        seed = rows['Carrier_role'].eq(SEED_ROLE).fillna(False)
        assert paid[~seed].isna().all()
        pd.testing.assert_series_equal(paid[seed].astype(float), rows.loc[seed, 'Acquisition_value'].astype(float),
                                       check_names=False)
        assert set(rows.loc[paid.notna(), 'Acquisition_kind']) == {'purchase:first', 'purchase:second'}

    @pytest.mark.parametrize('wave', WAVES)
    def test_a_purchase_that_names_no_input_is_registered(self, country, wave):
        left = {(role, *k) for role in (COUPON, ROLE) for k in _purchases_in_the_files(wave, role)[1]}
        assert tuple(sum(k[0] == role for k in left) for role in (COUPON, ROLE)) == NO_INPUT.get(wave, (0, 0))
        if left:
            lines = country.derivation_inputs(NO_INPUT_KEY, wave=wave).reset_index()
            at = lines['input_obs'].str.extract(r':(\d+)$')[0].astype(int)
            assert set(zip(lines['source'], at)) == {k[1:] for k in left} and len(lines) == len(left)

    def test_the_seed_named_by_text_joins_to_its_lines(self, served, country):
        lines = country.derivation_inputs(TEXT_KEY, wave='2010-11')
        rows = served[served['Derivation'].eq(TEXT_KEY).fillna(False)].reset_index().set_index(['t', 'i', 'input_obs'])
        assert set(rows['Carrier_role']) == {COUPON} and set(lines.index) == set(rows.index) and len(rows) == 187
        text = lines['ag_e07_os'].str.strip().str.upper().map(SEED_TEXT)
        assert (rows['crop'].reindex(lines.index) == text).all() and lines['ag_e0d'].eq(11).all()

    @pytest.mark.parametrize('key', [SMALL_KEY, REPEATED_KEY])
    def test_the_corrected_rows_join_to_their_lines(self, served, country, key):
        rows = served[served['Derivation'].eq(key).fillna(False)].reset_index().set_index(['t', 'i', 'input_obs'])
        waves = ('2010-11', '2016-17', '2019-20', '2024-25')
        lines = pd.concat([country.derivation_inputs(key, wave=w) for w in waves])
        assert set(lines.index) == set(rows.index) and len(rows) == len(lines) == (55 if key == SMALL_KEY else 20)
        lines = lines.reindex(rows.index)
        if key == SMALL_KEY:
            assert (rows['Value_purchased'].astype(float) == 1000 * lines['Value_purchased'].astype(float)).all()
        else:
            kept = served.reset_index().set_index('input_obs').loc[lines['repeats']]
            assert kept['Carrier_role'].eq(COUPON).all()
            assert kept['Value_purchased'].astype(float).tolist() == lines['Value_purchased'].astype(float).tolist()
            assert kept.index.is_unique and rows[['Quantity_purchased', 'Unit_purchased', 'Value_purchased']].isna().all(axis=None)

    @pytest.mark.parametrize('wave', [w for w in WAVES if w != '2013-14'])
    def test_a_payment_times_1000_is_the_usual_price(self, served, wave):
        # The yardstick of the ruling: the wave's median payment per kg, by fertilizer or by crop code.
        for role, qty, unit, what, low, high in (
                (ROLE, 'Quantity_purchased', 'Unit_purchased', 'input', 0.71, 1.52),
                (SEED_ROLE, 'Acquisition_quantity', 'Acquisition_unit', 'Native_crop', 0.75, 1.41)):
            x = served[served['Carrier_role'].eq(role).fillna(False)].xs(wave, level='t').reset_index()
            price = x['Value_purchased'].astype(float) / (x[qty].astype(float) * x[unit].map(KG).astype(float))
            usual = price.where(price.gt(0) & np.isfinite(price)).groupby(x[what]).transform('median')
            small = x['Derivation'].eq(SMALL_KEY).fillna(False).to_numpy(dtype=bool)
            assert (price / usual)[small].between(low, high).all() and small.sum() == sum(
                len(rows) for (w, f), rows in THOUSANDS.items() if w == wave and ('_h' in f) == (role == SEED_ROLE))

    def test_a_payment_is_on_a_farm_level_row_except_in_ihs2(self, served):
        # From 2010-11 the surveys record input payments at household grain.
        # The earlier questionnaire asks for each plot's payments in O and R.
        flat = served.reset_index()
        paid = flat[flat['Value_purchased'].notna()]
        assert set(paid.t) == set(WAVES) | {'2004-05'}
        assert set(paid.loc[paid.t.isin(WAVES), 'plot_id']) == {'Farm-level'}
        ihs2 = paid.loc[paid.t.eq('2004-05')]
        assert ihs2.plot_id.notna().all() and not ihs2.plot_id.eq('Farm-level').any()
        assert ihs2['season'].value_counts().to_dict() == {'rainy': 8381 + 6492, 'dimba': 2199 + 2327}
        assert ihs2[['Quantity_purchased', 'Purchased', 'Acquisition_value']].isna().all(axis=None)

    def test_the_amounts_used_do_not_count_the_purchases(self, served):
        from lsms_library.transformations import nitrogen_kg, seed_kg
        for used in (nitrogen_kg, seed_kg):
            with warnings.catch_warnings():
                warnings.simplefilter('ignore')
                frames = [used(x) for x in (served, served[~served['Carrier_role'].isin([ROLE, COUPON])])]
            pd.testing.assert_frame_equal(*(pd.DataFrame(f) for f in frames))
