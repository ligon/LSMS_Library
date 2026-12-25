"""GH #2395 step 1 -- Tanzania ``plot_inputs.Value_purchased``: what a household paid.

The 2019-20 and 2020-21 rounds ask the payment on the same line as the use, so each
payment is on the row of its plot and input (seed: plot and crop).  A blank payment is
missing and a recorded 0 is 0.  Two payments are added only where the table already adds
their amounts: one product named as first and second fertilizer of a plot.

``TestConfig`` and ``TestSynthetic`` read no survey file.  ``TestReleased``
(``requires_s3``) finds every payment in the released files again, without the builder,
and compares it with the served table.
"""
from __future__ import annotations

import contextlib
import importlib
import os
import sys
import warnings

import pandas as pd
import pytest

from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ROOT = countries_root() / 'Tanzania'
KEYS = ['i', 'plot_id', 'input', 'input_obs']
# wave -> (3A file, 4A file, household field, plot field).
FILES = {'2019-20': ('AG_SEC_3A', 'AG_SEC_4A', 'sdd_hhid', 'plotnum'),
         '2020-21': ('ag_sec_3a', 'ag_sec_4a', 'y5_hhid', 'plot_id')}
FERTILIZER = {1: 'DAP', 2: 'Urea', 3: 'TSP', 4: 'CAN', 5: 'SA', 6: 'NPK', 7: 'MRP',
              8: 'Other Fertilizer'}
# wave -> (payments in the files, rows holding one, payments of 0, shillings).
# Counted in the released files, not in the build.
COUNTS = {'2019-20': (820, 819, 29, 32736531.0), '2020-21': (4035, 4029, 46, 150583578.0)}


@contextlib.contextmanager
def _module():
    """The payment module as a wave script imports it."""
    before, path = os.getcwd(), list(sys.path)
    held = {k: sys.modules.pop(k, None) for k in ('tanzania', 'tanzania_input_payments')}
    os.chdir(ROOT / '2020-21' / '_')
    sys.path.insert(0, str(ROOT / '_'))
    try:
        yield importlib.import_module('tanzania_input_payments')
    finally:
        os.chdir(before)
        sys.path[:] = path
        for name, module in held.items():
            sys.modules.pop(name, None)
            if module is not None:
                sys.modules[name] = module


class TestConfig:

    def test_declared_optional_float(self):
        spec = load_yaml(ROOT / '_' / 'data_scheme.yml')['Data Scheme']['plot_inputs']
        assert spec['Value_purchased'] == {'type': 'float', 'optional': True}

    def test_monetary(self):
        from lsms_library import currency
        assert 'Value_purchased' in currency._DEFAULT_MONETARY['plot_inputs']


COLMAP = dict(hhid='hh', plot='plot', crop='crop')
PLOT_FIELDS = ['ag3a_41', 'ag3a_42', 'ag3a_43', 'ag3a_44', 'ag3a_45', 'ag3a_47', 'ag3a_48', 'ag3a_49',
               'ag3a_51', 'ag3a_54', 'ag3a_55', 'ag3a_56', 'ag3a_58', 'ag3a_60', 'ag3a_62_1',
               'ag3a_62_2', 'ag3a_63', 'ag3a_65a', 'ag3a_65b_1', 'ag3a_65b_2', 'ag3a_65c']
SEED_FIELDS = ['ag4a_08', 'ag4a_10_1', 'ag4a_10_2', 'ag4a_10c_1', 'ag4a_10c_2', 'ag4a_12']


def _build(plots=(), seeds=()):
    """(table without payments, table with them) of invented lines."""
    a = pd.DataFrame([{'hh': 'H', 'plot': 1, **x} for x in plots], columns=['hh', 'plot', *PLOT_FIELDS])
    b = pd.DataFrame([{'hh': 'H', 'plot': 1, 'ag4a_08': 2, 'ag4a_10_1': 5, 'ag4a_10_2': 1, **x} for x in seeds],
                     columns=['hh', 'plot', 'crop', *SEED_FIELDS])
    with _module() as mod:
        table = sys.modules['tanzania'].plot_inputs_for_wave('2020-21', a, b, COLMAP)
        return table, mod.with_payments(table, '2020-21', a, b, COLMAP)


UREA = {'ag3a_47': 1, 'ag3a_48': 2, 'ag3a_49': 50, 'ag3a_51': 60000}


class TestSynthetic:

    def test_each_input_takes_its_own_payment(self):
        table, out = _build(
            [{'ag3a_41': 1, 'ag3a_42': 90, 'ag3a_43': 1, 'ag3a_44': 30, 'ag3a_45': 11, **UREA, 'ag3a_54': 1,
              'ag3a_55': 4, 'ag3a_56': 25, 'ag3a_58': 33, 'ag3a_60': 1, 'ag3a_62_1': 1, 'ag3a_62_2': 2,
              'ag3a_63': 44, 'ag3a_65a': 1, 'ag3a_65b_1': 1, 'ag3a_65b_2': 2, 'ag3a_65c': 55}],
            [{'crop': 11, 'ag4a_10c_1': 2, 'ag4a_10c_2': 1, 'ag4a_12': 66}, {'crop': 12}])
        paid = out['Value_purchased'].groupby(level='input').sum().to_dict()
        assert paid == {'Organic Fertilizer': 11, 'Urea': 60000, 'CAN': 33, 'Herbicide': 44, 'Pesticide': 55,
                        'Seed': 66}
        assert pd.isna(out.xs('reported:4A:12', level='input_obs')['Value_purchased'].iloc[0])
        pd.testing.assert_frame_equal(out.drop(columns='Value_purchased'), table)

    def test_a_zero_payment_is_zero_and_a_blank_one_is_missing(self):
        _, out = _build([{**UREA, 'ag3a_51': 0}, {**UREA, 'plot': 2, 'ag3a_51': None}])
        paid = out['Value_purchased'].droplevel(['t', 'i', 'input', 'crop', 'u', 'input_obs'])
        assert paid['1'] == 0 and pd.isna(paid['2'])

    def test_one_product_in_both_slots_is_added_as_its_amounts_are(self):
        row, = _build([{**UREA, 'ag3a_54': 1, 'ag3a_55': 2, 'ag3a_56': 25, 'ag3a_58': 25000}])[1].itertuples()
        assert (row.Quantity, row.Value_purchased) == (75, 85000)

    def test_a_payment_without_a_row_is_refused(self):
        # Its line names no plot.
        with pytest.raises(ValueError, match='1 payments have no row'):
            _build([UREA, {**UREA, 'plot': None}])
        # Its line names no crop and no amount, so the table has no seed row.
        blank = {'crop': None, 'ag4a_10_1': None}
        with pytest.raises(ValueError, match='1 payments have no row'):
            _build([UREA], [{**blank, 'ag4a_12': 500}])
        assert len(_build([UREA], [{**blank, 'ag4a_12': 0}])[1]) == 1

    @pytest.mark.parametrize('answer', [2, None])
    @pytest.mark.parametrize('used, paid', [('ag3a_41', 'ag3a_45'), ('ag3a_47', 'ag3a_51'), ('ag3a_54', 'ag3a_58'),
                                            ('ag3a_60', 'ag3a_63'), ('ag3a_65a', 'ag3a_65c')])
    def test_a_payment_on_an_input_not_marked_as_used_is_refused(self, used, paid, answer):
        # Plot 1 uses urea, in the slot that is not under test.
        other = {'ag3a_54': 1, 'ag3a_55': 2, 'ag3a_56': 50, 'ag3a_58': None} if used == 'ag3a_47' else {
            **UREA, 'ag3a_51': None}
        line = {**other, 'ag3a_48': 2, 'ag3a_55': 2, used: answer}
        with pytest.raises(ValueError, match='1 payments are on an input marked as not used'):
            _build([{**line, paid: 500}])
        # A 0 there says nothing, so the payment of the urea that was used stays missing.
        row, = _build([{**line, paid: 0}])[1].itertuples()
        assert row.Quantity == 50 and pd.isna(row.Value_purchased)

    def test_a_negative_payment_is_refused(self):
        for plots, seeds in (([{**UREA, 'ag3a_51': -1}], []), ([UREA], [{'crop': 11, 'ag4a_12': -1}]),
                             ([{**UREA, 'ag3a_54': 2, 'ag3a_58': -1}], [])):
            with pytest.raises(ValueError, match='1 payments are negative'):
                _build(plots, seeds)

    def test_a_payment_with_two_rows_is_refused(self):
        spray = {'ag3a_60': 1, 'ag3a_62_1': 1, 'ag3a_63': 44}
        with pytest.raises(ValueError, match='more than one row'):
            _build([{**spray, 'ag3a_62_2': 1}, {**spray, 'ag3a_62_2': 2}])


def _raw(wave):
    from lsms_library.local_tools import get_dataframe
    return [get_dataframe(str(ROOT / wave / 'Data' / f'{name}.dta'), convert_categoricals=False,
                          missing_codes=False) for name in FILES[wave][:2]]


def _in_the_files(wave):
    """Every recorded payment, one line each, with the keys of its row."""
    from lsms_library.local_tools import format_id
    a, b = _raw(wave)
    _, _, hhid, plot = FILES[wave]
    kinds = [(a, 'ag3a_45', 'Organic Fertilizer', None), (a, 'ag3a_51', a['ag3a_48'].map(FERTILIZER), None),
             (a, 'ag3a_58', a['ag3a_55'].map(FERTILIZER), None), (a, 'ag3a_63', 'Herbicide', None),
             (a, 'ag3a_65c', 'Pesticide', None), (b, 'ag4a_12', 'Seed', b['cropid'])]
    lines = []
    for raw, paid, name, crop in kinds:
        obs = 'unresolved_observation' if crop is None else 'reported:4A:' + crop.astype(int).astype(str)
        x = pd.DataFrame({'i': raw[hhid].map(format_id), 'plot_id': raw[plot].map(format_id), 'input': name,
                          'input_obs': obs, 'paid': pd.to_numeric(raw[paid])})
        lines.append(x[x['paid'].notna()])
    return pd.concat(lines, ignore_index=True)


@pytest.fixture(scope='module')
def country():
    import lsms_library as ll
    return ll.Country('Tanzania')


@pytest.fixture(scope='module')
def served(country):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return country.plot_inputs()


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', FILES)
class TestReleased:

    def test_every_payment_is_served_as_recorded_and_nothing_else(self, served, country, wave):
        lines, moved = _in_the_files(wave), country.updated_ids.get(wave, {})
        want = lines.assign(i=lines['i'].map(lambda x: moved.get(x, x))).groupby(KEYS)['paid'].sum()
        rows = served.xs(wave, level='t')['Value_purchased'].dropna().reset_index()
        got = rows.set_index(KEYS)['Value_purchased'].astype(float)
        assert got.index.is_unique
        pd.testing.assert_series_equal(got.sort_index(), want.sort_index(), check_names=False,
                                       check_index_type=False, check_exact=True)
        assert (len(lines), len(got), int(got.eq(0).sum()), float(got.sum())) == COUNTS[wave]

    def test_a_payment_is_beside_its_purchase(self, served, wave):
        rows = served.xs(wave, level='t').reset_index()
        bought, paid = rows['Purchased'].fillna(False).astype(bool), rows['Value_purchased']
        assert paid[bought].notna().all() and not paid[~bought].gt(0).any()
        # Only seed and organic fertilizer record the amount bought, with its unit.
        asked = rows['input'].isin(['Seed', 'Organic Fertilizer'])
        full = rows['Quantity_purchased'].gt(0).fillna(False) & rows['Unit_purchased'].notna()
        assert (full == (asked & paid.notna())).all()
