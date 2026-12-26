"""GH #2395, #2097 -- Tanzania ``plot_inputs``: both seasons, and what a household paid.

The 2019-20 and 2020-21 rounds ask the inputs once for the long rains (3A, 4A) and once
for the short rains (3B, 4B).  Each season has its own rows (``season`` in the key), and
nothing is added across seasons.

The payment is asked on the same line as the use, so each
payment is on the row of its plot and input (seed: plot and crop).  A blank payment is
missing and a recorded 0 is 0.  Two payments are added only where the table already adds
their amounts: one product named as first and second fertilizer of a plot.  Twelve payments
inferred to have been recorded in thousands are served times 1,000 and say so in ``Derivation``.

``TestConfig`` and the classes on invented lines read no survey file.  ``TestReleased``
(``requires_s3``) finds every row and payment in the released files again, without the
builder, and compares them with the served table.
"""
from __future__ import annotations

import contextlib
import hashlib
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
SEASON = {'a': 'long rains', 'b': 'short rains'}
INDEX = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'season', 'input_obs']
FERTILIZER = {1: 'DAP', 2: 'Urea', 3: 'TSP', 4: 'CAN', 5: 'SA', 6: 'NPK', 7: 'MRP',
              8: 'Other Fertilizer'}
# (wave, section letter) -> (rows, payments in the files, rows holding one, payments of 0,
# shillings as recorded).  Counted in the released files, not in the build.
COUNTS = {('2019-20', 'a'): (1786, 820, 819, 29, 32736531.0), ('2020-21', 'a'): (8029, 4035, 4029, 46, 150583578.0),
          ('2019-20', 'b'): (326, 122, 122, 3, 1421807.0), ('2020-21', 'b'): (1438, 676, 671, 2, 20214381.0)}
# Independently checked against the file ids and amounts before the
# panel walk. The test fingerprints the physical rows in the census,
# separately from the survey module's answer checks.
THOUSANDS = {('2019-20', 'a'): ('41030216dbd1ed47906b4c3c57b31d76d06a2823c05ee9e0840a7c49f2e0831a',
             '527fd7b69be809a79336aeaac48b719a30b9c5811813ab7bfe876b7b16e66659',
             '7c58af305e21d3b4d4b3546469ba501e98deaddc7e278cd08242eb95c4395ccc',
             '999ada0f421d5d9ede7938d98f23a7e985cf44a3c8df5f5a4c89e1f868c189af',
             'ece91f3cf744f1de93b345ecade77a453f9e842f2bbf366994eed5299efe17ea'),
 ('2020-21', 'a'): ('0b0ac9d3da23f8ee0f8e3895d83d071d08ef3afa4298c8e67930fdb1b7ade5ce',
             '55b183d8c3085b5511f0e0236ddb4bf3edb52ae6cbcefe31b6e83681df17201d',
             '5ba73f8061badbe226092320886d937cfb7f94c05619d854bc1148dbdc29ec3f',
             '78b906edcaf314026049838db6f96fd271ed366074957696136dfa51f900b1c2',
             '96004d6b351d0863009127e405d6b50156c279feac1bf6f8e02116e6b4b56ba2',
             'f93e1d2cbcf0091b63ae8d5a697177a3c702f26ac256a40f3d72f4e2a60fb58e'),
 ('2020-21', 'b'): ('f30a13608372b180395b4ba77d5e68f546850ba4c43ed329805aa8affb0d92dd',)}
# Five related seed lines stay as recorded.
AS_RECORDED = {'a': ('13b855688ede05c69108a9ecdf06bfcd984466c1561196ae1c5939d5feff700d',
       '835f467b480a1a37afa117361806ab9cb095ad78a93a19c1561d114c161135f4',
       '87102d274d74320ca32412e6f05bea1406eef66f045490aa76b79734a51dbb54',
       'f962cc9160e23116a3db0b40a15187d1497706a2309dfe49c2f82b2fa9573a4b',
       'fa5a7d90693186121d4d6ab347693525e75cfcc625cba97cd13d26b010c2f3d7'),
 'b': ()}
KEY = 'Tanzania::plot_inputs::payment-thousandfold'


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

    def test_season_is_in_the_key_under_its_canonical_name(self):
        spec = load_yaml(ROOT / '_' / 'data_scheme.yml')['Data Scheme']['plot_inputs']
        assert [x.strip() for x in spec['index'].strip('()').split(',')] == INDEX
        shared = load_yaml(countries_root().parent / 'data_info.yml')['Index Info']['index_info']['plot_inputs']
        assert 'season' in str(shared)

    def test_the_registry_names_every_payment_in_thousands(self):
        with _module() as mod:
            assert set(mod.IN_THOUSANDS) == {(t, SEASON[letter]) for t, letter in THOUSANDS}
            for (t, letter), tokens in THOUSANDS.items():
                answers = mod.IN_THOUSANDS[t, SEASON[letter]]
                assert len(answers) == len(set(answers)) == len(tokens)
                assert all(len(household) == len(answer) == 64 for household, answer in answers)
        assert sum(map(len, THOUSANDS.values())) == 12

    def test_monetary(self):
        from lsms_library import currency
        assert 'Value_purchased' in currency._DEFAULT_MONETARY['plot_inputs']


COLMAP = dict(hhid='hh', plot='plot', crop='crop')
PLOT_FIELDS = ['ag3a_41', 'ag3a_42', 'ag3a_43', 'ag3a_44', 'ag3a_45', 'ag3a_47', 'ag3a_48', 'ag3a_49',
               'ag3a_51', 'ag3a_54', 'ag3a_55', 'ag3a_56', 'ag3a_58', 'ag3a_60', 'ag3a_62_1',
               'ag3a_62_2', 'ag3a_63', 'ag3a_65a', 'ag3a_65b_1', 'ag3a_65b_2', 'ag3a_65c']
SEED_FIELDS = ['ag4a_08', 'ag4a_10_1', 'ag4a_10_2', 'ag4a_10c_1', 'ag4a_10c_2', 'ag4a_12']


def _sections(plots=(), seeds=(), season='a'):
    """(section 3, section 4) of invented lines, under the names of ``season``."""
    a = pd.DataFrame([{'hh': 'H', 'plot': 1, **x} for x in plots], columns=['hh', 'plot', *PLOT_FIELDS])
    b = pd.DataFrame([{'hh': 'H', 'plot': 1, 'ag4a_08': 2, 'ag4a_10_1': 5, 'ag4a_10_2': 1, **x} for x in seeds],
                     columns=['hh', 'plot', 'crop', *SEED_FIELDS])
    return tuple(x.rename(columns=lambda c: c.replace('3a_', f'3{season}_').replace('4a_', f'4{season}_'))
                 for x in (a, b))


def _build(plots=(), seeds=()):
    """(table without payments, table with them) of invented lines of one season."""
    a, b = _sections(plots, seeds)
    with _module() as mod:
        table = sys.modules['tanzania'].plot_inputs_for_wave('2020-21', a, b, COLMAP)
        return table, mod.with_payments(table, '2020-21', a, b, COLMAP)


def _both(long, short, t='2020-21', *, review=None):
    """The table of invented (plots, seeds) lines of the two seasons."""
    with _module() as mod:
        if review is not None:
            mod.IN_THOUSANDS = review
        return mod.modern_plot_inputs(t, _sections(*long), _sections(*short, season='b'), COLMAP)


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
        pd.testing.assert_frame_equal(out.drop(columns=['Value_purchased', 'Derivation']), table)
        assert out['Derivation'].isna().all()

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
        with pytest.raises(ValueError, match='1 payments are on an input not marked as used'):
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


class TestSeasons:

    def test_the_same_plot_and_product_in_both_seasons_is_two_rows(self):
        seed = {'crop': 11, 'ag4a_10c_1': 2, 'ag4a_10c_2': 1}
        out = _both(([UREA], [{**seed, 'ag4a_12': 66}]),
                    ([{**UREA, 'ag3a_49': 30, 'ag3a_51': 9000}], [{**seed, 'ag4a_10_1': 7, 'ag4a_12': 0}]))
        assert list(out.index.names) == INDEX and out.index.is_unique
        flat = out.reset_index()[['input', 'season', 'input_obs', 'Quantity', 'Value_purchased']]
        assert sorted(flat.itertuples(index=False, name=None)) == [
            ('Seed', 'long rains', 'reported:4A:11', 5, 66), ('Seed', 'short rains', 'reported:4B:11', 7, 0),
            ('Urea', 'long rains', 'unresolved_observation', 50, 60000),
            ('Urea', 'short rains', 'unresolved_observation', 30, 9000)]

    def test_each_season_is_the_table_of_its_own_section(self):
        long = [UREA, {**UREA, 'plot': 2, 'ag3a_51': 70000}], [{'crop': 11}, {'crop': 41, 'ag4a_12': 500}]
        short = [{**UREA, 'ag3a_48': 4}], [{'crop': 11, 'ag4a_12': 700}]
        out = _both(long, short)
        for season, lines in (('long rains', long), ('short rains', short)):
            got = out.xs(season, level='season').reset_index()
            got['input_obs'] = got['input_obs'].str.replace('4B', '4A')
            expected = _build(*lines)[1].reset_index()
            letter = 'a' if season == 'long rains' else 'b'
            expected['SourceMember'] = pd.array([
                f'5639/ag_sec_{4 if item == "Seed" else 3}{letter}.dta' for item in expected['input']
            ], dtype='string')
            expected['season_year'] = pd.Series(pd.NA, index=expected.index, dtype='Int64')
            expected['VoucherReceipt'] = pd.Series('unasked', index=expected.index, dtype='string')
            for slot in ('VoucherReceipt1', 'VoucherReceipt2'):
                expected[slot] = pd.Series(pd.NA, index=expected.index, dtype='string')
            pd.testing.assert_frame_equal(got, expected)

    def test_a_refusal_names_its_season(self):
        bad = [UREA, {**UREA, 'plot': 2, 'ag3a_47': 2}]
        with pytest.raises(ValueError, match='short rains: 1 payments are on an input not marked as used'):
            _both(([UREA], []), (bad, []))
        with pytest.raises(ValueError, match='long rains: 1 payments are on an input not marked as used'):
            _both((bad, []), ([UREA], []))
        # A payment needs a row of its own season: the long rains' row does not do.
        with pytest.raises(ValueError, match='short rains: 1 payments have no row'):
            _both(([UREA], [{'crop': 11}]), ([UREA], [{'crop': None, 'ag4a_10_1': None, 'ag4a_12': 500}]))

    def test_one_season_of_a_rate_is_a_filter_before_the_call(self):
        """The example in CONTENTS.org, "What a rate per hectare means"."""
        from lsms_library.transformations import fertilizer_rate, nitrogen_kg
        plot_inputs = _both(([UREA], []), ([UREA], []))
        # plot_features has the area on the row of the long rains only.
        plot_features = pd.DataFrame({'t': '2020-21', 'i': 'H', 'plot_id': '1',
                                      'season': ['long rains', 'short rains'], 'Area': [0.5, None]}
                                     ).set_index(['t', 'i', 'plot_id', 'season'])
        year = fertilizer_rate(plot_inputs, plot_features)
        assert year['Nitrogen_kg_per_ha'].tolist() == pytest.approx([2 * 50 * 0.46 / 0.5])
        for season in ('long rains', 'short rains'):
            inputs = plot_inputs.xs(season, level='season', drop_level=False)
            one = fertilizer_rate(inputs, plot_features)
            assert one['Nitrogen_kg_per_ha'].tolist() == pytest.approx([50 * 0.46 / 0.5])
            assert nitrogen_kg(inputs)['Nitrogen_kg'].tolist() == pytest.approx([50 * 0.46])
        # Filtered the same way, plot_features loses the area of the short rains.
        short = plot_features.xs('short rains', level='season', drop_level=False)
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            assert fertilizer_rate(plot_inputs, short).empty


class TestThousands:
    """An invented household reports the same fertilizer on two plots."""

    DAP = {'hh': 'H-sample', 'ag3a_54': 1, 'ag3a_55': 1}
    LINES = [{**DAP, 'plot': 8, 'ag3a_56': 18, 'ag3a_58': 29},
             {**DAP, 'plot': 7, 'ag3a_56': 31, 'ag3a_58': 65}]

    @staticmethod
    def _fixture(long, short, t='2020-21'):
        with _module() as mod:
            h = mod._fingerprint('2020-21', 'H-sample')
            listed = tuple((h, mod._fingerprint(
                '2020-21', 'H-sample', plot, 'DAP', 'unresolved_observation',
                'ag3a_58', [1., 1., qty, pay]))
                for plot, qty, pay in [('8', 18., 29.), ('7', 31., 65.)])
        return _both(long, short, t, review={('2020-21', 'long rains'): listed})

    def test_the_named_payments_are_corrected_and_marked(self):
        other = {**self.DAP, 'plot': 2, 'ag3a_56': 31, 'ag3a_58': 65}
        out = self._fixture(([*self.LINES, other], []), (self.LINES, []))
        flat = out.reset_index().set_index(['season', 'plot_id'])
        assert flat['Value_purchased'].to_dict() == {
            ('long rains', '8'): 29000, ('long rains', '7'): 65000, ('long rains', '2'): 65,
            ('short rains', '8'): 29, ('short rains', '7'): 65}
        assert flat['Derivation'].dropna().to_dict() == {('long rains', '8'): KEY, ('long rains', '7'): KEY}

    def test_only_the_named_question_is_corrected(self):
        both = {**self.LINES[0], 'ag3a_47': 1, 'ag3a_48': 1, 'ag3a_49': 10, 'ag3a_51': 14000}
        out = self._fixture(([both, self.LINES[1]], []), ([UREA], [])).xs('DAP', level='input')
        flat = out.reset_index().set_index('plot_id')
        assert flat.loc['8', ['Quantity', 'Value_purchased', 'Derivation']].tolist() == [28, 43000, KEY]

    @pytest.mark.parametrize('change', [{'ag3a_58': 30}, {'ag3a_58': 29000}, {'ag3a_58': None},
                                        {'ag3a_55': 2}, {'ag3a_56': 19}, {'plot': 4}])
    def test_another_answer_on_a_named_line_stops_the_build(self, change):
        with pytest.raises(ValueError, match='expected exactly one') as issue:
            self._fixture(([{**self.LINES[0], **change}, self.LINES[1]], []), ([UREA], []))
        assert 'H-sample' not in str(issue.value)

    def test_duplicate_answers_do_not_receive_two_corrections(self):
        raw, seeds = _sections([self.LINES[0], self.LINES[0]])
        with _module() as mod:
            identity = mod._fingerprint('2020-21', 'H-sample')
            answer = mod._fingerprint('2020-21', 'H-sample', '8', 'DAP', 'unresolved_observation',
                                      'ag3a_58', [1., 1., 18., 29.])
            mod.IN_THOUSANDS = {('2020-21', 'long rains'): ((identity, answer),)}
            payments = mod.payment_lines(raw, seeds, COLMAP)
            with pytest.raises(ValueError, match='found 2 matching answers'):
                mod.derive_payment_thousandfold(payments, '2020-21', raw, seeds, COLMAP)

    def test_a_named_household_belongs_to_its_own_round(self):
        out = self._fixture((self.LINES, []), ([UREA], []), t='2019-20')
        assert sorted(out['Value_purchased'].tolist()) == [29, 65, 60000]

    def test_a_reviewed_seed_checks_units_and_amounts_even_without_a_plot_interview(self):
        seed = {'hh': 'S-sample', 'plot': 9, 'crop': 11, 'ag4a_10c_1': 5,
                'ag4a_10c_2': 1, 'ag4a_12': 17}
        with _module() as mod:
            record = (mod._fingerprint('2020-21', 'S-sample'), mod._fingerprint(
                '2020-21', 'S-sample', '9', 'Seed', 'reported:4A:11', 'ag4a_12',
                [11., 2., 5., 1., 5., 1., 17.]))
        review = {('2020-21', 'long rains'): (record,)}
        out = _both(([UREA], [seed]), ([UREA], []), review=review)
        assert out.loc[out['Derivation'].notna(), 'Value_purchased'].tolist() == [17000]
        for column in ('ag4a_08', 'ag4a_10_1', 'ag4a_10_2', 'ag4a_10c_1', 'ag4a_10c_2'):
            with pytest.raises(ValueError, match='expected exactly one'):
                _both(([UREA], [{**seed, column: 3}]), ([UREA], []), review=review)


class TestShortThousands:
    """The digest binds the short-rains source question, even on a plot used twice."""

    DAP = {'hh': 'H-short', 'plot': 3, 'ag3a_47': 1, 'ag3a_48': 1, 'ag3a_49': 17, 'ag3a_51': 27}

    @staticmethod
    def _review():
        with _module() as mod:
            record = (mod._fingerprint('2020-21', 'H-short'), mod._fingerprint(
                '2020-21', 'H-short', '3', 'DAP', 'unresolved_observation',
                'ag3b_51', [1., 1., 17., 27.]))
        return {('2020-21', 'short rains'): (record,)}

    def test_the_other_season_plot_and_household_keep_their_payments(self):
        short = [self.DAP, {**self.DAP, 'plot': 4}, {**self.DAP, 'hh': 'Other'}]
        out = _both(([self.DAP], []), (short, []), review=self._review())
        rows = out.reset_index().set_index(['season', 'i', 'plot_id'])
        assert rows.Value_purchased.to_dict() == {
            ('long rains', 'H-short', '3'): 27, ('short rains', 'H-short', '3'): 27000,
            ('short rains', 'H-short', '4'): 27, ('short rains', 'Other', '3'): 27}
        assert rows.Derivation.dropna().to_dict() == {('short rains', 'H-short', '3'): KEY}
        assert rows.Quantity.eq(17).all()
        earlier = _both(([self.DAP], []), (short, []), t='2019-20', review=self._review())
        assert earlier.Value_purchased.eq(27).all() and earlier.Derivation.isna().all()

    @pytest.mark.parametrize('change', [{'ag3a_51': 28}, {'ag3a_51': 27000}, {'ag3a_51': None},
                                        {'ag3a_47': 2}, {'ag3a_48': 2}, {'ag3a_49': 18}, {'plot': 4},
                                        {'ag3a_47': 2, 'ag3a_51': None, 'ag3a_54': 1,
                                         'ag3a_55': 1, 'ag3a_56': 17, 'ag3a_58': 27}])
    def test_a_changed_short_answer_is_refused_even_if_the_long_line_matches(self, change):
        with pytest.raises(ValueError, match='short-rains payment, expected exactly one') as issue:
            _both(([self.DAP], []), ([{**self.DAP, **change}], []), review=self._review())
        assert 'H-short' not in str(issue.value)

    def test_a_repeat_or_a_missing_answer_with_a_seed_interview_is_refused(self):
        with pytest.raises(ValueError, match='found 2 matching answers'):
            _both(([self.DAP], []), ([self.DAP, self.DAP], []), review=self._review())
        with pytest.raises(ValueError, match='repeated reviewed payment slot'):
            _both(([self.DAP], []), ([self.DAP, {**self.DAP, 'ag3a_51': 28}], []), review=self._review())
        seed = {'hh': 'H-short', 'crop': 42}
        with pytest.raises(ValueError, match='found 0 matching answers'):
            _both(([self.DAP], []), ([UREA], [seed]), review=self._review())

    def test_the_second_slot_is_added_only_after_the_first_is_corrected(self):
        two = {**self.DAP, 'ag3a_54': 1, 'ag3a_55': 1, 'ag3a_56': 4, 'ag3a_58': 5000}
        out = _both(([UREA], []), ([two], []), review=self._review())
        row, = out.xs('short rains', level='season').itertuples()
        assert (row.Quantity, row.Value_purchased, row.Derivation) == (21, 32000, KEY)


def _raw(wave, letter):
    from lsms_library.local_tools import get_dataframe
    return [get_dataframe(str(ROOT / wave / 'Data' / f'{name[:-1]}{letter.upper() if name[-1] == "A" else letter}.dta'),
                          convert_categoricals=False, missing_codes=False) for name in FILES[wave][:2]]


def _in_the_files(wave, letter):
    """Every line of one season that uses an input: the keys of its row, amount and payment."""
    from lsms_library.local_tools import format_id
    a, b = _raw(wave, letter)
    _, _, hhid, plot = FILES[wave]
    # (used?, amount, payment, input), as the questions are numbered in both seasons.
    asked = [('41', '42', '45', 'Organic Fertilizer'), ('47', '49', '51', a[f'ag3{letter}_48'].map(FERTILIZER)),
             ('54', '56', '58', a[f'ag3{letter}_55'].map(FERTILIZER)), ('60', '62_1', '63', 'Herbicide'),
             ('65a', '65b_1', '65c', 'Pesticide')]
    lines = [pd.DataFrame({'i': a[hhid].map(format_id), 'plot_id': a[plot].map(format_id), 'input': name,
                           'input_obs': 'unresolved_observation', 'amount': a[f'ag3{letter}_{amount}'],
                           'paid': a[f'ag3{letter}_{paid}']})[a[f'ag3{letter}_{used}'].eq(1)]
             for used, amount, paid, name in asked]
    lines.append(pd.DataFrame({
        'i': b[hhid].map(format_id), 'plot_id': b[plot].map(format_id), 'input': 'Seed',
        'input_obs': f'reported:4{letter.upper()}:' + b['cropid'].astype(int).astype(str),
        'amount': b[f'ag4{letter}_10_1'], 'paid': b[f'ag4{letter}_12']}))
    # A 0 on a slot that was not used pays for nothing; anything else there would be lost here.
    for used, _, paid, _ in asked:
        assert not a[f'ag3{letter}_{paid}'].gt(0)[a[f'ag3{letter}_{used}'].ne(1)].any()
    return pd.concat(lines, ignore_index=True)


def _row_tokens(wave, letter, lines):
    def token(row):
        if pd.isna(row.paid) or pd.isna(row.amount):
            return None
        fields = [wave, letter, row.i, row.plot_id, row.input, row.input_obs,
                  str(float(row.amount)), str(float(row.paid))]
        return hashlib.sha256('|'.join(fields).encode()).hexdigest()
    return pd.Series([token(row) for row in lines.itertuples()], index=lines.index)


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
@pytest.mark.parametrize('letter', SEASON)
@pytest.mark.parametrize('wave', FILES)
class TestReleased:

    def test_every_line_of_the_files_is_served_and_nothing_else(self, served, country, wave, letter):
        lines, moved = _in_the_files(wave, letter), country.updated_ids.get(wave, {})
        paid = lines['paid'].dropna()
        tokens = _row_tokens(wave, letter, lines)
        expected = THOUSANDS.get((wave, letter), ())
        named = tokens.isin(expected)
        assert sorted(tokens[named]) == sorted(expected)
        lines['paid'] = lines['paid'].where(~named, lines['paid'] * 1000)
        lines['named'] = named
        lines['i'] = lines['i'].map(lambda x: moved.get(x, x))
        lines = lines.groupby(KEYS)
        rows = served.xs((wave, SEASON[letter]), level=['t', 'season']).reset_index().set_index(KEYS).sort_index()
        if not rows.index.is_unique:
            pytest.fail(f'{wave}, {letter}: duplicate survey keys', pytrace=False)
        for column, raw in (('Quantity', 'amount'), ('Value_purchased', 'paid')):
            actual = rows[column].astype('Float64')
            reference = lines[raw].sum(min_count=1).astype('Float64').sort_index()
            differs = False
            try:
                pd.testing.assert_series_equal(actual, reference, check_names=False,
                                               check_index_type=False, check_exact=True)
            except AssertionError:
                differs = True
            # Keep the assertion's source rows outside the exception chain.
            if differs:
                pytest.fail(f'{wave}, {letter}: {column} differs from its source lines', pytrace=False)
        marked = lines['named'].any()
        if not (rows['Derivation'].eq(KEY).fillna(False).astype(bool) == marked.sort_index()).all():
            pytest.fail(f'{wave}, {letter}: payment marks disagree', pytrace=False)
        assert rows['Derivation'].dropna().eq(KEY).all()
        got = rows['Value_purchased']
        assert (len(rows), len(paid), int(got.notna().sum()), int(got.eq(0).sum()), float(paid.sum())
                ) == COUNTS[wave, letter]

    def test_a_payment_is_beside_its_purchase(self, served, wave, letter):
        rows = served.xs((wave, SEASON[letter]), level=['t', 'season']).reset_index()
        bought, paid = rows['Purchased'].fillna(False).astype(bool), rows['Value_purchased']
        assert paid[bought].notna().all() and not paid[~bought].gt(0).any()
        # Only seed and organic fertilizer record the amount bought, with its unit.
        asked = rows['input'].isin(['Seed', 'Organic Fertilizer'])
        full = rows['Quantity_purchased'].gt(0).fillna(False) & rows['Unit_purchased'].notna()
        assert (full == (asked & paid.notna())).all()


@pytest.mark.requires_s3
class TestReleasedThousands:

    def test_the_source_lines_join_to_the_corrected_rows(self, served, country):
        lines = country.derivation_inputs(KEY)
        rows = served[served['Derivation'].eq(KEY).fillna(False).astype(bool)].reset_index().set_index(lines.index.names)
        assert len(lines) == len(rows) == 12
        if set(lines.index) != set(rows.index):
            pytest.fail('Payment marks disagree with released keys', pytrace=False)
        # Preserve each answer behind the correction, including seed units.
        fields = ('ag3a_47 ag3a_48 ag3a_49 ag3a_51'.split(),
                  'ag3a_54 ag3a_55 ag3a_56 ag3a_58'.split(), ['cropid', *SEED_FIELDS],
                  'ag3b_47 ag3b_48 ag3b_49 ag3b_51'.split())
        for group in fields:
            assert set(group) <= set(lines.columns)
            on = lines[group[-1]].notna()
            assert on.any() and lines.loc[on, group].notna().all().all()
        payments = lines[[group[-1] for group in fields]]
        assert payments.notna().sum(axis=1).eq(1).all()
        recorded = payments.sum(axis=1)
        if not (rows['Value_purchased'].reindex(lines.index).astype(float) == 1000 * recorded).all():
            pytest.fail('Released amounts differ from marked payments', pytrace=False)
        assert recorded.xs('long rains', level='season').sum() == 785
        assert recorded.sum() == 817

    def test_short_answer_uses_its_original_fields_and_matches_its_source(self, country):
        from lsms_library.local_tools import format_id
        lines = country.derivation_inputs(KEY, wave='2020-21')
        short = lines.xs('short rains', level='season').reset_index()
        assert len(short) == 1 and len(lines) == 7
        assert not short[['ag3a_51', 'ag3a_58', 'ag4a_12']].notna().any().any()
        raw, _ = _raw('2020-21', 'b')
        columns = ['ag3b_47', 'ag3b_48', 'ag3b_49', 'ag3b_51']
        row = short.iloc[0]
        hit = raw[raw.y5_hhid.eq(row.y5_hhid) & raw.plot_id.map(format_id).eq(row.plot_id)]
        if len(hit) != 1 or not hit.iloc[0][columns].eq(row[columns]).all():
            pytest.fail('The short-rains trace differs from the original answer', pytrace=False)
        earlier = country.derivation_inputs(KEY, wave='2019-20')
        assert len(earlier) == 5 and set(earlier.index.get_level_values('season')) == {'long rains'}

    @pytest.mark.parametrize('letter', ['a', 'b'])
    def test_reviewed_and_retained_payments_follow_the_file_id(self, served, country, letter):
        for wave in FILES:
            raw = _in_the_files(wave, letter)
            tokens = _row_tokens(wave, letter, raw)
            corrected = THOUSANDS.get((wave, letter), ())
            kept = AS_RECORDED[letter] if wave == '2020-21' else ()
            target = tokens.isin(corrected + kept)
            assert sorted(tokens[target]) == sorted(corrected + kept)
            rows = served.xs((wave, SEASON[letter]), level=['t', 'season']).reset_index()
            for pos, line in raw[target].iterrows():
                marked = tokens[pos] in corrected
                moved = country.updated_ids[wave].get(line.i, line.i)
                values = [moved, line.plot_id, line.input, line.input_obs]
                hit = rows[rows[KEYS].eq(values).all(axis=1)]
                if len(hit) != 1:
                    pytest.fail(f'{wave}, {letter}: expected one payment row', pytrace=False)
                correct = hit['Value_purchased'].eq((1000 if marked else 1) * line.paid).fillna(False)
                mark = hit['Derivation'].eq(KEY).fillna(False) if marked else hit['Derivation'].isna()
                if not (correct & mark).all():
                    pytest.fail(f'{wave}, {letter}: payment or mark differs from decision', pytrace=False)
