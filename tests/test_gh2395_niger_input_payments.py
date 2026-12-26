"""GH #2395 step 1 -- Niger ``plot_inputs.Value_purchased`` in the two ECVMA rounds, and the
2014-15 purchase's own unit, ``Unit_purchased``.

What the household paid for the input bought, FCFA, on the row of the line it was recorded
on: as02cq08b (2011-12, rainy season, section 2C), as03cq08b (2011-12, dry season, 3C) and
AS02CQ08C (2014-15).  In 2014-15 the 08B is the *unit* of the purchase.  A blank is NA, a
recorded 0 is 0, each round's all-nines code is NA, and a payment admits no row.  2011-12
records no unit for the quantity bought, so it serves no ``Unit_purchased``.

One exception to "as recorded" (maintainer, 2026-12-24): a purchase of the same input, for seed of
the same crop, filed with the same numbers in both seasons of 2011-12 is served in the dry season,
the earlier one, and is missing on the rainy-season row
(``Niger::plot_inputs::purchase-in-both-seasons``).  Where the quantity used and its unit are the
same too, so is the use (``use-in-both-seasons``).

And one of GH #2475: a 2011-12 quantity bought that is the code of the line's unit, or 99, is
missing (``unit-code-as-quantity-bought``).

The 14 verified uses of 99 are missing under ``quantity-used-99-unknown``.

``TestConfig`` and ``TestSynthetic`` read no survey file.  ``TestReleased`` (``requires_s3``)
recomputes every served line of both rounds from the released files, read natively and
without the builder.
"""
from __future__ import annotations

import ast
import hashlib
import importlib.util
import runpy
import sys
import warnings

import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ROOT = countries_root() / 'Niger'
_DATA = {'2011-12': 'NER_2011_ECVMA_v01_M_Stata8', '2014-15': 'NER_2014_ECVMA-II_v02_M_STATA8'}
# section -> (round, file, slot, used, quantity used, bought, quantity bought, payment, code)
SECTIONS = {
    '2C': ('2011-12', 'ecvmaas2c_p1.dta', 'as02cq02', 'as02cq03', 'as02cq05a', 'as02cq07',
           'as02cq08a', 'as02cq08b', 999999),
    '3C': ('2011-12', 'ecvmaas3c_p1.dta', 'as03cq02', 'as03cq03', 'as03cq05a', 'as03cq07',
           'as03cq08a', 'as03cq08b', None),
    '2014-15': ('2014-15', 'ECVMA2_AS02CP1.dta', 'AS02CQ02', 'AS02CQ03', 'AS02CQ05A', 'AS02CQ07',
                'AS02CQ08A', 'AS02CQ08C', 99999999)}
# Quantities decoded before (GH #2161): 999, and 998 for household 15312 of 2C.
QUANTITY_CODES = {'2C': {'used': {999}, 'bought': {999}}, '3C': {'used': set(), 'bought': set()},
                  '2014-15': {'used': {999}, 'bought': {999}}}
# section -> payments recorded, codes among them, zeros, FCFA recorded.  Counted from the files.
RELEASED = {'2C': (2708, 15, 5, 23380105.0), '3C': (673, 0, 7, 17379150.0),
            '2014-15': (2873, 3, 14, 28706000.0)}
# Lines that say "bought", with a quantity, whose payment is the code: served, payment NA.
CODE_ON_A_PURCHASE = {('2C', '11410', s) for s in (5, 8, 13, 14)} | {
    ('2014-15', '1520180', s) for s in (13, 14)}


BOTH = 'Niger::plot_inputs::purchase-in-both-seasons'
USE = 'Niger::plot_inputs::use-in-both-seasons'
# Lines, households and FCFA of the purchases filed in both seasons of 2011-12, and the
# lines and households of those whose use was too.
IN_BOTH_SEASONS = (84, 48, 4687400.0)
USED_IN_BOTH_SEASONS = (80, 45)
# Read off the released files by hand, not found with a rule: household, crop as `crop` serves it,
# line of 2C, line of 3C, FCFA.  The same seed, quantity and amount on two different lines.
SAME_SEED_ON_ANOTHER_LINE = [
    (1210, 'Oignon frais', 12, 11, 20000), (2713, 'Oignon frais', 11, 12, 60000),
    (3101, 'Poivron frais', 12, 11, 20000), (3712, 'Poivron frais', 15, 14, 12500),
    (3717, 'Poivron frais', 13, 11, 17500), (3801, 'Poivron frais', 14, 11, 3850),
    (3805, 'Poivron frais', 14, 11, 4800), (6508, 'Niébé/Haricots secs', 14, 11, 10000),
    (6515, 'Patate douce', 15, 12, 1000), (6515, 'Niébé/Haricots secs', 14, 11, 10000)]
# household, line of both, crop in 2C, crop in 3C, quantity bought, FCFA: two purchases.
ANOTHER_SEED_ON_THE_SAME_LINE = [
    (4111, 11, 'oseille', 'laitue', 2, 1500), (4111, 13, 'gombo', 'poivron', 2, 1500),
    (4111, 14, 'courge', 'oignon', 2, 1500), (15804, 12, 'niébé', 'haricot vert', 3, 750)]
CODE = 'Niger::plot_inputs::unit-code-as-quantity-bought'
# section -> quantities bought that are the unit's code, that are 99, and that BOTH withholds already.
UNIT_CODES = {'2C': (388, 0, 38), '3C': (202, 13, 0)}
USED = 'Niger::plot_inputs::quantity-used-99-unknown'
# Used lines reporting 99 in 5a, counted independently in each release.
SAY_99 = {'2C': 1, '3C': 13}
# The 2014-15 unit codes as `u` serves them (AS02CQ05B, AS02CQ08B: the same nine labels).
UNITS = {1: 'Kg', 2: 'Gramme', 3: 'Tiya', 4: 'Tas', 5: 'Litre', 6: 'Sachet',
         7: 'Charrette asine', 8: 'Charrette bovine', 9: 'Sac'}


def _leaf(wave):
    return ROOT / wave / '_' / 'plot_inputs.py'


class TestConfig:

    @pytest.mark.parametrize('wave,column,want', [
        ('2011-12', 'Value_purchased', ["p + '08b'"]), ('2014-15', 'Value_purchased', ["'AS02CQ08C'"]),
        ('2011-12', 'Unit_purchased', None), ('2014-15', 'Unit_purchased', ["'AS02CQ08B'"])])
    def test_each_leaf_reads_the_amount_and_the_unit_from_their_own_variables(self, wave, column, want):
        value = [v for n in ast.walk(ast.parse(_leaf(wave).read_text(encoding='utf-8')))
                 if isinstance(n, ast.Dict) for k, v in zip(n.keys, n.values)
                 if getattr(k, 'value', None) == column]
        assert [[ast.unparse(n.slice) for n in ast.walk(v) if isinstance(n, ast.Subscript)]
                for v in value] == ([want] if want else [])

    def test_the_build_keys_are_the_scripts(self):
        entry = load_yaml(ROOT / '_' / 'data_scheme.yml')['Independent Wave Leaves']['plot_inputs']
        assert entry['scripts'] == {wave: hashlib.sha256(_leaf(wave).read_bytes()).hexdigest()
                                    for wave in ('2011-12', '2014-15', '2018-19', '2021-22')}

    def test_the_payment_is_money(self):
        """The column itself: `Cost` alone would make the table monetary."""
        from lsms_library import currency
        assert 'Value_purchased' in currency._monetary_columns('plot_inputs', 'Niger')

    @pytest.mark.parametrize('key,columns', [
        (BOTH, ['Quantity_purchased', 'Value_purchased']), (USE, ['Quantity']),
        (CODE, ['Quantity_purchased']), (USED, ['Quantity'])])
    def test_the_withheld_answers_are_registered(self, monkeypatch, key, columns):
        from lsms_library.derivations import derivation_records
        entry = derivation_records('Niger')[key]
        assert (entry['waves'], entry['columns']) == (['2011-12'], columns)
        assert callable(entry.resolve()) and callable(entry.resolve('inputs'))
        assert _niger(monkeypatch)._ECVMA_2011_WITHHELD[key] == columns

    def test_the_payment_codes(self):
        from lsms_library.missing_codes import load_decisions
        got = {(d.file.rsplit('/', 1)[1], d.variable): (d.codes, d.meanings, d.tier, d.when)
               for d in load_decisions(ROOT / '_' / 'missing_codes.yml')
               if d.variable.lower() in ('as02cq08b', 'as03cq08b', 'as02cq08c')}
        assert got == {(x[1], x[7]): ((x[8],), ('missing',), 'B', None)
                       for x in SECTIONS.values() if x[8]}


def _niger(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / '_'))
    monkeypatch.delitem(sys.modules, 'niger', raising=False)
    spec = importlib.util.spec_from_file_location('_niger2395', ROOT / '_' / 'niger.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TestSynthetic:
    """Household 7-3: urea, then three seed lines that differ only in what was paid.  In 2011-12
    line 12 was filed with the same quantity and amount in both seasons."""

    @staticmethod
    def _build(monkeypatch, wave, counted=True):
        early = wave == '2011-12'

        def lines(section):
            _, _, slot, used, q, bought, qb, paid, _ = SECTIONS[section]
            pre = slot[:-2]
            unit, crop = pre + ('05b' if early else '05B'), pre + '04'
            n = pd.DataFrame({'hid': 703, 'GRAPPE': 7, 'MENAGE': 3, 'EXTENSION': 0,
                              slot: [13, 11, 12, 14, 6, 15], used: [1, 1, 1, 2, 1, 1],
                              crop: 1.0, q: 2.0, unit: 1.0, bought: [1, 1, 1, 1, 2, 9],
                              qb: [2.0, 2.0, 2.0, 2.0, None, None],
                              paid: [300.0, 0.0, 1250.0, 99.0, None, None]})
            if not early:
                n['AS02CQ08B'] = [1.0, 3.0, 2.0, 3.0, None, 9.0]
            if section == '3C':
                n[paid] = n[paid].where(n[slot].eq(12), n[paid] + 5)
            c = n.astype(object)
            c[slot] = ['semences'] * 4 + ['urée', 'semences']
            c[crop], c[unit] = 'mil', 'kg'
            if not early:
                c['AS02CQ08B'] = ['Kilogramme', 'Tiya', 'Gramme', 'Tiya', None, 'Sac']
            return n, c

        def read(path, convert_categoricals=True, **kw):
            section = wave if not early else {'2c': '2C', '3c': '3C'}[str(path)[-9:-7]]
            return lines(section)[bool(convert_categoricals)]

        written = []
        monkeypatch.setattr(local_tools, 'get_dataframe', read)
        monkeypatch.setattr(local_tools, 'to_parquet', lambda df, *a, **k: written.append(df))
        _niger(monkeypatch)
        if not counted:         # invented lines: not the numbers the rulings were made on
            helpers = local_tools.get_formatting_functions
            monkeypatch.setattr(local_tools, 'get_formatting_functions', lambda *a, **k: {
                **helpers(*a, **k), 'check_ecvma_2011_input_rulings': lambda rulings: None})
        monkeypatch.chdir(_leaf(wave).parent)
        runpy.run_path(str(_leaf(wave)))
        return wave, written[0]

    @pytest.fixture(params=['2011-12', '2014-15'])
    def built(self, request, monkeypatch):
        return self._build(monkeypatch, request.param, counted=False)

    def test_other_files_stop_the_build(self, monkeypatch):
        with pytest.raises(AssertionError, match='the released lines changed'):
            self._build(monkeypatch, '2011-12')

    def test_each_payment_is_on_its_own_line(self, built):
        wave, out = built
        got = {tuple(x.split(':')[-1].split('=')): v
               for x, v in zip(out.index.get_level_values('input_obs'), out['Value_purchased'])}
        want = {13: 300, 11: 0, 12: 1250}
        name = 'as02cq02' if wave == '2011-12' else 'AS02CQ02'
        full = {(name, str(k)): v for k, v in want.items()}
        blank = {(name, '6'), (name, '15')}
        if wave == '2011-12':
            full.update({('as03cq02', k): v for k, v in (('13', 305), ('11', 5), ('12', 1250))})
            del full['as02cq02', '12']
            blank |= {('as02cq02', '12'), ('as03cq02', '6'), ('as03cq02', '15')}
        assert {k: v for k, v in got.items() if pd.notna(v)} == full
        assert {k for k, v in got.items() if pd.isna(v)} == blank   # the unused line 14 has no row

    def test_type_and_place(self, built):
        wave, out = built
        assert out['Value_purchased'].dtype == pd.Float64Dtype()
        unit, key = ([], ['Derivation']) if wave == '2011-12' else (['Unit_purchased'], [])
        assert list(out) == ['Quantity', 'Purchased', 'Quantity_purchased', *unit,
                             'Value_purchased', 'Applied', *key]
        assert not key or out['Derivation'].dtype == 'string'

    def test_a_purchase_filed_twice_stays_on_the_dry_season_line(self, built):
        wave, out = built
        if wave != '2011-12':
            assert 'Derivation' not in out
            return
        out = out.set_axis(out.index.get_level_values('input_obs').str.rsplit(':', n=1).str[1])
        assert out.index[out['Derivation'].notna()].tolist() == ['as02cq02=12']
        rainy, dry = out.loc['as02cq02=12'], out.loc['as03cq02=12']
        assert rainy['Derivation'] == f'{BOTH}+{USE}' and pd.isna(dry['Derivation'])
        withheld = ['Quantity', 'Quantity_purchased', 'Value_purchased']
        assert rainy[withheld].isna().all() and dry[withheld].tolist() == [2, 2, 1250]
        assert rainy['Purchased'] and dry['Purchased']                  # the row and answer 7 stay
        others = out.drop(index=['as02cq02=12'])
        assert others['Quantity'].eq(2).all()

    @staticmethod
    def _filed(section, **answers):
        """One line of 2C or 3C, by the names of its questions."""
        pre = SECTIONS[section][2][:-2]
        line = {'02': 11, '03': 1, '04': 8, '05a': 4, '05b': 6, '07': 1, '08a': 2, '08b': 300}
        line.update({k[1:]: v for k, v in answers.items() if k != 'hid'})
        return pd.DataFrame([{'hid': answers.get('hid', 7), **{pre + k: v for k, v in line.items()}}],
                            index=[40], dtype='float64')

    def test_what_counts_as_the_same_purchase(self, monkeypatch):
        """Household, input, quantity and amount equal, above zero, the input used in both.  The input is
        the line, but for seed (11 and up) the crop, on any line."""
        urea = dict(q02=3, q04=None)
        yes = [({}, {}), ({}, dict(q02=14)), (dict(q02=17), {}), (dict(q05a=1, q05b=2), {}), (urea, urea)]
        no = [dict(q04=9), dict(q04=None), dict(q02=12, q04=9), dict(hid=8), dict(q08a=3), dict(q08b=301),
              dict(q03=2), urea]
        no = [({}, x) for x in no] + [(x, {}) for x in no] + [(urea, {**urea, 'q02': 4})]
        no += [(x, x) for x in (dict(q08b=0), dict(q08a=0), dict(q08b=None), dict(q08a=None), dict(q03=2),
                                dict(q04=None))]
        derive = _niger(monkeypatch).derive_purchase_in_both_seasons
        for want, cases in ((True, yes), (False, no)):
            for a, b in cases:
                assert derive(self._filed('2C', **a), self._filed('3C', **b)).to_dict() == {40: want}, (a, b)

    def test_one_line_repeats_one_line(self, monkeypatch):
        """The same purchase on two rainy-season lines and on one dry-season line: one is repeated."""
        twice = pd.concat([self._filed('2C'), self._filed('2C', q02=12).set_axis([41])])
        dry = pd.concat([self._filed('3C', q02=13), self._filed('3C', q02=14).set_axis([41])])
        derive = _niger(monkeypatch).derive_purchase_in_both_seasons
        assert [derive(twice, x).sum() for x in (dry.iloc[:1], dry)] == [1, 2]
        assert derive(twice.iloc[:1], dry).sum() == 1

    def test_what_counts_as_the_same_use(self, monkeypatch):
        """The same purchase, and the same quantity used and unit."""
        niger = _niger(monkeypatch)
        for case, want in [({}, True), (dict(q02=12), True), (dict(q04=9), False), (dict(q05a=5), False),
                           (dict(q05b=7), False), (dict(q08b=301), False)]:
            for a, b in ((case, {}), ({}, case)):
                got = niger.derive_use_in_both_seasons(self._filed('2C', **a), self._filed('3C', **b))
                assert got.tolist() == [want], (a, b)

    @pytest.mark.parametrize('section', ['2C', '3C'])
    def test_what_counts_as_a_unit_code(self, monkeypatch, section):
        """The code of the line's unit (6) where a payment and another use are recorded; or 99."""
        derive = _niger(monkeypatch).derive_unit_code_as_quantity_bought
        code = dict(q08a=6)
        for case, want in [(code, True), ({}, False), (dict(q08a=99), True), (dict(q08a=99, q05a=0), True),
                           ({**code, 'q05a': 6}, False), ({**code, 'q05a': 0}, False),
                           ({**code, 'q05a': None}, False), ({**code, 'q08b': 0}, False),
                           ({**code, 'q08b': None}, False), ({**code, 'q03': 2}, False),
                           (dict(q08a=99, q03=2), False), (dict(q08a=None, q05b=None), False)]:
            assert derive(self._filed(section, **case), section).to_dict() == {40: want}, case

    @pytest.mark.parametrize('section', ['2C', '3C'])
    def test_the_review_covers_exactly_the_approved_set_of_answers(self, monkeypatch, section):
        niger = _niger(monkeypatch)
        prefix = niger._ECVMA_2011_INPUTS[section][0]
        make = self._filed
        approved = pd.concat([make(section, q05a=99), make(section, hid=8, q05a=99, q07=2,
                                                         q08a=None, q08b=None)], ignore_index=True)
        derive = niger.derive_quantity_used_99
        with pytest.raises(AssertionError, match='released lines changed'):
            derive(approved, section)
        monkeypatch.setitem(niger._ECVMA_2011_USED_99_SHA256, section, niger._used_99_digest(approved, section))
        sample = pd.concat([approved, make(section, q05a=98), make(section, q05a=99, q03=2),
                            make(section, q05a=None)], ignore_index=True)
        assert derive(sample, section).tolist() == [True, True, False, False, False]
        assert derive(sample.iloc[::-1].astype('Int64'), section).tolist() == [False, False, False, True, True]
        # Changing one operand must fail even when the number of candidates stays fixed.
        for column in approved:
            altered = approved.copy()
            altered.loc[0, column] += 1
            with pytest.raises(AssertionError, match='released lines changed'):
                derive(altered, section)
        extra = make(section, hid=9, q05a=99)
        for drift in [approved.iloc[1:], pd.concat([approved, extra]), pd.concat([approved, approved])]:
            with pytest.raises(AssertionError, match='released lines changed'):
                derive(drift, section)
        zero = approved.copy()
        zero.loc[1, prefix + '08b'] = 0
        with pytest.raises(AssertionError, match='released lines changed'):
            derive(zero, section)

    @pytest.mark.parametrize('section', ['2C', '3C'])
    def test_the_two_quantities_have_separate_keys_and_keep_the_payment(self, monkeypatch, section):
        niger = _niger(monkeypatch)
        other = {'2C': '3C', '3C': '2C'}[section]
        filed = {section: self._filed(section, q05a=99, q08a=99), other: self._filed(other, q08b=1)}
        monkeypatch.setitem(niger._ECVMA_2011_USED_99_SHA256, section,
                            niger._used_99_digest(filed[section], section))
        got = niger.ecvma_2011_input_rulings(filed['2C'], filed['3C'])[section]
        assert [k for k, lines in got.items() if lines.any()] == [CODE, USED]
        served = niger.withhold_ecvma_2011_answers(pd.DataFrame(
            {'Quantity': [99., 99], 'Quantity_purchased': [99., 5], 'Value_purchased': [300., 300]}),
            {k: [bool(lines.any()), False] for k, lines in got.items()})
        assert served['Quantity'].isna().tolist() == [True, False]
        assert served['Quantity_purchased'].isna().tolist() == [True, False]
        assert served['Value_purchased'].tolist() == [300, 300]
        assert served['Derivation'].fillna('').tolist() == [f'{USED}+{CODE}', '']

    def test_the_seasons_come_before_the_unit_code(self, monkeypatch):
        niger = _niger(monkeypatch)
        rainy, dry = (self._filed(s, q08a=6) for s in ('2C', '3C'))
        got = {s: {k for k, lines in keys.items() if lines.all()}
               for s, keys in niger.ecvma_2011_input_rulings(rainy, dry).items()}
        assert got == {'2C': {BOTH, USE}, '3C': {CODE}}
        got = niger.ecvma_2011_input_rulings(rainy, self._filed('3C', q08a=7))
        assert [k for k, lines in got['2C'].items() if lines.any()] == [CODE]
        served = niger.withhold_ecvma_2011_answers(pd.DataFrame(
            {'Quantity': [4., 5], 'Quantity_purchased': [6., 6], 'Value_purchased': [300., 300]}),
            {CODE: [True, False]})
        assert served['Quantity_purchased'].isna().tolist() == [True, False]
        assert (served['Quantity'].tolist(), served['Value_purchased'].tolist()) == ([4, 5], [300, 300])
        assert served['Derivation'].fillna('').tolist() == [CODE, '']

    def test_the_purchase_unit_is_its_own_in_the_words_of_u(self, built):
        wave, out = built
        if wave == '2011-12':
            assert 'Unit_purchased' not in out
            return
        got = dict(zip(out.index.get_level_values('input_obs').str.rsplit('=', n=1).str[1].astype(int),
                       out['Unit_purchased']))
        # Line 15: the purchase is "Manquant", so its unit code 9 is not Sac.
        assert {k: v for k, v in got.items() if pd.notna(v)} == {13: 'Kg', 11: 'Tiya', 12: 'Gramme'}
        assert out['Unit_purchased'].dtype == 'string' and set(got) == {11, 12, 13, 6, 15}

    def test_a_frame_without_a_payment_keeps_its_columns(self, monkeypatch):
        # The EHCVM leaves attach theirs after this tail; their parcels have none.
        out = _niger(monkeypatch)._finish_plot_inputs(
            pd.DataFrame({'i': ['1'], 'input': ['Seed'], 'u': ['Kg'], 'Quantity': [1.0]}), '2018-19')
        assert list(out) == ['Quantity', 'Purchased', 'Quantity_purchased', 'Applied']


def _number(x):
    return None if pd.isna(x) else round(float(x), 6)


def _household(raw, wave):
    if wave == '2011-12':
        return raw['hid'].astype(int).astype(str)
    return (raw['GRAPPE'].astype(int).astype(str) + '0'
            + raw['MENAGE'].astype(int).astype(str).str.zfill(2)
            + raw['EXTENSION'].astype(int).astype(str))


_SERVED = {}


def _served(wave):
    if wave not in _SERVED:
        import lsms_library as ll
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            country = ll.Country('Niger')
            _SERVED[wave] = country.plot_inputs(waves=[wave]), country.updated_ids.get(wave, {})
    return _SERVED[wave]


@pytest.mark.requires_s3
class TestReleased:

    @pytest.fixture(scope='class', params=list(SECTIONS))
    def cell(self, request):
        """The released used lines, and the served rows of the same section, by (i, slot)."""
        from lsms_library.local_tools import get_dataframe
        section = request.param
        wave, name, slot, used, q, bought, qb, paid, code = SECTIONS[section]
        raw = get_dataframe(str(ROOT / wave / 'Data' / _DATA[wave] / name),
                            convert_categoricals=False, missing_codes=False)
        no_input = raw[slot].isna()                 # empty lines of the 2011-12 rosters
        assert raw.loc[no_input, [used, q, bought, qb, paid]].isna().all(axis=None)
        raw = raw[~no_input]
        served, ids = _served(wave)
        lines = pd.DataFrame({'hh': _household(raw, wave), 'slot': raw[slot].astype(int),
                              'used': raw[used], 'q': raw[q], 'bought': raw[bought],
                              'qb': raw[qb], 'paid': raw[paid]})
        lines['i'] = lines['hh'].map(lambda x: ids.get(x, x))
        for column, question in (('crop', '04'), ('unit', '05b' if slot.islower() else '05B')):
            lines[column] = raw[slot[:-2] + question]
        lines['moved'] = lines['twice'] = False     # on a used line of 3C too: the purchase, all of it
        if section == '2C':
            _, name3, slot3, used3, q3, _, qb3, paid3, _ = SECTIONS['3C']
            dry = get_dataframe(str(ROOT / wave / 'Data' / _DATA[wave] / name3),
                                convert_categoricals=False, missing_codes=False)
            dry = dry[dry[used3].eq(1) & dry[qb3].gt(0) & dry[paid3].gt(0)]
            what = lambda s, c: int(s) if s < 11 else f'seed of crop {int(c)}'      # noqa: E731
            filed = {(str(int(h)), what(s, c)): [_number(x) for x in rest] for h, s, c, *rest in zip(
                dry['hid'], *(dry[c] for c in (slot3, 'as03cq04', qb3, paid3, q3, 'as03cq05b')))}
            assert len(filed) == len(dry)           # no input, and no crop, on two of these lines
            pairs = [(filed.get((r.hh, what(r.slot, r.crop))), [_number(x) for x in (r.qb, r.paid, r.q, r.unit)])
                     if r.used == 1 and r.qb > 0 and r.paid > 0 else (None, None) for r in lines.itertuples()]
            lines['moved'] = [there is not None and there[:2] == here[:2] for there, here in pairs]
            lines['twice'] = [there is not None and there == here for there, here in pairs]
        lines['code'] = lines['n99'] = lines['u99'] = False
        if wave == '2011-12':
            lines['code'] = (lines['used'].eq(1) & lines['paid'].gt(0) & lines['paid'].ne(code)
                             & lines['q'].gt(0) & lines['qb'].eq(lines['unit']) & lines['qb'].ne(lines['q']))
            lines['n99'] = lines['used'].eq(1) & lines['qb'].eq(99)
            lines['u99'] = lines['used'].eq(1) & lines['q'].eq(99)
        out = served.reset_index()
        out = out[out['input_obs'].str.contains(f'/{name}@dvc:', regex=False)]
        out = out.assign(slot=out['input_obs'].str.rsplit('=', n=1).str[1].astype(int))
        return section, code, lines, out

    def test_every_payment_is_on_a_used_line(self, cell):
        section, code, lines, _ = cell
        paid = lines[lines['paid'].notna()]
        assert paid['used'].eq(1).all()
        coded = paid['paid'].eq(code) if code else paid['paid'].isna()
        real = paid.loc[~coded, 'paid']
        assert (len(paid), int(coded.sum()), int(real.eq(0).sum()), real.sum()) == RELEASED[section]
        assert not real.isin([9, 99, 999, 9999, 99999]).any() and real.ge(0).all()

    def test_line_by_line(self, cell):
        """Each served line is its released line, payment and quantities, and no row is added."""
        section, code, lines, out = cell
        assert not out.duplicated(['i', 'slot']).any()
        used, bought = QUANTITY_CODES[section]['used'], QUANTITY_CODES[section]['bought']
        want = {}
        for r in lines[lines['used'].eq(1)].itertuples():
            coded = r.q in used or (section == '2C' and (r.hh, r.q) == ('15312', 998))
            value = (None if coded or r.twice or r.u99 else _number(r.q),
                     {1: True, 2: False}.get(r.bought),
                     None if r.qb in bought or r.moved or r.code or r.n99 else _number(r.qb),
                     None if r.paid == code or r.moved else _number(r.paid))
            if any(x is not None for x in value):      # a line with no answer left has no row
                want[r.i, r.slot] = value
        got = {(r.i, r.slot): (_number(r.Quantity), None if pd.isna(r.Purchased) else bool(r.Purchased),
                               _number(r.Quantity_purchased), _number(r.Value_purchased))
               for r in out.itertuples()}
        assert {k for k, v in want.items() if got.get(k) != v} == set()
        assert set(got) == set(want)
        if section != '2014-15':
            key = {(r.i, r.slot): r.Derivation for r in out.itertuples() if pd.notna(r.Derivation)}
            assert key == {(r.i, r.slot): f'{BOTH}+{USE}' if r.twice else BOTH if r.moved else '+'.join(
                               [USED] * r.u99 + [CODE] * (r.code or r.n99))
                           for r in lines[lines[['moved', 'code', 'n99', 'u99']].any(axis=1)].itertuples()}
            says = lines[lines['used'].eq(1) & lines['q'].eq(99)]
            assert len(says) == SAY_99[section]
            assert (int(lines['code'].sum()), int(lines['n99'].sum()),
                    int((lines['code'] & lines['moved']).sum())) == UNIT_CODES[section]
            twice = lines[lines['twice']]
            assert (len(twice), twice['hh'].nunique()) == (USED_IN_BOTH_SEASONS if section == '2C' else (0, 0))

    def test_total_per_input(self, cell):
        """The FCFA per input, the released side told apart by the slot (11 to 17 are seed)."""
        section, code, lines, out = cell
        real = lines[lines['paid'].notna() & ~lines['paid'].eq(code if code else -1)]
        moved = real[real['moved']]
        assert (len(moved), moved['hh'].nunique(), moved['paid'].sum()) == (
            IN_BOTH_SEASONS if section == '2C' else (0, 0, 0))
        real = real[~real['moved']]
        want = real.groupby(real['slot'].where(real['slot'] < 11, 11))['paid'].sum()
        got = out.groupby(out['slot'].where(out['slot'] < 11, 11))['Value_purchased'].sum(min_count=1)
        assert got.dropna().astype(float).to_dict() == want.to_dict()
        assert out.loc[out['slot'] > 10, 'input'].eq('Seed').all()
        assert out.loc[out['slot'] < 11].groupby('slot')['input'].nunique().eq(1).all()

    def test_a_purchase_whose_payment_is_the_code_keeps_its_row(self, cell):
        section, code, lines, out = cell
        coded = lines[lines['paid'].eq(code if code else -1) & lines['bought'].eq(1)]
        assert {(section, h, s) for h, s in zip(coded['hh'], coded['slot'])} == {
            k for k in CODE_ON_A_PURCHASE if k[0] == section}
        rows = out.set_index(['i', 'slot']).loc[list(zip(coded['i'], coded['slot']))]
        assert rows['Value_purchased'].isna().all() and rows['Quantity_purchased'].gt(0).all()

    def test_the_unit_of_the_2014_purchase(self):
        """Line by line AS02CQ08B, in the labels of `u`; every purchase has one, and no other
        line.  270-8-0 slot 12 has the missing code in every purchase answer, its unit's 9 too."""
        from lsms_library.local_tools import get_dataframe
        raw = get_dataframe(str(ROOT / '2014-15' / 'Data' / _DATA['2014-15'] / 'ECVMA2_AS02CP1.dta'),
                            convert_categoricals=False, missing_codes=False)
        raw = raw[raw['AS02CQ03'].eq(1)]
        served, ids = _served('2014-15')
        coded = raw['AS02CQ07'].eq(9)
        assert list(zip(_household(raw, '2014-15')[coded], raw.loc[coded, 'AS02CQ02'],
                        raw.loc[coded, 'AS02CQ08B'])) == [('2700080', 12, 9)]
        want = {(ids.get(h, h), int(s)): (UNITS.get(u, 'Unknown'), None if c else UNITS.get(b))
                for h, s, u, b, c in zip(_household(raw, '2014-15'), raw['AS02CQ02'],
                                         raw['AS02CQ05B'], raw['AS02CQ08B'], coded)}
        out = served.reset_index()
        got = {(r.i, int(r.input_obs.rsplit('=', 1)[1])):
               (r.u, None if pd.isna(r.Unit_purchased) else r.Unit_purchased) for r in out.itertuples()}
        assert {k for k in got if got[k] != want[k]} == set()
        bought = out[out['Purchased'].eq(True)]
        assert len(bought) == 2872 and bought['Unit_purchased'].notna().all()
        assert out.loc[~out['Purchased'].eq(True), 'Unit_purchased'].isna().all()
        assert int((bought['Unit_purchased'] != bought['u']).sum()) == 143
        assert set(bought['Unit_purchased']) == set(UNITS.values()) == set(out['u']) - {'Unknown'}

    def test_the_repeated_purchases_can_be_read_back(self):
        """derivation_inputs gives both filed lines, on the served rainy-season row."""
        import lsms_library as ll
        served = _served('2011-12')[0].reset_index()
        kept_in_3c = served['Derivation'].str.contains(BOTH, regex=False).fillna(False)
        rows = served[kept_in_3c].set_index(['t', 'i', 'input_obs'])
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            filed = ll.Country('Niger').derivation_inputs(BOTH)
            whole = ll.Country('Niger').derivation_inputs(USE)
        assert len(filed) == IN_BOTH_SEASONS[0] and filed.index.is_unique
        assert filed.index.sort_values().equals(rows.index.sort_values())
        assert rows[['Quantity_purchased', 'Value_purchased']].isna().all(axis=None)
        assert rows['Quantity'].isna().sum() == USED_IN_BOTH_SEASONS[0]
        assert rows['Purchased'].all()
        assert rows.index.get_level_values('input_obs').str.contains('as02cq02=').all()
        for q in ('08a', '08b'):
            assert filed['as02cq' + q].eq(filed['as03cq' + q]).all()
        fixed = filed['as02cq02'].lt(11)
        assert filed.loc[fixed, 'as02cq02'].eq(filed.loc[fixed, 'as03cq02']).all()
        assert filed.loc[~fixed, 'as03cq02'].ge(11).all() and (int(fixed.sum()), int((~fixed).sum())) == (60, 24)
        assert filed.loc[~fixed, 'as02cq04'].eq(filed.loc[~fixed, 'as03cq04']).all()
        assert int(filed['as02cq02'].ne(filed['as03cq02']).sum()) == len(SAME_SEED_ON_ANOTHER_LINE)
        assert filed['as02cq08b'].sum() == IN_BOTH_SEASONS[2]
        assert whole.index.sort_values().equals(rows.index[rows['Quantity'].isna()].sort_values())
        assert whole['as02cq05a'].eq(whole['as03cq05a']).all()
        assert whole.equals(filed.loc[whole.index])
        dry = served[served['input_obs'].str.contains('/ecvmaas3c_p1.dta@', regex=False)]
        dry = dry.assign(slot=dry['input_obs'].str.rsplit('=', n=1).str[1].astype(int))
        pairs = list(zip(filed.index.get_level_values('i'), filed['as03cq02'].astype(int)))
        kept = dry.set_index(['i', 'slot']).loc[pairs]
        assert kept['Value_purchased'].tolist() == filed['as03cq08b'].tolist()
        # The rainy-season row and the row that keeps its purchase say the same input and crop, in words.
        rows = rows.loc[filed.index]
        assert kept['input'].tolist() == rows['input'].tolist() and kept['crop'].tolist() == rows['crop'].tolist()

    def test_the_crop_says_which_seed(self):
        """On households read by hand: the same seed on another line is served once, another seed on the
        same line twice.  In the words of the served table and of the files, not in the rule's codes."""
        from lsms_library.local_tools import get_dataframe
        words = {}
        for section in ('2C', '3C'):
            wave, name, slot, *_ = SECTIONS[section]
            path, q = str(ROOT / wave / 'Data' / _DATA[wave] / name), slot[:-2]
            label, number = get_dataframe(path), get_dataframe(path, convert_categoricals=False)
            for k in number.index[number['hid'].isin([x[0] for x in ANOTHER_SEED_ON_THE_SAME_LINE])]:
                words[section, int(number.at[k, 'hid']), number.at[k, slot]] = (
                    str(label.at[k, q + '04']).strip().lower(), number.at[k, q + '08a'], number.at[k, q + '08b'])
        served, ids = _served('2011-12')
        out = served.reset_index()
        out['line'] = out['input_obs'].str.rsplit(':', n=1).str[1]
        out = out.set_index(['i', 'line'])
        row = lambda h, line: out.loc[(ids.get(str(h), str(h)), line)]      # noqa: E731
        for h, crop, slot, slot3, paid in SAME_SEED_ON_ANOTHER_LINE:
            rainy, dry = row(h, f'as02cq02={slot}'), row(h, f'as03cq02={slot3}')
            assert (rainy['crop'], dry['crop']) == (crop, crop)
            assert pd.isna(rainy['Value_purchased']) and dry['Value_purchased'] == paid, h
            assert BOTH in rainy['Derivation'] and (USE in rainy['Derivation']) == (h != 3805)
        for h, slot, crop, crop3, bought, paid in ANOTHER_SEED_ON_THE_SAME_LINE:
            assert words['2C', h, slot] == (crop, bought, paid) and words['3C', h, slot] == (crop3, bought, paid)
            for line in (f'as02cq02={slot}', f'as03cq02={slot}'):
                r = row(h, line)
                assert r['Value_purchased'] == paid and pd.notna(r['Quantity']), (h, line)
                assert pd.isna(r['Derivation']) or r['Derivation'] == CODE

    def test_no_purchase_is_served_in_both_seasons(self):
        """By the served words for input and crop, with the recorded quantity bought (the unit-code rule
        withholds some)."""
        from lsms_library.local_tools import get_dataframe
        served, ids = _served('2011-12')
        out = served[served['Value_purchased'].gt(0)].reset_index()
        found = {}
        for section in ('2C', '3C'):
            wave, name, slot, *_ = SECTIONS[section]
            raw = get_dataframe(str(ROOT / wave / 'Data' / _DATA[wave] / name), convert_categoricals=False)
            raw = raw[raw[slot].notna()]
            bought = {(ids.get(h, h), int(s)): q for h, s, q in zip(
                _household(raw, wave), raw[slot], raw[slot[:-2] + '08a'])}
            rows = out[out['input_obs'].str.contains(f'/{name}@', regex=False)]
            slots = rows['input_obs'].str.rsplit('=', n=1).str[1].astype(int)
            found[section] = {(r.i, r.input, r.crop, bought[r.i, s], r.Value_purchased)
                              for r, s in zip(rows.itertuples(), slots) if bought[r.i, s] > 0}
        assert len(found['3C']) == 661 and not found['2C'] & found['3C']

    def test_the_unit_codes_can_be_read_back(self):
        """derivation_inputs gives the filed numbers; with the 38 that BOTH withholds, all 603."""
        import lsms_library as ll
        served = _served('2011-12')[0].reset_index()
        rows = served[served['Derivation'].str.contains(CODE, regex=False).fillna(False)].set_index(
            ['t', 'i', 'input_obs'])
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            filed = ll.Country('Niger').derivation_inputs(CODE)
            pairs = ll.Country('Niger').derivation_inputs(BOTH)
        assert filed.index.is_unique and filed.index.sort_values().equals(rows.index.sort_values())
        assert (filed['as02cq08a'].count(), filed['as03cq08a'].count()) == (350, 215)
        assert rows['Quantity_purchased'].isna().all() and rows['Value_purchased'].gt(0).all()
        assert rows['Purchased'].all()
        assert rows['Quantity'].isna().equals(rows['Derivation'].str.contains(USED, regex=False).astype(bool))
        for s, dry in (('as02cq', False), ('as03cq', True)):
            x = filed[filed[s + '08a'].notna()]
            assert (x[s + '08a'].eq(x[s + '05b']) | (dry & x[s + '08a'].eq(99))).all()
            assert x[s + '08a'].ne(x[s + '05a']).where(x[s + '08a'].ne(99), True).all()
        both = pairs['as02cq08a'].eq(pairs['as02cq05b']) & pairs['as02cq08a'].ne(pairs['as02cq05a'])
        assert len(filed) + both.sum() == sum(a + b for a, b, _ in UNIT_CODES.values()) == 603

    def test_the_quantities_used_of_99_can_be_read_back(self):
        import lsms_library as ll
        served = _served('2011-12')[0].reset_index()
        rows = served[served['Derivation'].str.contains(USED, regex=False).fillna(False)].set_index(
            ['t', 'i', 'input_obs'])
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            filed = ll.Country('Niger').derivation_inputs(USED)
        assert filed.index.is_unique and filed.index.sort_values().equals(rows.index.sort_values())
        assert rows['Quantity'].isna().all()
        assert int(served['Quantity'].eq(99).sum()) == sum(SAY_99.values()) - len(rows)
        got = {s: filed[filed[p + '05a'].notna()] for s, p in (('2C', 'as02cq'), ('3C', 'as03cq')) if p + '05a' in filed}
        for s, p in (('2C', 'as02cq'), ('3C', 'as03cq')):
            wave, name, _, used, q, *_ = SECTIONS[s]
            raw = local_tools.get_dataframe(str(ROOT / wave / 'Data' / _DATA[wave] / name),
                                            convert_categoricals=False, missing_codes=False)
            selection = raw[raw[used].eq(1) & raw[q].eq(99)]
            assert len(selection) == len(got[s]) == SAY_99[s]
            fields = ['hid', *(p + col for col in ('02', '03', '04', '05a', '05b', '07', '08a', '08b'))]

            def ordered(frame):
                return frame[fields].sort_values(['hid', p + '02']).reset_index(drop=True).astype('Float64')

            assert ordered(selection).equals(ordered(got[s]))
        assert len(rows) == sum(SAY_99.values())
        # The rainy-season 99 could be real. Keep the millet, its native
        # unit, and the negative purchase answer available for sensitivity checks.
        rainy = got['2C'].iloc[0]
        assert rainy[['as02cq03', 'as02cq04', 'as02cq05b', 'as02cq07']].tolist() == [1, 1, 6, 2]
        assert rainy[['as02cq08a', 'as02cq08b']].isna().all()
        assert got['3C']['as03cq05b'].eq(99).sum() == 3
        assert got['3C']['as03cq08a'].eq(99).sum() == 5
        assert rows['Derivation'].str.contains(CODE, regex=False).sum() == 5
        paid = rows[rows['Value_purchased'].notna()]            # the payments stay
        assert (len(paid), paid['Value_purchased'].sum()) == (5, 108500)

    def test_2011_has_no_purchase_unit(self):
        assert 'Unit_purchased' not in _served('2011-12')[0]

    @pytest.mark.parametrize('wave', ['2011-12', '2014-15'])
    def test_the_payment_carries_its_currency(self, wave):
        import lsms_library as ll
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            served = ll.Country('Niger').plot_inputs(waves=[wave], currency='column')
        assert set(served.loc[served['Value_purchased'].notna(), 'currency']) == {'XOF'}
