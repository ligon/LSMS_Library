"""GH #2395 step 1 -- Niger ``plot_inputs.Value_purchased`` in the two ECVMA rounds, and the
2014-15 purchase's own unit, ``Unit_purchased``.

What the household paid for the input bought, FCFA, on the row of the line it was recorded
on: as02cq08b (2011-12, rainy season, section 2C), as03cq08b (2011-12, dry season, 3C) and
AS02CQ08C (2014-15).  In 2014-15 the 08B is the *unit* of the purchase.  A blank is NA, a
recorded 0 is 0, each round's all-nines code is NA, and a payment admits no row.  2011-12
records no unit for the quantity bought, so it serves no ``Unit_purchased``.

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
# section -> payments recorded, codes among them, zeros, FCFA served.  Counted from the files.
RELEASED = {'2C': (2708, 15, 5, 23380105.0), '3C': (673, 0, 7, 17379150.0),
            '2014-15': (2873, 3, 14, 28706000.0)}
# Lines that say "bought", with a quantity, whose payment is the code: served, payment NA.
CODE_ON_A_PURCHASE = {('2C', '11410', s) for s in (5, 8, 13, 14)} | {
    ('2014-15', '1520180', s) for s in (13, 14)}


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
    """Household 7-3: urea, then three seed lines that differ only in what was paid."""

    @pytest.fixture(params=['2011-12', '2014-15'])
    def built(self, request, monkeypatch):
        wave = request.param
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
                n[paid] = n[paid] + 5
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
        monkeypatch.chdir(_leaf(wave).parent)
        runpy.run_path(str(_leaf(wave)))
        return wave, written[0]

    def test_each_payment_is_on_its_own_line(self, built):
        wave, out = built
        got = {tuple(x.split(':')[-1].split('=')): v
               for x, v in zip(out.index.get_level_values('input_obs'), out['Value_purchased'])}
        want = {13: 300, 11: 0, 12: 1250}
        name = 'as02cq02' if wave == '2011-12' else 'AS02CQ02'
        full = {(name, str(k)): v for k, v in want.items()}
        blank = {(name, '6'), (name, '15')}
        if wave == '2011-12':
            full.update({('as03cq02', str(k)): v + 5 for k, v in want.items()})
            blank |= {('as03cq02', '6'), ('as03cq02', '15')}
        assert {k: v for k, v in got.items() if pd.notna(v)} == full
        assert {k for k, v in got.items() if pd.isna(v)} == blank   # the unused line 14 has no row

    def test_type_and_place(self, built):
        wave, out = built
        assert out['Value_purchased'].dtype == pd.Float64Dtype()
        unit = [] if wave == '2011-12' else ['Unit_purchased']
        assert list(out) == ['Quantity', 'Purchased', 'Quantity_purchased', *unit,
                             'Value_purchased', 'Applied']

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
            value = (None if r.q in used or (section == '2C' and (r.hh, r.q) == ('15312', 998))
                     else _number(r.q),
                     {1: True, 2: False}.get(r.bought),
                     None if r.qb in bought else _number(r.qb),
                     None if r.paid == code else _number(r.paid))
            if any(x is not None for x in value):      # a line with no answer left has no row
                want[r.i, r.slot] = value
        got = {(r.i, r.slot): (_number(r.Quantity), None if pd.isna(r.Purchased) else bool(r.Purchased),
                               _number(r.Quantity_purchased), _number(r.Value_purchased))
               for r in out.itertuples()}
        assert {k for k, v in want.items() if got.get(k) != v} == set()
        assert set(got) == set(want)

    def test_total_per_input(self, cell):
        """The FCFA per input, the released side told apart by the slot (11 to 17 are seed)."""
        _, code, lines, out = cell
        real = lines[lines['paid'].notna() & ~lines['paid'].eq(code if code else -1)]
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

    def test_2011_has_no_purchase_unit(self):
        assert 'Unit_purchased' not in _served('2011-12')[0]

    @pytest.mark.parametrize('wave', ['2011-12', '2014-15'])
    def test_the_payment_carries_its_currency(self, wave):
        import lsms_library as ll
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            served = ll.Country('Niger').plot_inputs(waves=[wave], currency='column')
        assert set(served.loc[served['Value_purchased'].notna(), 'currency']) == {'XOF'}
