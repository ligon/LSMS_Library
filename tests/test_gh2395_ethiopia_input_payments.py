"""GH #2395 step 1 -- Ethiopia ``plot_inputs.Value_purchased``: what the ESS records was paid.

Seed (section 5 Q8, Q7 from 2018-19) in all five waves; Urea, DAP and NPS (section 3, per
field) from 2013-14.  Served as recorded, in Birr: a blank is NA, a recorded 0 is 0, an
answer that is not a number is NA.  A payment admits no row and is not masked by the
purchase flag.  A 2013-14-and-later seed payment is per (holder, crop) with no field, so,
like ``Quantity_purchased``, it is served only where that holder grows the crop on exactly
one plot.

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
_LATE = {name: (f's3q{n}', f's3q{n}a', f's3q{n}c', f's3q{n}d')
         for name, n in (('Urea', 21), ('DAP', 22), ('NPS', 23))}
FERTILIZER = {
    '2011-12': {},
    '2013-14': {'Urea': ('pp_s3q15', 'pp_s3q16_a', 'pp_s3q16c', 'pp_s3q16d'),
                'DAP': ('pp_s3q18', 'pp_s3q19_a', 'pp_s3q19c', 'pp_s3q19d')},
    '2015-16': {'Urea': ('pp_s3q15', 'pp_s3q16', 'pp_s3q16c', 'pp_s3q16d'),
                'DAP': ('pp_s3q18', 'pp_s3q19', 'pp_s3q19c', 'pp_s3q19d'),
                'NPS': ('pp_s3q20a_1', 'pp_s3q20a_2', 'pp_s3q20a_4', 'pp_s3q20a_5')},
    '2018-19': _LATE, '2021-22': _LATE}
WAVES = list(SEED)
# 2018-19 ships s3q21d as text; these five answers are not numbers.
NOT_NUMBERS = {'21o', '6o', '15o', '6,3', '2o'}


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
        want = {f'{name.lower()}_purch_value': v[3] for name, v in FERTILIZER[wave].items()}
        assert named == {'p_purch_value': SEED[wave][1], **want}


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

    def test_a_payment_is_not_copied_to_several_plots(self, eth):
        out = _seed(eth, [(1, 5.0, 60.0)], fields=(1, 2))
        assert len(out) == 2 and out['Value_purchased'].isna().all()

    def test_a_field_level_purchase_joins_its_own_field(self, eth):
        out = _seed(eth, [(1, 5.0, 60.0), (1, 2.0, 30.0)], fields=(1, 2), direct=True)
        assert out['Value_purchased'].tolist() == [60.0, 30.0]

    def test_a_seed_payment_admits_no_row(self, eth):
        # Purchase answer and quantity missing, nothing planted recorded: no row, paid or not.
        assert len(_seed(eth, [(None, None, 60.0)], planted=False)) == 0

    def test_a_fertilizer_payment_admits_no_row(self, eth):
        assert 'Urea' in _fertilizer(eth, 1, 5.0, 5.0, 60.0).index.get_level_values('input')
        assert 'Urea' not in _fertilizer(eth, 2, None, None, 60.0).index.get_level_values('input')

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


def _expected(wave, labels):
    """{(plot_id, input, j): Birr} of every payment that has a served row to sit on."""
    out = {}
    crop, paid, by_field = SEED[wave]
    s5 = _raw(wave, 5)
    s5 = s5.assign(_paid=_numbers(s5[paid]))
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
        row = (s3[used] == 1) | s3[kg].notna() | s3[bought].notna()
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
        flat = flat[flat['input'].isin(['Seed', *FERTILIZER[wave]])]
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

    def test_only_seed_and_bought_fertilizer_carry_a_payment(self, served):
        paid = served[served['Value_purchased'].notna()].reset_index()
        assert set(paid['input']) == {'Seed', 'Urea', 'DAP', 'NPS'}
        assert set(paid.loc[paid['t'] == '2011-12', 'input']) == {'Seed'}
        assert paid['Value_purchased'].ge(0).all()

    def test_the_unreadable_texts_are_the_known_five(self):
        col = _raw('2018-19', 3)['s3q21d'].dropna().map(str).str.strip()
        bad = col[col.ne('') & pd.to_numeric(col, errors='coerce').isna()]
        assert set(bad) == NOT_NUMBERS and len(bad) == 5
