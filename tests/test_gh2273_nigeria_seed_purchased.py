"""Nigeria seed ``Purchased`` reads the purchase screen (GH #2273).

Ruled 2026-12-22 (option 3, the GH #1183 rule): in 2010-11 to 2015-16 a seed
row is ``Purchased`` True where the plot's purchase question ``s11eq14`` is
yes or the purchased quantity is positive, False where it is no, and NA where
it is blank.  2018-19 and 2023-24 ask no purchase question at this grain, so
their seed rows are NA.  The old fill served False wherever the purchased
quantity was missing (56,043 served rows at ``eae55b123``).

Tiers: the constructor and the call sites are data-free; the served counts
build Nigeria's ``plot_inputs`` (``requires_s3``).
"""
import ast
import importlib.util
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).parents[1] / 'lsms_library' / 'countries' / 'Nigeria'


@pytest.fixture
def nigeria():
    spec = importlib.util.spec_from_file_location('nigeria_2273', ROOT / '_' / 'nigeria.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# (screen, purchased quantity) -> Purchased.  NA screen is a blank answer.
SCREENED = [
    (1, None, True), (1, 0., True), (1, 5., True),
    (2, None, False), (2, 0., False), (2, 5., True),
    (None, None, None), (None, 0., None), (None, 5., True),
]
UNSCREENED = [(None, None), (0., False), (5., True)]


def _rows(nigeria, quantities, screen=None):
    n = len(quantities)
    raw = pd.DataFrame({'hh': ['h'] * n, 'plot': list(range(1, n + 1)),
                        'code': [1] * n, 'q': [1.] * n,
                        'qp': pd.array(quantities, dtype='Float64')})
    kwargs = {} if screen is None else {'purchase_screen': pd.Series(screen, dtype='float')}
    return nigeria.seed_rows_for_wave(
        raw, raw, 'hh', 'plot', 'code',
        [{'qty': 'q', 'unit': None, 'purchased': False},
         {'qty': 'qp', 'unit': None, 'purchased': True}],
        {1: 'Maize'}, **kwargs)


def _flags(rows):
    return [None if pd.isna(v) else bool(v) for v in rows['Purchased']]


def test_screened_purchase_flag(nigeria):
    rows = _rows(nigeria, [q for _, q, _ in SCREENED], [s for s, _, _ in SCREENED])
    assert _flags(rows) == [want for _, _, want in SCREENED]
    assert str(rows['Purchased'].dtype) == 'boolean'


def test_unscreened_purchase_flag(nigeria):
    """No purchase question (W4/W5): a missing purchased quantity is NA,
    not False; a recorded zero stays False."""
    rows = _rows(nigeria, [q for q, _ in UNSCREENED])
    assert _flags(rows) == [want for _, want in UNSCREENED]


def test_no_purchase_channel_is_all_na(nigeria):
    raw = pd.DataFrame({'hh': ['h', 'h'], 'plot': [1, 2], 'code': [1, 1], 'q': [2., None]})
    rows = nigeria.seed_rows_for_wave(raw, raw, 'hh', 'plot', 'code',
                                      [{'qty': 'q', 'unit': None, 'purchased': False}],
                                      {1: 'Maize'})
    assert rows['Purchased'].isna().all() and rows['Quantity_purchased'].isna().all()


def _seed_calls():
    """{source file: purchase_screen expression or None} for each
    seed_rows_for_wave call of plot_inputs.py, keyed by the file read just
    before it."""
    tree = ast.parse((ROOT / '_' / 'plot_inputs.py').read_text())
    out, last_file = {}, None
    for node in tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) \
                and getattr(node.value.func, 'id', None) == '_read':
            parts = [a.value for a in ast.walk(node.value.args[0]) if isinstance(a, ast.Constant)]
            last_file = ''.join(parts)
        for call in ast.walk(node):
            if isinstance(call, ast.Call) and getattr(call.func, 'id', None) == 'seed_rows_for_wave':
                kw = {k.arg: k.value for k in call.keywords}
                out[last_file] = (ast.unparse(kw['purchase_screen'])
                                  if 'purchase_screen' in kw else None)
    return out


def test_plot_inputs_reads_the_screen_in_w1_to_w3_only():
    calls = _seed_calls()
    assert len(calls) == 5, calls
    for f, screen in calls.items():
        if 'sect11e_planting' in f:
            assert screen == "sraw['s11eq14']", f
        else:
            assert 'sect11f_planting' in f and screen is None, f


# Served seed rows by wave and Purchased (True / False / NA), measured cold.
#: Seed rows served by Country('Nigeria').plot_inputs(), by wave and
#: Purchased, measured cold at the follow-up head (2026-12-22).  Base
#: (dec18ef52) served False on every seed row without a purchased quantity:
#: 2010Q3 False 9,800 / True 2,408, 2012Q3 10,682 / 1,718, 2015Q3 9,905 /
#: 1,808, 2018Q3 False 15,177, 2023Q3 False 10,481.  3,781 seed rows whose only
#: payload was that False (no quantity, u filled 'Unknown' because of it) are
#: now all-NA and leave the table: 1,213 / 949 / 41 / 1,086 / 492.
SERVED = {
    ('2010Q3', 'False'): 8436, ('2010Q3', 'NA'): 97, ('2010Q3', 'True'): 2462,
    ('2012Q3', 'False'): 9707, ('2012Q3', 'NA'): 10, ('2012Q3', 'True'): 1734,
    ('2015Q3', 'False'): 9844, ('2015Q3', 'NA'): 16, ('2015Q3', 'True'): 1812,
    ('2018Q3', 'NA'): 14091,
    ('2023Q3', 'NA'): 9989,
}
ROW_220066 = ('2012Q3', '220066', '1')


@pytest.mark.requires_s3
def test_served_seed_purchase_counts():
    import warnings
    from lsms_library.country import Country
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        pi = Country('Nigeria').plot_inputs()
    flat = pi.reset_index()
    seed = flat[flat['input'].eq('Seed')]
    flag = seed['Purchased'].map(lambda v: 'NA' if pd.isna(v) else str(bool(v)))
    got = {(t, f): int(n) for (t, f), n in seed.groupby([seed['t'], flag]).size().items()}
    assert got == SERVED, got
    # The row PR #2248's review found: a purchase recorded, its quantity a
    # decoded 999 (s11eq18a), 12,000 naira paid.
    t, i, plot = ROW_220066
    row = seed[seed['t'].eq(t) & seed['i'].astype(str).eq(i)
               & seed['plot_id'].astype(str).eq(plot) & seed['crop'].eq('Yam--roots')]
    assert len(row) == 1
    assert row['Purchased'].tolist() == [True]
    assert row['Quantity_purchased'].isna().all()
