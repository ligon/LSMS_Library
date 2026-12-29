"""Nigeria seed ``Purchased`` reads the purchase screen (GH #2273).

Ruled 2026-12-22 (option 3, the GH #1183 rule): in 2010-11 to 2015-16 a seed
row is ``Purchased`` True where the plot's purchase question ``s11eq14`` is
yes or the purchased quantity is positive, False where it is no, and NA where
it is blank.  2018-19 and 2023-24 ask no purchase question at this grain, so
their seed rows are NA.  The old fill served False wherever the purchased
quantity was missing (56,043 served rows at ``eae55b123``).

Ruled 2026-12-23: a 2010-11 to 2015-16 line that answers yes to ``s11eq3``
("have you used any seed on this plot?") is served even when it records
nothing else -- "seed used, amount unknown", ``u`` Unknown, every other
payload NA.  Without it, ``dropna(how='all')`` removed such a line once the
fabricated False was gone.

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


#: Two hollow channels: a leftover quantity and a purchased quantity, both NA.
HOLLOW = [{'qty': 'q', 'unit': None, 'purchased': False},
          {'qty': 'qp', 'unit': None, 'purchased': True}]


def _hollow_lines(nigeria, used, screen=None):
    """seed_rows_for_wave on lines that record no quantity, one plot each;
    ``used=None`` is one line with no seed-use question (W4/W5)."""
    n = 1 if used is None else len(used)
    raw = pd.DataFrame({'hh': ['synthetic'] * n, 'plot': list(range(1, n + 1)),
                        'code': [1] * n, 'q': pd.array([None] * n, dtype='Float64'),
                        'qp': pd.array([None] * n, dtype='Float64')})
    kwargs = {} if used is None else {'seed_used': pd.Series(used, dtype='float')}
    if screen is not None:
        kwargs['purchase_screen'] = pd.Series(screen, dtype='float')
    return nigeria.seed_rows_for_wave(raw, raw, 'hh', 'plot', 'code', HOLLOW,
                                      {1: 'Maize'}, **kwargs)


def test_seed_used_keeps_a_line_with_nothing_else(nigeria):
    """Ruling 2026-12-23: a W1-W3 line answering yes to s11eq3 ("have you
    used any seed on this plot?") is served even when it records nothing
    else -- "seed used, amount unknown": u Unknown, Purchased NA unless
    s11eq14 answers, every other payload NA.  A no or a blank is not served.
    Through the real assembler and finalizer (dropna(how='all'))."""
    from lsms_library.transformations import U_UNKNOWN
    from tests.test_gh1118_nigeria_retained_units import _finalize_invented
    # plot 1 yes, 2 no, 3 blank, 4 yes with an explicit no to s11eq14.
    rows = _hollow_lines(nigeria, [1, 2, None, 1], screen=[None, None, None, 2])
    out = nigeria.assemble_plot_inputs('2018Q3', [rows])
    assert list(out.columns) == ['Quantity', 'u', 'Purchased', 'Quantity_purchased',
                                 'Improved', 'Applied']
    served = _finalize_invented(out).reset_index()
    assert served['plot_id'].tolist() == ['1', '4']
    assert served['Applied'].tolist() == [True, True]
    assert served['u'].tolist() == [U_UNKNOWN, U_UNKNOWN]
    assert _flags(served) == [None, False]
    assert served[['Quantity', 'Quantity_purchased', 'Improved']].isna().all(axis=None)


def test_the_seed_marker_rescues_no_empty_row_of_another_input(nigeria):
    """Only a seed line's own yes keeps it.  An empty fertilizer row has no
    marker; concatenated beside a marked seed line its marker is missing, and
    a missing marker must read as no (review eaaa6774, finding 5).  No
    non-seed row is empty today, because every one without a quantity still
    carries a unit or another value, so the row here is invented."""
    from tests.test_gh1118_nigeria_retained_units import _finalize_invented
    seed = _hollow_lines(nigeria, [1])
    fert = pd.DataFrame({
        'i': ['synthetic'], 'plot_id': ['9'], 'input': [nigeria.INPUT_NPK],
        'crop': [nigeria._LEGACY_NO_CROP], '_crop_label': [nigeria.NO_CROP],
        'Quantity': pd.array([None], dtype='Float64'), 'u': pd.array([None], dtype='string'),
        'Purchased': pd.array([None], dtype='boolean'),
        'Quantity_purchased': pd.array([None], dtype='Float64'),
        'Improved': pd.array([None], dtype='boolean')})
    out = nigeria.assemble_plot_inputs('2018Q3', [seed, fert])
    served = _finalize_invented(out).reset_index()
    assert served['plot_id'].tolist() == ['1']
    assert served['input'].astype(str).tolist() == [nigeria.INPUT_SEED]


def test_without_the_question_a_line_with_nothing_else_stays_hollow(nigeria):
    """W4/W5 ask no seed-use question at this grain: no marker, and a line
    with nothing else leaves at dropna(how='all') as before."""
    from tests.test_gh1118_nigeria_retained_units import _finalize_invented
    rows = _hollow_lines(nigeria, None)
    assert '_seed_used' not in rows.columns
    out = nigeria.assemble_plot_inputs('2018Q3', [rows])
    assert out.isna().all(axis=None)
    assert _finalize_invented(out).empty


def _seed_calls():
    """{source file: (purchase_screen, seed_used) expressions or None} for
    each seed_rows_for_wave call of plot_inputs.py, keyed by the file read
    just before it."""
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
                out[last_file] = tuple(ast.unparse(kw[k]) if k in kw else None
                                       for k in ('purchase_screen', 'seed_used'))
    return out


def test_plot_inputs_reads_the_screen_in_w1_to_w3_only():
    calls = _seed_calls()
    assert len(calls) == 5, calls
    for f, (screen, used) in calls.items():
        if 'sect11e_planting' in f:
            assert screen == "sraw['s11eq14']", f
            assert used == "sraw['s11eq3']", f
        else:
            assert 'sect11f_planting' in f and screen is None and used is None, f


# Served seed rows by wave and Purchased (True / False / NA), measured cold.
#: Seed rows served by Country('Nigeria').plot_inputs(), by wave and
#: Purchased, measured cold at the follow-up head (2026-12-23).  Base
#: (dec18ef52) served False on every seed row without a purchased quantity:
#: 2010Q3 False 9,800 / True 2,408, 2012Q3 10,682 / 1,718, 2015Q3 9,905 /
#: 1,808, 2018Q3 False 15,177, 2023Q3 False 10,481.  3,781 seed rows had that
#: False as their only payload (no quantity, u filled 'Unknown' because of it).
#: 3,742 of them are now all-NA and leave the table: 1,178 / 945 / 41 / 1,086 /
#: 492.  The other 39 answer yes to s11eq3 and stay (ruling 2026-12-23): KEPT.
#: Re-pinned by GH #2351, which serves the 788 answered lines a keep-first dedup
#: dropped (215 / 152 / 126 / 184 / 111; tests/test_gh2351_nigeria_seed_lines.py).
SERVED = {
    ('2010Q3', 'False'): 8575,   # 3 of them named trees with no code, GH #2374
    ('2010Q3', 'NA'): 132, ('2010Q3', 'True'): 2541,
    ('2012Q3', 'False'): 9820, ('2012Q3', 'NA'): 14, ('2012Q3', 'True'): 1773,
    ('2015Q3', 'False'): 9932, ('2015Q3', 'NA'): 17, ('2015Q3', 'True'): 1849,
    ('2018Q3', 'NA'): 14275,
    ('2023Q3', 'NA'): 10114,   # 14 of them "other (specify)" crops, GH #2374
}
#: Seed rows served with nothing but u = Unknown ("seed used, amount unknown"),
#: by wave: the W1-W3 lines whose s11eq3 is yes and that record nothing else.
#: Review 97cc294b counted 37 (2012Q3: 2); the build's own constructor finds 4
#: such lines in 2012Q3.  The other two (household 60026, plots 1 and 2) carry a
#: leftover-seed unit code (s11eq6b 60 / 40) and no quantity.  Neither code has a
#: label in that file, so the build's unit reader returns NA and the line holds
#: nothing else the table reads; the review counted the code as an answer.
KEPT = {'2010Q3': 35, '2012Q3': 4}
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
    only_u = seed[seed[['Quantity', 'Purchased', 'Quantity_purchased', 'Improved']].isna().all(axis=1)]
    assert only_u.groupby('t').size().to_dict() == KEPT
    assert only_u['u'].eq('Unknown').all()
    # The row PR #2248's review found: a purchase recorded, its quantity a
    # decoded 999 (s11eq18a), 12,000 naira paid.
    t, i, plot = ROW_220066
    row = seed[seed['t'].eq(t) & seed['i'].astype(str).eq(i)
               & seed['plot_id'].astype(str).eq(plot) & seed['crop'].eq('Yam--roots')]
    assert len(row) == 1
    assert row['Purchased'].tolist() == [True]
    assert row['Quantity_purchased'].isna().all()
