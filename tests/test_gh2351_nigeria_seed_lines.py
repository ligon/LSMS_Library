"""Nigeria ``plot_inputs``: one row per seed line (GH #2351).

``(t, i, plot_id, input, crop)`` is not a seed line.  ``harmonize_food`` folds
several codes onto one label (the yams, 1120-1124, are all ``Yam--roots``), and the
2010-11 to 2015-16 rosters can repeat a code on a plot.  A keep-first dedup threw
away 788 answered seed lines.  ``input_obs`` now names the line with the tokens
``crop_production`` uses for ``production_obs`` (GH #1433), and a repeat raises.

Two kinds of test: the rule on invented frames (data-free), and an oracle that
reads the five seed files and builds the table (``requires_s3``).
"""
import ast
import importlib.util
import re
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

NIGERIA = countries_root() / 'Nigeria'
GRAIN = ['t', 'i', 'plot_id', 'input', 'crop', 'input_obs']
SENTINEL = 'unresolved_observation'
LABELS = {1010: 'Maize', 1121: 'Yam--roots', 1123: 'Yam--roots'}


@pytest.fixture(scope='module')
def ng():
    spec = importlib.util.spec_from_file_location('nigeria_2351', NIGERIA / '_' / 'nigeria.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _seed(ng, rows, line='cropid', **kwargs):
    """Seed rows from ``(plot, code, cropid, quantity)`` of one household."""
    raw = pd.DataFrame(rows, columns=['plot', 'code', 'cropid', 'q'])
    raw['hh'] = 'synthetic'
    return ng.seed_rows_for_wave(raw, raw, 'hh', 'plot', 'code',
                                 [{'qty': 'q', 'unit': None, 'purchased': False}],
                                 LABELS, line=line, **kwargs)


def _tokens(out):
    return out.index.get_level_values('input_obs').tolist()


# -- the rule, on invented frames ------------------------------------------

def test_two_codes_under_one_label_keep_their_own_amounts(ng):
    out = ng.assemble_plot_inputs('2012Q3', [_seed(ng, [(1, 1121, 1, 9.), (1, 1123, 2, 4.)])])
    assert list(out.index.names) == GRAIN
    assert out['Quantity'].tolist() == [9., 4.]
    assert _tokens(out) == ['reported:crop_id:1', 'reported:crop_id:2']


def test_with_no_line_id_the_code_names_the_line(ng):
    out = ng.assemble_plot_inputs(
        '2018Q3', [_seed(ng, [(1, 1121, 1, 9.), (1, 1123, 2, 4.)], line=None)])
    assert _tokens(out) == ['reported:crop_code:1121', 'reported:crop_code:1123']
    assert out['Quantity'].tolist() == [9., 4.]


def test_an_identical_line_with_its_own_id_is_served(ng):
    """The survey gave the two lines different ids, so they are not one record
    twice (the Ethiopia W4/W5 and Nigeria #1433 rule)."""
    out = ng.assemble_plot_inputs('2010Q3', [_seed(ng, [(1, 1010, 1, 5.), (1, 1010, 2, 5.)])])
    assert out['Quantity'].tolist() == [5., 5.]
    assert out.index.is_unique


def test_the_token_does_not_depend_on_row_order(ng):
    rows = [(1, 1121, 1, 9.), (1, 1123, 2, 4.), (2, 1010, 1, 3.)]
    a, b = (ng.assemble_plot_inputs('2012Q3', [_seed(ng, r)]) for r in (rows, rows[::-1]))
    pd.testing.assert_frame_equal(a, b)


def test_a_repeated_line_is_refused_not_selected(ng):
    # The refusal names the line (review of 4a7d444f2, note 2).
    line = 'household synthetic; plot 1; input Seed; crop Maize; line reported:crop_id:1'
    with pytest.raises(ValueError, match=re.escape(
            f'does not identify every source line (1 repeated, GH #2351): {line} | {line}')):
        ng.assemble_plot_inputs('2012Q3', [_seed(ng, [(1, 1010, 1, 5.), (1, 1010, 1, 6.)])])


def test_a_line_with_no_id_is_refused(ng):
    with pytest.raises(ValueError, match=re.escape(
            'has no line id (GH #2351): household synthetic; plot 1; input Seed; crop Maize')):
        ng.assemble_plot_inputs('2012Q3', [_seed(ng, [(1, 1010, None, 5.)])])


def test_an_unlabelled_line_leaves_before_its_id_is_judged(ng):
    rows = _seed(ng, [(1, 9999, None, 5.), (1, 1010, 1, 4.)])
    assert ng.assemble_plot_inputs('2012Q3', [rows])['Quantity'].tolist() == [4.]


def test_other_inputs_carry_the_sentinel(ng):
    raw = pd.DataFrame({'hh': ['synthetic'], 'plot': [1], 'q': [2.]})
    fert = ng.fert_rows_wide_typed(raw, raw, 'hh', 'plot',
                                   [{'input': 'NPK', 'qty': 'q', 'unit': None}])
    out = ng.assemble_plot_inputs('2018Q3', [_seed(ng, [(1, 1010, 1, 5.)]), fert])
    got = dict(zip(out.index.get_level_values('input'), _tokens(out)))
    assert got == {'NPK': SENTINEL, 'Seed': 'reported:crop_id:1'}


def test_an_empty_line_beside_an_answered_one_still_leaves(ng):
    """Serving every line does not serve a line that says nothing."""
    from tests.test_gh1118_nigeria_retained_units import _finalize_invented
    out = ng.assemble_plot_inputs('2018Q3', [_seed(ng, [(1, 1121, 1, None), (1, 1123, 2, 4.)])])
    assert len(out) == 2
    served = _finalize_invented(out)
    assert served['Quantity'].tolist() == [4.] and _tokens(served) == ['reported:crop_id:2']


def test_the_finalizer_keeps_both_lines(ng):
    """The declared index carries the level, so nothing collapses at read time."""
    from tests.test_gh1118_nigeria_retained_units import _finalize_invented
    served = _finalize_invented(ng.assemble_plot_inputs(
        '2018Q3', [_seed(ng, [(1, 1121, 1, 9.), (1, 1123, 2, 4.)])]))
    assert sorted(served['Quantity']) == [4., 9.]


def test_the_scheme_declares_the_level():
    scheme = load_yaml(NIGERIA / '_' / 'data_scheme.yml')['Data Scheme']['plot_inputs']
    assert scheme['index'] == '(t, i, plot_id, input, crop, input_obs)'


def test_the_script_names_each_waves_line_id():
    """Read, never imported: the script reads data at module level."""
    tree = ast.parse((NIGERIA / '_' / 'plot_inputs.py').read_text())
    calls = [{k.arg: k.value for k in c.keywords} for c in ast.walk(tree)
             if isinstance(c, ast.Call) and getattr(c.func, 'id', None) == 'seed_rows_for_wave']
    calls.sort(key=lambda k: k['channels'].lineno)
    assert [ast.literal_eval(k['line']) if 'line' in k else None for k in calls] == [
        'cropid', 'cropid', 'cropid', None, None]


# -- the oracle: every answered seed line is served --------------------------

#: round -> (file, crop code, line id, the quantity channels)
SOURCES = {
    '2010Q3': ('2010-11/Data/Post Planting Wave 1/Agriculture/sect11e_plantingw1.dta',
               's11eq2', 'cropid', ['s11eq6a', 's11eq10a', 's11eq17a', 's11eq28a']),
    '2012Q3': ('2012-13/Data/Post Planting Wave 2/Agriculture/sect11e_plantingw2.dta',
               'cropcode', 'cropid', ['s11eq6a', 's11eq10a', 's11eq18a', 's11eq30a']),
    '2015Q3': ('2015-16/Data/sect11e_plantingw3.dta',
               'cropcode', 'cropid', ['s11eq6a', 's11eq10a', 's11eq18a', 's11eq30a']),
    '2018Q3': ('2018-19/Data/sect11f_plantingw4.dta', 'cropcode', None, ['s11fq3d_1']),
    '2023Q3': ('2023-24/Data/Post Planting Wave 5/Agriculture/sect11f_plantingw5.dta',
               'cropcode', None, ['s11fq5a']),
}
#: Served seed rows, and how many are second or later lines of one label on a
#: plot -- the lines the keep-first dedup dropped.
SERVED = {'2010Q3': (11248, 216), '2012Q3': (11607, 152), '2015Q3': (11798, 126),
          '2018Q3': (14275, 184), '2023Q3': (10114, 111)}


def _lines(t, labels):
    """A round's labelled seed lines, read from the file: household, plot, crop,
    token, and the amount where one channel alone records a positive one."""
    from lsms_library.local_tools import format_id, get_dataframe
    rel, code_col, line_col, channels = SOURCES[t]
    d = get_dataframe(str(NIGERIA / rel), convert_categoricals=False)
    code = pd.to_numeric(d[code_col], errors='coerce').astype('Int64')
    line = code if line_col is None else pd.to_numeric(d[line_col]).astype('Int64')
    prefix = 'reported:crop_code:' if line_col is None else 'reported:crop_id:'
    q = d[channels].apply(pd.to_numeric, errors='coerce').astype('float64')
    q = q.where(q > 0)
    out = pd.DataFrame({'i': d['hhid'].map(format_id), 'plot_id': d['plotid'].map(format_id),
                        'crop': code.map(labels), 'input_obs': prefix + line.astype('string'),
                        'amount': q.max(axis=1).where(q.notna().sum(axis=1).eq(1)),
                        'some': q.notna().any(axis=1)})
    if t == '2010Q3':   # GH #2374: a used line that names its crop but has no code
        out.loc[code.isna() & d['s11eq1'].ne('') & d['s11eq3'].eq(1), 'crop'] = 'Other Crop'
    return out.dropna(subset=['i', 'plot_id', 'crop'])


@pytest.mark.requires_s3
def test_every_answered_seed_line_is_served(ng, monkeypatch):
    from lsms_library.country import Country, grain_reports
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        country = Country('Nigeria')
        flat = country.plot_inputs().reset_index()
    assert not flat.duplicated(GRAIN).any()
    assert not grain_reports('Nigeria', 'plot_inputs')
    walk = country.updated_ids
    seed = flat[flat['input'].eq('Seed')]
    # GH #2390. E-wallet purchases are distinct from the two ordinary
    # suppliers and the only non-seed items with their own coordinates.
    wallet = flat.input_obs.str.fullmatch(
        r'row:dvc:secta11d_harvestw3\.dta:[a-f0-9]{64}:\d+/field:s11dq5c1', na=False)
    assert flat.loc[wallet].groupby(['t', 'input']).size().to_dict() == {
        ('2015Q3', 'NPK'): 43, ('2015Q3', 'Urea'): 21}
    assert flat.loc[wallet, 'input_obs'].is_unique
    assert flat.loc[~flat['input'].eq('Seed') & ~wallet, 'input_obs'].eq(SENTINEL).all()
    monkeypatch.chdir(NIGERIA / '2010-11' / '_')   # as a wave script runs
    labels = ng._crop_labels()
    key = ['i', 'plot_id', 'crop', 'input_obs']
    got_counts = {}
    for t in SOURCES:
        rows = seed[seed['t'].eq(t)].astype({k: str for k in key})
        got_counts[t] = (len(rows), int(rows.duplicated(['i', 'plot_id', 'crop']).sum()))
        want = _lines(t, labels)
        ids = walk.get(t, {})
        want['i'] = want['i'].map(lambda x: ids.get(x, x))
        want = want.astype({k: str for k in key}).set_index(key)
        assert want.index.is_unique
        served = rows.set_index(key)['Quantity'].astype('float64')
        # Every line that records an amount is served, and only labelled lines are.
        assert want.index[want['some']].isin(served.index).all(), t
        assert served.index.isin(want.index).all(), t
        # Each holds its OWN amount, where one channel alone states it.
        own = want['amount'].dropna()
        np.testing.assert_array_equal(served.loc[own.index].to_numpy(), own.to_numpy())
    assert got_counts == SERVED, got_counts
