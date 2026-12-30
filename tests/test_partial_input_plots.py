"""Ruling G11 (maintainer, 2026-12-20, "Flag them, all countries").

``seed_kg`` and ``nitrogen_kg`` drop every input line with no kilograms
(``.dropna()`` before the per-plot sum) and serve the sum of the rest as the
plot's total.  They now COUNT AND NAME, in ``attrs``, the plots whose total
omits such a line, by reason; the served frames do not change.  Refs GH #1235
(Cote d'Ivoire's input quantity 350, decoded to missing in PR #2205) and
GH #1696 item 2 (a numerator that sums only known mass).

Data-free tests build invented frames; the real-data tests are ``requires_s3``.
"""
import copy
import json
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import transformations as T

SEED = 'seed_partial_plots'
NITRO = 'nitrogen_partial_plots'
SEED_REASONS = ['missing_quantity', 'missing_unit', 'currency_unit', 'no_unit_factor']
NAN = np.nan


def _frame(rows, *, applied=None, role=None, plot='plot_id', country=False):
    names = ['t', 'i', plot, 'input', 'crop', 'u', 'Quantity']
    df = pd.DataFrame(rows, columns=names)
    if applied is not None:
        df['Applied'] = pd.array(applied, dtype='boolean')
    if role is not None:
        df['Carrier_role'] = pd.array(role, dtype=object)
    if country:
        df.insert(0, 'country', country)
    return df.set_index((['country'] if country else []) + names[:5])


def _run(fn, frame):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', T.NutrientCoverageWarning)
        return fn(frame)


def _partition(rec):
    return (rec['lines_used'] + sum(rec['lines_nil'].values())
            + sum(rec['lines_omitted'].values()) + rec['lines_unkeyed'])


SEED_ROWS = [
    ('2019', 'h1', 'p1', 'Seed', 'maize', 'Kg', 10.),        # used
    ('2019', 'h1', 'p1', 'Seed', 'beans', 'Kg', NAN),        # missing_quantity -> p1 partial
    ('2019', 'h1', 'p2', 'Seed', 'maize', 'Charrette', 3.),  # no_unit_factor  -> p2 none
    ('2019', 'h2', 'p1', 'Seed', 'maize', 'Kg', 5.),         # used
    ('2019', 'h2', 'p1', 'Seed', 'beans', 'Unknown', 4.),    # missing_unit    -> p1 partial
    ('2019', 'h2', 'p2', 'Seed', 'maize', 'Value', 100.),    # currency_unit   -> p2 none
    ('2019', 'h2', 'p3', 'Seed', 'maize', 'Charrette', 0.),  # zero quantity: nil, not none
    ('2019', 'h3', 'p1', 'Seed', 'maize', 'Kg', NAN),        # Applied False: nil
    ('2019', 'h3', 'p1', 'Seed', 'beans', 'Kg', 2.),         # used
    ('2019', 'h4', 'p1', 'Urea', 'none', 'Kg', NAN),         # not a seed line
    ('2020', 'h1', 'p1', 'Seed', 'maize', 'Kg', NAN),        # missing_quantity -> none
]
SEED_APPLIED = [pd.NA] * 7 + [False, True, pd.NA, pd.NA]


def _seed_frame(**kw):
    return _frame(SEED_ROWS, applied=SEED_APPLIED, **kw)


def test_seed_served_values_are_unchanged():
    got = T.seed_kg(_seed_frame())
    expected = pd.DataFrame(
        {'Seed_kg': [10., 5., 2.]},
        index=pd.MultiIndex.from_tuples(
            [('2019', 'h1', 'p1'), ('2019', 'h2', 'p1'), ('2019', 'h3', 'p1')],
            names=['t', 'i', 'plot_id']))
    pd.testing.assert_frame_equal(got, expected, check_exact=True)


def test_seed_counts_partition_and_name_every_plot():
    rec = T.seed_kg(_seed_frame()).attrs[SEED]
    assert rec['levels'] == ['t', 'i', 'plot_id']
    assert rec['lines'] == 10 and rec['lines_used'] == 3
    assert rec['lines_nil'] == {'not_applied': 1, 'zero_quantity': 1}
    assert rec['lines_omitted'] == {'missing_quantity': 2, 'missing_unit': 1,
                                    'currency_unit': 1, 'no_unit_factor': 1}
    assert _partition(rec) == rec['lines']
    assert (rec['plots_served'], rec['plots_partial'], rec['plots_none']) == (3, 2, 3)
    assert (rec['households_partial'], rec['households_none']) == (2, 3)
    assert rec['partial'] == {'missing_quantity': [['2019', 'h1', 'p1']],
                              'missing_unit': [['2019', 'h2', 'p1']],
                              'currency_unit': [], 'no_unit_factor': []}
    assert rec['none'] == {'missing_quantity': [['2020', 'h1', 'p1']],
                           'missing_unit': [],
                           'currency_unit': [['2019', 'h2', 'p2']],
                           'no_unit_factor': [['2019', 'h1', 'p2']]}
    assert rec['by_wave'] == {
        '2019': {'plots_partial': 2, 'plots_none': 2, 'households_partial': 2,
                 'households_none': 2,
                 'lines_omitted': {'missing_quantity': 1, 'missing_unit': 1,
                                   'currency_unit': 1, 'no_unit_factor': 1}},
        '2020': {'plots_partial': 0, 'plots_none': 1, 'households_partial': 0,
                 'households_none': 1,
                 'lines_omitted': {'missing_quantity': 1, 'missing_unit': 0,
                                   'currency_unit': 0, 'no_unit_factor': 0}},
    }


def test_a_plot_with_two_reasons_is_named_under_both():
    rows = [('2019', 'h1', 'p1', 'Seed', 'maize', 'Kg', 1.),
            ('2019', 'h1', 'p1', 'Seed', 'beans', 'Kg', NAN),
            ('2019', 'h1', 'p1', 'Seed', 'peas', 'Charrette', 2.)]
    rec = T.seed_kg(_frame(rows)).attrs[SEED]
    assert rec['plots_partial'] == 1
    assert rec['partial']['missing_quantity'] == rec['partial']['no_unit_factor'] == [['2019', 'h1', 'p1']]


NITRO_ROWS = [
    ('2019', 'h1', 'p1', 'Urea', 'none', 'Kg', 100.),              # used, 46 kg N
    ('2019', 'h1', 'p1', 'Organic manure', 'none', 'Kg', 50.),     # refused_organic -> partial
    ('2019', 'h1', 'p2', 'NPK', 'none', 'Kg', NAN),                # missing_quantity -> none
    ('2019', 'h1', 'p2', 'Pesticide', 'none', 'Kg', NAN),          # not a fertilizer line
    ('2019', 'h1', 'p3', 'TSP', 'none', 'Charrette', 3.),          # share 0.0: nil
    ('2019', 'h1', 'p3', 'Urea', 'none', 'Kg', 10.),               # used, 4.6 kg N
    ('2019', 'h2', 'p1', 'Mystery Fertilizer', 'none', 'Kg', 5.),  # no_share -> none
    ('2019', 'h2', 'p2', 'Urea', 'none', 'Sac', 2.),               # no_unit_factor -> none
    ('2019', 'h2', 'p3', 'Inorganic Fertilizer?', 'none', 'Unknown', NAN),  # a use answer
    ('2019', 'h2', 'p4', 'Organic manure', 'none', 'Kg', 0.),      # zero quantity: nil
    ('2019', 'h2', 'p5', 'Compost', 'none', 'Unknown', NAN),       # refused_organic, not missing_quantity
]


def test_nitrogen_served_values_are_unchanged():
    got = _run(T.nitrogen_kg, _frame(NITRO_ROWS))
    expected = pd.DataFrame(
        {'Nitrogen_kg': [100 * .46, 10 * .46]},   # the transform's own arithmetic
        index=pd.MultiIndex.from_tuples([('2019', 'h1', 'p1'), ('2019', 'h1', 'p3')],
                                        names=['t', 'i', 'plot_id']))
    pd.testing.assert_frame_equal(got, expected, check_exact=True)


def test_nitrogen_reasons_follow_the_transform_order():
    out = _run(T.nitrogen_kg, _frame(NITRO_ROWS))
    rec = out.attrs[NITRO]
    assert rec['lines'] == 9   # neither the pesticide line nor the use answer
    assert rec['lines_used'] == 2
    assert rec['lines_nil'] == {'not_applied': 0, 'zero_quantity': 1, 'zero_share': 1}
    # The share is read first, as the transform drops a line with no share
    # before it looks at the mass: Compost with no quantity is refused_organic.
    assert rec['lines_omitted'] == {'refused_organic': 2, 'no_share': 1,
                                    'missing_quantity': 1, 'missing_unit': 0,
                                    'currency_unit': 0, 'no_unit_factor': 1}
    assert _partition(rec) == rec['lines']
    assert (rec['plots_served'], rec['plots_partial'], rec['plots_none']) == (2, 1, 4)
    assert rec['partial']['refused_organic'] == [['2019', 'h1', 'p1']]
    assert rec['none'] == {'refused_organic': [['2019', 'h2', 'p5']],
                           'no_share': [['2019', 'h2', 'p1']],
                           'missing_quantity': [['2019', 'h1', 'p2']],
                           'missing_unit': [], 'currency_unit': [],
                           'no_unit_factor': [['2019', 'h2', 'p2']]}
    # The pre-existing records are untouched.
    tally = out.attrs['nitrogen_input_match']
    assert tally['use_answer_rows'] == 1
    assert tally['matched_rows'] + tally['unmatched_rows'] == 10


def test_not_applied_lines_are_nil_for_nitrogen_too():
    rows = [('2019', 'h1', 'p1', 'Urea', 'none', 'Kg', 10.),
            ('2019', 'h1', 'p1', 'DAP', 'none', 'Kg', NAN),
            ('2019', 'h1', 'p1', 'Manure', 'none', 'Unknown', NAN)]
    rec = _run(T.nitrogen_kg, _frame(rows, applied=[True, False, False])).attrs[NITRO]
    assert rec['lines_nil']['not_applied'] == 2
    assert rec['plots_partial'] == rec['plots_none'] == 0


def test_a_clean_frame_still_carries_the_record():
    rows = [('2019', 'h1', 'p1', 'Seed', 'maize', 'Kg', 1.),
            ('2019', 'h1', 'p1', 'Urea', 'none', 'Kg', 1.)]
    for fn, key in ((T.seed_kg, SEED), (T.nitrogen_kg, NITRO)):
        rec = fn(_frame(rows)).attrs[key]
        assert rec['plots_partial'] == rec['plots_none'] == 0
        assert rec['lines'] == rec['lines_used'] == 1
        assert not any(rec['partial'].values()) and not any(rec['none'].values())


def test_no_line_in_scope():
    rows = [('2019', 'h1', 'p1', 'Pesticide', 'none', 'Kg', 1.)]
    for fn, key in ((T.seed_kg, SEED), (T.nitrogen_kg, NITRO)):
        out = _run(fn, _frame(rows))
        assert out.empty
        rec = out.attrs[key]
        assert rec['lines'] == rec['plots_none'] == 0 and rec['by_wave'] == {}


def test_malawi_module_h_acquisitions_are_not_seed_lines():
    """GH #1190 / #2449: a reported_H_component row records an acquisition, not an application."""
    plain = _seed_frame()
    rows = SEED_ROWS + [('2019', 'h1', 'p1', 'Seed', 'sorghum', 'Unknown', NAN),
                        ('2019', 'h5', 'p1', 'Seed', 'sorghum', 'Unknown', NAN)]
    with_h = _frame(rows, applied=SEED_APPLIED + [pd.NA, pd.NA],
                    role=[pd.NA] * len(SEED_ROWS) + ['reported_H_component'] * 2)
    a, b = T.seed_kg(plain), T.seed_kg(with_h)
    pd.testing.assert_frame_equal(a, b, check_exact=True)
    ra, rb = dict(a.attrs[SEED]), dict(b.attrs[SEED])
    assert ra.pop('lines_acquisition_only') == 0
    assert rb.pop('lines_acquisition_only') == 2
    assert ra == rb


def test_pooled_frame_keys_and_waves_by_country():
    frame = pd.concat([_seed_frame(country='A'), _seed_frame(country='B')])
    rec = T.seed_kg(frame).attrs[SEED]
    assert rec['levels'] == ['country', 't', 'i', 'plot_id']
    assert rec['plots_partial'] == 4 and rec['households_partial'] == 4
    assert sorted(rec['by_wave']) == ['A', 'B']
    assert rec['by_wave']['A'] == T.seed_kg(_seed_frame()).attrs[SEED]['by_wave']
    assert ['B', '2019', 'h1', 'p1'] in rec['partial']['missing_quantity']


def test_household_grain_frame_names_households():
    rows = [r[:2] + r[3:] for r in SEED_ROWS]   # an EHCVM Country frame: no plot level
    df = pd.DataFrame(rows, columns=['t', 'i', 'input', 'crop', 'u', 'Quantity'])
    rec = T.seed_kg(df.set_index(['t', 'i', 'input', 'crop'])).attrs[SEED]
    assert rec['levels'] == ['t', 'i']
    assert rec['plots_partial'] == rec['households_partial']
    assert ['2019', 'h1'] in rec['partial']['missing_quantity']


def test_legacy_plot_spelling_is_reported_canonically():
    rec = T.seed_kg(_seed_frame(plot='plot')).attrs[SEED]
    assert rec['levels'] == ['t', 'i', 'plot_id']
    assert rec['partial']['missing_quantity'] == [['2019', 'h1', 'p1']]


def test_record_is_json_safe_and_survives_parquet(tmp_path):
    out = T.seed_kg(_seed_frame())
    json.dumps(out.attrs)
    path = tmp_path / 'seed.parquet'
    out.to_parquet(path)
    back = pd.read_parquet(path)
    # A round trip returns plain lists; the frozen lists compare equal to them.
    assert back.attrs[SEED] == out.attrs[SEED]


def test_json_key_unboxes_numpy_scalars():
    """An object-dtype level can hold numpy scalars, which json.dumps refuses."""
    key = T._json_key((np.int64(7), np.float64(1.5), 'p1'))
    assert key == [7, 1.5, 'p1'] and [type(k) for k in key] == [int, float, str]
    assert T._json_key('h1') == ['h1']


def test_integer_keys_are_plain_python_scalars():
    """A numeric household id must reach attrs as an int, not a numpy scalar."""
    rows = [('2019', 101, 1, 'Seed', 'maize', 'Kg', 1.),
            ('2019', 101, 1, 'Seed', 'beans', 'Kg', NAN)]
    rec = T.seed_kg(_frame(rows)).attrs[SEED]
    key = rec['partial']['missing_quantity'][0]
    assert key == ['2019', 101, 1]
    assert [type(k) for k in key] == [str, int, int]
    json.dumps(rec)


def test_name_lists_are_frozen_so_pandas_does_not_copy_them():
    """pandas deep-copies attrs on every propagation; the name lists must cost O(1)."""
    out = T.seed_kg(_seed_frame())
    names = out.attrs[SEED]['partial']['missing_quantity']
    assert copy.deepcopy(out.attrs)[SEED]['partial']['missing_quantity'] is names
    assert out.reset_index().attrs[SEED]['none']['currency_unit'] is out.attrs[SEED]['none']['currency_unit']
    with pytest.raises(TypeError):
        names.append(['x'])
    with pytest.raises(TypeError):
        names[0].append('x')


def test_the_input_frame_is_not_modified():
    frame = _seed_frame()
    original = frame.copy(deep=True)
    T.seed_kg(frame)
    _run(T.nitrogen_kg, frame)
    pd.testing.assert_frame_equal(frame, original)
    assert frame.attrs == original.attrs


def test_households_are_counted_once_however_many_plots_they_hold():
    """PR #2223 review F3: two partial plots of one household are one household."""
    rows = [('2019', 'h1', 'p1', 'Seed', 'maize', 'Kg', 1.),
            ('2019', 'h1', 'p1', 'Seed', 'beans', 'Kg', NAN),
            ('2019', 'h1', 'p2', 'Seed', 'maize', 'Kg', 2.),
            ('2019', 'h1', 'p2', 'Seed', 'beans', 'Kg', NAN),
            ('2019', 'h2', 'p1', 'Seed', 'maize', 'Kg', NAN),
            ('2019', 'h2', 'p2', 'Seed', 'maize', 'Kg', NAN),
            ('2019', 'h3', 'p1', 'Seed', 'maize', 'Kg', NAN)]
    rec = T.seed_kg(_frame(rows)).attrs[SEED]
    assert (rec['plots_partial'], rec['households_partial']) == (2, 1)
    assert (rec['plots_none'], rec['households_none']) == (3, 2)
    assert rec['by_wave']['2019']['households_partial'] == 1
    assert rec['by_wave']['2019']['households_none'] == 2


@pytest.mark.parametrize('fn,key,label', [(T.seed_kg, SEED, 'Seed'),
                                          (T.nitrogen_kg, NITRO, 'Urea')])
def test_a_line_with_a_null_plot_key_is_no_plots_line(fn, key, label):
    """PR #2223 review F4: the transform's groupby drops a null-keyed line, so
    it neither enters a total nor counts as used; it is counted apart."""
    rows = [('2019', 'h1', 'p1', label, 'maize', 'Kg', 1.),
            ('2019', 'h1', NAN, label, 'maize', 'Kg', 4.),
            ('2019', 'h2', NAN, label, 'maize', 'Kg', NAN)]
    out = _run(fn, _frame(rows))
    rec = out.attrs[key]
    assert len(out) == 1
    assert (rec['lines'], rec['lines_used'], rec['lines_unkeyed']) == (3, 1, 2)
    assert sum(rec['lines_omitted'].values()) == 0 and _partition(rec) == rec['lines']
    assert rec['plots_served'] == len(out) and rec['plots_none'] == 0


def test_a_module_h_row_with_kilograms_is_a_used_line():
    """PR #2223 review F4: seed_kg sums an H row that has kilograms, so the
    record counts it as used and plots_served is the rows served."""
    rows = [('2019', 'h1', 'p1', 'Seed', 'maize', 'Kg', NAN),
            ('2019', 'h1', 'p1', 'Seed', 'sorghum', 'Kg', 3.)]
    out = T.seed_kg(_frame(rows, role=[pd.NA, 'reported_H_component']))
    rec = out.attrs[SEED]
    assert out['Seed_kg'].tolist() == [3.]
    assert rec['plots_served'] == len(out) == 1
    assert (rec['lines'], rec['lines_used'], rec['plots_partial']) == (2, 1, 1)


def test_another_carrier_role_is_a_seed_line():
    rows = [('2019', 'h1', 'p1', 'Seed', 'maize', 'Kg', 1.),
            ('2019', 'h1', 'p1', 'Seed', 'beans', 'Kg', NAN)]
    rec = T.seed_kg(_frame(rows, role=['selected_farm', 'selected_farm'])).attrs[SEED]
    assert rec['lines_omitted']['missing_quantity'] == 1 and rec['plots_partial'] == 1


def test_a_zero_kilogram_line_that_converts_is_used():
    """A converted 0 enters the total (the plot is served at 0), so it is used, not nil."""
    rows = [('2019', 'h1', 'p1', 'Seed', 'maize', 'Kg', 0.),
            ('2019', 'h1', 'p1', 'Seed', 'beans', 'Kg', NAN)]
    out = T.seed_kg(_frame(rows))
    rec = out.attrs[SEED]
    assert out['Seed_kg'].tolist() == [0.]
    assert rec['lines_used'] == 1 and rec['lines_nil']['zero_quantity'] == 0
    assert (rec['plots_partial'], rec['plots_none']) == (1, 0)


def test_applied_false_does_not_override_a_line_the_total_uses():
    """The transforms do not read Applied, so a line they sum is used, whatever Applied says."""
    rows = [('2019', 'h1', 'p1', 'Seed', 'maize', 'Kg', 2.),
            ('2019', 'h1', 'p1', 'Seed', 'beans', 'Kg', NAN)]
    rec = T.seed_kg(_frame(rows, applied=[False, pd.NA])).attrs[SEED]
    assert rec['lines_used'] == 1 and rec['lines_nil']['not_applied'] == 0
    assert rec['plots_partial'] == 1 and _partition(rec) == rec['lines']


def test_a_zero_quantity_is_read_before_a_zero_share():
    # A TSP line (share 0.0) with a zero quantity in a unit with no factor:
    # dropped, and nil on both counts; the quantity is read first.
    rows = [('2019', 'h1', 'p1', 'Urea', 'none', 'Kg', 10.),
            ('2019', 'h1', 'p1', 'TSP', 'none', 'Charrette', 0.)]
    rec = _run(T.nitrogen_kg, _frame(rows)).attrs[NITRO]
    assert rec['lines_nil'] == {'not_applied': 0, 'zero_quantity': 1, 'zero_share': 0}


def test_no_quantity_is_read_before_a_missing_unit():
    rows = [('2019', 'h1', 'p1', 'Seed', 'maize', 'Kg', 1.),
            ('2019', 'h1', 'p1', 'Seed', 'beans', 'Unknown', NAN)]
    rec = T.seed_kg(_frame(rows)).attrs[SEED]
    assert rec['lines_omitted']['missing_quantity'] == 1
    assert rec['lines_omitted']['missing_unit'] == 0


# --------------------------------------------------------------- real data


@pytest.fixture(scope='module')
def uganda_inputs():
    from lsms_library import Country
    return Country('Uganda').plot_inputs()


@pytest.mark.requires_s3
def test_uganda_2009_10_seed_records_no_quantity(uganda_inputs):
    """Uganda CONTENTS / seed_kg docstring: 2009-10 and 2010-11 seed rows record no quantity."""
    out = T.seed_kg(uganda_inputs)
    rec = out.attrs[SEED]
    assert _partition(rec) == rec['lines'] and rec['plots_served'] == len(out)
    for wave in ('2009-10', '2010-11'):
        w = rec['by_wave'][wave]
        assert w['plots_partial'] == 0 and w['plots_none'] > 0
        assert w['lines_omitted']['missing_quantity'] == sum(w['lines_omitted'].values())
    assert rec['plots_partial'] > 0          # later waves mix lines with and without kg
    served = set(out.index)
    named = {tuple(k) for v in rec['partial'].values() for k in v}
    assert named and named <= served
    assert not {tuple(k) for v in rec['none'].values() for k in v} & served
    json.dumps(out.attrs)


@pytest.mark.requires_s3
def test_mali_zero_quantity_type_rows_are_nil():
    """Mali CONTENTS (GH #1118): EAC-I type rows under a 'yes' group answer carry Quantity 0."""
    from lsms_library import Country
    out = _run(T.nitrogen_kg, Country('Mali').plot_inputs())
    rec = out.attrs[NITRO]
    assert _partition(rec) == rec['lines'] and rec['plots_served'] == len(out)
    assert rec['lines_nil']['zero_quantity'] > 10_000
    assert rec['lines_omitted']['missing_quantity'] < rec['lines_nil']['zero_quantity']
