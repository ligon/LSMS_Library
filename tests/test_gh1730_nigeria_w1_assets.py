"""GH #1730: Nigeria W1 (2010Q3) assets wire `Value` and `Age` from the
per-unit roster sect5b_plantingw1 (ruling @ligon, 2026-12-01).

* `Value`: on the grid keys whose roster units number exactly the grid's
  `Quantity` and are all priced, the sum of the reported unit resale amounts;
  missing on every other grid key.  No detail-only key is added, no excess
  unit is trimmed and no missing amount is filled.
* `Age`: W2's rule.  W2's per-unit rows reach the canonical (t, i, j)
  collapse, which SELECTS the most complete row (`most_complete_row`, with
  the summed `Value` excluded from the score): the first unit that reports an
  age.  W1's per-unit rows take the same path, ordered by unit number.
* The `assets` hook lives in one W1 module (`mapping.py`); the wave module
  `2010-11.py` that served NA columns is gone.

Static tier: the YAML, the hook and core's collapse on synthetic frames.  The
`requires_s3` test checks the served wave against an independent read of the
two source files.  See .coder/ledger/1730-nigeria-w1-asset-value-age.md.
"""
from __future__ import annotations

import importlib.util
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.country import _normalize_dataframe_index
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

W1 = countries_root() / 'Nigeria' / '2010-11' / '_'
SCHEME = {'index': '(t, i, j)'}


def _w1_mapping():
    spec = importlib.util.spec_from_file_location('gh1730_w1_mapping', W1 / 'mapping.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _per_unit_frame():
    """The left-merged W1 frame as the hook receives it: one row per roster
    unit, `Quantity` repeated from the grid; units listed out of order."""
    rows = [
        # j, grid Quantity, Age, Value, unit
        ('exact', 2, 5.0, 10.0, 2),
        ('exact', 2, 3.0, 20.0, 1),
        ('deficit', 2, 4.0, 7.0, 1),
        ('excess', 1, 1.0, 1.0, 1),
        ('excess', 1, 2.0, 2.0, 2),
        ('unpriced', 2, np.nan, 5.0, 1),
        ('unpriced', 2, 6.0, np.nan, 2),
        ('zero', 2, 8.0, 0.0, 1),
        ('zero', 2, 9.0, 4.0, 2),
        ('grid_only', 3, np.nan, np.nan, np.nan),
    ]
    df = pd.DataFrame(rows, columns=['j', 'Quantity', 'Age', 'Value', '_item_number'])
    df['t'], df['i'] = '2010Q3', '10001'
    df = df.set_index(['t', 'i', 'j'])
    df['Quantity'] = df['Quantity'].astype('int8')
    return df


def test_w1_assets_declares_the_w2_shape_merged_left_on_the_grid():
    block = load_yaml(W1 / 'data_info.yml')['assets']
    assert block['dfs'] == ['df_qty', 'df_detail']
    assert block['merge_how'] == 'left'           # the grid decides the keys
    assert block['merge_on'] == ['i', 'j'] and block['final_index'] == ['t', 'i', 'j']
    qty, detail = block['df_qty'], block['df_detail']
    assert qty['myvars'] == {'Quantity': 's5q1'}
    assert detail['myvars'] == {'Age': 's5q3', 'Value': 's5q4', '_item_number': 'item_number'}
    for sub, name in ((qty, 'sect5_plantingw1.dta'), (detail, 'sect5b_plantingw1.dta')):
        (path, pin), = (next(iter(f.items())) for f in sub['file'])
        assert path.endswith(name) and pin == {'t': '2010Q3'}        # GH #1562 pin


def test_one_w1_module_defines_the_assets_hook():
    """`Wave.formatting_functions` merges `{wave}.py` and `mapping.py` in set
    order, so two `assets` hooks would race on the hash seed (issue caveat)."""
    assert not (W1 / '2010-11.py').exists()
    assert callable(_w1_mapping().assets)


def test_hook_blanks_value_off_the_exact_count_fully_priced_keys():
    df = _per_unit_frame()
    out = _w1_mapping().assets(df)
    assert list(out.columns) == ['Quantity', 'Age', 'Value']    # unit number dropped
    assert len(out) == len(df)                                    # reduces nothing
    assert out.index.is_monotonic_increasing
    value = out['Value'].groupby(level='j').apply(list)
    assert value['exact'] == [20.0, 10.0]                         # unit 1 first
    assert value['zero'] == [0.0, 4.0]                            # zero is recorded
    for j in ('deficit', 'excess', 'unpriced', 'grid_only'):
        assert out.xs(j, level='j')['Value'].isna().all(), j
    pd.testing.assert_series_equal(out['Age'].sort_values(), df['Age'].sort_values(),
                                   check_index=False)             # Age untouched
    assert (out['Quantity'].groupby(level='j').nunique() == 1).all()


def test_core_collapse_sums_value_and_serves_the_first_reported_age():
    """The hook's output through W2's own path (`_normalize_dataframe_index`)."""
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        served = _normalize_dataframe_index(_w1_mapping().assets(_per_unit_frame()),
                                            SCHEME, '2010Q3', 'assets', country='Nigeria')
    served = served.droplevel(['t', 'i'])
    assert served.index.is_unique and len(served) == 6
    assert served.loc['exact', 'Value'] == 30.0
    assert served.loc['zero', 'Value'] == 4.0
    assert served[['Value']].drop(index=['exact', 'zero'])['Value'].isna().all()
    # Age: the first unit, by unit number, that reports one -- on every key
    # with roster units, whatever the count (W2 serves count-mismatch keys too).
    assert served['Age'].to_dict() == pytest.approx(
        {'exact': 3.0, 'zero': 8.0, 'deficit': 4.0, 'excess': 1.0,
         'unpriced': 6.0, 'grid_only': np.nan}, nan_ok=True)
    assert (served['Quantity'] == pd.Series(
        {'exact': 2, 'zero': 2, 'deficit': 2, 'excess': 1, 'unpriced': 2, 'grid_only': 3})
        .reindex(served.index)).all()


@pytest.mark.requires_s3
def test_served_w1_assets_match_an_independent_read_of_the_sources():
    """Oracle: the two raw files read directly, no hook imported."""
    import lsms_library as ll
    from lsms_library.local_tools import get_dataframe
    data = countries_root() / 'Nigeria' / '2010-11' / 'Data' / 'Post Planting Wave 1' / 'Household'
    grid = get_dataframe(str(data / 'sect5_plantingw1.dta'))
    detail = get_dataframe(str(data / 'sect5b_plantingw1.dta'))
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        served = ll.Country('Nigeria').assets(waves=['2010Q3']).droplevel('t')
    served = served.reset_index()
    served['j'] = served['j'].str.lower()                 # canonical spellings recase a few
    served = served.set_index(['i', 'j'])
    for f in (grid, detail):
        f['i'] = f['hhid'].astype(int).astype(str)
        f['j'] = f['item_cd'].astype(str)
    q = grid.set_index(['i', 'j'])['s5q1']
    assert len(served) == len(q) == 38947 and served.index.sort_values().equals(q.index.sort_values())
    units = detail.groupby(['i', 'j']).agg(n=('item_number', 'size'), priced=('s5q4', 'count'),
                                           total=('s5q4', 'sum')).reindex(q.index)
    full = units['n'].eq(q) & units['priced'].eq(units['n'])
    expected_value = units['total'].where(full)
    first_age = (detail.sort_values(['i', 'j', 'item_number']).dropna(subset=['s5q3'])
                 .drop_duplicates(['i', 'j']).set_index(['i', 'j'])['s5q3'].reindex(q.index))
    served = served.reindex(q.index)
    assert int(full.sum()) == 36301
    assert served['Value'].notna().eq(full).all()
    assert np.array_equal(served['Value'][full].astype(float), expected_value[full])
    age = served['Age'].astype(float)
    assert ((age == first_age) | (age.isna() & first_age.isna())).all()
    assert served['Quantity'].astype(float).eq(q.astype(float)).all()
