"""GH #1476, Malawi: a blank plot key on a harvest row is ``unknown_plot``.

Modules G and P are asked per plot, so a row with a blank ``gardenid``/``plotid``
is a plot-grain answer with no identifier: the canonical EPISTEMIC sentinel, not a
NULL the first ``groupby`` deletes.  The sentinel does not say a plot exists (the 25
households behind today's rows report no tree plot; see ``Malawi/_/CONTENTS.org``).
``unknown_plot`` is not a plot, so no household-crop sale reaches such a row.

The source oracle reads the module files through ``get_dataframe``.
"""
import importlib.util
import sys
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

ROOT = countries_root() / 'Malawi'
SENTINEL = 'unknown_plot'


@pytest.fixture(scope='module')
def mw():
    path = ROOT / '_' / 'malawi.py'
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location('malawi_gh1476', path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


def _block(mw, plotkeys):
    src = pd.DataFrame({'hhid': ['h'] * len(plotkeys), 'pk': plotkeys,
                        'code': [1.0] * len(plotkeys), 'q': [2.0] * len(plotkeys),
                        'unit': [1] * len(plotkeys), 'cond': [1] * len(plotkeys)})
    return mw._harvest_block(src, hhid='hhid', plotkey='pk', cropcode='code', qty='q',
                             unit='unit', condition=None, perennial=True, t='2016-17')


def test_a_blank_key_is_the_sentinel_and_a_recorded_key_is_kept(mw):
    got = _block(mw, ['R1', None, pd.NA])
    assert got['plot_id'].tolist() == ['R1', SENTINEL, SENTINEL]


def _sale_frames(plots, units=None, sale_unit='Kilogramme'):
    """One household and crop: a harvest row per plot, and one sale."""
    units = units or ['Kilogramme'] * len(plots)
    harv = pd.DataFrame({
        'i': ['h'] * len(plots), 'plot_id': pd.array(plots, dtype='string'),
        'crop': ['Mango'] * len(plots), '_crop_code': [1005] * len(plots),
        'production_obs': [f'reported:P:{k}' for k in range(len(plots))],
        'Quantity': pd.array([3.0] * len(plots), dtype='Float64'),
        'u': pd.array(units, dtype='string'),
        'condition': pd.array(['unknown_condition'] * len(plots), dtype='string'),
    })
    sale = pd.DataFrame({'i': ['h'], '_crop_code': [1005],
                         'u': pd.array([sale_unit], dtype='string'),
                         'condition_sold': pd.array(['unknown_condition'], dtype='string'),
                         'Quantity_sold': [1.0], 'Value_sold': [100.0]})
    return harv, sale


def _sold(mw, *frames):
    out, _, _ = mw._attach_sales('2016-17', *frames)
    return out.loc[out['Value_sold'].notna(), 'plot_id'].tolist()


def test_a_sale_attaches_to_a_single_known_plot(mw):
    assert _sold(mw, *_sale_frames(['R1'])) == ['R1']


@pytest.mark.parametrize('case', [
    dict(plots=[SENTINEL]),
    dict(plots=[SENTINEL, SENTINEL], units=['Kilogramme', 'Bag']),
    # A known plot beside a sentinel: the crop is not single-plot, whichever row
    # shares the sale's unit, and the sale never lands on the sentinel.
    dict(plots=['R1', SENTINEL]),
    dict(plots=['R1', SENTINEL], units=['Bag', 'Kilogramme']),
    dict(plots=['R1', SENTINEL], units=['Kilogramme', 'Bag']),
], ids=['only', 'only-two-units', 'beside-a-plot-same-unit',
        'beside-a-plot-in-the-sentinels-unit', 'beside-a-plot-in-the-plots-unit'])
def test_no_sale_reaches_a_sentinel_row(mw, case):
    assert _sold(mw, *_sale_frames(**case)) == []


def test_a_null_key_is_no_more_a_plot_than_the_sentinel(mw):
    """`_harvest_block` no longer emits a null; a caller's frame may."""
    for plots in ([SENTINEL], ['R1', SENTINEL], ['R1', 'R2'], ['R1', 'R2', SENTINEL]):
        as_sentinel = _sold(mw, *_sale_frames(plots))
        as_null = _sold(mw, *_sale_frames([None if p == SENTINEL else p for p in plots]))
        assert as_sentinel == as_null == []


#: (wave, file under Data/, plot key columns, crop code, quantity, perennial)
_HARVEST_FILES = [
    ('2010-11', 'Full_Sample/Agriculture/ag_mod_g.dta', ['ag_g0b'], 'ag_g0d', 'ag_g13a', False),
    ('2010-11', 'Full_Sample/Agriculture/ag_mod_p.dta', ['ag_p0b'], 'ag_p0d', 'ag_p09a', True),
    ('2013-14', 'AG_MOD_G_13.dta', ['ag_g00'], 'ag_g0b', 'ag_g13a', False),
    ('2013-14', 'AG_MOD_P_13.dta', ['ag_p00'], 'ag_p0c', 'ag_p09a', True),
    ('2016-17', 'Cross_Sectional/ag_mod_g.dta', ['gardenid', 'plotid'], 'crop_code', 'ag_g13a', False),
    ('2016-17', 'Cross_Sectional/ag_mod_p.dta', ['gardenid', 'plotid'], 'ag_p0c', 'ag_p09a', True),
    ('2016-17', 'Panel/ag_mod_g_16.dta', ['gardenid', 'plotid'], 'crop_code', 'ag_g13a', False),
    ('2016-17', 'Panel/ag_mod_p_16.dta', ['gardenid', 'plotid'], 'crop_code', 'ag_p09a', True),
]


@pytest.mark.requires_s3
def test_served_sentinel_rows_are_the_source_blank_keys():
    """A blank plot key on a served harvest line: one with a crop code recorded, or (GH
    #2195) with no crop code and a positive harvest.  Module P 2016-17, both halves, held
    all of them until GH #2195 added one 2013-14 line."""
    want = {}
    for wave, rel, keys, crop, qty, perennial in _HARVEST_FILES:
        src = get_dataframe(str(ROOT / wave / 'Data' / rel), convert_categoricals=False)
        if wave == '2010-11':
            src = src[~src.duplicated(keep='first')]
        blank = pd.Series(False, index=src.index)
        for k in keys:
            blank |= src[k].map(format_id).isna()
        served = src[crop].notna() | pd.to_numeric(src[qty], errors='coerce').gt(0)
        n = int((blank & served).sum())
        if n:
            want[(wave, perennial)] = want.get((wave, perennial), 0) + n
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        cp = ll.Country('Malawi').crop_production()
    flat = cp.reset_index()
    assert not flat['plot_id'].isna().any()
    unknown = flat[flat['plot_id'].astype('string').eq(SENTINEL)]
    got = unknown.groupby([unknown['t'].astype(str),
                           unknown['perennial'].astype('boolean').fillna(False).astype(bool)]).size()
    assert {k: int(v) for k, v in got.items()} == want
    assert want.get(('2016-17', True), 0) > 0
