"""GH #2123 (U11, ruled 2026-12-19) -- Uganda plot_inputs.Value_purchased.

What the household paid for a purchased input, in UGX, on the record that
reports its quantities: AGSEC3A/B Q8 (organic), Q18 (inorganic), Q27
(pesticide) -- Q8 / Q19 / Q31 in 2009-10 and 2010-11 -- and the seed rosters'
Q15 (Q11 in 2009-10 and 2010-11).  Served as recorded: a blank is NA, a
reported 0 is 0.  It admits no row.  Registered as monetary.  The
purchase-above-use check is NOT a Uganda flag (it goes into the shared
sale/use diagnostic), so nothing here flags it.

Tiers: config and synthetic builds (always run); held AGSEC3A/3B/4A/4B
(credential gated).
"""
from __future__ import annotations

import copy
import importlib.util
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import currency
from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2123', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC3A/3B/4A/4B')


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


BLOCKS = ('organic', 'inorganic', 'pesticide')


def _frame3(rows):
    """A 2011-12 AGSEC3A frame; ``rows`` = [(plot, block, used, qpur, value)]."""
    cm = ug.INPUT_COLMAPS['2011-12']['A']['inputs']
    cols = {c for b in BLOCKS for c in cm[b].values()} | {cm['hhid'], cm['parcel'], cm['plot']}
    recs = []
    for plot, block, used, qpur, value in rows:
        r = dict.fromkeys(cols, np.nan)
        r.update({cm['hhid']: '1000000001', cm['parcel']: 1, cm['plot']: plot})
        b = cm[block]
        r.update({b['used']: used, b['qty']: 10.0, b['purchased']: 1,
                  b['purchased_qty']: qpur, b['value']: value})
        if 'type' in b:
            r[b['type']] = 1
        if 'unit' in b:
            r[b['unit']] = 1
        for other in BLOCKS:
            if other != block:
                r[cm[other]['used']] = 2
        recs.append(r)
    return pd.DataFrame(recs)


def _build3(rows):
    return ug.plot_inputs_for_wave('2011-12', _frame3(rows), None, None,
                                   ug.INPUT_COLMAPS['2011-12'],
                                   source_refs={'A': 'synthetic:3A'}).reset_index()


def test_value_is_served_as_recorded_blank_na_zero_zero():
    out = _build3([(1, 'organic', 1, 5.0, 1000.0), (2, 'inorganic', 1, 5.0, 0.0),
                   (3, 'pesticide', 1, 5.0, np.nan)]).set_index('plot_id')
    v = out['Value_purchased']
    assert str(v.dtype) == 'Float64'
    assert v['1000000001-1-1'] == 1000.0 and v['1000000001-1-2'] == 0.0
    assert pd.isna(v['1000000001-1-3'])


def test_a_value_admits_no_row():
    out = _build3([(1, 'organic', 1, 5.0, 1000.0), (2, 'organic', 2, np.nan, 500.0)])
    assert out['plot_id'].tolist() == ['1000000001-1-1']


def test_repeated_records_sum_value_and_quantity_over_the_same_rows():
    out = _build3([(1, 'organic', 1, 5.0, 1000.0), (1, 'organic', 1, 3.0, 600.0)])
    assert len(out) == 1
    assert out.loc[0, 'Quantity_purchased'] == 8.0 and out.loc[0, 'Value_purchased'] == 1600.0


@pytest.mark.parametrize('rows', [
    [(1, 'organic', 1, 5.0, 1000.0), (1, 'organic', 1, 3.0, np.nan)],
    [(1, 'organic', 1, np.nan, 1000.0), (1, 'organic', 1, 3.0, 600.0)],
])
def test_a_value_and_a_purchased_quantity_on_different_rows_are_not_combined(rows):
    out = _build3(rows)
    assert len(out) == 1 and out.loc[0, 'Quantity_purchased'] == sum(
        q for _, _, _, q, _ in rows if pd.notna(q))
    assert pd.isna(out.loc[0, 'Value_purchased'])


def _seed(values, wave='2011-12'):
    sc = ug.INPUT_COLMAPS[wave]['seed']
    crop = next(iter(ug._crop_label_map()))
    unit = next(iter(ug._harvest_unit_map()))
    n = len(values)
    a = pd.DataFrame({sc['hhid']: ['1000000001'] * n, sc['parcel']: [1] * n,
                      sc['plot']: [1] * n, sc['crop']: [crop] * n, sc['qty']: [2.0] * n,
                      sc['unit']: [unit] * n, sc['seed_type']: [1] * n,
                      sc['purchased']: [1] * n, sc['value']: values, sc['used']: [np.nan] * n})
    return ug.plot_inputs_for_wave(wave, None, None, a, ug.INPUT_COLMAPS[wave],
                                   source_refs={'seed': 'synthetic:4A'}).reset_index()


def test_seed_value_and_a_merged_seed_group_sums_its_payments():
    one = _seed([4000.0])
    assert one.loc[0, 'Value_purchased'] == 4000.0 and pd.isna(one.loc[0, 'Quantity_purchased'])
    two = _seed([4000.0, np.nan])
    assert len(two) == 1 and two.loc[0, 'Value_purchased'] == 4000.0
    assert _seed([4000.0, 600.0]).loc[0, 'Value_purchased'] == 4600.0


def test_a_named_value_column_absent_from_the_source_raises():
    a = _frame3([(1, 'organic', 1, 5.0, 1000.0)]).drop(columns='a3aq8')
    with pytest.raises(ug.CropColmapError, match='a3aq8'):
        ug.plot_inputs_for_wave('2011-12', a, None, None, ug.INPUT_COLMAPS['2011-12'],
                                source_refs={'A': 'synthetic:3A'})


@pytest.mark.parametrize('wave', sorted(ug.INPUT_COLMAPS))
def test_each_value_is_the_question_after_the_purchased_quantity(wave):
    cm = ug.INPUT_COLMAPS[wave]
    for season in 'AB':
        for block in BLOCKS:
            b = cm[season]['inputs'][block]
            stem, n = re.fullmatch(r'([a-z0-9]+q)(\d+)', b['purchased_qty']).groups()
            assert b['value'] == f'{stem}{int(n) + 1:0{len(n)}d}', (wave, season, block)
    q = '11' if wave in ('2009-10', '2010-11') else '15'
    for key, visit in (('seed', 'a'), ('seed_B', 'b')):
        assert cm[key]['value'] == cm[key]['purchased'][:-2] + q, (wave, key)
        assert cm[key]['purchased'][2] == visit


def test_value_purchased_is_monetary_and_declared():
    assert 'Value_purchased' in currency._DEFAULT_MONETARY['plot_inputs']
    assert 'Value_purchased' in currency._monetary_columns('plot_inputs', 'Uganda')
    assert 'Value_purchased' in currency._all_monetary_columns()
    import yaml

    class _L(yaml.SafeLoader):
        pass
    _L.add_multi_constructor('!', lambda loader, suffix, node: None)
    scheme = yaml.load((countries_root() / 'Uganda' / '_' / 'data_scheme.yml').read_text(), Loader=_L)
    tables = scheme.get('Data Scheme', scheme)
    assert tables['plot_inputs']['Value_purchased'] == {'type': 'float', 'optional': True}
    info = yaml.safe_load((Path(currency.__file__).parent / 'data_info.yml').read_text())
    decl = info['Columns']['plot_inputs']['Value_purchased']
    assert decl['optional'] is True and decl['monetary'] is True


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

#: Served rows carrying a value, by wave and visit (cold, 2026-12-20).
HELD = {'2009-10': {'A': 4113, 'B': 2469}, '2010-11': {'A': 3188, 'B': 1760},
        '2011-12': {'A': 3032, 'B': 1867}, '2013-14': {'A': 2653, 'B': 1582},
        '2015-16': {'A': 2152, 'B': 1872}, '2018-19': {'A': 2020, 'B': 1764},
        '2019-20': {'A': 1838, 'B': 2176}}


def _raw(wave):
    from lsms_library.local_tools import get_dataframe
    data = countries_root() / 'Uganda' / wave / 'Data'

    def read(name):
        path = data / 'Agric' / name.lower() if wave == '2019-20' else data / name
        return get_dataframe(str(path), convert_categoricals=False)
    return {k: read(f'AGSEC{k}.dta') for k in ('3A', '3B', '4A', '4B')}


def _held_build(wave, cm, raw):
    return ug.plot_inputs_for_wave(wave, raw['3A'], raw['3B'], raw['4A'], cm, df4b=raw['4B'],
                                   source_refs={'A': 'r:A', 'B': 'r:B', 'seed': 'r:s', 'seed_B': 'r:sB'})


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', sorted(HELD))
def test_held_value_adds_no_row_and_moves_nothing_else(wave):
    raw = _raw(wave)
    cm = ug.INPUT_COLMAPS[wave]
    out = _held_build(wave, cm, raw)
    bare = copy.deepcopy(cm)
    for season in 'AB':
        for block in BLOCKS:
            bare[season]['inputs'][block].pop('value')
    for key in ('seed', 'seed_B'):
        bare[key].pop('value')
    plain = _held_build(wave, bare, raw)
    assert plain['Value_purchased'].isna().all()
    pd.testing.assert_frame_equal(out.drop(columns='Value_purchased'),
                                  plain.drop(columns='Value_purchased'))
    got = out['Value_purchased'].notna().groupby(level='season').sum().to_dict()
    assert got == HELD[wave]
    assert out['Value_purchased'].dropna().ge(0).all()
