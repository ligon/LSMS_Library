"""GH #2176: Nigeria 2016Q1 community prices mark the conflicting unit numbers.

The post-harvest round of 2015-16 printed two unit cards.  The community card
(C8 food prices) and the household card give most of the numbers 11 to 112 to
different containers.  The recorded label is served, and ``UnitCodeConflict`` marks the row.
The built table is checked in test_gh637_nigeria_w3_obs.py, which builds it.
"""
import importlib.util
import warnings

import pandas as pd
import pytest

from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

#: PH_W3_Community_Quest.pdf, PDF p.30, one size of each container.
COMMUNITY_CARD = {
    1: 'Kilograms(Kg)', 3: 'Litres(l)', 10: 'Bin/Basket', 11: 'Congo',
    12: 'Paint Rubber', 13: 'Milk Cup', 14: 'Cigarette cup', 15: 'Tin',
    20: 'Mudu Small', 21: 'Mudu Medium', 22: 'Mudu Large', 32: 'Derica Large',
    33: 'Derica Very Large', 30: 'Derica Small', 40: 'Tiya Small', 50: 'Kobiowu Small',
    60: 'Bowl Small', 70: 'Piece Small', 80: 'Heap Small', 90: 'Bunch Small',
    100: 'Stalk Small', 110: 'Bunch Small', 120: 'Packet/Sachet Small',
    900: 'Other(specify)',
}


@pytest.fixture(scope='module')
def ng():
    path = countries_root() / 'Nigeria' / '_' / 'nigeria.py'
    spec = importlib.util.spec_from_file_location('_nigeria_2176', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _prices(ng, codes, **frame):
    """The built 2016Q1 frame of one quotation per number, each in its own cluster."""
    raw = pd.DataFrame({
        'state': 1, 'lga': 101, 'ea': range(1, len(codes) + 1), 'item_cd': 11,
        'c8q2': codes, 'c8q3': 100.0,
        'c8q2b': pd.Series([pd.NA] * len(codes), dtype='string')})
    dec = raw.assign(c8q2=[COMMUNITY_CARD[c] for c in codes])
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return ng.community_prices_for_wave('2016Q1', [dict(
            df=raw, dec=dec, ea='ea', item='item_cd', price='c8q3', unit='c8q2',
            size_text='c8q2b', **frame)], 'codes', {11: 'Millet'})


#: On the household file's label list with the community card's container.
SAME = {15, 22, 32, 33}


def test_a_number_conflicts_where_the_household_container_differs(ng):
    codes = list(COMMUNITY_CARD)
    out = _prices(ng, codes, household_card=ng.W3_PH_HOUSEHOLD_UNIT_CARD)
    assert len(out) == len(codes)
    assert str(out['UnitCodeConflict'].dtype) == 'boolean'
    # Clusters are numbered in the order of the codes.
    ea = out.index.get_level_values('v').str.rsplit('/', n=1).str[-1].astype(int)
    got = {codes[e - 1]: bool(x) for e, x in zip(ea, out['UnitCodeConflict'])}
    assert got == {c: 11 <= c <= 112 and c not in SAME for c in codes}


def test_the_mark_changes_no_label_price_or_row(ng):
    codes = list(COMMUNITY_CARD)
    plain = _prices(ng, codes)
    marked = _prices(ng, codes, household_card=ng.W3_PH_HOUSEHOLD_UNIT_CARD)
    assert 'UnitCodeConflict' not in plain
    pd.testing.assert_frame_equal(marked.drop(columns='UnitCodeConflict'), plain)


def test_a_missing_number_or_label_is_not_judged(ng):
    # 23 is in neither the household card nor the household file's labels.
    got = ng.unit_code_conflict(pd.Series([11, None, 11, 23]),
                                pd.Series(['Congo', 'Congo', None, 'Mudu']),
                                ng.W3_PH_HOUSEHOLD_UNIT_CARD)
    assert got.isna().tolist() == [False, True, True, True] and bool(got[0])


def test_the_other_round_of_the_folder_is_not_judged(ng):
    path = countries_root() / 'Nigeria' / '_'
    import sys
    sys.path.insert(0, str(path))
    try:
        from pp_community_prices import combine_rounds
    finally:
        sys.path.remove(str(path))
    ph = _prices(ng, [11, 1], household_card=ng.W3_PH_HOUSEHOLD_UNIT_CARD)
    pp = _prices(ng, [11, 1])
    pp.index = pp.index.set_levels(['2015Q3'], level='t')
    out = combine_rounds(ph, pp)
    assert str(out['UnitCodeConflict'].dtype) == 'boolean'
    assert out.xs('2015Q3', level='t')['UnitCodeConflict'].isna().all()
    assert sorted(out.xs('2016Q1', level='t')['UnitCodeConflict']) == [False, True]
    assert 'UnitCodeConflict' not in combine_rounds(ph.drop(columns='UnitCodeConflict'), pp)


def test_the_column_is_declared_optional():
    scheme = load_yaml(countries_root() / 'Nigeria' / '_' / 'data_scheme.yml')
    spec = scheme['Data Scheme']['community_prices']['UnitCodeConflict']
    canonical = load_yaml(countries_root().parent / 'data_info.yml')
    assert spec == {'type': 'bool', 'optional': True}
    assert canonical['Columns']['community_prices']['UnitCodeConflict']['optional'] is True
