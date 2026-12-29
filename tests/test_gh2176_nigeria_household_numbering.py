"""GH #2176: Nigeria 2016Q1 community prices follow the household unit numbering.

The post-harvest round of 2015-16 printed two unit cards.  The community card
(C8 food prices) and the household card give most of the numbers 11 to 112 to
different containers.  ``u`` is the household card's, ``u_native`` the printed label.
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


KEY = 'Nigeria::community_prices::w3-c8-household-numbering'

#: The household numbering's container for each number above, without its size.
HOUSEHOLD = {1: 'Kg', 3: 'l', 10: 'Basket', 11: 'Paint rubber', 12: 'Milk cup',
             13: 'Cigarette cup', 14: 'tin', 15: 'tin', 20: 'Congo', 21: 'Congo', 22: 'Mudu',
             30: 'Mudu', 32: 'Derica', 33: 'Derica', 40: 'Derica', 50: 'Tiya', 60: 'Kobiowu',
             70: 'Bowl', 80: 'Piece', 90: 'Heap', 100: 'Bunch', 110: 'Stalk',
             120: 'Packet/Sachet', 900: 'other specify'}


def _by_number(out, codes):
    # Clusters are numbered in the order of the codes.
    out = out.reset_index()
    out.index = [codes[int(v.rsplit('/', 1)[1]) - 1] for v in out['v']]
    return out


def test_u_is_the_household_container_and_u_native_the_printed_label(ng):
    codes = list(COMMUNITY_CARD)
    plain = _by_number(_prices(ng, codes), codes)
    out = _by_number(_prices(ng, codes, household_card=ng.W3_PH_HOUSEHOLD_UNIT_CARD), codes)
    assert len(out) == len(codes)
    assert out['u'].to_dict() == HOUSEHOLD
    assert out['u_native'].to_dict() == COMMUNITY_CARD
    # The key is on the rows whose container moved, and on no other.
    moved = out['u'].ne(plain['u'].reindex(out.index))
    assert out['Derivation'].eq(KEY).fillna(False).tolist() == moved.tolist()
    assert {c for c in codes if moved[c]} == {c for c in codes if 11 <= c <= 112} - {15, 22, 32, 33}
    assert out['Price'].eq(100.0).all()


def test_without_a_household_card_nothing_changes(ng):
    plain = _prices(ng, [11, 1])
    assert list(plain.columns) == ['Price']
    assert set(plain.index.get_level_values('u')) == {'Congo', 'Kg'}


def test_a_number_the_household_card_lacks_keeps_the_printed_container(ng):
    card = {k: v for k, v in ng.W3_PH_HOUSEHOLD_UNIT_CARD.items() if k != 11}
    out = _prices(ng, [11], household_card=card)
    assert list(out.index.get_level_values('u')) == ['Congo']
    assert list(out['u_native']) == ['Congo'] and 'Derivation' not in out


def test_the_other_round_of_the_folder_is_untouched(ng):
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
    assert str(out['u_native'].dtype) == 'string'
    other = out.xs('2015Q3', level='t')
    assert other[['u_native', 'Derivation']].isna().all(axis=None)
    assert set(other.index.get_level_values('u')) == {'Congo', 'Kg'}
    assert 'u_native' not in combine_rounds(ph.drop(columns='u_native'), pp)


def test_a_tin_is_not_a_derica_in_any_round(ng):
    import sys
    path = str(countries_root() / 'Nigeria' / '_')
    sys.path.insert(0, path)
    try:
        import pp_community_prices as pp
    finally:
        sys.path.remove(path)
    for source in ('W3-first', 'W3-second', 'W4'):
        assert pp.pp_unit_map(source)[14] == 'tin' and pp.pp_unit_map(source)[40] == 'Derica'
    # 2015Q3 needs no renaming: its own form numbers the containers as the household card.
    for source in ('W3-first', 'W3-second'):
        units = pp.pp_unit_map(source)
        same = {c: u for c, u in HOUSEHOLD.items() if 10 <= c <= 122 and c in units}
        assert len(same) > 10 and {c: units[c] for c in same} == same
    # The joint label of 2019Q1 stays; so does the harvest decoder's reading.
    assert ng._canon_community_unit('40. DERICA/TIN') == 'Derica'
    assert ng._canon_unit('14. TIN') == 'Derica'


def test_the_column_is_declared_optional():
    scheme = load_yaml(countries_root() / 'Nigeria' / '_' / 'data_scheme.yml')
    spec = scheme['Data Scheme']['community_prices']['u_native']
    canonical = load_yaml(countries_root().parent / 'data_info.yml')
    assert spec == {'type': 'str', 'optional': True}
    assert canonical['Columns']['community_prices']['u_native']['optional'] is True
