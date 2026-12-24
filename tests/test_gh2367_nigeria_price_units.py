"""Nigeria community prices, 2011Q1 and 2013Q1, against the printed list (GH #2367, #2360).

``fixtures/nigeria_c8_printed_list.txt`` is Section C8 of the two post-harvest
community questionnaires: every item code, the unit printed beside it in each
round (blank: not on that round's list), the label it is served under (blank:
not served) and the number of priced rows in the released file.
"""
import importlib.util
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.local_tools import df_from_orgfile, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import KNOWN_METRIC, _parse_explicit_metric

NIGERIA = countries_root() / 'Nigeria'
FILES = {'2011Q1': ('2010-11/Data/sectc8_harvestw1.csv', 'sc8q2'),
         '2013Q1': ('2012-13/Data/sectc8_harvestw2.csv', 'c8q2')}
WORDS = {'KG': 'Kg', 'LITRE': 'l', 'PIECE': 'Piece', 'BUNCH': 'Bunch', 'BUNDLE': 'Bundle',
         'TRAY': 'Small tray', 'CONTAINER': 'Container', 'PLATE': 'Plate', 'BOWL': 'Bowl',
         'BOTTLE': 'Bottle/Can', 'CAN': 'Bottle/Can', 'TIN': 'tin', 'SATCHET': 'Sachet',
         'PACKET': 'Packet', 'WRAP': 'Wrap', 'CRATE': 'Crate', 'MILK CUP': 'Milk cup',
         '35CL': '35 cl', '50CL': '50 cl', '50 CL': '50 cl', '75CL': '75 cl',
         'CL': 'cl (size not printed)'}
NEW = ['Small tray', 'Container', 'Plate', '35 cl', '50 cl', '75 cl', 'cl (size not printed)']
OFF_LIST = {'2011Q1': {6: ('Rice--local', 'Kg'), 2004: ('Bottled water', 'Bottle/Can')},
            '2013Q1': {}}       # one priced row each, code printed on neither list


@pytest.fixture(scope='module')
def nigeria():
    spec = importlib.util.spec_from_file_location('nigeria_2367', NIGERIA / '_/nigeria.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def expected(t):
    """{code: (label, unit, priced rows)} of the items served in round ``t``."""
    from pathlib import Path
    table = pd.read_csv(Path(__file__).with_name('fixtures') / 'nigeria_c8_printed_list.txt',
                        dtype='string', keep_default_na=False)
    table = table[table[f'unit_{t}'].ne('')]
    return {int(code): (label or None, WORDS[unit] if label else None, int(rows)) for code, label, unit, rows in
            zip(table['code'], table['label'], table[f'unit_{t}'], table[f'priced_{t}'])}


@pytest.mark.parametrize('t', sorted(FILES))
def test_every_printed_item_has_its_label_and_printed_unit(nigeria, t):
    want = {code: (label, unit) for code, (label, unit, _) in expected(t).items()}
    got = {code: nigeria._resolve_w1w2_price_item(code, t) for code in want}
    assert got == want


def test_new_units_are_registered_and_read_by_no_other_decode(nigeria):
    table = df_from_orgfile(NIGERIA / '_/categorical_mapping.org', name='u')
    rows = table[table['Preferred Label'].isin(NEW)]
    assert rows['Preferred Label'].tolist() == NEW
    assert rows.drop(columns=['Code', 'Preferred Label']).isna().all().all()
    served = {unit for t in FILES for _, unit, _ in expected(t).values()} - {None}
    assert served <= set(table['Preferred Label'])


def test_only_a_stated_measure_has_a_weight():
    import lsms_library as ll
    declared = ll.Country('Nigeria', preload_panel_ids=False)._unit_kg_factors()
    weight = {}
    for unit in set(WORDS.values()):
        assert unit.lower() not in declared
        kg = KNOWN_METRIC.get(unit.lower(), _parse_explicit_metric(unit))
        weight[unit] = kg if kg is None else round(kg, 9)
    assert {u: w for u, w in weight.items() if w is not None} == {
        'Kg': 1, 'l': 1, '35 cl': .35, '50 cl': .5, '75 cl': .75}


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', sorted(FILES))
def test_every_served_row_against_the_file(nigeria, t):
    path, price = FILES[t]
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        raw = get_dataframe(str(NIGERIA / path), convert_categoricals=False)
        served = nigeria.community_prices_for_wave(
            t, [dict(df=raw, dec=raw, ea='ea', item='item_cd', price=price, unit=None)],
            mode='names').reset_index()
    served['variety'] = served['variety'].astype(int)
    want = {code: got for code, got in expected(t).items() if got[0]}
    want |= {code: (*got, 1) for code, got in OFF_LIST[t].items()}
    got = {code: (*g[['j', 'u']].drop_duplicates().iloc[0], len(g))
           for code, g in served.groupby('variety')}
    assert got == want
    assert not served.duplicated(['v', 'variety']).any()
    # The price is the recorded one, whatever the unit.
    kept = raw[(raw[price] > 0) & raw['item_cd'].isin(want)]
    assert np.array_equal(np.sort(served['Price'].to_numpy()),
                          np.sort(kept[price].to_numpy(dtype=float)))
