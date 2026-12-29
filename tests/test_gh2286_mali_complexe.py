"""Mali EAC-I household products and the four separate plot slots (GH #1956, #2286)."""
from importlib import import_module
from pathlib import Path
import runpy
import sys

import pandas as pd
import pytest

from lsms_library import local_tools, transformations
from lsms_library.countries.Mali._ import mali
from lsms_library.paths import countries_root

mapping = import_module('lsms_library.countries.Mali.2017-18._.mapping')
PREFIX = 'Engrais inorganiques - '
CEREAL = 'Complexe céréale'
COTTON = 'Complexe coton'
BOTH = 'Complexe (céréale or coton)'


def _build(monkeypatch, wave, answers):
    """Exercise the wave script and its label tables with invented rosters."""
    older = wave == '2014-15'
    folder = countries_root() / 'Mali' / wave / '_'
    monkeypatch.chdir(folder)
    monkeypatch.setattr(sys, 'path', sys.path.copy())
    monkeypatch.setitem(sys.modules, 'mali', mali)
    monkeypatch.setitem(sys.modules, 'mapping', mapping)
    household = 'menage' if older else 'exploitation'

    def block(prefix, columns, **values):
        row = dict.fromkeys(columns.split())
        row.update({'01': 1, '02': 1}, **values)
        return pd.DataFrame([{prefix + k: v for k, v in row.items()}])

    p = 's2dq' if older else 's7bq'
    cols = '01 02 08 09a 09b 09c 05 07a 07b'.split()
    roster = pd.DataFrame(answers, columns=[p + c for c in cols])
    roster[p + '01'] = PREFIX + roster[p + '01']
    if older:
        roster['s2dq07c'] = [10, 20, None]
        data = {
            'EACIS2D_p2.dta': roster,
            'EACIS1E_p2.dta': block('s1eq', '03b 04 05a 05b 06'),
            'EACIS2C_p2.dta': block('s2cq', '07 08a 08b 13 14a 14b 19 20a 20b 21 25a 25b '
                                    '25c 25d 26 29a 29b 29c 29d 29e 29f 29g 29h',
                                    **{'25e': 15, '25f': 'Kilogramme', '25g': 5, '25h': 'Sac'}),
        }
    else:
        roster['s7bq03a'] = roster['s7bq03b'] = None
        data = {
            'eaci17_s07bp2.dta': roster,
            'eaci17_s11cp1.dta': block('s11cq', '03 11a 11b 12 13', **{'10': 'Locales'}),
            'eaci17_s07dp2.dta': block('s7dq', '08 09a 09b 14 15a 15b 20 21a 21b 22 26a1 26a2 '
                                       '26b1 26b2 27 30a1 30a2 30b1 30b2 30c1 30c2 30d1 30d2',
                                       **{'26c1': 15, '26c2': 'Kilogramme', '26d1': 5, '26d2': 'Sac'}),
            'eaci17_s07c1p2.dta': block('s7c1q', '11a 11b', **{'07': 1}),
            'eaci17_s11bp1.dta': block('s11bq', '07 11a 11b'),
        }

    def read(path):
        return data[Path(path).name].assign(grappe=1, **{household: 1})

    results = []
    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setattr(local_tools, 'to_parquet', lambda df, path: results.append(df))
    runpy.run_path(str(folder / 'plot_inputs.py'))
    result, = results
    on_farm = result.index.get_level_values('plot_id') == mali.FARM_LEVEL
    plots = result[~on_farm]
    expected = {'NPK', 'Other inorganic'} if older else {'Seed', 'NPK', 'Other inorganic'}
    assert set(plots.index.get_level_values('input')) == expected
    assert plots[['Purchased', 'Quantity_purchased', 'Value_purchased', 'Received_as_gift']].isna().all().all()
    pd.testing.assert_frame_equal(transformations.nitrogen_kg(result), transformations.nitrogen_kg(plots))
    farm = result[on_farm].reset_index().set_index('input')
    assert farm.index.is_unique and farm.Quantity.isna().all()
    return farm


def test_truncated_complexes_share_one_bill_and_gift_key(monkeypatch):
    farm = _build(monkeypatch, '2014-15', [
        ('Co', 'Oui', 'Oui', 2, 'Kilogramme', 100, 'Oui', 1, 'Kilogramme'),
        ('Co', 'Oui', 'Non', 3, 'Litre', 200, 'Non', 2, 'Litre'),
        ('PN', 'Oui', 'Oui', 4, 'Kilogramme', 300, 'Non', None, None),
    ])
    assert set(farm.index) == {BOTH, 'Other inorganic'}
    row = farm.loc[BOTH]
    assert row.Purchased and row.Quantity_purchased == 5 and row.Value_purchased == 300
    assert row.Received_as_gift and row.Quantity_received_as_gift == 3 and row.Value_received_as_gift == 30
    assert pd.isna(row.Unit_purchased) and pd.isna(row.Unit_received_as_gift)
    assert farm.loc['Other inorganic', 'Quantity_purchased'] == 4
    assert farm.loc['Other inorganic', 'Unit_purchased'] == 'Kg'


def test_full_names_separate_units_and_payments(monkeypatch):
    farm = _build(monkeypatch, '2017-18', [
        (CEREAL, 'Non', 'Oui', 2, 'Kilogramme', 400, 'Non', None, None),
        (COTTON, 'Oui', 'Oui', 3, 'Sac', 30000, 'Oui', 1, 'Sac'),
        ('PNT', 'Oui', 'Non', None, None, None, 'Non', None, None),
    ])
    assert set(farm.index) == {CEREAL, COTTON, 'Other inorganic'}
    assert farm.loc[[CEREAL, COTTON], 'Purchased'].all()
    assert farm.loc[[CEREAL, COTTON], 'Unit_purchased'].tolist() == ['Kg', 'Sac']
    assert farm.loc[[CEREAL, COTTON], 'Value_purchased'].tolist() == [400, 30000]
    assert farm.loc[COTTON, 'Unit_received_as_gift'] == 'Sac'
    assert not farm.loc['Other inorganic', 'Purchased']


def test_no_complexe_plot_can_admit_a_no_but_a_gift_can(monkeypatch):
    farm = _build(monkeypatch, '2017-18', [
        (CEREAL, 'Oui', 'Non', None, None, None, 'Non', None, None),
        (COTTON, 'Oui', 'Non', None, None, None, 'Oui', None, 'Sac'),
        ('Urée', 'Oui', 'Oui', 1, 'Sac', 10000, 'Non', None, None),
    ])
    assert set(farm.index) == {COTTON, 'Urea'}
    assert not farm.loc[COTTON, 'Purchased'] and farm.loc[COTTON, 'Received_as_gift']
    assert farm.loc[COTTON, 'Unit_received_as_gift'] == 'Sac'


@pytest.mark.parametrize('name', ['Co', 'Complexe', 'Complexe céréal', 'Complexe coto',
                                   'Complexe cereale', 'Complexe coton ', 'Complexe coton supplémentaire'])
def test_only_complete_released_titles_identify_a_product(name):
    assert mapping._s7b_type(PREFIX + name) == 'other_inorganic'


def test_complexes_vote_at_their_own_prices_but_cannot_supply_a_plot_unit():
    rows = []
    for title, kg, sack in [(CEREAL, 200, 10000), (COTTON, 600, 30000), ('PNT', 350, 17500)]:
        # One farm buys all three products. Three distinct cheap pairs
        # qualify the cluster. Pooling the products would yield just one.
        for cluster, farm, unit, price in [(1, 1, 'Sac', kg), (2, 1, 'Kilogramme', kg),
                                            (2, 2, 'Sac', sack), (2, 3, 'Sac', sack)]:
            rows.append((cluster, farm, PREFIX + title, 1, unit, price))
    raw = pd.DataFrame(rows, columns=['grappe', 'exploitation', 's7bq01', 's7bq09a', 's7bq09b', 's7bq09c'])
    lines = mapping._mineral_purchases(raw)
    found = mapping.derive_sac_purchases(lines)
    inferred = found[found.infer].droplevel(['grappe', 'exploitation'])
    assert inferred.kg_median.to_dict() == {'complexe_cereale': 200, 'complexe_coton': 600, 'other_inorganic': 350}
    assert (inferred.sack_median == 50 * inferred.kg_median).all()
    assert inferred.slot_agrees.to_dict() == {'complexe_cereale': False, 'complexe_coton': False, 'other_inorganic': True}
    assert set(mapping._Q7D26) == {'urea', 'dap', 'npk', 'other_inorganic'}
    plots = pd.DataFrame(dict(grappe=[1, 1, 2], exploitation=1, input=['npk', 'other_inorganic', 'npk'],
                              q=25., unit=['sac', 'sac', 'kg'], area=1.))
    uses = mapping.derive_sac_uses(plots, found)
    assert uses.set_index('input').as_kg.to_dict() == {'npk': False, 'other_inorganic': True}


@pytest.mark.requires_s3
def test_reported_use_and_purchase_among_positive_npk_plots():
    """Count households from both native rosters independently of the type maps."""
    root = countries_root() / 'Mali'

    def read(wave, file):
        return local_tools.get_dataframe(root / wave / 'Data' / file, missing_codes=False)

    early = read('2014-15', 'EACIS2D_p2.dta')
    truncated = early[early.s2dq01.eq(PREFIX + 'Co')]
    assert len(truncated) == 4680
    assert truncated.groupby(['grappe', 'menage'], observed=True).size().eq(2).all()

    farm = read('2017-18', 'eaci17_s07bp2.dta')
    plots = read('2017-18', 'eaci17_s07dp2.dta')
    key = ['grappe', 'exploitation']
    positive = pd.to_numeric(plots.s7dq26c1).gt(0)
    households = pd.MultiIndex.from_frame(plots.loc[positive, key]).unique()
    assert len(households) == 675
    title = farm.s7bq01.astype('string')
    cereal, cotton = title.eq(PREFIX + CEREAL), title.eq(PREFIX + COTTON)
    assert (cereal.sum(), cotton.sum()) == (4964, 4810)
    for question, expected in [('s7bq02', (328, 314, 50, 83)), ('s7bq08', (238, 119, 31, 349))]:
        yes = farm[question].astype('string').str.strip().eq('Oui')
        flags = pd.DataFrame({'npk': yes & title.str.contains('NPK', regex=False),
                              'complexe': yes & (cereal | cotton)})
        grouped = flags.groupby([farm[c] for c in key], observed=True).any()
        here = grouped.reindex(households, fill_value=False)
        assert (here.npk.sum(), here.complexe.sum(), here.all(axis=1).sum(),
                (~here.any(axis=1)).sum()) == expected
