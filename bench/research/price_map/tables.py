"""Write the public tables, `tables/region_food_prices.csv` and `tables/region_levels.csv`.

    tables.py --root $S                                             # reads $S/pm/top_foods.parquet and levels_region.parquet

Only averages over 30 or more households. EthiopiaRHS is left out: it is a village study, and a region there is a few villages.
The waves in `NO_LICENCE` are left out too: the library holds no licence for them.
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

HERE = Path(__file__).resolve().parent
KEY = ['country', 't', 'Region']
MIN_HOUSEHOLDS = 30
NO_LICENCE = [('GhanaSPS', '2013-14'), ('Niger', '2011-12')]


def currency(country, t, table=yaml.safe_load((HERE.parents[2] / 'lsms_library/data_info.yml').read_text())['Currency']):
    c = table[country]
    return c if isinstance(c, str) else c.get('overrides', {}).get(t, c['default'])


def doubtful(d):
    """Over 30% outside the middle half of what households there paid, or wrong beside other waves or regions."""
    def at(country, foods, waves=None):
        return d.country.eq(country) & d.food.isin(foods) & (d.t.isin(waves) if waves else True)
    return ((d.hh_p25 > d.price * 1.3) | (d.hh_p75 < d.price / 1.3)
            | at('Guinea-Bissau', ['Palm oil, red']) | (at('GhanaLSS', ['Beef']) & d.Region.str.contains('entral'))
            | at('Malawi', ['Onion'], ['2013-14']) | at('Malawi', ['Fish, dried', 'Fish, smoked'], ['2019-20', '2024-25'])
            | at('Senegal', ['Salt'], ['2021-22']) | at('Mali', ['Cooking oil, refined'], ['2014-15']))


def note(country, t, level):
    """The warning a row carries. `level`: the row is a price level, not one food's price."""
    n = []
    if country == 'Nigeria' and not level:
        n.append('range too narrow: caught 79% of market prices, not 90%')
    if country == 'GhanaLSS':
        n.append('rough: few purchases have a usable quantity')
    if country in ('Benin', 'Guinea-Bissau') and not level:
        n.append('no better in the test than the median household price')
    if country == 'Malawi':
        n.append('weighed units look too dear beside stated kilograms')
    if (country, t) == ('Niger', '2014-15'):
        n.append('grain prices look too high; do not compare with other waves')
    if country == 'Panama':
        n.append('one price for the whole country')
    if level and (country in ('Cambodia', 'GhanaSPS', 'Togo') or (country, t) == ('Burkina_Faso', '2014')):
        n.append('basket covers less than half of food purchases')
    return '; '.join(n)


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument('--root', type=Path, required=True)
    pm = a.parse_args().root / 'pm'
    keep = lambda d: d[(d.n_households >= MIN_HOUSEHOLDS) & d.country.ne('EthiopiaRHS')
                       & ~pd.MultiIndex.from_frame(d[['country', 't']]).isin(NO_LICENCE)]

    d = keep(pd.read_parquet(pm / 'top_foods.parquet'))
    d = d[~(d.country.eq('GhanaLSS') & d.food.eq('Milk, fresh'))]              # money entered as quantity, KILOGRAMS.md
    d = d.assign(currency=[currency(c, t) for c, t in zip(d.country, d.t)], doubtful=doubtful(d).astype(int))
    d = d[KEY + ['food', 'currency', 'unit', 'price', 'lo90', 'hi90', 'hh_p25', 'hh_p75', 'n_households', 'n_purchases', 'doubtful']]

    r = pd.read_parquet(pm / 'levels_region.parquet')
    r = keep(r[r.rel_national.notna()]).drop(columns=['lo90', 'hi90'])
    r = r.rename(columns={'rel_national': 'level', 'rel_lo90_foods': 'lo90', 'rel_hi90_foods': 'hi90', 'rel_raw': 'level_medians', 'level': '_'})
    r = r[KEY + ['level', 'lo90', 'hi90', 'level_medians', 'n_foods', 'n_households', 'spend_share']]

    (HERE / 'tables').mkdir(exist_ok=True)
    for name, x, by in (('region_food_prices', d, KEY + ['food']), ('region_levels', r, KEY)):
        assert not x.duplicated(by).any() and x.notna().all().all() and x.n_households.min() >= MIN_HOUSEHOLDS, name
        x = x.assign(note=[note(c, t, name == 'region_levels') for c, t in zip(x.country, x.t)])
        x.sort_values(by).to_csv(HERE / f'tables/{name}.csv', index=False,
                                 float_format=lambda v: np.format_float_positional(float(f'{v:.4g}'), trim='-'))
        print(name, len(x), 'rows,', x.country.nunique(), 'countries,', len(x[['country', 't']].drop_duplicates()), 'waves')


if __name__ == '__main__':
    main()
