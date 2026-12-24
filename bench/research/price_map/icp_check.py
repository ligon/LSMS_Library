"""Food price levels from household purchases against the ICP's food PPPs. A check only: no ICP number enters the build.

Fixed before looking: waves centred between mid-2016 and the end of 2022; the ICP PPP moved to the wave's date by log-linear
interpolation between 2017 and 2021 (same slope beyond); one common scale removed (the median gap, one value per country,
waves averaged). Main series: food (1101100). Usage: python icp_check.py --root $S
"""
import argparse
from pathlib import Path
import numpy as np
import pandas as pd

ISO = {'Benin': 'BEN', 'Burkina_Faso': 'BFA', 'Cambodia': 'KHM', 'CotedIvoire': 'CIV', 'Ethiopia': 'ETH', 'GhanaLSS': 'GHA', 'GhanaSPS': 'GHA',
       'Guinea-Bissau': 'GNB', 'Malawi': 'MWI', 'Mali': 'MLI', 'Niger': 'NER', 'Nigeria': 'NGA', 'Senegal': 'SEN', 'Tanzania': 'TZA',
       'Togo': 'TGO', 'Uganda': 'UGA'}
CFA = ['Benin', 'Burkina_Faso', 'CotedIvoire', 'Guinea-Bissau', 'Mali', 'Niger', 'Senegal', 'Togo']
SERIES = {'food': '1101100', 'food and drinks': '1101000', 'bread and cereals': '1101110', 'all consumption': '9260000'}

a = argparse.ArgumentParser()
a.add_argument('--root', type=Path, required=True)
a.add_argument('--index', default='levels_country', help='levels_country (the first index) or levels_between (common basket)')
a = a.parse_args()
root = a.root
d = pd.read_parquet(root / 'pm' / f'{a.index}.parquet')
if 'se_log' not in d:
    d['se_log'] = np.log(d.hi90_sampling / d.lo90_sampling) / 3.29
d = d[d.year_mid.between(2016.5, 2022.99) & d.country.isin(ISO)].copy()
icp = pd.read_csv(root / 'sealed' / 'icp' / 'icp2021_food_ppp.csv', dtype={'series': str})
icp = np.log(icp.pivot_table(index=['series', 'iso3'], columns='year', values='ppp'))
d['log'] = np.log(d.level)
out = {}
for name, s in SERIES.items():
    p = icp.loc[s].reindex(d.country.map(ISO))
    d[name] = (p[2017] + (p[2021] - p[2017]) * (d.year_mid.to_numpy() - 2017) / 4).to_numpy()
    d['gap ' + name] = d.log - d[name]
g = d.groupby('country')[[c for c in d if c.startswith('gap')]].mean()
g -= g.median()
g['se'] = d.groupby('country').se_log.mean()
g['cover'] = d.groupby('country').spend_cover.mean()
rng = np.random.default_rng(1)


def line(x):
    x = x.dropna().to_numpy()
    x = x - np.median(x)
    b = [np.median(np.abs(y - np.median(y))) for y in rng.choice(x, (2000, len(x)))]
    return f'n={len(x)} median |gap| {np.median(np.abs(x)):.3f} [{np.quantile(b, .025):.3f}, {np.quantile(b, .975):.3f}]  sd {x.std(ddof=1):.3f}  max {np.abs(x).max():.3f}'


for name in SERIES:
    print(f'{name:18}', line(g['gap ' + name]), '| CFA only', line(g.loc[CFA, 'gap ' + name]))
ok = g.cover.ge(.55)
print('food, at least 55% of spending covered:', line(g.loc[ok, 'gap food']))
g['inside'] = (g['gap food'].abs() <= 1.645 * g.se)
print(g.round(3).sort_values('gap food').to_string())
m = d.groupby('country')[['log', *SERIES]].mean()
x = m.loc[CFA] - m.loc[CFA].mean()
print('CFA countries, one currency: correlation of our level with the ICP', x.corr().loc['log'].round(2).to_dict())
print((x.assign(log=x.log)).round(3).to_string())
w = d[['country', 't', 'year_mid', 'gap food']].copy()
w['gap food'] -= d.groupby('country')['gap food'].mean().median()
print(w.round(3).to_string(index=False))
