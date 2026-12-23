"""Baseline B4: World Bank Real-Time Food Prices (microdata catalogue 4483, version 2026-12-14).

    python -I rtfp.py DIR OUT.parquet     # DIR holds {MLI,NER,MWI,ETH}_RTFP_mkt_2007_2026-12-14.zip

One row per (country, Region, District, food, unit, month): the median over markets of the modelled
"close estimate" (`c_*`), in local currency per kg or per litre.  Self-contained, so that a downloaded
file is only ever read under `python -I`.  Open data: Andree (2021), https://doi.org/10.48529/2ZH0-JF55.
Ethiopia's cereals are priced per 100 kg there, which is closer to a wholesale price.  The `_fao` series
are the same foods from another source on under 8% of months, and are not used.
"""
import sys

import pandas as pd

COUNTRY = {'MLI': 'Mali', 'NER': 'Niger', 'MWI': 'Malawi', 'ETH': 'Ethiopia'}
# (file name of the food, shared food, unit, units the price is for); from the catalogue's ticker list
FOOD = {
    'MLI': [('beans', 'Cowpeas, dry', 'kg', 1), ('groundnuts', 'Groundnuts, shelled', 'kg', 1), ('maize', 'Maize grain', 'kg', 1),
            ('millet', 'Pearl millet grain', 'kg', 1), ('rice', 'Rice, local', 'kg', 1), ('sorghum', 'Sorghum grain', 'kg', 1)],
    'NER': [('beans', 'Cowpeas, dry', 'kg', 1), ('maize', 'Maize grain', 'kg', 1), ('millet', 'Pearl millet grain', 'kg', 1),
            ('rice', 'Rice, imported ordinary', 'kg', 1), ('sorghum', 'Sorghum grain', 'kg', 1)],
    'MWI': [('beans', 'Common beans, dry', 'kg', 1), ('cassava', 'Cassava, fresh', 'kg', 1), ('groundnuts', 'Groundnuts, shelled', 'kg', 1),
            ('maize', 'Maize grain', 'kg', 1), ('rice', 'Rice, kind not stated', 'kg', 1)],
    'ETH': [('maize', 'Maize grain', 'kg', 100), ('milk', 'Milk, fresh', 'L', 1), ('pasta', 'Pasta', 'kg', 1),
            ('sorghum', 'Sorghum grain', 'kg', 100), ('wheat', 'Wheat grain', 'kg', 100)]}
REGION = {'Segou': 'Ségou', 'Tillaberi': 'Tillabéri', 'B. Gumuz': 'Benishangul Gumuz', 'SNNPR': 'SNNP', 'Harari': 'Harar',
          'Bichena': 'Amhara', 'Central Region': 'Central', 'Northern Region': 'North', 'Southern Region': 'Southern'}

out = []
for iso, c in COUNTRY.items():
    d = pd.read_csv(f'{sys.argv[1]}/{iso}_RTFP_mkt_2007_2026-12-14.zip', low_memory=False)
    d = d[d.adm1_name.ne('Market Average')]
    d['Region'] = d.adm1_name.replace(REGION)
    d['District'] = d.adm2_name.astype(str) if c == 'Malawi' else ''
    d['month'] = d.year.astype(int).astype(str) + '-' + d.month.astype(int).astype(str).str.zfill(2)
    said = dict(x.rsplit(' (', 1) for x in d.components.iloc[0].replace(', Index Weight', '; w').split('), '))
    for col, food, unit, per in FOOD[iso]:
        assert said[col].split(';')[0].upper() == f'{per} {unit}'.upper(), (iso, col, said[col])
        g = d.groupby(['Region', 'District', 'month'])[f'c_{col}'].median().dropna() / per
        g = g.rename('price').reset_index()
        if (iso, col) == ('ETH', 'wheat'):          # per kg and per 100 kg are mixed in the source before 2020
            g = g[g.month.ge('2020-01')]
        out.append(g.assign(country=c, food=food, unit=unit))
out = pd.concat(out, ignore_index=True)
out.to_parquet(sys.argv[2], index=False)
print(out.groupby(['country', 'food']).agg(places=('Region', lambda x: len(set(zip(x, out.District[x.index])))), months=('month', 'nunique')).to_string())
