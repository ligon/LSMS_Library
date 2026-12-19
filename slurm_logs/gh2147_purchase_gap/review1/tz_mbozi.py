"""Why Tanzania's one multi-Region District label (2020-21 Mbozi) moves no fill.
Counts only: the gaps in clusters labelled Mbozi, and where each arm serves them."""
import os, sys, warnings
warnings.filterwarnings('ignore')
import numpy as np, pandas as pd
import lsms_library as ll
from lsms_library import transformations as T
C = ll.Country('Tanzania')
fa = C.food_acquired()
geo = C._valuation_geo(None, rungs='purchase_gap_median')
print('geo', None if geo is None else list(geo.columns))
g = geo.reset_index()
m = g[g['District'].astype('string') == 'Mbozi']
print('Mbozi clusters by (t, Region):', m.groupby(['t', 'Region'], dropna=False).size().to_dict())
def run(qual):
    old = T.PURCHASE_GAP_QUALIFIED_GEO
    T.PURCHASE_GAP_QUALIFIED_GEO = qual
    try:
        out = T.food_acquired_valued(fa, 'purchase_gap_median', geo=geo)
    finally:
        T.PURCHASE_GAP_QUALIFIED_GEO = old
    return out
for name, qual in (('qualified', {'District': 'Region'}), ('bare', {})):
    out = run(qual).reset_index()
    if 'v' not in out:
        sv = C.sample().reset_index()[['i', 't', 'v']]
        out = out.merge(sv, on=['i', 't'], how='left')
    out = out.merge(g[['t', 'v', 'District', 'Region']], on=['t', 'v'], how='left')
    gaps = out[out.get('ValuationSource').astype('string') == 'purchase_gap_median'] if 'ValuationSource' in out else out.iloc[:0]
    mb = gaps[gaps['District'].astype('string') == 'Mbozi']
    print(name, 'fills', len(gaps), 'in Mbozi clusters', len(mb), 'by level', mb['valuation_level'].value_counts().to_dict(),
          'by t', mb['t'].value_counts().to_dict())
