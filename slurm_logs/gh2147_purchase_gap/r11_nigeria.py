"""Nigeria: which fills the (t,i,j,u)-keyed Site Q overlap counted that R11's row mask does not."""
import json, sys, warnings
import numpy as np, pandas as pd
import lsms_library as ll
import lsms_library.quantity_audit as QA
from lsms_library import transformations as T
country = sys.argv[1] if len(sys.argv) > 1 else 'Nigeria'
with warnings.catch_warnings():
    warnings.simplefilter('ignore')
    c = ll.Country(country)
    fa = c.food_acquired()
    geo = c._valuation_geo()
reps = [r for r in QA.quantity_reports(country=country, table='food_acquired')
        if r.get('column') == 'Quantity' and r.get('direction') == 'high']
flagged = {}
for r in reps:
    for o in r['offenders']:
        flagged[(str(r.get('wave')), str(o.get('i')), str(o.get('j')), str(o.get('u')))] = o
ruled = T.food_acquired_valued(fa, 'purchase_gap_median', geo=geo)
real = QA.implausible_quantities
QA.implausible_quantities = lambda df, *a, **k: np.zeros(len(df), dtype=bool)
unruled = T.food_acquired_valued(fa, 'purchase_gap_median', geo=geo)
QA.implausible_quantities = real
mask = real(fa, 'Quantity', table='food_acquired')
idx = fa.index.to_frame(index=False)
key = list(zip(idx['t'].astype(str), idx['i'].astype(str), idx['j'].astype(str), idx['u'].astype(str)))
bykey = np.array([k in flagged for k in key])
filled0 = (unruled['ValuationSource'] == 'purchase_gap_median').to_numpy()
print('read-time offenders', len(flagged), 'row-mask offenders', int(mask.sum()),
      'key-matched rows', int(bykey.sum()))
for pos in np.flatnonzero(filled0 & (bykey ^ mask)):
    k = key[pos]
    same = np.flatnonzero(np.array([kk == k for kk in key]))
    _hh = lambda d: None if d is None else {k: ('<hh>' if k == 'i' else x) for k, x in dict(d).items()}  # no household ids
    print('fill', _hh(idx.iloc[pos]), 'Q', float(fa['Quantity'].iloc[pos]), 'mask', bool(mask[pos]),
          'bykey', bool(bykey[pos]), 'amount', float(unruled['Expenditure'].iloc[pos]),
          'offender', _hh(flagged.get(k)))
    for p in same:
        print('   same key:', idx.iloc[p]['s'], float(fa['Quantity'].iloc[p]), bool(mask[p]))
