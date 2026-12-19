"""Feature() with the purchase-gap rung on the EHCVM countries (issue 2147)."""
import json, sys, warnings
import numpy as np, pandas as pd
import lsms_library as ll

GAP = 'purchase_gap_median'
out = {}
with warnings.catch_warnings(record=True) as caught:
    warnings.simplefilter('always')
    fe = ll.Feature('food_expenditures')(['Burkina_Faso', 'Mali', 'Niger'], valuation=GAP)
    base = ll.Feature('food_expenditures')(['Burkina_Faso', 'Mali', 'Niger'])
fills = [c for c in fe.columns if str(c).startswith('Filled_')]
out['columns'] = list(map(str, fe.columns))
out['base_columns'] = list(map(str, base.columns))
out['index'] = list(fe.index.names)
rest = fe['Expenditure'] - fe[fills].fillna(0).sum(axis=1)
ref = base['Expenditure'].reindex(fe.index).fillna(0)
out['recon_max_abs'] = float((rest - ref).abs().max())
out['base_rows_missing'] = int(len(base.index.difference(fe.index)))
out['fills_by_country'] = {c: {f: float(fe.xs(c, level='country')[f].sum()) for f in fills}
                           for c in fe.index.get_level_values('country').unique()}
out['fills_nan_by_country'] = {c: {f: int(fe.xs(c, level='country')[f].isna().sum()) for f in fills}
                               for c in fe.index.get_level_values('country').unique()}
cov = fe.attrs.get('food_purchase_coverage', {})
out['after_valuation'] = {c: {w: (r.get('roles', {}).get('purchased', {}).get('after_valuation') or {}).get('households_completed')
                              for w, r in waves.items()} for c, waves in cov.items()}
der = fe.attrs.get('derivations', {})
out['derivations'] = {c: d.get('::food_expenditures::purchase-gap-median') for c, d in der.items()}
out['base_derivations'] = {c: d.get('::food_expenditures::purchase-gap-median', 'absent')
                           for c, d in base.attrs.get('derivations', {}).items()}
out['attrs_keys'] = sorted(fe.attrs)
out['warnings'] = sorted({f'{w.category.__name__}: {str(w.message)[:160]}' for w in caught})[:30]
week = ll.Feature('food_expenditures')(['Mali', 'Niger'], valuation=GAP, period='week')
wbase = ll.Feature('food_expenditures')(['Mali', 'Niger'], period='week')
r = week['Expenditure'] - week[[c for c in week.columns if str(c).startswith('Filled_')]].fillna(0).sum(axis=1)
out['week_recon_max_abs'] = float((r - wbase['Expenditure'].reindex(week.index).fillna(0)).abs().max())
out['week_unavailable'] = week.attrs.get('period_unavailable')
json.dump(out, open(sys.argv[1], 'w'), indent=1, default=str)
print(json.dumps(out, indent=1, default=str)[:3000])
