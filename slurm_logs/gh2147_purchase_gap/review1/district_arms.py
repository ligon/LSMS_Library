"""Issue 2147, PR 2154 review finding 1: the Region-qualified District step
against the bare label, on one served frame per country, in one process.

  district_arms.py OUT.json COUNTRY...

Arm Q: as built (PURCHASE_GAP_QUALIFIED_GEO = {'District': 'Region'}).
Arm B: PURCHASE_GAP_QUALIFIED_GEO = {} (the 2dd043490 key).
Every fill that differs between arms is classified by its own cluster:
'label_multi_region' (its (t, District) label occurs in more than one Region),
'own_null_region' (its cluster has a District and no Region), else
'cell_has_null_region' (a cluster sharing its (t, District) label has no
Region), else 'other' (expected 0).  Counts and amounts only; no rows.
"""
import json, os, sys, warnings
import numpy as np, pandas as pd
import lsms_library as ll, lsms_library
import lsms_library.transformations as T
top = os.environ['PYTHONPATH'].split(':')[0]
assert os.path.realpath(lsms_library.__file__).startswith(os.path.realpath(top) + os.sep)
GAP = 'purchase_gap_median'
out = {}
for country in sys.argv[2:]:
    r = {}
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            c = ll.Country(country)
            fa = c.food_acquired()
            geo = c._valuation_geo(rungs=GAP)
    except Exception as exc:
        out[country] = {'error': f'{type(exc).__name__}: {exc}'[:300]}; continue
    r['geo_columns'] = [] if geo is None else list(map(str, geo.columns))
    arms = {}
    for arm, q in (('Q', {'District': 'Region'}), ('B', {})):
        saved = T.PURCHASE_GAP_QUALIFIED_GEO
        T.PURCHASE_GAP_QUALIFIED_GEO = q
        try:
            with warnings.catch_warnings():
                warnings.simplefilter('ignore')
                arms[arm] = T.food_acquired_valued(fa, GAP, geo=geo)
        finally:
            T.PURCHASE_GAP_QUALIFIED_GEO = saved
    Q, B = arms['Q'], arms['B']
    for arm, f in arms.items():
        pg = f.attrs['valuation_purchase_gaps']; vs = f.attrs['valuation_sources']
        t = f.index.get_level_values('t').astype(str)
        filled = (f['ValuationSource'] == GAP).to_numpy()
        r[arm] = {'gaps': vs['purchase_gaps'], 'filled': vs[GAP], 'levels': pg['levels'],
                  'amount': float(pg['filled_amount']),
                  'by_wave': {w: {'filled': int((filled & (t == w)).sum()),
                                  'amount': float(f['Expenditure'].to_numpy()[filled & (t == w)].sum()),
                                  'levels': f['valuation_level'][filled & (t == w)].value_counts().to_dict()}
                              for w in sorted(set(t))}}
    ql, bl = Q['valuation_level'].astype('object'), B['valuation_level'].astype('object')
    qp, bp = Q['valuation_price'].to_numpy(dtype=float), B['valuation_price'].to_numpy(dtype=float)
    differ = ((ql.fillna('-').to_numpy() != bl.fillna('-').to_numpy())
              | ~(np.isclose(qp, bp, rtol=0, atol=0) | (np.isnan(qp) & np.isnan(bp))))
    r['rows_differ'] = int(differ.sum())
    cause = np.full(len(Q), '', dtype=object)
    if differ.any() and geo is not None and {'District', 'Region'} <= set(geo.columns):
        g = geo.reset_index()[['t', 'v', 'District', 'Region']]
        g['t'] = g['t'].astype(str); g['v'] = g['v'].astype(str)
        withd = g.dropna(subset=['District'])
        nreg = withd.dropna(subset=['Region']).groupby(['t', 'District'])['Region'].nunique()
        nullreg = withd[withd['Region'].isna()].groupby(['t', 'District']).size()
        key = pd.DataFrame({'t': Q.index.get_level_values('t').astype(str),
                            'v': Q.index.get_level_values('v').astype(str)})
        m = key.merge(g, on=['t', 'v'], how='left')
        lab = list(zip(m['t'], m['District']))
        multi = np.array([nreg.get(k, 0) > 1 for k in lab])
        own_null = (m['District'].notna() & m['Region'].isna()).to_numpy()
        cell_null = np.array([nullreg.get(k, 0) > 0 for k in lab])
        cause[:] = np.where(multi, 'label_multi_region', np.where(own_null, 'own_null_region',
                            np.where(cell_null, 'cell_has_null_region', 'other')))
    elif differ.any():
        cause[:] = 'other'
    qa, ba = Q['Expenditure'].to_numpy(dtype=float), B['Expenditure'].to_numpy(dtype=float)
    qf, bf = (Q['ValuationSource'] == GAP).to_numpy(), (B['ValuationSource'] == GAP).to_numpy()
    r['by_cause'] = {}
    for k in sorted(set(cause[differ])):
        sel = differ & (cause == k)
        r['by_cause'][k] = {'rows': int(sel.sum()), 'filled_Q': int((sel & qf).sum()),
                            'filled_B': int((sel & bf).sum()),
                            'amount_Q': float(np.nansum(qa[sel & qf])), 'amount_B': float(np.nansum(ba[sel & bf])),
                            'level_moves': pd.Series([f'{b}->{q}' for b, q in zip(bl[sel].fillna('none'), ql[sel].fillna('none'))]).value_counts().to_dict()}
    if geo is not None and {'District', 'Region'} <= set(geo.columns):
        g = geo.reset_index(); g['t'] = g['t'].astype(str)
        d = g.dropna(subset=['District', 'Region']).groupby(['t', 'District'])['Region'].nunique()
        r['labels'] = int(len(d)); r['labels_multi_region'] = int((d > 1).sum())
        r['clusters_district_no_region'] = int((g['District'].notna() & g['Region'].isna()).sum())
    out[country] = r
    print(country, r.get('rows_differ'), {k: v['rows'] for k, v in r['by_cause'].items()}, flush=True)
json.dump(out, open(sys.argv[1], 'w'), indent=1, default=str)
