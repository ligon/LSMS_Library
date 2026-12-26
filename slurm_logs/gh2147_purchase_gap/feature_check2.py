"""Feature parity and numeraire reconciliation for the purchase-gap rung (issue 2147).

  feature_check2.py OUT.json TAG    (TAG = head | base)

Both tags: default Feature calls (BF, Mali, Niger; period='week' on Mali,
Niger) and a numeraire='FX' default call, as digests of frame and attrs.
Head only: the gap Feature calls and the numeraire='FX' gap calls through
Country and Feature, reconciled against the matching default call.
"""
import json, sys, time, warnings
sys.path.insert(0, '/global/scratch/users/ligon/tmp/laneA-p3')
from validate import canon, summary
import lsms_library as ll

GAP = 'purchase_gap_median'
EH = ['Burkina_Faso', 'Mali', 'Niger']
out_path, tag = sys.argv[1], sys.argv[2]
out = {'tag': tag, 'lsms_library': ll.__file__, 'parity': {}, 'recon': {}, 'errors': {}}


def fills(df):
    return [c for c in df.columns if str(c).startswith('Filled_')]


def recon(gap, base):
    rest = gap['Expenditure'] - gap[fills(gap)].fillna(0).sum(axis=1)
    ref = base['Expenditure'].reindex(gap.index).fillna(0)
    return {'max_abs': float((rest - ref).abs().max()),
            'rel_max': float(((rest - ref).abs() / ref.abs().clip(lower=1)).max()),
            'base_rows_missing': int(len(base.index.difference(gap.index))),
            'fills': fills(gap), 'fill_sums': {f: float(gap[f].sum()) for f in fills(gap)},
            'fill_na': {f: int(gap[f].isna().sum()) for f in fills(gap)},
            'currency': sorted(map(str, set(gap.index.get_level_values('currency'))))
            if 'currency' in gap.index.names else None}


def call(name, fn):
    t0 = time.time()
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            df = fn()
        print(f'{name}: {df.shape} {time.time() - t0:.1f}s', flush=True)
        return df
    except Exception as exc:
        out['errors'][name] = f'{type(exc).__name__}: {exc}'[:400]
        print(f'{name}: ERROR {out["errors"][name]}', flush=True)
        return None


F = ll.Feature('food_expenditures')
bases = {
    'feat': lambda: F(EH),
    'feat_week': lambda: F(['Mali', 'Niger'], period='week'),
    'feat_fx': lambda: F(EH, numeraire='FX'),
    'mali_fx': lambda: ll.Country('Mali').food_expenditures(numeraire='FX'),
}
frames = {}
for name, fn in bases.items():
    df = call(name, fn)
    frames[name] = df
    if df is not None:
        out['parity'][name] = {'summary': summary(df), 'attrs': canon(dict(df.attrs))}

if tag == 'head':
    gaps = {
        'feat': lambda: F(EH, valuation=GAP),
        'feat_week': lambda: F(['Mali', 'Niger'], valuation=GAP, period='week'),
        'feat_fx': lambda: F(EH, valuation=GAP, numeraire='FX'),
        'mali_fx': lambda: ll.Country('Mali').food_expenditures(valuation=GAP, numeraire='FX'),
    }
    for name, fn in gaps.items():
        df = call(name + '_gap', fn)
        if df is not None and frames.get(name) is not None:
            out['recon'][name] = recon(df, frames[name])
            der = df.attrs.get('derivations') or {}
            out['recon'][name]['entry'] = {c: (d or {}).get('::food_expenditures::purchase-gap-median')
                                           for c, d in der.items()}
            out['recon'][name]['carried_keys'] = {c: sorted(k for k in (d or {}) if not k.startswith('::'))
                                                  for c, d in der.items()}
    # FX fills against local-currency fills: the ratio must equal Expenditure's.
    mali = call('mali_gap_local', lambda: ll.Country('Mali').food_expenditures(valuation=GAP))
    fx = call('mali_gap_fx_again', lambda: ll.Country('Mali').food_expenditures(valuation=GAP, numeraire='FX'))
    if mali is not None and fx is not None:
        import numpy as np
        m = mali.droplevel('currency') if 'currency' in mali.index.names else mali
        x = fx.droplevel('currency') if 'currency' in fx.index.names else fx
        x = x.reindex(m.index)
        ratio = x['Expenditure'] / m['Expenditure']
        worst = 0.0
        for f in fills(m):
            sel = m[f] > 0
            d = (x.loc[sel, f] - m.loc[sel, f] * ratio[sel]).abs() / x.loc[sel, f].abs()
            worst = max(worst, float(np.nanmax(d.to_numpy(dtype=float))) if sel.any() else 0.0)
        out['recon']['mali_fx_factor'] = {'rows': int(len(m)), 'max_rel_fill_vs_expenditure_factor': worst}

json.dump(out, open(out_path, 'w'), indent=1, default=str)
print(json.dumps({k: out[k] for k in ('recon', 'errors')}, indent=1, default=str)[:4000])
