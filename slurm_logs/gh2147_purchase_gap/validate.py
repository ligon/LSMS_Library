#!/usr/bin/env python
"""Phase 3 validation for issue 2147 (V2/V4/V5), run on the compute node.

  validate.py --tag head|base --out DIR --workers N [COUNTRY ...]

Each country runs in its own spawned process.  Common calls (default and the
existing rungs) are recorded as digests of frame and attrs for the base/head
comparison (V5); the head run adds the purchase-gap calls and their
statistics (V2 on the EHCVM rounds, V4 on the rest).
"""
import argparse, hashlib, json, os, sys, time, traceback, warnings
import multiprocessing as mp
from pathlib import Path

GAP = 'purchase_gap_median'
COMMON = [
    ('fe', 'food_expenditures', {}),
    ('fe_total', 'food_expenditures', {'basis': 'total'}),
    ('fe_med', 'food_expenditures', {'basis': 'total', 'valuation': 'median_price'}),
    ('fe_own_med', 'food_expenditures', {'basis': 'total', 'valuation': ('own_price', 'median_price')}),
    ('fe_week', 'food_expenditures', {'period': 'week'}),
    ('fe_agg', 'food_expenditures', {'labels': 'Aggregate'}),
    ('fp', 'food_prices', {}),
    ('fq', 'food_quantities', {}),
]
HEAD = [
    ('fe_gap', 'food_expenditures', {'valuation': GAP}),
    ('fe_gap_total', 'food_expenditures', {'basis': 'total', 'valuation': ('own_price', 'median_price', GAP)}),
    ('fe_gap_week', 'food_expenditures', {'valuation': GAP, 'period': 'week'}),
    ('fe_gap_agg', 'food_expenditures', {'valuation': GAP, 'labels': 'Aggregate'}),
]
COMPUTED = 'Niger::food_acquired::computed-last-purchase-quantity'
LOCAL_MEDIAN = 'Niger::food_acquired::flagged-purchase-local-median'
BF_KEY = 'Burkina_Faso::food_acquired::7day-purchase-at-last-purchase-unit-value'


def digest(df):
    import pandas as pd
    h = hashlib.sha256()
    h.update(repr(list(map(str, df.columns))).encode())
    h.update(repr(list(df.index.names)).encode())
    h.update(repr([str(d) for d in df.dtypes]).encode())
    h.update(repr([str(df.index.get_level_values(k).dtype) for k in range(df.index.nlevels)]).encode())
    h.update(pd.util.hash_pandas_object(df, index=True).to_numpy().tobytes())
    return h.hexdigest()


def canon(o):
    import numpy as np, pandas as pd
    if isinstance(o, dict):
        return {str(k): canon(v) for k, v in sorted(o.items(), key=lambda kv: str(kv[0]))}
    if isinstance(o, (list, tuple)):
        return [canon(v) for v in o]
    if isinstance(o, (set, frozenset)):
        return sorted(repr(canon(v)) for v in o)
    if isinstance(o, (pd.DataFrame, pd.Series)):
        return 'DF:' + digest(o.to_frame() if isinstance(o, pd.Series) else o)
    if isinstance(o, np.generic):
        o = o.item()
    if isinstance(o, float) and o != o:
        return 'NaN'
    if isinstance(o, (str, int, float, bool, type(None))):
        return o
    return repr(o)


def summary(df):
    import numpy as np
    num = df.select_dtypes(include=[np.number])
    return {'shape': list(df.shape), 'columns': list(map(str, df.columns)),
            'sums': {str(c): float(np.nansum(num[c].to_numpy(dtype=float))) for c in num.columns},
            'digest': digest(df)}


def run_call(c, method, kw):
    t0 = time.time()
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            df = getattr(c, method)(**kw)
        return df, {'seconds': round(time.time() - t0, 1), **summary(df),
                    'attrs': canon(dict(df.attrs))}
    except Exception as exc:
        return None, {'seconds': round(time.time() - t0, 1),
                      'error': f'{type(exc).__name__}: {exc}'[:2000]}


def reconcile(gapdf, basedf):
    """gap Expenditure - sum(Filled_*) against the same call without the rung."""
    import numpy as np, pandas as pd
    fills = [c for c in gapdf.columns if str(c).startswith('Filled_')]
    rest = gapdf['Expenditure'] - gapdf[fills].sum(axis=1)
    ref = basedf['Expenditure'].reindex(gapdf.index).fillna(0.0)
    diff = (rest - ref).abs()
    scale = np.maximum(ref.abs(), 1.0)
    return {'rows': int(len(gapdf)), 'base_rows': int(len(basedf)),
            'base_rows_missing': int(len(basedf.index.difference(gapdf.index))),
            'new_rows': int(len(gapdf.index.difference(basedf.index))),
            'max_abs': float(diff.max()) if len(diff) else 0.0,
            'max_rel': float((diff / scale).max()) if len(diff) else 0.0,
            'fills': {f: float(gapdf[f].sum()) for f in fills},
            'negative_rest': int((rest < -1e-6 * np.maximum(gapdf['Expenditure'].abs(), 1)).sum())}


def ehcvm_extras(c, country, fa, out):
    import numpy as np, pandas as pd
    import lsms_library._food_expenditure_coverage as FC
    fills = FC.purchase_gap_inputs()
    fills = fills[fills['country'] == country]
    keys = (fa['Derivation'].astype('string').fillna('') if 'Derivation' in fa.columns
            else pd.Series('', index=fa.index, dtype='string'))
    s = fa.index.get_level_values('s')
    q = pd.to_numeric(fa['Quantity'], errors='coerce').astype(float).to_numpy()
    e = pd.to_numeric(fa['Expenditure'], errors='coerce').astype(float).to_numpy()
    gap = (np.asarray(s == 'purchased', dtype=bool) & np.isfinite(q) & (q > 0)
           & (np.isnan(e) | (e == 0)))
    t = fa.index.get_level_values('t').astype(str)
    fk = fills['Derivation'].astype('string').fillna('')
    res = {}
    for w in sorted(set(t)):
        inw = np.asarray(t == w, dtype=bool)
        fw = (fills['t'].astype(str) == w).to_numpy()
        r = {'gaps': int((gap & inw).sum()), 'filled': int(fw.sum()),
             'filled_by_level': fills[fw]['valuation_level'].value_counts().to_dict(),
             'filled_amount': float(fills[fw]['Expenditure'].sum())}
        if country == 'Niger':
            comp = keys.str.contains(COMPUTED, regex=False).fillna(False).to_numpy(dtype=bool)
            loc = keys.str.contains(LOCAL_MEDIAN, regex=False).fillna(False).to_numpy(dtype=bool)
            fcomp = fk.str.contains(COMPUTED, regex=False).fillna(False).to_numpy(dtype=bool)
            floc = fk.str.contains(LOCAL_MEDIAN, regex=False).fillna(False).to_numpy(dtype=bool)
            r['never_revalued'] = {
                'gaps': int((gap & inw & comp & ~loc).sum()),
                'filled': int((fw & fcomp & ~floc).sum()),
                'by_level': fills[fw & fcomp & ~floc]['valuation_level'].value_counts().to_dict(),
                'amount': float(fills[fw & fcomp & ~floc]['Expenditure'].sum())}
            r['failed_local_median'] = {
                'gaps': int((gap & inw & loc).sum()), 'loc_without_computed': int((inw & loc & ~comp).sum()),
                'filled': int((fw & floc).sum()),
                'by_level': fills[fw & floc]['valuation_level'].value_counts().to_dict(),
                'amount': float(fills[fw & floc]['Expenditure'].sum())}
        res[w] = r
    out['ehcvm'] = res
    if country == 'Burkina_Faso':
        try:
            raw = c.derivation_inputs(BF_KEY, wave='2021-22').reset_index()
            hit = raw[pd.to_numeric(raw['s07bq08'], errors='coerce').eq(9999)]
            rows = []
            for _, h in hit.iterrows():
                m = fills[(fills['t'].astype(str) == str(h['t'])) & (fills['i'].astype(str) == str(h['i']))
                          & (fills['j'].astype(str) == str(h['j']))]
                sel = fa.xs((str(h["t"]), str(h["i"]), str(h["j"])), level=("t", "i", "j"), drop_level=False)
                sel = sel[sel.index.get_level_values('s') == 'purchased']
                rows.append({'t': str(h['t']), 'i': str(h['i']), 'j': str(h['j']),
                             'served_expenditure': [None if pd.isna(x) else float(x) for x in sel['Expenditure']],
                             'served_u': [str(x) for x in sel.index.get_level_values('u')],
                             'filled': len(m), 'level': m['valuation_level'].astype(str).tolist(),
                             'amount': m['Expenditure'].astype(float).tolist()})
            out['bf_2054'] = rows
        except Exception as exc:
            out['bf_2054'] = f'ERR {type(exc).__name__}: {exc}'[:1000]


def one(args):
    country, tag, outdir = args
    import pandas as pd
    import lsms_library, subprocess
    top = os.environ['PYTHONPATH'].split(':')[0]
    assert os.path.realpath(lsms_library.__file__).startswith(os.path.realpath(top) + os.sep)
    import lsms_library as ll
    import lsms_library.transformations as T
    out = {'country': country, 'tag': tag, 'calls': {}, 'lsms_library': lsms_library.__file__}
    t0 = time.time()
    try:
        c = ll.Country(country)
        fa, out['calls']['fa'] = run_call(c, 'food_acquired', {})
        out['calls']['fa'].pop('attrs', None)
        frames = {}
        for name, method, kw in COMMON + (HEAD if tag.startswith('head') else []):
            frames[name], out['calls'][name] = run_call(c, method, kw)
            if name.startswith('fe_gap') or name in ('fe', 'fe_own_med', 'fe_week', 'fe_agg'):
                pass
            else:
                frames.pop(name)
            if name == 'fe_gap' and frames[name] is not None and fa is not None and \
                    country in ('Burkina_Faso', 'Mali', 'Niger'):
                ehcvm_extras(c, country, fa, out)
        if tag.startswith('head'):
            pairs = (('fe_gap', 'fe'), ('fe_gap_total', 'fe_own_med'), ('fe_gap_week', 'fe_week'),
                     ('fe_gap_agg', 'fe_agg'))
            out['reconcile'] = {g: (reconcile(frames[g], frames[b])
                                    if frames.get(g) is not None and frames.get(b) is not None else None)
                                for g, b in pairs}
            g = frames.get('fe_gap')
            if g is not None:
                ladder = T._purchase_gap_ladder
                T._purchase_gap_ladder = lambda *a, **k: [s for s in ladder(*a, **k) if s[0] != 'national']
                try:
                    stopped, out['calls']['fe_gap_stopped'] = run_call(c, 'food_expenditures', {'valuation': GAP})
                finally:
                    T._purchase_gap_ladder = ladder
                if stopped is not None:
                    nat = g['Filled_national'] if 'Filled_national' in g.columns else 0.0
                    dropped = (g['Expenditure'] - nat)
                    dropped = dropped[dropped != 0]
                    st = stopped['Expenditure'].reindex(dropped.index)
                    out['stopped'] = {
                        'total_dropped': float(dropped.sum()), 'total_stopped': float(stopped['Expenditure'].sum()),
                        'rows_dropped_nonzero': int(len(dropped)), 'rows_stopped': int(len(stopped)),
                        'max_abs_row_diff': float((dropped - st).abs().max()) if len(dropped) else 0.0,
                        'stopped_rows_not_in_dropped': int(len(stopped.index.difference(dropped.index)))}
    except Exception as exc:
        out['error'] = traceback.format_exc()[-4000:]
    out['seconds'] = round(time.time() - t0, 1)
    Path(outdir, f'{country}.json').write_text(json.dumps(out, indent=1, default=str))
    return country, out['seconds'], 'error' in out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--tag', required=True)
    ap.add_argument('--out', required=True)
    ap.add_argument('--workers', type=int, default=4)
    ap.add_argument('countries', nargs='*')
    a = ap.parse_args()
    countries = a.countries or ['GhanaLSS', 'Nigeria', 'Uganda', 'Malawi', 'Tanzania', 'Ethiopia', 'Niger',
                                'Mali', 'Burkina_Faso', 'GhanaSPS', 'Senegal', 'CotedIvoire', 'Benin',
                                'Togo', 'Guinea-Bissau', 'EthiopiaRHS', 'Cambodia', 'Guatemala', 'Panama',
                                'Peru', 'Serbia']
    outdir = Path(a.out, a.tag)
    outdir.mkdir(parents=True, exist_ok=True)
    ctx = mp.get_context('spawn')
    with ctx.Pool(a.workers, maxtasksperchild=1) as pool:
        for country, secs, err in pool.imap_unordered(one, [(c, a.tag, str(outdir)) for c in countries]):
            print(f'{time.strftime("%H:%M:%S")} {country}: {secs} s{" ERROR" if err else ""}', flush=True)


if __name__ == '__main__':
    main()
