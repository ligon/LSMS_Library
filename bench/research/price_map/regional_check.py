"""REGIONAL_CHECK.md: household-only regional price levels against the same made from market prices.  Run once.
Usage: python regional_check.py --root $S   (reads the sealed truth, which the scorer had already opened)"""
import argparse
from pathlib import Path
import numpy as np
import pandas as pd

a = argparse.ArgumentParser()
a.add_argument('--root', type=Path, required=True)
root = a.parse_args().root
K = ['country', 't', 'Region']
m = pd.concat([pd.read_parquet(root / 'sealed' / f) for f in ('truth.parquet', 'transfer_truth.parquet')])
m = m[~m.thin.astype(bool)]
for c in K + ['food', 'unit']:
    m[c] = m[c].astype(str)
m = m.groupby(K + ['food', 'unit']).log_price.mean().reset_index()          # Malawi: districts pooled to regions
h = pd.concat([pd.read_parquet(root / 'pm' / f, columns=['country', 'food', 'exp']) for f in ('household_lines.parquet', 'household_lines_rest.parquet')])
h = h[h.food.notna()]
s = h.groupby([h.country.astype(str), h.food.astype(str)]).exp.sum()
s = (s / s.groupby(level=0).transform('sum')).unstack(fill_value=0).mean()
m['w'] = m.food.map(s).fillna(0)
r = pd.read_parquet(root / 'pm' / 'levels_region.parquet')
for c in K:
    r[c] = r[c].astype(str)
print('market regions with no household region:', len(set(map(tuple, m[K].to_numpy())) - set(map(tuple, r[K].to_numpy()))))
out = []
for ct, g in m[m.w.gt(0)].groupby(['country', 't']):
    for _ in range(5):
        g = g[g.groupby(['food', 'unit']).Region.transform('nunique').ge(2)]
        g = g[g.groupby('Region').food.transform('size').ge(5)]
    q = r[r.country.eq(ct[0]) & r.t.eq(ct[1])].set_index('Region')
    g = g[g.Region.isin(q.index)]
    if g.Region.nunique() < 4:
        continue
    R, F = pd.get_dummies(g.Region).astype(float), pd.get_dummies(g.food + g.unit).astype(float).iloc[:, 1:]
    v = np.sqrt(g.w.to_numpy())
    b = np.linalg.lstsq(np.hstack([R, F]) * v[:, None], g.log_price.to_numpy() * v, rcond=None)[0][:R.shape[1]]
    d = pd.DataFrame({'market': b, 'ours': np.log(q.rel_national.reindex(R.columns)).to_numpy(), 'raw': np.log(q.rel_raw.reindex(R.columns)).to_numpy(),
                      'se': q.se_rel_foods.reindex(R.columns).to_numpy(), 's': q.spend_share.reindex(R.columns).to_numpy()}, index=R.columns).dropna()
    for c in ('market', 'ours', 'raw'):
        d[c] -= np.average(d[c], weights=d.s)
    out.append(d.assign(country=ct[0], t=ct[1]))
d = pd.concat(out).reset_index(names='Region')
d.to_parquet(root / 'sealed' / 'regional_check.parquet')
rng = np.random.default_rng(20261224)


def wmed(x, w):
    i = np.argsort(x)
    c = np.cumsum(w[i])
    return x[i][np.searchsorted(c, c[-1] / 2)]


def show(name, x):
    ct = (x.country + x.t).to_numpy()
    u, k = np.unique(ct, return_inverse=True)
    base = 1 / np.bincount(k)[k]
    e = {c: np.abs(x[c] - x.market).to_numpy() for c in ('ours', 'raw')} | {'none': x.market.abs().to_numpy()}
    p = {c: wmed(v, base) for c, v in e.items()}
    txt = f'{name:22} regions {len(x):4} waves {len(u):3} | error ours {p["ours"]:.3f} raw {p["raw"]:.3f} no difference {p["none"]:.3f}'
    if len(u) > 2:
        D = {'ours': [], 'raw': []}
        for _ in range(2000):
            w = base * np.bincount(rng.integers(0, len(u), len(u)), minlength=len(u))[k]
            for c in D:
                D[c].append(wmed(e[c], w) - wmed(e['none'], w))
        txt += ' | minus none: ' + ', '.join(f'{c} [{np.quantile(v, .025):+.3f}, {np.quantile(v, .975):+.3f}]' for c, v in D.items())
    y = x[['market', 'ours', 'raw']] - x.groupby(ct)[['market', 'ours', 'raw']].transform('mean')
    sl = {c: (y[c] @ y.market) / (y[c] @ y[c]) for c in ('ours', 'raw')}
    print(txt, '| slope', {c: round(v, 2) for c, v in sl.items()}, 'corr', {c: round(np.corrcoef(y[c], y.market)[0, 1], 2) for c in sl},
          '| sd market', round(y.market.std(), 3), 'ours', round(y.ours.std(), 3), 'raw', round(y.raw.std(), 3))


show('ALL', d)
show('without Ethiopia', d[d.country.ne('Ethiopia')])
for c, x in d.groupby('country'):
    show(c, x)
