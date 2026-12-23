"""Do household and community prices in Ethiopia tie because prices are round, or because one copies the other?

    python ties.py $S/pm/visible_market.parquet $S/pm/household_lines.parquet

VISIBLE cells only.  A cell is (wave, cluster, food, unit), and separately (wave, Region, food, unit); each side
is its median price per kg or L.  The observed share of exact ties is set against re-pairings of the market side
(a) within (wave, food, unit) and (b), for clusters, within (wave, Region, food, unit).  A price is `round` when it
is a multiple of 5 birr.  If one source copied the other, non-round prices would tie well beyond (b) too.
"""
import sys

import numpy as np
import pandas as pd

m = pd.read_parquet(sys.argv[1]).query("country == 'Ethiopia'")
h = pd.read_parquet(sys.argv[2]).query("country == 'Ethiopia'")
h = h[h.qty.gt(0) & h.exp.gt(0)].assign(p=lambda x: x.exp.astype(float) / x.qty.astype(float))
m = m.assign(p=m.price_recorded.astype(float) / m.metric_quantity.astype(float))
rng = np.random.default_rng(1)
print('household clusters also in the visible market file, by wave:')
for t, g in m.groupby('t'):
    a, b = set(g.v.astype(str)), set(h[h.t.eq(t)].v.astype(str))
    print(f'  {t}: market {len(a)}, both {len(a & b)}')


def ties(x, y, codes, n=300):
    hit = np.isclose(x, y, rtol=1e-6)
    order = np.argsort(codes, kind='stable')
    c, xs, ys = codes[order], x[order], y[order]
    r = np.empty((n, len(x)), bool)
    for i in range(n):
        r[i] = np.isclose(xs, ys[np.lexsort((rng.random(len(c)), c))], rtol=1e-6)
    back = np.empty_like(order)
    back[order] = np.arange(len(order))
    return hit, r[:, back]


for name, k in (('cluster', ['t', 'v', 'Region', 'food', 'unit']), ('region', ['t', 'Region', 'food', 'unit'])):
    f = {c: 'string' for c in k}
    d = pd.concat([m.astype(f).groupby(k).p.median().rename('mkt'), h.astype(f).groupby(k).p.median().rename('hh')], axis=1).dropna().reset_index()
    x, y = d.hh.to_numpy(float), d.mkt.to_numpy(float)
    rnd = np.isclose(y % 5, 0) | np.isclose(y % 5, 5)
    whole = np.isclose(y, np.round(y)) & ~rnd
    gap = np.abs(np.log(x / y))
    for how, g in (('wave-food', ['t', 'food', 'unit']), ('wave-food-Region', ['t', 'Region', 'food', 'unit'])):
        if name == 'region' and 'Region' in g:
            continue
        hit, r = ties(x, y, d.groupby(g).ngroup().to_numpy())
        q = np.percentile(r.mean(1), [2.5, 97.5])
        print(f'\n{name} cells {len(d)}: ties {hit.mean():.3f}; re-paired within {how} {r.mean():.3f} [{q[0]:.3f}, {q[1]:.3f}], ratio {hit.mean() / r.mean():.2f}')
        for lab, i in (('multiple of 5 birr', rnd), ('other whole birr', whole), ('not whole', ~rnd & ~whole)):
            print(f'  {lab:20s} share of cells {i.mean():.2f}, of ties {hit[i].sum() / hit.sum():.2f}; ties {hit[i].mean():.3f} against {r[:, i].mean():.3f}')
    print(f'  gap: exact {np.mean(gap < 1e-6):.3f}, within 5% but not exact {np.mean((gap >= 1e-6) & (gap < .05)):.3f}, within 25% {np.mean(gap < .25):.3f}, median {np.median(gap):.3f}')
    print('  by wave:', d.assign(h=np.isclose(x, y, rtol=1e-6)).groupby('t').h.agg(['size', 'mean']).round(3).T.to_dict())
