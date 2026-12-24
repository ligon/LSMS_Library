"""Cross-validation of model.py inside the visible market cells, and the calibration of its ranges.

    cd $S/pm && python folds.py            # tables of MODEL.md, and the SEEN / UNSEEN constants of model.py

Fold types (four draws each): places left out in every wave, foods left out in every country, both at once, a whole
wave, a whole country.  Score: median |log(predicted / market)|, cells of 3 readings or more, each country-wave equal.
"""
import numpy as np
import pandas as pd

import model as Q

CELL, DRAWS, K = Q.CELL, 4, 4


def wmedian(e, w):
    i = np.argsort(e, kind='stable')
    c = np.cumsum(w[i])
    return e[i][np.searchsorted(c, c[-1] / 2)]


def score(e, ct):
    code = pd.factorize(ct)[0]
    return wmedian(np.asarray(e, float), 1 / np.bincount(code)[code])


def folds(M):
    out = []
    for s in range(DRAWS):
        rng = np.random.default_rng(s)
        place = {}
        for c, g in M.groupby('country'):
            place |= {(c, p): i % K for i, p in enumerate(rng.permutation(sorted(g.place.unique())))}
        food = {f: i % K for i, f in enumerate(rng.permutation(sorted(M.food.unique())))}
        p = np.array([place[k] for k in zip(M.country, M.place)])
        f = M.food.map(food).to_numpy()
        for i in range(K):
            for j in range(K):
                train = (p != i) & (f != j)
                out += [('new place', train, (p == i) & (f != j)), ('new food', train, (p != i) & (f == j)),
                        ('both new', train, (p == i) & (f == j))]
    out += [('new wave', M.ct.ne(x).to_numpy(), M.ct.eq(x).to_numpy()) for x in M.ct.unique()]
    out += [('new country', M.country.ne(x).to_numpy(), M.country.eq(x).to_numpy()) for x in M.country.unique()]
    return out


def calibrate(d, seen):
    X, e = Q.evidence(d, seen), d.signed.to_numpy(float)
    ridge = np.diag([0] + [3.] * (X.shape[1] - 1))
    b = np.linalg.solve(X.T @ X + ridge, X.T @ np.log(np.abs(e) + .03))
    return b, np.quantile(e / np.exp(X @ b), [.05, .95])


def coverage(d, seen, by):
    """Share covered when the ranges are calibrated without the group `by`."""
    g, c = d.groupby(by).ngroup().to_numpy(), np.zeros(len(d))
    if g.max() > 14:
        g = np.random.default_rng(0).permutation(g.max() + 1)[g] % 8
    for k in np.unique(g):
        t = g == k
        b, q = calibrate(d[~t], seen)
        z = d.signed[t] / np.exp(Q.evidence(d[t], seen) @ b)
        w = Q.NEW_PLACE if seen else Q.NEW_WAVE if by == ['country'] else 1
        c[t] = z.between(w * q[0], w * q[1])
    return c


def main():
    h = pd.read_parquet('household_lines.parquet', columns=['country', 't', 'Region', 'District', 'food', 'log_uv', 'iu_source'])
    v, foods = pd.read_parquet('visible_market.parquet'), pd.read_csv('foods_frozen.csv')
    M = Q.market_cells(Q._clean(v, CELL + ['place'])).merge(
        Q._clean(v, CELL + ['place'])[CELL + ['place']].drop_duplicates(), on=CELL, validate='1:1')
    M['ct'] = M.country + ' ' + M.t
    e = Q.estimate(h, pd.DataFrame(columns=CELL + ['log_price']), M[CELL], foods)
    M = M.rename(columns={'sd': 'm_sd'}).join(e.drop(columns=CELL + ['n_market']))
    x = h[h.food.isin(foods.food)].copy()
    x['District'] = x.District.where(x.country.eq('Malawi'), '').fillna('')
    M = M.merge(x.groupby(Q.NAT).log_uv.median().rename('B2').reset_index().astype({k: object for k in Q.NAT}), 'left', on=Q.NAT)
    M = M.merge(x.groupby(CELL).log_uv.median().rename('B3').reset_index().astype({k: object for k in CELL}), 'left', on=CELL)
    reg = Q.NAT + ['Region']                     # the scorer's B3: district, then region, then nation
    M = M.merge(x.groupby(reg).log_uv.median().rename('reg').reset_index().astype({k: object for k in reg}), 'left', on=reg)
    M['B3'] = M.B3.fillna(M.reg).fillna(M.B2)
    R = []
    for kind, train, test in folds(M):
        r = M[test].copy()
        r['offset'], r['n_market'] = Q.market_correction(M[train].rename(columns={'m_sd': 'sd', 'sd': 'h_sd'}), None, r)
        R.append(r.assign(kind=kind, new_wave=kind in ('new wave', 'new country')))
    R = pd.concat(R, ignore_index=True)
    R = R[R.n.ge(3)].reset_index(drop=True)
    R['model'] = R.est + R.offset
    R['signed'] = R.y - R.model
    rows = []
    for kind, g in R.groupby('kind', sort=False):
        for c, k in [('all', g)] + list(g.groupby('country')):
            b = k[k.B2.notna()]
            rows.append({'fold': kind, 'country': c, 'cells': k[CELL].drop_duplicates().shape[0], 'model': score(k.signed.abs(), k.ct)} |
                        {'model, B2 exists': score(b.signed.abs(), b.ct)} | {z: score((b.y - b[z]).abs(), b.ct) for z in ('B2', 'B3')} |
                        {'no market step': score((k.y - k.est).abs(), k.ct), 'step 1 only': score((k.y - k.prior).abs(), k.ct)})
    print(pd.DataFrame(rows).round(3).to_string(index=False))

    rng = np.random.default_rng(0)
    for kind in ('new place', 'new food'):
        g = R[R.kind.eq(kind) & R.B2.notna()].groupby(CELL, as_index=False).agg({'y': 'first', 'ct': 'first', 'place': 'first', 'model': 'mean', 'B2': 'first', 'B3': 'first'})
        pl, cc = g.groupby(['country', 'place']).ngroup().to_numpy(), pd.factorize(g.ct)[0]
        home = np.array([k[0] for k in g.groupby(['country', 'place']).groups])
        d = {'B2': [], 'B3': []}
        for _ in range(1000):
            m = np.zeros(len(home))
            for c in np.unique(home):
                j = np.flatnonzero(home == c)
                np.add.at(m, rng.choice(j, len(j)), 1)
            w = m[pl]
            w = w / np.maximum(np.bincount(cc, w)[cc], 1e-9)
            for b in d:
                d[b].append(wmedian((g.y - g.model).abs().to_numpy(), w) - wmedian((g.y - g[b]).abs().to_numpy(), w))
        print(kind, 'model minus baseline, 95% interval over places:', {b: np.percentile(x, [2.5, 97.5]).round(3).tolist() for b, x in d.items()})

    seen = R[R.kind.eq('new place') & R.n_market.gt(0)].reset_index(drop=True)
    unseen = R[R.kind.eq('new country')].reset_index(drop=True)
    for name, d, flag in (('SEEN', seen, True), ('UNSEEN', unseen, False)):
        b, q = calibrate(d, flag)
        print(name, b.round(3).tolist(), q.round(2).tolist())
        for by in (['country', 'place'], ['food'], ['ct'], ['country']):
            c = pd.Series(coverage(d, flag, by))
            print('   calibrated without its', by[-1], round(c.mean(), 3), c.groupby(d.country).mean().round(2).to_dict())
        lo, hi = Q.ranges(d.assign(log_price=d.model))
        print('   shipped ranges cover', round(d.y.between(lo, hi).mean(), 3), 'median width', round((hi - lo).median(), 2))


if __name__ == '__main__':
    main()
