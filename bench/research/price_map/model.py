"""Market price per kg (or litre) of each food, place and wave, from what households paid.

    python model.py --targets PATH --lines PATH [PATH] --out PATH [--market PATH] [--foods PATH]   # run from $S/pm

The estimate of one cell (country, wave, Region[, District], food) is built in three steps:

1. PRIOR.  A mixed model of the household cell medians of every food, place and wave given (food, country x food,
   place, wave x food group ...).  It only matters where a food was hardly bought.
2. HOUSEHOLD ESTIMATE.  The national median household price is shrunk to the prior, the regional median to the
   national one, each by its number of purchases; a region far from the nation counts for less.  This is done over all
   purchases, then again over purchases whose unit label states its size.
3. MARKET CORRECTION.  Only where market prices of the SAME food in the SAME country and wave are visible at other
   places: their gap to the household estimate, averaged robustly and shrunk to zero.  Otherwise it is zero.

Ranges are quantiles of errors in cross-validation, scaled by how good the household evidence is.
All constants below were set on the visible cells of the four-country test (MODEL.md) and are frozen.
"""
import argparse
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import scipy.sparse as sp
from scipy.sparse.linalg import splu

CELL = ['country', 't', 'Region', 'District', 'food']
NAT = ['country', 't', 'food']
OUT = ['country', 't', 'Region', 'District', 'food', 'unit', 'log_price', 'lo90', 'hi90']

# Step 1: variances of the mixed model (maximum likelihood, Student-t errors).
PLACE = ['country', 'Region', 'District']
TERMS = [(['country', 't'], 4.0), (['food'], .68), (['country', 'food'], .144), (['country', 't', 'food'], .0245),
         (PLACE, .0054), (PLACE + ['t'], .0003), (PLACE + ['food'], .0099), (['country', 't', 'group'], .0113),
         (PLACE + ['group'], .0005)]
NOISE, NOISE_N, NU = .010, 4.33, 3.0          # var = NOISE + NOISE_N * sd^2 / n
# Step 2: purchases a prior counts for, and the gap (log) at which a regional median loses half its weight.
K_PRIOR, K_NATION, K_STATED, K_STATED_PLACE, GAP = 5., 10., 20., 20., .5
# Step 3: variance of the food-wave offset, V0 + V1 / (national purchases + 5), and of one market cell about it.
V0, V1, MARKET, MARKET_N, PLACE_N = .0236, 4.5, .0027, 8.0, .136
# Ranges (version 2, made after the main test was scored: MODEL.md).  log(error scale) is linear in evidence(); then the
# 5% and 95% points of (market - prediction) / scale, each FOOD counting once and scaled without itself: a food's cells err together.
# SEEN: the food has visible market prices elsewhere in the wave.  A wave with none at all gets ranges NEW_WAVE wider.
SEEN = [-2.501, .071, -.159, -.006, 1.618, .223, .529], [-2.84, 2.77]
UNSEEN = [-1.801, .051, -.137, -.089, 1.096, 1.448], [-3.40, 2.96]
NEW_WAVE = 1.15
# A wave with no usable purchase: its price level is read off the country's other waves (standard error of the log level).
DRIFT, LEVEL_SE, LEVEL_SE_YEAR = .10, .15, .10


def _clean(d, cols):
    d = d.copy()
    for c in cols:
        d[c] = d[c].astype(object).where(d[c].notna(), '') if c in d else ''
    return d


def _median_n(d, keys, rows, y='log_uv'):
    g = d.groupby(keys)[y].agg(['median', 'size'])
    g = g.reindex(pd.MultiIndex.from_frame(rows[keys]))
    return g['median'].to_numpy(float), g['size'].fillna(0).to_numpy(float)


def _spread(d, keys, y, floor):
    """Robust sd of y within cells, by country and food (cells with `floor` rows or more)."""
    dev = (d[y] - d.groupby(keys)[y].transform('median')).abs()
    big = d.groupby(keys)[y].transform('size') >= floor
    return dev[big].groupby([d.country, d.food]).quantile(.6827)


def _lookup(s, rows, keys, default):
    return s.reindex(pd.MultiIndex.from_frame(rows[keys])).fillna(default).to_numpy(float)


def prior(h, rows, group):
    """Step 1.  Fit on household cell medians; predict `rows`."""
    H = h.groupby(CELL).log_uv.agg(y='median', n='size').reset_index()
    sd = np.clip(_lookup(_spread(h, CELL, 'log_uv', 8), H, ['country', 'food'], .6), .15, 1.2)
    level = H.groupby(['country', 't']).y.median()
    def base(d):
        return _lookup(pd.concat([level, borrowed_levels(level, rows).level]), d, ['country', 't'], level.mean())
    A = pd.concat([H[CELL], rows[CELL]], ignore_index=True)
    A['group'] = A.food.map(group).fillna('')
    Z, prec = [], []
    for keys, var in TERMS:
        c = A.groupby(keys, sort=False).ngroup().to_numpy()
        Z.append(sp.csr_matrix((np.ones(len(A)), (np.arange(len(A)), c)), shape=(len(A), c.max() + 1)))
        prec.append(np.full(c.max() + 1, 1 / var))
    Z = sp.hstack(Z).tocsr()
    Zh, Zr = Z[:len(H)], Z[len(H):]
    P = sp.diags(np.concatenate(prec))
    y, d, w = H.y.to_numpy(float) - base(H), NOISE + NOISE_N * sd ** 2 / H.n.to_numpy(float), np.ones(len(H))
    for _ in range(3):
        lu = splu((Zh.T @ sp.diags(w / d) @ Zh + P).tocsc(), permc_spec='MMD_AT_PLUS_A',
                  options=dict(SymmetricMode=True), diag_pivot_thresh=0.)
        u = lu.solve(Zh.T @ (w / d * y))
        w = np.clip((NU + 1) / (NU + (y - Zh @ u) ** 2 / d), 1e-3, 1.)
    return Zr @ u + base(rows)


def borrowed_levels(level, rows):
    """Price level of waves in `rows` that `level` lacks: the country's line in time, DRIFT a year beyond its ends."""
    out = []
    for c, t in sorted(set(zip(rows.country, rows.t)) - set(level.index)):
        year = int(str(t)[:4])
        g = level[level.index.get_level_values(0) == c]
        if not len(g):
            out.append((c, t, level.mean(), 10.))
            continue
        x = np.array([int(str(k[1])[:4]) for k in g.index])
        i = np.argsort(x, kind='stable')
        x, y = x[i], g.to_numpy(float)[i]
        z = np.interp(year, x, y) + DRIFT * (min(year - x[0], 0) + max(year - x[-1], 0))
        near = np.abs(x - year).argmin()          # far from the nearest wave in time, or in level (a new currency)
        out.append((c, t, z, LEVEL_SE + LEVEL_SE_YEAR * abs(x[near] - year) + .5 * abs(z - y[near])))
    return pd.DataFrame(out, columns=['country', 't', 'level', 'se']).astype({'level': float, 'se': float}).set_index(['country', 't'])


def household_estimate(h, rows, group):
    """Step 2.  Returns the estimate and the evidence behind it."""
    def layer(d, start, kn, kr):
        bn, nn = _median_n(d, NAT, rows)
        br, nr = _median_n(d, CELL, rows)
        nation = (nn * np.nan_to_num(bn) + kn * start) / (nn + kn)
        w = nr / (1 + ((np.nan_to_num(br, nan=0.) - nation) / GAP) ** 2)
        return (w * np.nan_to_num(br) + kr * nation) / (w + kr), nn, nr, bn
    p = prior(h, rows, group)
    est, nn, nr, bn = layer(h, p, K_PRIOR, K_NATION)
    est, ns, nsr, _ = layer(h[h.iu_source.eq('exact')], est, K_STATED, K_STATED_PLACE)
    sd = _lookup(_spread(h, CELL, 'log_uv', 8), rows, ['country', 'food'], .6)
    return pd.DataFrame({'est': est, 'prior': p, 'n_nation': nn, 'n_place': nr, 'n_stated': ns, 'n_stated_place': nsr,
                         'sd': sd, 'gap': np.where(nn > 0, np.abs(np.nan_to_num(bn) - p), 0.)}, index=rows.index)


def market_cells(v):
    M = v.groupby(CELL).log_price.agg(y='median', n='size').reset_index()
    M['sd'] = np.clip(_lookup(_spread(v, CELL, 'log_price', 5), M, ['country', 'food'], .35), .05, .8)
    return M


def market_correction(M, e, rows):
    """Step 3.  M: market cells with `est`, `n_nation`, `n_place`.  Offset and cells used, for each of `rows`."""
    out = {}
    for k, g in M.groupby(NAT):
        r = (g.y - g.est).to_numpy(float)
        d = MARKET + MARKET_N * g.sd.to_numpy(float) ** 2 / g.n.to_numpy(float) + PLACE_N / (g.n_place.to_numpy(float) + 10)
        v = V0 + V1 / (g.n_nation.iloc[0] + 5)
        w = np.ones(len(r))
        for _ in range(8):
            q = w / d
            m = (q @ r) / (q.sum() + 1 / v)
            w = (NU + 1) / (NU + (r - m) ** 2 / d)
        out[k] = (m, len(r))
    a = [out.get(k, (0., 0)) for k in zip(*(rows[c] for c in NAT))]
    return np.array([x[0] for x in a], float), np.array([x[1] for x in a], int)


def estimate(households, visible_market, targets, foods, places=None):
    """Point estimates with their evidence, one row per row of `targets`."""
    rows = _clean(targets, CELL).reset_index(drop=True)
    fine = set(rows.country[rows.District.ne('')])            # countries whose cells are districts
    group = foods.set_index('food')['group']
    def tidy(d):
        d = _clean(d, CELL)
        d = d[d.food.isin(group.index) & d.Region.ne('')]
        d.loc[~d.country.isin(fine), 'District'] = ''
        return d
    h = tidy(households[households.log_uv.notna()])
    v = tidy(visible_market) if len(visible_market) else visible_market.iloc[:0]
    if len(v):
        M = market_cells(v)
        e = household_estimate(h, pd.concat([rows[CELL], M[CELL]], ignore_index=True), group)
        M = M.join(e.iloc[len(rows):].reset_index(drop=True).drop(columns='sd'))
        e = e.iloc[:len(rows)]
        e['offset'], e['n_market'] = market_correction(M, e, rows)
    else:
        e = household_estimate(h, rows, group)
        e['offset'], e['n_market'] = 0., 0
    e['log_price'] = e.est + e.offset
    e = rows.join(e)
    e['new_wave'] = ~pd.Series(list(zip(e.country, e.t)), index=e.index).isin(set(zip(v.country, v.t)) if len(v) else set())
    level = h.groupby(CELL).log_uv.median().groupby(['country', 't']).median()
    e['level_se'] = _lookup(borrowed_levels(level, rows).se, e, ['country', 't'], 0.)
    return e


def evidence(e, seen):
    """Regressors of the error scale."""
    x = [np.ones(len(e)), np.log1p(e.n_nation.clip(upper=300)), np.log1p(e.n_place.clip(upper=100)),
         np.log1p(e.n_stated.clip(upper=300)), e.sd, e.gap.clip(upper=1.5)]
    return np.column_stack(x + ([1 / e.n_market.clip(lower=1)] if seen else [])).astype(float)


def ranges(e):
    """90% range of the market cell's own median, its noise included."""
    lo, hi = np.zeros(len(e)), np.zeros(len(e))
    seen = e.n_market.gt(0).to_numpy()
    for mask, flag, (b, q) in ((seen, True, SEEN), (~seen, False, UNSEEN)):
        s = np.exp(evidence(e[mask], flag) @ np.array(b)) * np.where(e.new_wave[mask], NEW_WAVE, 1.)
        lo[mask], hi[mask] = q[0] * s, q[1] * s
    extra = 1.645 * e.level_se.to_numpy(float)
    return e.log_price - np.hypot(lo, extra), e.log_price + np.hypot(hi, extra)


def fit_predict(households, visible_market, targets, foods, places=None):
    """One row per target: log price and its 90% range.

    households: lines of household_lines.parquet.  visible_market: market readings that may be used, or an empty frame.
    targets: country, t, Region, [District,] food.  foods: food, unit, group.  places: accepted, not used (MODEL.md).
    """
    e = estimate(households, visible_market, targets, foods, places)
    e['unit'] = e.food.map(foods.set_index('food')['unit'])
    e['lo90'], e['hi90'] = ranges(e)
    e = e[OUT].astype({k: 'string' for k in OUT[:6]})
    if len(e) != len(targets) or not np.isfinite(e[OUT[6:]].to_numpy(float)).all():
        raise ValueError('a target has no prediction')
    return e


def main():
    root = Path('.')
    a = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    a.add_argument('--targets', type=Path, default=root / 'targets.parquet')
    a.add_argument('--lines', type=Path, nargs='+', default=[root / 'household_lines.parquet'], help='one file or more')
    a.add_argument('--market', default=str(root / 'visible_market.parquet'), help="'' for none")
    a.add_argument('--foods', type=Path, default=root / 'foods_frozen.csv')
    a.add_argument('--out', type=Path, default=root / 'predictions.parquet')
    a = a.parse_args()
    warnings.filterwarnings('ignore', category=pd.errors.PerformanceWarning)
    cols = ['country', 't', 'Region', 'District', 'food', 'log_uv', 'iu_source']
    parts = [pd.read_parquet(p, columns=cols) for p in a.lines]
    if sum(p.country.nunique() for p in parts) != len(set().union(*(p.country.unique() for p in parts))):
        raise ValueError('a country is in two files of lines')
    lines = pd.concat(parts, ignore_index=True)
    market = pd.read_parquet(a.market) if a.market else pd.DataFrame(columns=CELL + ['log_price'])
    p = fit_predict(lines, market, pd.read_parquet(a.targets), pd.read_csv(a.foods))
    p.to_parquet(a.out, index=False)
    print(f'{len(p):,} predictions in {a.out}; median width of the 90% range {(p.hi90 - p.lo90).median():.2f} (log)')


if __name__ == '__main__':
    main()
