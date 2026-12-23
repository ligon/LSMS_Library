"""Score one set of predicted prices against the sealed truth (rules: PROTOCOL.md).

    python score.py --root $S --pred predictions.parquet --model NAME --tag look|final

Run by the custodian only.  Predictions: country, t, Region, [District,] food, unit, log_price, lo90, hi90
(natural logs, local currency per kg or L).  District is used for Malawi, whose cells are districts; a Malawi
row without one stands for every district of its Region.  Optional Month ('YYYY-MM') or Rural rows are scored
apart and never enter the headline.  Prints and logs aggregates only; groups under 5 cells are left out, and
errors by cell go to sealed/detail_NAME.parquet.
"""
import argparse
import hashlib
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
CELL = ['country', 't', 'Region', 'District', 'food', 'unit']
NAT = ['country', 't', 'food', 'unit']
BASE = ['B1', 'B2', 'B3', 'B4']
DRAWS, SEED, SMALL = 2000, 20261223, 5
# Months the prices were collected in: the served interview dates, and for the Mali market file its own dates.
# Niger's first two waves and Ethiopia's first and third serve no date: approximate, from the survey calendars.
MONTHS = {('Ethiopia', '2011-12'): ('2012-01', '2012-03'), ('Ethiopia', '2013-14'): ('2014-02', '2014-04'),
          ('Ethiopia', '2015-16'): ('2016-02', '2016-04'), ('Ethiopia', '2018-19'): ('2019-06', '2019-08'),
          ('Ethiopia', '2021-22'): ('2022-04', '2022-05'), ('Malawi', '2004-05'): ('2004-03', '2005-03'),
          ('Malawi', '2010-11'): ('2010-03', '2011-03'), ('Malawi', '2013-14'): ('2013-04', '2013-10'),
          ('Malawi', '2016-17'): ('2016-04', '2017-04'), ('Malawi', '2019-20'): ('2019-04', '2020-03'),
          ('Malawi', '2024-25'): ('2024-07', '2025-07'), ('Mali', '2014-15'): ('2014-07', '2014-11'),
          ('Mali', '2018-19'): ('2018-10', '2019-06'), ('Mali', '2021-22'): ('2021-12', '2022-09'),
          ('Niger', '2011-12'): ('2011-07', '2012-01'), ('Niger', '2014-15'): ('2014-09', '2015-03'),
          ('Niger', '2018-19'): ('2018-10', '2019-07'), ('Niger', '2021-22'): ('2021-11', '2022-08')}


def months(ct):
    a, b = MONTHS[ct]
    return [str(p) for p in pd.period_range(a, b, freq='M')]


def ppp():
    """PPP-2017 of the library's table, geometric mean over the wave's months."""
    from lsms_library.local_tools import df_from_orgfile
    from lsms_library.paths import countries_root
    f = df_from_orgfile(str(Path(countries_root()).parent / 'conversion' / 'conversion_factors.org'),
                        name='conversion_factors').reset_index()
    f['y'] = f.Date.astype(str).str[:4]
    f = pd.to_numeric(f.set_index(['Country', 'y'])['PPP-2017'], errors='coerce').dropna()
    last = f.reset_index().groupby('Country').y.max()
    return {ct: float(np.mean([np.log(f[(ct[0], min(m[:4], last[ct[0]]))]) for m in months(ct)])) for ct in MONTHS}


def baselines(t, hh, rtfp):
    """log price of B1..B4 for the rows of t, from household purchase lines and RTFP."""
    h = hh[hh.qty.gt(0) & hh.exp.gt(0)].copy()
    h['lp'] = np.log(h.exp.astype(float) / h.qty.astype(float))
    if 'District' not in h:
        h['District'] = ''
    h['District'] = h.District.astype('string').fillna('').where(h.country.eq('Malawi'), '')
    o = t[CELL + ['place']].copy()
    nat = h.groupby(NAT).lp.median().rename('B2')
    o = o.join(nat, on=NAT)
    reg = h.groupby(NAT + ['Region']).lp.median().rename('reg')
    dis = h[h.District.ne('')].groupby(NAT + ['Region', 'District']).lp.median().rename('dis')
    o = o.join(reg, on=NAT + ['Region']).join(dis, on=NAT + ['Region', 'District'])
    o['B3'] = o.dis.fillna(o.reg).fillna(o.B2)
    # B1: mean over the other countries of (national median / PPP), a country's waves averaged first
    p = ppp()
    n = nat.reset_index()
    n = n[[ct in p for ct in zip(n.country, n.t)]]
    n['real'] = n.B2 - [p[ct] for ct in zip(n.country, n.t)]
    c = n.groupby(['country', 'food', 'unit']).real.mean().reset_index()
    o['B1'] = np.nan
    for k in o.country.unique():
        w = c[c.country.ne(k)].groupby(['food', 'unit']).real.mean().rename('w')
        i = o.country.eq(k)
        o.loc[i, 'B1'] = o[i].join(w, on=['food', 'unit']).w + [p[ct] for ct in zip(o[i].country, o[i].t)]
    # B4: modelled price of the place, averaged over the wave's months
    o['B4'] = np.nan
    if rtfp is not None:
        r = pd.concat([rtfp[rtfp.country.eq(ct[0]) & rtfp.month.isin(months(ct))].assign(t=ct[1]) for ct in MONTHS])
        r = r.assign(lp=np.log(r.price)).groupby(CELL).lp.mean().rename('b4')
        a = o.assign(Region=o.Region.where(o.country.ne('Mali'), o.place))
        o['B4'] = a.join(r, on=CELL).b4
    return o[['B1', 'B2', 'B3', 'B4']]


def wmed(e, w):
    """Weighted median of e (n,) for weights w (draws, n)."""
    i = np.argsort(e, kind='stable')
    c = np.cumsum(w[:, i], axis=1)
    return e[i][(c >= c[:, -1:] / 2).argmax(axis=1)]


def weights(ct, mult):
    """Each (country, t) gets weight 1, shared by its cells; mult holds bootstrap multiplicities (draws, n)."""
    w = mult.astype(float)
    for g in np.unique(ct):
        i = ct == g
        s = w[:, i].sum(axis=1, keepdims=True)
        w[:, i] = np.divide(w[:, i], s, out=np.zeros_like(w[:, i]), where=s > 0)
    return w


def boot(t, rng):
    """Multiplicity of each cell when places are redrawn within each country."""
    m = np.zeros((DRAWS, len(t)), dtype=np.int16)
    for c in t.country.unique():
        i = np.flatnonzero(t.country.eq(c))
        code, u = pd.factorize(t.place.iloc[i])
        m[:, i] = rng.multinomial(len(u), np.full(len(u), 1 / len(u)), size=DRAWS)[:, code]
    return m


def compare(t, m, err='err'):
    """Headline and, for each baseline, the paired comparison on the cells where it exists."""
    ct = (t.country + ' ' + t.t).to_numpy(dtype=str)
    one = np.ones((1, len(t)))
    w1, wb = weights(ct, one), weights(ct, m)
    e = t[err].to_numpy(float)
    ci = np.percentile(wmed(e, wb), [2.5, 97.5])
    cov = t.cover.to_numpy(float)
    r = {'cells': len(t), 'places': t.groupby('country').place.nunique().sum(), 'waves': len(set(ct)),
         'median_error': wmed(e, w1)[0], 'lo': ci[0], 'hi': ci[1], 'coverage90': (w1 @ cov)[0] / w1.sum(), 'coverage90_raw': cov.mean(),
         'median_signed': wmed(t.signed.to_numpy(float), w1)[0] if t.food.nunique() > 2 else np.nan}
    for b in BASE:
        i = t[f'e{b}'].notna().to_numpy()
        r[f'{b}_n'] = int(i.sum())
        if i.sum() < SMALL:
            continue
        x, y = weights(ct[i], one[:, i]), weights(ct[i], m[:, i])
        eb = t.loc[i, f'e{b}'].to_numpy(float)
        me, be = wmed(e[i], x)[0], wmed(eb, x)[0]
        q = np.percentile(wmed(e[i], y) - wmed(eb, y), [2.5, 97.5])
        r.update({f'{b}_model': me, f'{b}': be, f'{b}_diff_lo': q[0], f'{b}_diff_hi': q[1], f'{b}_ratio': me / be if be else np.nan})
    return r


def match(t, p):
    p = p.copy()
    if 'District' not in p:
        p['District'] = ''
    p['District'] = p.District.astype('string').fillna('').where(p.country.eq('Malawi'), '')
    for k in CELL:
        p[k] = p[k].astype('string')
    val = ['log_price', 'lo90', 'hi90']
    if p.duplicated(CELL).any():
        sys.exit('predictions repeat a cell')
    a = t[CELL].merge(p[CELL + val], on=CELL, how='left').set_axis(t.index)
    k = [c for c in CELL if c != 'District']
    b = t[k].merge(p[p.District.eq('')][k + val], on=k, how='left').set_axis(t.index)
    return a[val].astype(float).fillna(b[val].astype(float))


def main():
    a = argparse.ArgumentParser()
    a.add_argument('--root', required=True, type=Path)
    a.add_argument('--pred', required=True, type=Path)
    a.add_argument('--model', required=True)
    a.add_argument('--tag', required=True, choices=['test', 'look', 'final'])
    a.add_argument('--hh', type=Path)
    a.add_argument('--log', type=Path, default=HERE / 'score_log.csv')
    a.add_argument('--partial', action='store_true', help='score the cells predicted, marked PARTIAL')
    a = a.parse_args()
    if a.tag == 'test' and a.log == HERE / 'score_log.csv':
        sys.exit('a test run needs its own --log')
    sealed = a.root / 'sealed'
    hold = (HERE / 'HOLDOUT.md').read_text()
    truth_sha = hashlib.sha256((sealed / 'truth.parquet').read_bytes()).hexdigest()
    if truth_sha not in hold:
        sys.exit('the sealed truth is not the one HOLDOUT.md names')
    t = pd.read_parquet(sealed / 'truth.parquet')
    t = t[t.hidden].reset_index(drop=True)
    p = pd.read_parquet(a.pred)
    if not {'lo90', 'hi90', 'log_price', 'unit', 'food', 'Region', 't', 'country'} <= set(p):
        sys.exit('a required column is missing')
    main_rows = pd.Series(True, p.index)
    for x in ('Month', 'Rural'):
        if x in p:
            main_rows &= p[x].isna()
    v = match(t, p[main_rows])
    if (v.lo90 > v.log_price).any() or (v.hi90 < v.log_price).any():
        sys.exit('a range does not contain its own prediction')
    t['signed'] = v.log_price - t.log_price
    t['err'] = t.signed.abs()
    t['cover'] = t.log_price.between(v.lo90, v.hi90).astype(float)
    for x in ('noscreen', 'nobulk'):
        t[f'err_{x}'] = (v.log_price - t[f'log_price_{x}']).abs()
    hh = pd.read_parquet(a.hh or a.root / 'pm' / 'household_lines.parquet')
    gone = set(zip(t.country, t.t)) - set(zip(hh.country, hh.t))
    if gone:
        sys.exit(f'no household lines for {sorted(gone)}: the baselines would be wrong')
    rt = sealed / 'rtfp.parquet'
    base = baselines(t, hh, pd.read_parquet(rt) if rt.exists() else None)
    for b in BASE:
        t[f'e{b}'] = (base[b] - t.log_price).abs()
    lost = int((v.log_price.isna() | v.lo90.isna() | v.hi90.isna())[~t.thin].sum())
    if lost and not a.partial:
        sys.exit(f'{lost} of {int((~t.thin).sum())} hidden cells have no complete prediction; no headline (see --partial)')
    t = t[v.notna().all(axis=1)]
    t.drop(columns=['log_price', 'log_price_noscreen', 'log_price_nobulk']).to_parquet(sealed / f'detail_{a.model}.parquet')

    thin, t = t[t.thin].reset_index(drop=True), t[~t.thin].reset_index(drop=True)
    rng = np.random.default_rng(SEED)
    m = boot(t, rng)
    com = ~t.mali_market
    grp = pd.read_csv(a.root / 'pm' / 'foods_frozen.csv').set_index('food')['group']
    cuts = [('HEADLINE', pd.Series(True, t.index), 'err'), ('without Ethiopia', t.country.ne('Ethiopia'), 'err'),
            ('hidden regions, food seen', com & t.hidden_region & ~t.hidden_food, 'err'),
            ('hidden foods, region seen', com & t.hidden_food & ~t.hidden_region, 'err'),
            ('both hidden', com & t.hidden_food & t.hidden_region, 'err'),
            ('hidden regions, all', com & t.hidden_region, 'err'), ('hidden foods, all', com & t.hidden_food, 'err'),
            ('Mali market prices', t.mali_market, 'err')]
    cuts += [(f'{c}', t.country.eq(c), 'err') for c in sorted(t.country.unique())]
    cuts += [(f'{c} {w}', t.country.eq(c) & t.t.eq(w), 'err') for c, w in sorted(set(zip(t.country, t.t)))]
    cuts += [(f'group: {g}', t.food.map(grp).eq(g), 'err') for g in sorted(grp.unique())]
    cuts += [('3 or more clusters', t.n_clusters.ge(3), 'err'), ('truth without the 10x screen', t.err_noscreen.notna(), 'err_noscreen'),
             ('truth without sacks', t.err_nobulk.notna() & t.n_nobulk.ge(3), 'err_nobulk')]
    rows = [{'cut': n, **compare(t[i].reset_index(drop=True), m[:, i.to_numpy()], e)} for n, i, e in cuts if i.sum() >= SMALL]
    if len(thin) >= SMALL:
        rows.append({'cut': 'thin cells (not in headline)', **compare(thin, boot(thin, rng))})
    r = pd.DataFrame(rows)
    pd.set_option('display.width', 250, 'display.max_columns', 60, 'display.max_rows', 200, 'display.float_format', '{:.3f}'.format)
    print(f'{a.model} [{a.tag}]{" PARTIAL" if lost else ""}: median |log(predicted/market)|, each country-wave weighted equally')
    print(r[['cut', 'cells', 'places', 'waves', 'median_error', 'lo', 'hi', 'coverage90', 'coverage90_raw', 'median_signed']].to_string(index=False))
    for b in BASE:
        c = [x for x in ('cut', f'{b}_n', f'{b}_model', b, f'{b}_ratio', f'{b}_diff_lo', f'{b}_diff_hi') if x in r]
        if b in r:
            print(f'\n{b}: model and baseline on the cells {b} covers, and the 95% interval of the difference')
            print(r[r[f'{b}_n'].ge(SMALL)][c].to_string(index=False))

    for lv in ('Rural', 'Month'):
        if lv in p and p[lv].notna().any():
            s = pd.read_parquet(sealed / 'truth_sub.parquet')
            s = s[s.hidden & s[lv].notna() & s.n.ge(3)].reset_index(drop=True)
            out = []
            for x, g in p[p[lv].notna()].groupby(lv):
                q = s[s[lv].eq(str(x))]
                if len(q):
                    out.append(pd.concat([q[['country', 't']], (match(q, g).log_price - q.log_price).abs().rename('e')], axis=1))
            o = pd.concat(out).dropna() if out else pd.DataFrame()
            if o.empty:
                sys.exit(f'{lv} rows match no hidden cell; Month is YYYY-MM (Mali 2021-22 only), Rural is Rural or Urban')
            if len(o) >= SMALL:
                w = weights((o.country + o.t).to_numpy(dtype=str), np.ones((1, len(o))))
                print(f'\nby {lv} (secondary): {len(o)} cells, median error {wmed(o.e.to_numpy(float), w)[0]:.3f}')

    h = r.iloc[0]
    passed = bool(h.get('B1_ratio', np.nan) <= .75 and .85 <= h.coverage90_raw <= .95 and not lost)
    useful = bool(passed and h.get('B2_diff_hi', np.nan) < 0)
    print(f'\nPASS (25% below B1 and 85-95% covered): {passed}.  USEFUL (also beats B2): {useful}')
    line = {'time': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'model': a.model, 'tag': a.tag, 'partial': bool(lost),
            'pred_sha256': hashlib.sha256(a.pred.read_bytes()).hexdigest(), 'truth_sha256': truth_sha,
            **{k: h.get(k) for k in ['cells', 'median_error', 'lo', 'hi', 'coverage90', 'coverage90_raw'] +
               [f'{b}{s}' for b in BASE for s in ('_n', '_model', '', '_diff_lo', '_diff_hi')]}, 'pass': passed, 'useful': useful}
    pd.DataFrame([line]).to_csv(a.log, mode='a', header=not a.log.exists(), index=False)


if __name__ == '__main__':
    main()
