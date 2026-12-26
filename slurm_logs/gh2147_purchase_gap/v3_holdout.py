#!/usr/bin/env python
"""V3 (issue 2147): the purchase-gap rung's holdout accuracy through the API.

  v3_holdout.py --out DIR --workers N [COUNTRY:WAVE ...]

"Through the API" means: each round's SERVED food_acquired
(Country(c).food_acquired(waves=[w])), its ladder geography from
Country._valuation_geo, and the library's own food_acquired_valued with
valuation='purchase_gap_median'.  The tests are the rows the rung uses as
donors (transformations._purchase_gap_donors on the paid, measurable
purchases), so Niger's estimated amounts are never tested.  Households are
split into five folds within (t, v) (seed 20261217).  For each fold, the
fold's donor amounts are blanked, which also removes the fold's households
from every donor cell, and the rung runs; each blanked row the rung prices
is scored against its own Expenditure/Quantity at x1.25.  Limits: these
folds are not V0's, and holding out a fifth of the households thins every
cell more than production's leave-one-household-out does.
"""
import argparse, json, time, warnings
import multiprocessing as mp
from pathlib import Path

GAP = 'purchase_gap_median'
FOLDS = 5
SEED = 20261217
ROUNDS = ['Burkina_Faso:2018-19', 'Burkina_Faso:2021-22', 'Mali:2018-19',
          'Mali:2021-22', 'Niger:2018-19', 'Niger:2021-22']


def one(job):
    country, wave, outdir = job
    import numpy as np, pandas as pd
    import lsms_library as ll
    from lsms_library import transformations as T
    t0 = time.time()
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        c = ll.Country(country)
        fa = c.food_acquired(waves=[wave])
        geo = c._valuation_geo(waves=[wave])
        full = T.food_acquired_valued(fa, GAP, geo=geo)
    s = pd.Series(T._level_or_column(fa, 's')).astype(str).to_numpy()
    value = pd.to_numeric(fa['Expenditure'], errors='coerce').to_numpy(dtype=float, na_value=np.nan)
    qty = pd.to_numeric(fa['Quantity'], errors='coerce').to_numpy(dtype=float, na_value=np.nan)
    labels = pd.Series(T._level_or_column(fa, 'u')).astype(str).str.strip()
    has_unit = ~(T._unit_sentinel_mask(fa) | T._is_currency_denominated(labels)
                 | labels.isin(['', '---']).to_numpy())
    pool = ((s == 'purchased') & np.isfinite(value) & (value > 0)
            & has_unit & np.isfinite(qty) & (qty > 0))
    donor, detail = T._purchase_gap_donors(fa, pool)

    hh = pd.Series(fa.index.get_level_values('i').astype(str))
    v = pd.Series(fa.index.get_level_values('v').astype(str))
    houses = pd.DataFrame({'v': v, 'i': hh}).drop_duplicates().sort_values(['v', 'i'])
    houses['order'] = np.random.default_rng(SEED).permutation(len(houses))
    houses = houses.sort_values('order')
    houses['fold'] = houses.groupby('v').cumcount() % FOLDS
    key = (v + '\x1f' + hh).to_numpy()
    fold = pd.Series(houses['fold'].to_numpy(),
                     index=(houses['v'] + '\x1f' + houses['i']).to_numpy()).reindex(key).to_numpy()
    assert not np.isnan(fold.astype(float)).any()

    true_price = value / qty
    level = np.full(len(fa), None, dtype=object)
    pred = np.full(len(fa), np.nan)
    withheld = np.zeros(len(fa), dtype=bool)
    for k in range(FOLDS):
        test = donor & (fold == k)
        masked = fa.copy()
        e = pd.to_numeric(masked['Expenditure'], errors='coerce').to_numpy(
            dtype=float, na_value=np.nan).copy()
        e[test] = np.nan
        masked['Expenditure'] = e
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            out = T.food_acquired_valued(masked, GAP, geo=geo)
        served = test & (out['ValuationSource'].to_numpy() == GAP)
        pred[served] = out['valuation_price'].to_numpy()[served]
        level[served] = out['valuation_level'].to_numpy(dtype=object, na_value=None)[served]
        if 'valuation_withheld' in out:
            withheld |= test & out['valuation_withheld'].notna().to_numpy(dtype=bool)

    err = np.maximum(pred / true_price, true_price / pred)
    scored = donor & np.isfinite(err)
    hit = scored & (err <= 1.25 + 1e-12)
    j = pd.Series(T._level_or_column(fa, 'j')).astype(str).to_numpy()
    u = labels.to_numpy()
    tests = pd.DataFrame({'level': level, 'j': j, 'u': u, 'scored': scored, 'hit': hit})[donor]
    by_level = {str(l): [int(g.scored.sum()), int(g.hit.sum())]
                for l, g in tests[tests.scored].groupby('level')}
    # Gap mix from the full-donor run: the rungs and packages actually served.
    filled = full['ValuationSource'].to_numpy() == GAP
    gaps = pd.DataFrame({'level': full['valuation_level'].to_numpy(dtype=object, na_value=None),
                         'j': j, 'u': u})[filled]
    mix = {}
    for name, keys in (('step', ['level']), ('package', ['j', 'u']),
                       ('step_package', ['level', 'j', 'u'])):
        rate = tests[tests.scored].groupby(keys).hit.mean()
        g = gaps.groupby(keys).size()
        common = g.index.intersection(rate.index)
        mix[name] = [int(g.loc[common].sum()), float((g.loc[common] * rate.loc[common]).sum()),
                     int(g.sum())]
    res = dict(country=country, wave=wave, donors=int(donor.sum()), tests=int(donor.sum()),
               scored=int(scored.sum()), hits=int(hit.sum()), withheld_tests=int(withheld.sum()),
               by_level=by_level, mix=mix,
               gap_fills_by_level={str(k): int(n) for k, n in gaps.level.value_counts().items()},
               donor_detail={k: v for k, v in detail.items() if k == 'donors'},
               seconds=round(time.time() - t0, 1))
    Path(outdir, f'{country}-{wave}.json').write_text(json.dumps(res, indent=1, default=str))
    print(f"{country} {wave}: {res['hits']}/{res['scored']} of {res['tests']} tests "
          f"{res['seconds']} s", flush=True)
    return res


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--out', required=True)
    ap.add_argument('--workers', type=int, default=2)
    ap.add_argument('rounds', nargs='*')
    a = ap.parse_args()
    Path(a.out).mkdir(parents=True, exist_ok=True)
    jobs = [(r.split(':')[0], r.split(':')[1], a.out) for r in (a.rounds or ROUNDS)]
    with mp.get_context('spawn').Pool(a.workers, maxtasksperchild=1) as pool:
        for _ in pool.imap_unordered(one, jobs):
            pass
