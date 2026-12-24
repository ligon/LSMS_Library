"""Food price levels (purchasing power parities for food) of country-waves and region-waves.  LEVELS.md explains.

Run from $S/pm, in this order.  Household data stay in ./levels and the parquet files, never in git.

    levels.py prep  [--lines A.parquet B.parquet] [--raw . rest]     # who bought what, in which cluster and stratum
    levels.py point                                                  # the levels, and every sensitivity test
    levels.py boot --seed K [--draws 50]                             # one chunk of bootstrap draws; run several
    levels.py halves [--splits 40]                                   # do two halves of the clusters agree?
    levels.py write                                                  # levels_*.parquet, top_foods.parquet, a summary
    levels.py resample --seed K [--draws 30]                         # national prices and spending of the same draws; seed 0 = the halves
    levels.py between                                                # the second index between countries: levels_between.parquet

A level is local currency per common unit of food; its geometric mean over country-waves is 1, so only ratios mean
anything.  No outside price, PPP, CPI or exchange rate is used, and no wave is deflated.
"""
import argparse
import hashlib
import pickle
import warnings
from pathlib import Path

import numpy as np
import pandas as pd

import model
from households import DENSITY, LITRES_AS_KG, VERDICTS

HERE, WORK = Path(__file__).resolve().parent, Path('levels')
CT, CELL = ['country', 't'], ['country', 't', 'Region', 'food']
MIN_HH, MIN_LINES, MIN_COMMON = 5, 10, 5      # a price needs 5 households (10 lines nationally); a pair 5 common foods
MATCHES = ('exact', 'close')                  # 'mixed' labels pool unlike foods
FRANC = ('Mali', 'Niger')
ZONE = ('Benin', 'Burkina_Faso', 'CotedIvoire', 'Guinea-Bissau', 'Mali', 'Niger', 'Senegal', 'Togo')       # one currency
NOWHERE = '(whole country)'
WINDOW = (2016.5, 2022.99)                    # year_mid of the waves in the second index


# ------------------------------------------------------------------ prep
def code(*cols):
    """Integer code of the distinct rows of `cols`."""
    return pd.MultiIndex.from_arrays(cols).factorize()[0]


def shrink(d):
    """One Python string per distinct value: 3.7 million lines otherwise fill the memory."""
    d = d.copy()
    for c in d:
        if d[c].dtype == object or pd.api.types.is_string_dtype(d[c]):
            d[c] = d[c].astype(object).astype('category')
    return d


def grow(D):
    for k in ('lines', 'spend', 'own', 'hh'):
        for c in D[k]:
            if isinstance(D[k][c].dtype, pd.CategoricalDtype):
                D[k][c] = D[k][c].astype(object)
    return D


def read_raw(country, folders):
    for d in folders:
        p = Path(d) / f'{country}_iu.parquet'
        if p.exists():
            cols = ['i', 't', 'v', 'j', 's', 'Expenditure', 'Quantity_iu', 'iu', 'iu_source']
            r = pd.read_parquet(p, columns=cols)
            for c in ('i', 't', 'v', 'j', 's', 'iu', 'iu_source'):
                r[c] = r[c].astype('string').astype(object)
            return r
    raise FileNotFoundError(f'{country}_iu.parquet')


def own_food(r, country, unit):
    """Food produced or received, in the food's own unit, where the quantity is measured."""
    r = r[r.s.isin(['produced', 'inkind']) & r.food.notna()].copy()
    known = {k: {t for (c, t), (_, ok) in v.items() if c == country and ok} for k, v in VERDICTS.items()}
    measured = r.iu_source.eq('exact')
    for k, waves in known.items():
        measured |= r.iu_source.eq(k) & r.t.isin(waves)
    q, iu, want = r.Quantity_iu.astype(float).copy(), r.iu.copy(), r.food.map(unit)
    if country in LITRES_AS_KG:
        kind, names = LITRES_AS_KG[country]
        iu = iu.mask(r.iu_source.eq(kind) & r.food.isin(names), 'L')
    dens = r.food.map(DENSITY)
    q = q.where(iu.eq(want), np.where(iu.eq('kg') & want.eq('L'), q / dens, np.where(iu.eq('L') & want.eq('kg'), q * dens, np.nan)))
    r['qty'] = q.where(measured & (q > 0))
    cap = r.groupby(['t', 'food']).qty.transform(lambda x: x.quantile(.99))
    r['qty'] = r.qty.clip(upper=cap)
    r['lines'], r['measured'] = 1, r.qty.notna().astype(int)
    return r.groupby(['t', 'i', 'food'])[['qty', 'lines', 'measured']].sum().reset_index()


def prep(a):
    import lsms_library as ll
    cols = ['country', 't', 'i', 'v', 'Region', 'District', 'Rural', 'food', 'match', 'unit', 'log_uv', 'iu_source', 'weight',
            'hh_size', 'hh_spend_pc', 'Year', 'Month']
    lines = pd.concat([pd.read_parquet(p, columns=cols) for p in a.lines], ignore_index=True)
    for c in cols[:10] + ['iu_source']:
        lines[c] = lines[c].astype('string').astype(object)
    lost = lines.Region.isna().groupby([lines.country, lines.t]).transform('all')
    lines.loc[lost, 'Region'] = NOWHERE                              # a survey without regions still has a national level
    foods, fmap = pd.read_csv(HERE / 'foods.csv'), pd.read_csv(HERE / 'food_map.csv')
    spend, own, hh = [], [], []
    for c, d in lines.groupby('country'):
        r = read_raw(c, a.raw)
        m = fmap[fmap.country.eq(c)][['label', 'food', 'match']].drop_duplicates('label')
        r = r.merge(m, left_on='j', right_on='label', how='left')
        r['match'] = r.match.fillna('none')
        paid = r[r.s.eq('purchased') & (r.Expenditure.astype(float) > 0)]
        s = paid.assign(exp=paid.Expenditure.astype(float), food=paid.food.fillna(''))
        spend.append(s.groupby(['t', 'i', 'food', 'match']).exp.sum().reset_index().assign(country=c))
        own.append(own_food(r, c, foods.set_index('food').unit).assign(country=c))
        # one row per household: its place from its own lines, else from its cluster
        h = r[['t', 'i', 'v']].drop_duplicates(['t', 'i'])
        try:
            sa = ll.Country(c).sample().reset_index()
        except AttributeError:                                   # the country declares no such table
            print(c, 'has no sample table')
            sa = pd.DataFrame({'t': pd.Series(dtype=str), 'i': pd.Series(dtype=str)})
        for k in ('weight', 'strata', 'Rural'):
            sa[k] = sa[k] if k in sa else pd.NA
        sa = sa[['t', 'i', 'weight', 'strata', 'Rural']].astype({'t': str, 'i': str}).drop_duplicates(['t', 'i'])
        h = h.merge(sa, on=['t', 'i'], how='left')
        mine = d.drop_duplicates(['t', 'i'])[['t', 'i', 'Region', 'District', 'Rural', 'hh_size', 'hh_spend_pc']]
        h = h.merge(mine, on=['t', 'i'], how='left', suffixes=('', '_line'))
        near = d.dropna(subset=['Region']).drop_duplicates(['t', 'v'])[['t', 'v', 'Region', 'District']]
        h = h.merge(near, on=['t', 'v'], how='left', suffixes=('', '_ea'))
        for k in ('Region', 'District'):
            h[k] = h[k].astype(object).where(h[k].notna(), h[k + '_ea'])
        h['Rural'] = h.Rural_line.astype(object).where(h.Rural_line.notna(), h.Rural)
        hh.append(h.assign(country=c)[['country', 't', 'i', 'v', 'Region', 'District', 'Rural', 'strata', 'weight', 'hh_size', 'hh_spend_pc']])
        print(c, 'households', len(h), ' no region', round(h.Region.isna().mean(), 4), ' no weight', round(h.weight.isna().mean(), 4), flush=True)
    hh = pd.concat(hh, ignore_index=True)
    waves = pd.MultiIndex.from_frame(lines[CT].drop_duplicates())
    hh = hh[pd.MultiIndex.from_frame(hh[CT]).isin(waves)].reset_index(drop=True)            # waves with no usable price are left out
    spend, own = (x[pd.MultiIndex.from_frame(x[CT]).isin(waves)] for x in (pd.concat(spend, ignore_index=True), pd.concat(own, ignore_index=True)))
    hh['weight'] = pd.to_numeric(hh.weight, errors='coerce').astype(float)
    none = hh.groupby(CT).weight.transform('max').fillna(0).le(0)
    hh.loc[none, 'weight'] = 1.
    print('no weights, so all equal:', sorted(set(zip(hh.country[none], hh.t[none]))))
    # Strata: the survey's, else region x urban.  A stratum of one cluster joins the other such strata of its region.
    st = hh.strata.astype('string').astype(object)
    hh['stratum'] = st.where(st.notna(), hh.Region.astype(str) + '|' + hh.Rural.astype(str))
    lone = hh.groupby(CT + ['stratum']).v.transform('nunique').eq(1)
    hh.loc[lone, 'stratum'] = 'lone|' + hh.Region.astype(str)
    date = lines[lines.Year.notna() & lines.Month.notna()]
    date = (date.Year.astype(float) + (date.Month.astype(float) - .5) / 12).groupby([date.country, date.t]).median()
    lines = lines[['country', 't', 'i', 'Region', 'food', 'match', 'log_uv', 'iu_source']]
    lines, spend, own, hh = (shrink(x) for x in (lines, spend, own, hh))
    out = dict(lines=lines, foods=foods, spend=spend, own=own, hh=hh, date=date)
    WORK.mkdir(exist_ok=True)
    pd.to_pickle(out, WORK / 'prep.pkl')
    print('households', len(hh), ' lines', len(lines))


# ------------------------------------------------------------------ cell prices, fast
class Medians:
    """Medians of y within groups when each line counts mult times."""

    def __init__(self, g, y, n):
        self.o = np.lexsort((y, g))
        self.y = y[self.o]
        self.end = np.cumsum(np.bincount(g, minlength=n))

    def __call__(self, mult):
        c = np.concatenate([[0], np.cumsum(mult[self.o])])
        hi = c[self.end]
        lo = np.concatenate([[0], hi[:-1]])
        n, out = hi - lo, np.full(len(hi), np.nan)
        k = n > 0
        a = np.searchsorted(c, lo[k] + (n[k] + 1) // 2) - 1
        b = np.searchsorted(c, lo[k] + n[k] // 2 + 1) - 1
        out[k] = (self.y[a] + self.y[b]) / 2
        return out, n.astype(float)


class Cells:
    """Step 2 of model.py for one partition of households into units (regions, region x urban, districts).

    `prior` holds step 1, fitted once on the full sample.  The result equals model.household_estimate (checked in `point`).
    """

    def __init__(self, D, unit, foods_ok, prior):
        h, L = D['hh'], D['lines']
        self.unit = h[unit].to_numpy()                                   # per household, -1 for none
        u = self.unit[L.hh]
        self.U, self.F = self.unit.max() + 1, len(D['foods'])
        self.ct_of = pd.Series(h.ct.to_numpy()[self.unit >= 0]).groupby(self.unit[self.unit >= 0]).first().reindex(range(self.U)).to_numpy(int)
        ok = foods_ok[self.ct_of]                                        # units x foods
        self.iu, self.jf = np.nonzero(ok)
        self.shape = (self.U, self.F)
        nct = foods_ok.shape[0]
        self.nat = self.ct_of[self.iu] * self.F + self.jf
        keep = (u >= 0) & foods_ok[L.ct, L.f]
        self.lk = np.nonzero(keep)[0]
        gc, gn, y = u[keep] * self.F + L.f[keep], L.ct[keep] * self.F + L.f[keep], L.y[keep]
        self.st = np.nonzero(L.stated[keep])[0]
        self.m = [Medians(gc, y, self.U * self.F), Medians(gn, y, nct * self.F),
                  Medians(gc[self.st], y[self.st], self.U * self.F), Medians(gn[self.st], y[self.st], nct * self.F)]
        self.cell = self.iu * self.F + self.jf
        self.prior = prior[self.iu, self.jf]

    def _layer(self, start, kn, kr, med, mult):
        (br, nr), (bn, nn) = med[0](mult), med[1](mult)
        br, nr, bn, nn = br[self.cell], nr[self.cell], bn[self.nat], nn[self.nat]
        nation = (nn * np.nan_to_num(bn) + kn * start) / (nn + kn)
        w = nr / (1 + ((np.nan_to_num(br) - nation) / model.GAP) ** 2)
        return (w * np.nan_to_num(br) + kr * nation) / (w + kr), br

    def full(self, x):
        z = np.full(self.shape, np.nan)
        z[self.iu, self.jf] = x
        return z

    def prices(self, mult_line, raw=False):
        m = mult_line[self.lk]
        est, br = self._layer(self.prior, model.K_PRIOR, model.K_NATION, self.m[:2], m)
        if raw:
            return self.full(br)
        return self.full(self._layer(est, model.K_STATED, model.K_STATED_PLACE, self.m[2:], m[self.st])[0])


# ------------------------------------------------------------------ indexes
def cpd(Y, W):
    """Weighted country-product-dummy: log level of each row.  W is 0 where there is no price; each row sums to 1."""
    W = np.where(np.isfinite(Y), W, 0.)
    Y = np.where(W > 0, Y, 0.)
    wf = W.sum(0)
    k = wf > 0
    W, Y, wf = W[:, k], Y[:, k], wf[k]
    A = np.diag(W.sum(1)) - (W / wf) @ W.T
    b = (W * Y).sum(1) - (W / wf) @ (W * Y).sum(0)
    return np.where(W.sum(1) > 0, np.linalg.lstsq(A, b, rcond=1e-10)[0], np.nan)


def robust(Y, W, scale=.3, nu=3):
    """The same, with cells far from the fit counting less (Student-t weights)."""
    V = W
    for _ in range(30):
        x = cpd(Y, V)
        R = np.where((W > 0) & np.isfinite(Y), Y - x[:, None], np.nan)
        m = np.nansum(V * np.nan_to_num(R), 0) / np.maximum(V.sum(0), 1e-300)
        V = np.where(np.isfinite(R), W * (nu + 1) / (nu + (np.nan_to_num(R - m) / scale) ** 2), 0.)
    return x


def shares(W):
    s = W.sum(1, keepdims=True)
    return np.divide(W, s, out=np.zeros_like(W), where=s > 0)


def fisher(y0, w0, y1, w1):
    """log price of 1 over 0, Fisher and Tornqvist, on their common foods; and the number of those."""
    k = np.isfinite(y0) & np.isfinite(y1) & (w0 > 0) & (w1 > 0)
    if k.sum() < MIN_COMMON:
        return np.nan, np.nan, k.sum()
    r, a, b = (y1 - y0)[k], w0[k] / w0[k].sum(), w1[k] / w1[k].sum()
    return .5 * (np.log(a @ np.exp(r)) - np.log(b @ np.exp(-r))), .5 * (a + b) @ r, k.sum()


def geks(Y, W, which=0):
    """Least squares over the pairs that share enough foods (GEKS where all do)."""
    n, A, b = len(Y), np.zeros((len(Y),) * 2), np.zeros(len(Y))
    for i in range(n):
        for j in range(i):
            p = fisher(Y[j], W[j], Y[i], W[i])[which]
            if np.isfinite(p):
                A[i, i] += 1; A[j, j] += 1; A[i, j] -= 1; A[j, i] -= 1
                b[i] += p; b[j] -= p
    return np.where(np.diag(A) > 0, np.linalg.lstsq(A, b, rcond=1e-10)[0], np.nan)


def by_wave(c, Y, W, S):
    """CPD of the units within each country-wave; the spending-weighted mean of its log levels is 0."""
    out = np.full(c.U, np.nan)
    for k in np.unique(c.ct_of):
        r = np.nonzero((c.ct_of == k) & (S > 0))[0]
        has = np.isfinite(Y[r]) & (W[r] > 0)
        r = r[(has & (has.sum(0) >= 2)).sum(1) >= MIN_COMMON]          # foods that another unit of the wave prices too
        if len(r):
            x = cpd(Y[r], W[r])
            out[r] = x - S[r] @ x / S[r].sum()
    return out


# ------------------------------------------------------------------ the full calculation
class Study:
    def __init__(self, D, matches=MATCHES, stated_only=False, market=None, drop=None, need_prior=True):
        foods = D['foods']
        self.foods, self.F = foods.food.to_numpy(), len(foods)
        L, hh = D['lines'], D['hh'].copy()
        hh['ct'], self.cts = pd.factorize(pd.MultiIndex.from_frame(hh[CT]), sort=True)
        self.cts = pd.MultiIndex.from_tuples(self.cts, names=CT)
        self.C = len(self.cts)
        reg = hh.Region.notna() & hh.weight.gt(0)
        keys = pd.MultiIndex.from_frame(hh.loc[reg, CT + ['Region']])
        hh['region'] = -1
        k, self.regions = pd.factorize(keys, sort=True)
        hh.loc[reg, 'region'] = k
        self.regions = pd.DataFrame(list(self.regions), columns=CT + ['Region'])
        two = reg & hh.Rural.isin(['Rural', 'Urban'])
        hh['side'] = -1
        k, sides = pd.factorize(pd.MultiIndex.from_frame(hh.loc[two, CT + ['Region', 'Rural']]), sort=True)
        hh.loc[two, 'side'] = k
        self.sides = pd.DataFrame(list(sides), columns=CT + ['Region', 'Rural'])
        fine = reg & hh.country.eq('Malawi') & hh.District.notna()
        hh['district'] = -1
        if fine.any():
            k, dis = pd.factorize(pd.MultiIndex.from_frame(hh.loc[fine, CT + ['Region', 'District']]), sort=True)
            hh.loc[fine, 'district'] = k
            self.districts = pd.DataFrame(list(dis), columns=CT + ['Region', 'District'])
        cl = hh[CT + ['stratum', 'v']].astype(str)
        hh['cluster'] = code(*(cl[c] for c in cl))
        cl = cl.assign(c=hh.cluster).drop_duplicates('c').sort_values('c')
        self.stratum = code(cl.country, cl.t, cl.stratum)
        self.hh, self.K = hh, len(cl)
        at = pd.Series(np.arange(len(hh)), index=pd.MultiIndex.from_frame(hh[CT + ['i']]))
        fcode = pd.Series(range(self.F), index=self.foods)

        L = L[L.food.isin(fcode.index) & L.match.isin(matches) & L.log_uv.notna() & L.Region.notna()]
        if stated_only:
            L = L[L.iu_source.eq('exact')]
        L = L.assign(hh=at.reindex(pd.MultiIndex.from_frame(L[CT + ['i']])).to_numpy()).dropna(subset=['hh'])
        L = L.assign(hh=L.hh.astype(int), f=L.food.map(fcode).to_numpy(int))
        L = L[hh.region.to_numpy()[L.hh] >= 0]
        self.lines = L[['country', 't', 'i', 'Region', 'food', 'log_uv', 'iu_source']]
        A = argparse.Namespace(hh=L.hh.to_numpy(), f=L.f.to_numpy(), y=L.log_uv.to_numpy(float), stated=L.iu_source.eq('exact').to_numpy())
        A.ct = hh.ct.to_numpy()[A.hh]
        A.cluster = hh.cluster.to_numpy()[A.hh]
        self.L = A
        # foods with a price in a country-wave, and cells with enough households
        one = np.unique(A.ct * self.F * len(hh) + A.f * len(hh) + A.hh)
        n_hh = np.bincount(one // len(hh), minlength=self.C * self.F).reshape(self.C, self.F)
        n_l = np.bincount(A.ct * self.F + A.f, minlength=self.C * self.F).reshape(self.C, self.F)
        self.ok = (n_hh >= MIN_HH) & (n_l >= MIN_LINES)
        if drop is not None:
            self.ok[:, drop] = False
        self.D = dict(D, hh=hh, lines=A, spend=None)
        self.n_hh = {}
        for u in ('region', 'side', 'district'):
            x = hh[u].to_numpy()
            r = x[A.hh]
            one = np.unique(r[r >= 0] * self.F * len(hh) + A.f[r >= 0] * len(hh) + A.hh[r >= 0])
            self.n_hh[u] = np.bincount(one // len(hh), minlength=(x.max() + 1) * self.F).reshape(-1, self.F)
        # purchase spending on foods of these matches, all paid lines, whatever their unit
        s = D['spend']
        self.w = hh.weight.fillna(0).to_numpy(float)
        k = at.reindex(pd.MultiIndex.from_frame(s[CT + ['i']])).to_numpy(int)
        self.all_food = np.bincount(hh.ct.to_numpy()[k], s.exp.to_numpy(float) * self.w[k] * (hh.region.to_numpy()[k] >= 0), minlength=self.C)
        s = s[s.match.isin(matches) & s.food.isin(fcode.index)]
        self.sh = at.reindex(pd.MultiIndex.from_frame(s[CT + ['i']])).to_numpy(int)
        self.sf, self.sx = s.food.map(fcode).to_numpy(int), s.exp.to_numpy(float)
        o = D['own']
        o = o[o.food.isin(fcode.index) & o.qty.gt(0)]
        self.oh = at.reindex(pd.MultiIndex.from_frame(o[CT + ['i']])).to_numpy(int)
        self.of, self.oq = o.food.map(fcode).to_numpy(int), o.qty.to_numpy(float)
        self.group = foods.set_index('food')['group']
        if need_prior:
            self.set_prior(model.prior(self.model_lines(), self.rows(), self.group))
        self.market = market

    def rows(self):
        """The cells of all regions, as targets of model.py."""
        ct = self.cts.get_indexer(pd.MultiIndex.from_frame(self.regions[CT]))
        iu, jf = np.nonzero(self.ok[ct])
        r = self.regions.iloc[iu].reset_index(drop=True).assign(food=self.foods[jf], District='')
        return r[model.CELL]

    def model_lines(self, mult=None):
        L = self.lines[['country', 't', 'Region', 'food', 'log_uv', 'iu_source']].assign(District='')
        L = L[self.ok[self.L.ct, self.L.f]] if mult is None else L.loc[L.index.repeat(np.where(self.ok[self.L.ct, self.L.f], mult, 0))]
        return L.reset_index(drop=True)

    def set_prior(self, p):
        r = self.rows()
        P = np.full((len(self.regions), self.F), np.nan)
        P[pd.MultiIndex.from_frame(self.regions).get_indexer(pd.MultiIndex.from_frame(r[CT + ['Region']])), pd.Index(self.foods).get_indexer(r.food)] = p
        self.cells = {}
        for u in ('region', 'side', 'district'):
            x, reg = self.hh[u].to_numpy(), self.hh.region.to_numpy()
            if x.max() < 0:
                continue
            parent = pd.Series(reg[x >= 0]).groupby(x[x >= 0]).first().to_numpy()
            self.cells[u] = Cells(self.D, u, self.ok, P[parent])

    def spending(self, u, mw):
        """Units x foods, sample-weighted; mw = cluster multiplier of the weights."""
        x = self.hh[u].to_numpy()
        r = x[self.sh]
        v = self.sx * self.w[self.sh] * mw[self.hh.cluster.to_numpy()[self.sh]]
        k = r >= 0
        return np.bincount(r[k] * self.F + self.sf[k], v[k], minlength=(x.max() + 1) * self.F).reshape(-1, self.F)

    def own_value(self, u, mw, Y):
        x = self.hh[u].to_numpy()
        r = x[self.oh]
        v = self.oq * self.w[self.oh] * mw[self.hh.cluster.to_numpy()[self.oh]]
        k = r >= 0
        q = np.bincount(r[k] * self.F + self.of[k], v[k], minlength=(x.max() + 1) * self.F).reshape(-1, self.F)
        return np.where(np.isfinite(Y), q * np.exp(np.nan_to_num(Y)), 0.)

    def national(self, Y, E):
        """National log price of a food: the mean over regions, weighted by their spending on it."""
        ct = self.cells['region'].ct_of
        P, S = np.full((self.C, self.F), np.nan), np.zeros((self.C, self.F))
        for k in range(self.C):
            e = np.where(np.isfinite(Y[ct == k]), E[ct == k], 0.)
            S[k] = e.sum(0)
            j = S[k] > 0
            P[k, j] = (e[:, j] * np.nan_to_num(Y[ct == k][:, j])).sum(0) / S[k, j]
        return P, S

    def levels(self, mult=None, mw=None, raw=False, weights='spending', efood=None, prices=None, shared=True, detail=False):
        """Everything from one (re)sample.  mult: times each cluster is drawn; mw: the same for the weights."""
        mult = np.ones(self.K, int) if mult is None else mult
        mw = mult.astype(float) if mw is None else mw
        ml = mult[self.L.cluster]
        out, ef = {}, np.ones(self.F) if efood is None else efood
        Y = self.cells['region'].prices(ml, raw) if prices is None else prices
        E = self.spending('region', mw)
        if weights == 'consumed':
            E = E + self.own_value('region', mw, Y)
        P, S = self.national(Y, E)
        two = np.isfinite(P).sum(0) >= 2
        # a food of one country only says nothing between countries, and is left out of the main index
        names = pd.Series(self.cts.get_level_values(0))
        many = pd.DataFrame(np.isfinite(P)).groupby(names).any().sum().to_numpy() >= 2
        use = (many if shared else two) & two
        W = shares(np.where(np.isfinite(P) & use, S, 0.))
        if weights == 'equal':
            W = shares((W > 0).astype(float))
        elif weights == 'democratic':
            W = shares(np.where(W > 0, self.household_shares(mw), 0.))
        elif weights == 'common':
            cw = pd.DataFrame(W).groupby(names).mean().mean().to_numpy()
            W = shares(np.where(W > 0, cw, 0.))
        W = shares(W * ef)
        x = cpd(P, W)
        out['country'] = x - np.nanmean(x)
        for u, c in self.cells.items():
            Yu = Y if u == 'region' else c.prices(ml, raw)
            Eu = E if u == 'region' else self.spending(u, mw)
            enough = (self.n_hh[u] >= MIN_HH) & np.isfinite(Yu)
            Wu = shares(np.where(enough, (Eu > 0) if weights == 'equal' else Eu, 0.) * ef)
            out[u] = by_wave(c, Yu, Wu, Eu.sum(1))
            out['S_' + u] = Eu.sum(1)
        out['region_level'] = out['country'][self.cells['region'].ct_of] + out['region']
        out['urban_rural'] = self.urban_rural(out['side'], out['S_side'])
        if detail:
            out.update(P=P, W=W, S=S, Y=Y, E=E)
        return out

    def household_shares(self, mw):
        """Mean over households of their own spending shares, so that no single large purchase counts for much."""
        k = self.ok[self.hh.ct.to_numpy()[self.sh], self.sf]
        t = np.bincount(self.sh[k], self.sx[k], minlength=len(self.hh))
        v = self.sx[k] / t[self.sh[k]] * self.w[self.sh[k]] * mw[self.hh.cluster.to_numpy()[self.sh[k]]]
        return np.bincount(self.hh.ct.to_numpy()[self.sh[k]] * self.F + self.sf[k], v, minlength=self.C * self.F).reshape(self.C, self.F)

    def urban_rural(self, x, S):
        """Urban minus rural log level: over all places, and within regions.  Two columns per country-wave."""
        d = self.sides.assign(x=x, S=S, ct=self.cells['side'].ct_of).dropna(subset=['x'])
        out = np.full((self.C, 2), np.nan)
        for k, g in d.groupby('ct'):
            m = {r: np.average(q.x, weights=q.S) for r, q in g.groupby('Rural')}
            if len(m) == 2:
                out[k, 0] = m['Urban'] - m['Rural']
            p, s = g.pivot(index='Region', columns='Rural', values='x'), g.groupby('Region').S.sum()
            if len(m) == 2:
                p = (p['Urban'] - p['Rural']).dropna()
                if len(p):
                    out[k, 1] = np.average(p, weights=s[p.index])
        return out

    def real_spending(self, L, mw, unit='region'):
        """Purchased food per head: inequality between people and between regions, nominal and at regional prices."""
        h = self.hh
        x = h.hh_spend_pc.to_numpy(float)
        r = h[unit].to_numpy()
        lev = np.where(r >= 0, L[r], np.nan)
        w = self.w * mw[h.cluster.to_numpy()] * h.hh_size.fillna(0).to_numpy(float)
        ok = np.isfinite(x) & (x > 0) & np.isfinite(lev) & (w > 0)
        ct, cr = h.ct.to_numpy(), self.cells[unit].ct_of
        out = np.full((self.C, 8), np.nan)
        W = np.bincount(r[ok], w[ok], minlength=len(cr))
        M = np.divide(np.bincount(r[ok], (w * x)[ok], minlength=len(cr)), W, out=np.full(len(cr), np.nan), where=W > 0)
        for k in range(self.C):
            i = ok & (ct == k)
            if not i.any():
                continue
            a = [gini(x[i] * np.exp(-z * lev[i]), w[i]) for z in (0, 1)]
            v = [wvar(np.log(x[i]) - z * lev[i], w[i]) for z in (0, 1)]
            j = (cr == k) & np.isfinite(L) & (W > 0)
            b = [wvar(np.log(M[j]) - z * L[j], W[j]) for z in (0, 1)]
            c = np.corrcoef(np.log(M[j]), L[j])[0, 1] if j.sum() > 2 else np.nan
            out[k] = [*a, *v, *b, c, np.nanmedian(np.abs(np.exp(-L[j]) - 1))]
        return out, M


GAINS = ['gini', 'gini_real', 'varlog', 'varlog_real', 'between', 'between_real', 'corr_price_spending', 'median_change']


def wvar(x, w):
    m = np.average(x, weights=w)
    return np.average((x - m) ** 2, weights=w)


def gini(x, w):
    o = np.argsort(x)
    x, w = x[o], w[o]
    p = np.concatenate([[0], np.cumsum(w)]) / w.sum()
    q = np.concatenate([[0], np.cumsum(w * x)]) / (w * x).sum()
    return 1 - ((p[1:] - p[:-1]) * (q[1:] + q[:-1])).sum()


def group_levels(st, P, S, ef=None):
    """CPD within each food group.  [(kind, name, ct, level, component, foods)]; compare only inside a component."""
    out = []
    ef = np.ones(st.F) if ef is None else ef
    for kind in ('group', 'icp_class'):
        lab = st.D['foods'][kind].astype(object).to_numpy()
        for g in sorted({z for z in lab if isinstance(z, str)}):
            j = np.nonzero(lab == g)[0]
            Y = P[:, j]
            j = j[np.isfinite(Y).sum(0) >= 2]
            Y, W = P[:, j], shares(np.where(np.isfinite(P[:, j]), S[:, j], 0.))
            comp = np.full(st.C, -1)
            for k in range(st.C):
                if comp[k] < 0 and W[k].sum() > 0:
                    seen = W[k] > 0
                    while True:
                        r = (W[:, seen] > 0).any(1)
                        new = (W[r] > 0).any(0)
                        if (new == seen).all():
                            break
                        seen = new
                    comp[r] = k
            for c in np.unique(comp[comp >= 0]):
                r = np.nonzero(comp == c)[0]
                x = cpd(Y[r], shares(W[r] * ef[j]))
                out += [(kind, g, k, z, c, int((W[k] > 0).sum())) for k, z in zip(r, x - np.nanmean(x))]
    return out


def dense(st, rows):
    """The same levels as a table, group names x country-waves: a draw can lack some of them."""
    names = {(k, g): n for n, (k, g) in enumerate((k, g) for k in ('group', 'icp_class') for g in sorted(st.D['foods'][k].dropna().unique()))}
    out = np.full((len(names), st.C), np.nan)
    for kind, g, k, x, *_ in rows:
        out[names[kind, g], k] = x
    return out


# ------------------------------------------------------------------ resampling
def bootstrap(st, rng):
    """n - 1 clusters drawn from the n of each stratum, weights times n / (n - 1); unbiased for the variance."""
    n = np.bincount(st.stratum)
    mult = np.zeros(st.K, int)
    order = np.argsort(st.stratum, kind='stable')
    start = np.concatenate([[0], np.cumsum(n)[:-1]])
    for s, (a, k) in enumerate(zip(start, n)):
        m = max(k - 1, 1)
        mult += np.bincount(order[a + rng.integers(0, k, m)], minlength=st.K)
    scale = np.where(n > 1, n / np.maximum(n - 1, 1), 1.)
    return mult, mult * scale[st.stratum]


def halves(st, rng):
    u = rng.random(st.K)
    o = np.lexsort((u, st.stratum))
    n = np.bincount(st.stratum)
    pos = np.arange(st.K) - np.concatenate([[0], np.cumsum(n)[:-1]])[st.stratum[o]]
    a = np.zeros(st.K, int)
    a[o] = (pos + rng.integers(0, 2, len(n))[st.stratum[o]]) % 2
    return a, 1 - a


def one_draw(st, mult, mw, rng):
    ef = rng.exponential(size=st.F)
    a, b = st.levels(mult, mw, detail=True), st.levels(mult, mw, efood=ef)
    out = {k: a[k] for k in ('country', 'region', 'region_level', 'district', 'urban_rural') if k in a}
    out.update({k + '_f': b[k] for k in ('country', 'region', 'region_level')})
    out['raw'] = st.levels(mult, mw, raw=True)['region']
    out['gain'] = st.real_spending(a['region'], mw)[0]
    out['group'] = dense(st, group_levels(st, a['P'], a['S']))
    out['group_f'] = dense(st, group_levels(st, a['P'], a['S'], ef))
    out['pair'] = franc(st, a['P'], a['S'])[:, :2]
    out['pair_f'] = franc(st, a['P'], a['S'] * ef)[:, :2]
    return out


def franc(st, P, S):
    """Mali over Niger on their own common foods, Fisher and Tornqvist, wave by wave."""
    out = []
    for t in sorted(set(st.cts.get_level_values(1))):
        k = [st.cts.get_indexer([(c, t)])[0] for c in FRANC]
        out.append(fisher(P[k[1]], S[k[1]], P[k[0]], S[k[0]]) if min(k) >= 0 else (np.nan, np.nan, 0))
    return np.array(out, float)


def load(**kw):
    return Study(grow(pd.read_pickle(WORK / 'prep.pkl')), **kw)


def boot(a):
    st, out = pd.read_pickle(WORK / 'study.pkl'), []
    rng = np.random.default_rng([20261224, a.seed])
    for _ in range(a.draws):
        out.append(one_draw(st, *bootstrap(st, rng), rng))
    np.savez(WORK / f'boot_{a.seed:03d}.npz', **{k: np.stack([o[k] for o in out]) for k in out[0]})
    print('seed', a.seed, 'draws', a.draws, flush=True)


def draws():
    f = [np.load(p) for p in sorted(WORK.glob('boot_*.npz'))]
    return {k: np.concatenate([z[k] for z in f]) for k in f[0].files}


def split(a):
    st = pd.read_pickle(WORK / 'study.pkl')
    rng, out = np.random.default_rng(777), []
    for _ in range(a.splits):
        row = []
        for m in halves(st, rng):
            x, r = st.levels(m), st.levels(m, raw=True)
            row.append(np.concatenate([x['country'], x['region'], r['region'], x['region_level']]))
        out.append(row)
    np.save(WORK / 'halves.npy', np.array(out))


# ------------------------------------------------------------------ point estimates and sensitivity
def point(a):
    st = load()
    pd.to_pickle(st, WORK / 'study.pkl')
    base = st.levels(detail=True)
    e = model.household_estimate(st.model_lines(), st.rows(), st.group)
    Y = base['Y']
    print('fast cell prices equal model.py to', np.abs(Y[np.isfinite(Y)] - e.est.to_numpy()).max(), 'over', len(e), 'cells')
    V = {'main': base}
    for w in ('equal', 'democratic', 'common', 'consumed'):
        V['weights: ' + w] = st.levels(weights=w)
    V['raw regional medians'] = st.levels(raw=True)
    V['foods of one country too'] = st.levels(shared=False)
    P, W = base['P'], base['W']
    for k, name in enumerate(('GEKS-Fisher', 'GEKS-Tornqvist')):
        x = geks(P, W, k)
        V[name] = {'country': x - np.nanmean(x)}
    x = robust(P, W)
    V['odd prices count less'] = {'country': x - np.nanmean(x)}
    foods = st.D['foods']
    def without(j):
        keep = np.ones(st.F); keep[j] = 0
        return st.levels(efood=keep)
    for g in foods.group.unique():
        V['without ' + g] = without(foods.group.eq(g).to_numpy())
    V['without wide-quality foods'] = without(foods.quality_spread.eq('high').to_numpy())
    fine = foods.quality_spread.eq('low').to_numpy()
    V['narrow-quality foods only'] = without(~fine)
    for name, kw in (('exact matches only', dict(matches=('exact',))), ('mixed labels too', dict(matches=MATCHES + ('mixed',))),
                     ('stated units only', dict(stated_only=True))):
        s = load(**kw)
        V[name] = s.levels()
        if name == 'mixed labels too':
            V['mixed labels too']['foods'] = s.ok.sum(1)
    if Path('visible_market.parquet').exists():
        m = pd.read_parquet('visible_market.parquet')
        m['District'] = ''                                      # Malawi's market readings are pooled over its three regions
        p = model.fit_predict(st.model_lines(), m, st.rows(), foods)
        V['with visible market prices'] = st.levels(prices=st.cells['region'].full(p.log_price.to_numpy(float)))
        gap = p.log_price.to_numpy(float) - e.est.to_numpy()
        ct = st.cells['region'].ct_of[st.cells['region'].iu]
        print('share of cells with a market correction:', pd.Series(gap != 0).groupby(ct).mean().round(2).set_axis(st.cts).to_dict())
    # leave one food out
    one = {f: without([j])['country'] - base['country'] for j, f in enumerate(foods.food) if W[:, j].any()}
    pd.to_pickle(dict(V=V, one=pd.DataFrame(one, index=st.cts), franc=franc(st, P, base['S']),
                      groups=group_levels(st, P, base['S']), gain=st.real_spending(base['region'], np.ones(st.K)),
                      gain_raw=st.real_spending(V['raw regional medians']['region'], np.ones(st.K)),
                      gain_side=st.real_spending(base['side'], np.ones(st.K), 'side'),
                      gain_district=st.real_spending(base['district'], np.ones(st.K), 'district') if 'district' in base else None), WORK / 'point.pkl')
    # the shortcut: prior fitted once, against refitted in every draw
    rng, sd = np.random.default_rng(5), []
    for _ in range(a.refit):
        mult, mw = bootstrap(st, rng)
        q = model.household_estimate(st.model_lines(mult[st.L.cluster]), st.rows(), st.group).est.to_numpy()
        x, z = st.levels(mult, mw), st.levels(mult, mw, prices=st.cells['region'].full(q))
        sd.append([np.concatenate([o['country'] - base['country'], o['region'] - base['region']]) for o in (x, z)])
    if sd:
        s = np.array(sd)
        i = slice(0, st.C), slice(st.C, None)
        print('refit check: rms move of the levels, prior fixed / refitted;  country', [round(float(np.sqrt(np.nanmean(s[:, k][:, i[0]] ** 2))), 4) for k in (0, 1)],
              ' region', [round(float(np.sqrt(np.nanmean(s[:, k][:, i[1]] ** 2))), 4) for k in (0, 1)],
              ' correlation', round(np.corrcoef(*np.nan_to_num(s).transpose(1, 0, 2).reshape(2, -1))[0, 1], 4))


# ------------------------------------------------------------------ output
def year_mid(cts, date):
    out = []
    for c, t in cts:
        s = str(t)
        y = float(s[:4])
        label = y + (int(s[5]) - .5) / 4 if s[4:5] == 'Q' else (y + 1 if '-' in s else y + .5)
        d = date.get((c, t), np.nan)
        out.append(d if np.isfinite(d) and abs(d - label) <= 1.5 else label)
    return np.round(out, 2)


def ci(x):
    return np.nanpercentile(x, 5, axis=0), np.nanpercentile(x, 95, axis=0)


def basic(x, point):
    """90% range centred on the estimate: estimate +- 1.645 bootstrap standard errors."""
    s = np.nanstd(x, axis=0, ddof=1)
    return point - 1.645 * s, point + 1.645 * s, s


def write(a):
    pd.set_option('display.width', 220, 'display.max_columns', 40, 'display.max_rows', 400)
    st, pt, B = pd.read_pickle(WORK / 'study.pkl'), pd.read_pickle(WORK / 'point.pkl'), draws()
    base, foods, D = pt['V']['main'], st.D['foods'], st.D
    nb = len(B['country'])
    print('draws', nb, ' model.py', hashlib.sha256(Path(model.__file__).read_bytes()).hexdigest()[:12])
    mid = year_mid(st.cts, D['date'])
    ct = st.cells['region'].ct_of
    counts = lambda u: st.hh[st.hh[u] >= 0].groupby(u).size()

    lo, hi, se = basic(B['country'], base['country'])
    lof, hif, sef = basic(B['country_f'], base['country'])
    C = st.cts.to_frame(index=False).assign(Region='', level=np.exp(base['country']), lo90=np.exp(lof), hi90=np.exp(hif), rel_national=1.,
        n_foods=(base['W'] > 0).sum(1), n_households=st.hh[st.hh.region >= 0].groupby('ct').size().to_numpy(), year_mid=mid,
        lo90_sampling=np.exp(lo), hi90_sampling=np.exp(hi), se_log=se, se_log_foods=sef, n_foods_priced=np.isfinite(base['P']).sum(1),
        spend_cover=np.where(base['W'] > 0, base['S'], 0).sum(1) / st.all_food)        # share of all food purchase spending behind the level
    C.to_parquet(a.out / 'levels_country.parquet', index=False)
    L = base['region']
    lo, hi, se = basic(B['region_level'], base['region_level'])
    lof, hif, _ = basic(B['region_level_f'], base['region_level'])
    rlo, rhi, rse = basic(B['region'], L)
    flo, fhi, fse = basic(B['region_f'], L)
    R = st.regions.assign(level=np.exp(base['region_level']), lo90=np.exp(lof), hi90=np.exp(hif), rel_national=np.exp(L),
        n_foods=((st.n_hh['region'] >= MIN_HH) & np.isfinite(base['Y'])).sum(1), n_households=counts('region').to_numpy(), year_mid=mid[ct],
        lo90_sampling=np.exp(lo), hi90_sampling=np.exp(hi), rel_lo90=np.exp(rlo), rel_hi90=np.exp(rhi), se_rel=rse, rel_lo90_foods=np.exp(flo), rel_hi90_foods=np.exp(fhi), se_rel_foods=fse,
        rel_raw=np.exp(pt['V']['raw regional medians']['region']), spend_share=base['S_region'] / np.bincount(ct, base['S_region'])[ct])
    R[R.Region.ne(NOWHERE)].to_parquet(a.out / 'levels_region.parquet', index=False)
    g = pd.DataFrame(pt['groups'], columns=['kind', 'food_group', 'ct', 'x', 'component', 'n_foods'])
    here = np.isfinite(dense(st, pt['groups']))                     # row order of g: name, then component, then wave
    g = g.sort_values(['kind', 'food_group', 'ct'], kind='stable').reset_index(drop=True)
    lo, hi, se = basic(B['group'][:, here], g.x.to_numpy())
    lof, hif, _ = basic(B['group_f'][:, here], g.x.to_numpy())
    g = g.assign(country=st.cts.get_level_values(0)[g.ct], t=st.cts.get_level_values(1)[g.ct], level=np.exp(g.x), lo90=np.exp(lof), hi90=np.exp(hif),
                 lo90_sampling=np.exp(lo), hi90_sampling=np.exp(hi), year_mid=mid[g.ct])
    g.drop(columns=['ct', 'x']).to_parquet(a.out / 'levels_class.parquet', index=False)

    # typical prices of the main foods, with model.py's own 90% range for a market price
    S = shares(base['S'])
    top = pd.DataFrame(S).groupby(st.cts.get_level_values(0)).mean().mean().to_numpy()
    n_c = pd.DataFrame(np.isfinite(base['P'])).groupby(st.cts.get_level_values(0)).any().sum().to_numpy()
    top = foods.food[np.argsort(-top * (n_c >= 2))[:25]].tolist()
    q = model.fit_predict(st.model_lines(), pd.DataFrame(columns=model.CELL + ['log_price']), st.rows(), foods)
    q = q[q.food.isin(top)].drop(columns='District')
    ln = st.lines[st.lines.food.isin(top)]
    gb = ln.groupby(CELL)
    q = q.merge(gb.agg(n_households=('i', 'nunique'), n_purchases=('i', 'size'), hh_p25=('log_uv', lambda x: np.exp(x.quantile(.25))),
                       hh_p75=('log_uv', lambda x: np.exp(x.quantile(.75)))).reset_index(), on=CELL, how='inner')
    q = q[q.n_households >= MIN_HH]
    q = q.assign(price=np.exp(q.log_price), lo90=np.exp(q.lo90), hi90=np.exp(q.hi90))
    q[CELL + ['unit', 'price', 'lo90', 'hi90', 'hh_p25', 'hh_p75', 'n_households', 'n_purchases']].to_parquet(a.out / 'top_foods.parquet', index=False)

    # ---- what is needed to judge the method
    print('\n== country-waves'); print(C.drop(columns=['Region', 'rel_national']).round(3).to_string())
    print('\n== Mali over Niger, francs')
    pairs = [t for t in sorted(set(st.cts.get_level_values(1))) if all((c, t) in st.cts for c in FRANC)]
    waves = sorted(set(st.cts.get_level_values(1)))
    for t in pairs:
        i, j = (st.cts.get_loc((c, t)) for c in FRANC)
        r = lambda v: np.exp(pt['V'][v]['country'][i] - pt['V'][v]['country'][j])
        s, sf = (np.std(B[k][:, i] - B[k][:, j], ddof=1) for k in ('country', 'country_f'))
        m, k = r('main'), waves.index(t)
        direct = np.exp(pt['franc'][k][:2])
        ds = [np.std(B[x][:, k, 0], ddof=1) for x in ('pair', 'pair_f')]
        print(t, f'CPD {m:.3f} [{m * np.exp(-1.645 * s):.3f}, {m * np.exp(1.645 * s):.3f}] foods too [{m * np.exp(-1.645 * sf):.3f}, {m * np.exp(1.645 * sf):.3f}]',
              f'direct Fisher {direct[0]:.3f} se {ds[0]:.3f}/{ds[1]:.3f} Tornqvist {direct[1]:.3f} on {pt["franc"][k][2]:.0f} foods')
        print('   ', {v: round(float(r(v)), 3) for v in pt['V']})
        x = base['P'][i] - base['P'][j]
        w = .5 * (shares(base['S'])[i] + shares(base['S'])[j]) * np.isfinite(x)
        z = pd.Series(w * np.nan_to_num(x) / w.sum(), foods.food).sort_values(key=abs, ascending=False).head(8)
        print('    largest contributions', {f: (round(v, 3), round(float(np.exp(x[foods.food.eq(f)][0])), 2)) for f, v in z.items()})
        cover = [round(float((S0 * np.isfinite(x)).sum()), 2) for S0 in (shares(base['S'])[i], shares(base['S'])[j])]
        print('    common foods cover', cover, 'of priced purchase spending')
    print('\n== franc zone, levels relative to the zone (geometric mean), 90% range with foods resampled')
    zone = [k for k in range(st.C) if st.cts[k][0] in ZONE]
    for w in (('2018', '2018-19'), ('2021-22',)):
        k = [i for i in zone if st.cts[i][1] in w]
        x, b = base['country'][k], B['country_f'][:, k]
        se = np.std(b - b.mean(1, keepdims=True), axis=0, ddof=1)
        x = x - x.mean()
        print(w[-1], {st.cts[i][0]: f'{np.exp(z):.2f} [{np.exp(z - 1.645 * e):.2f}, {np.exp(z + 1.645 * e):.2f}]' for i, z, e in zip(k, x, se)})
    print('\n== common foods and cover, by pair of countries (latest waves)')
    last = {c: max(k for k in range(st.C) if st.cts[k][0] == c) for c in st.cts.get_level_values(0).unique()}
    E = shares(base['S']); ok = np.isfinite(base['P'])
    print(pd.DataFrame({c: {d: f'{(ok[i] & ok[j]).sum()} ({(E[j] * ok[i]).sum():.0%})' for d, j in last.items()} for c, i in last.items()}).to_string())
    print('\n== change in log level against main, by country-wave')
    T = pd.DataFrame({v: x['country'] - base['country'] for v, x in pt['V'].items() if v != 'main'}, index=st.cts).T
    T['rms'] = np.sqrt((T ** 2).mean(axis=1)); print(T.round(3).to_string())
    print('\n== change between countries only (waves averaged)')
    Tc = T.drop(columns='rms').T.groupby(level=0).mean().T; print(Tc.round(3).to_string())
    print('\n== the foods whose removal moves each country most (waves averaged)')
    one = pt['one'].groupby(level=0).mean()
    for c in one.index[one.notna().any(axis=1)]:
        z = one.loc[c].sort_values(key=abs, ascending=False).head(5); print(c, z.round(3).to_dict())

    print('\n== regions')
    rows = []
    for k in range(st.C):
        r = (ct == k) & np.isfinite(L)
        if r.sum() < 2:
            continue
        obs, err = np.std(L[r], ddof=1), np.sqrt((rse[r] ** 2).mean())
        errf = np.sqrt((fse[r] ** 2).mean())
        raw, rs = pt['V']['raw regional medians']['region'][r], np.nanstd(B['raw'][:, r], axis=0, ddof=1)
        rows.append([*st.cts[k], r.sum(), obs, err, errf, np.sqrt(max(obs ** 2 - err ** 2, 0)), np.exp(np.ptp(L[r])) - 1, np.nanstd(raw, ddof=1), np.sqrt(np.nanmean(rs ** 2)),
                     np.sqrt(max(np.nanvar(raw, ddof=1) - np.nanmean(rs ** 2), 0)),
                     (np.abs(L[r]) > 1.645 * rse[r]).mean(), (np.abs(L[r]) > 1.645 * fse[r]).mean()])
    Z = pd.DataFrame(rows, columns=['country', 't', 'regions', 'sd', 'rms_se', 'rms_se_foods', 'sd_net_of_error', 'dearest_over_cheapest', 'sd_raw', 'rms_se_raw', 'sd_raw_net', 'share_nonzero', 'share_nonzero_foods'])
    print(Z.round(3).to_string()); print(Z.drop(columns='t').groupby('country').mean().round(3).to_string()); print('mean', Z.iloc[:, 3:].mean().round(3).to_dict(), '\nmedian', Z.iloc[:, 3:].median().round(3).to_dict(), '\nregions without a level', int(np.isnan(L).sum()), ' fewest foods in a region', R.groupby('country').n_foods.min().to_dict(), ' share_nonzero over regions',
          *(round((np.abs(L) > 1.645 * e)[np.isfinite(L)].mean(), 3) for e in (rse, fse)), ' median |rel - 1|', round(np.nanmedian(np.abs(np.exp(L) - 1)), 3))
    if 'district' in base:
        x, s = base['district'], np.nanstd(B['district'], axis=0, ddof=1)
        d = st.districts.assign(x=x, s=s); print('Malawi districts: sd, rms se, share nonzero', d.groupby('t').apply(lambda q: pd.Series([q.x.std(), np.sqrt((q.s ** 2).mean()), (q.x.abs() > 1.645 * q.s).mean(), len(q)])).round(3).to_string())
    # the same region in the country's next wave
    x = R.assign(L=L).sort_values('t'); x['next'] = x.groupby(['country', 'Region']).L.shift(-1); x = x.dropna(subset=['next'])
    print('same region, next wave: correlation', round(x.L.corr(x.next), 3), x.groupby('country').apply(lambda q: round(q.L.corr(q.next), 2)).to_dict(), 'n', len(x))
    print('region sensitivity: correlation with main, median |change|')
    for v, o in pt['V'].items():
        if 'region' in o and v != 'main':
            i = np.isfinite(o['region']) & np.isfinite(L) if len(o['region']) == len(L) else None
            if i is not None:
                print(f"   {v:32s} {np.corrcoef(o['region'][i], L[i])[0, 1]:.3f}  {np.median(np.abs(o['region'][i] - L[i])):.3f}  sd ratio {np.std(o['region'][i]) / np.std(L[i]):.2f}")
    print('\n== urban over rural: everywhere, and within regions')
    u, us = base['urban_rural'], np.nanstd(B['urban_rural'], axis=0, ddof=1)
    print(pd.DataFrame(np.column_stack([np.exp(u[:, 0]), us[:, 0], np.exp(u[:, 1]), us[:, 1]]), index=st.cts, columns=['all', 'se', 'within', 'se']).round(3).to_string())

    print('\n== purchased food per head, before and after regional prices')
    G, M = pt['gain']
    G = pd.DataFrame(G, columns=GAINS, index=st.cts)
    for a_, b_ in (('gini', 'gini_real'), ('varlog', 'varlog_real'), ('between', 'between_real')):
        i, j = GAINS.index(a_), GAINS.index(b_)
        G['d_' + a_ + '_se'] = np.nanstd(B['gain'][:, :, j] - B['gain'][:, :, i], axis=0, ddof=1)
    rk = R.assign(nom=M, real=M / np.exp(L)).dropna(subset=['nom', 'real'])
    rk['a'], rk['b'] = (rk.groupby(CT)[c].rank() for c in ('nom', 'real'))
    has = np.isfinite(st.hh.hh_spend_pc.to_numpy(float)) & (st.hh.region.to_numpy() >= 0)
    G['households'] = pd.Series(has).groupby(st.hh.ct.to_numpy()).mean().to_numpy()      # share of sampled households in this block
    G['ranks_changed'] = rk.groupby(CT).apply(lambda q: (q.a != q.b).mean()); G['spearman'] = rk.groupby(CT).apply(lambda q: q.a.corr(q.b))
    print(G.round(4).to_string()); print('means', G.mean().round(4).to_dict())
    print('means, waves with 90% of households or more', int((G.households >= .9).sum()), G[G.households >= .9].mean().round(4).to_dict())
    step = (rk.a - rk.b).abs(); print('of the regions that change rank, share by one place at most', round((step[step > 0] <= 1).mean(), 2))
    for k, name in (('gain_raw', 'raw regional medians'), ('gain_side', 'region x urban or rural'), ('gain_district', 'Malawi districts')):
        if pt[k] is not None:
            z = pd.DataFrame(pt[k][0], columns=GAINS, index=st.cts)
            print(name, z.mean().round(4).to_dict(), ' share of between-place variance removed', (1 - z.between_real / z.between).groupby(level=0).mean().round(2).to_dict())
    print('share of between-region variance removed, by country', (1 - G.between_real / G.between).groupby(level=0).mean().round(2).to_dict(), ' largest rank change', rk.assign(z=(rk.a - rk.b).abs()).groupby(CT).z.max().to_dict())
    o = D['own'].groupby(CT)[['lines', 'measured']].sum()
    print('own-produced and received lines with a measured quantity', (o.measured / o.lines).round(2).to_dict())

    print('\n== split halves')
    H = np.load(WORK / 'halves.npy'); n1, n2 = st.C, len(L)
    cut = {'country level': (slice(0, n1), basic(B['country'], base['country'])[2]), 'region / national': (slice(n1, n1 + n2), rse),
           'region / national, raw medians': (slice(n1 + n2, n1 + 2 * n2), np.nanstd(B['raw'], axis=0, ddof=1)), 'region level': (slice(n1 + 2 * n2, None), basic(B['region_level'], base['region_level'])[2])}
    for name, (s, e) in cut.items():
        d = H[:, 0, s] - H[:, 1, s]
        i = np.isfinite(d).all(0) & (e > 0)
        inside = np.abs(d[:, i]) <= 1.645 * 2 * e[i]
        rr = [np.corrcoef(h[0, s][i], h[1, s][i])[0, 1] for h in H]
        print(f'{name:32s} inside the 90% range {inside.mean():.3f} (worst split {inside.mean(1).min():.3f});  median |difference| {np.median(np.abs(d[:, i])):.3f};  correlation of halves {np.mean(rr):.2f}')
    d = np.abs(H[:, 0, n1:n1 + n2] - H[:, 1, n1:n1 + n2]) <= 3.29 * rse
    print('   region / national, by country', pd.Series(np.where(rse > 0, d.mean(0), np.nan)).groupby(R.country).mean().round(3).to_dict())
    print('\nfiles:', len(C), 'country-waves', len(R), 'region-waves', len(g), 'group rows', len(q), 'food price rows')


# ------------------------------------------------------------------ second index between countries
def resample(a):
    """National prices P and spending S of the draws of `boot` (same seeds, same draws) or, with seed 0, of `halves`."""
    st, out = pd.read_pickle(WORK / 'study.pkl'), []
    if a.seed:
        rng = np.random.default_rng([20261224, a.seed])
        for _ in range(a.draws):
            mult, mw = bootstrap(st, rng)
            out.append((mult, mw, rng.exponential(size=st.F)))
    else:
        rng = np.random.default_rng(777)
        out = [(m, m.astype(float), np.ones(st.F)) for _ in range(a.splits) for m in halves(st, rng)]
    PS = [st.national(st.cells['region'].prices(m[st.L.cluster]), st.spending('region', w)) for m, w, _ in out]
    np.savez(WORK / f'ps_{a.seed:03d}.npz', P=np.stack([p for p, _ in PS]), S=np.stack([s for _, s in PS]), ef=np.stack([o[2] for o in out]))
    print('seed', a.seed, 'samples', len(out), flush=True)


def common_basket(P, S, names, ef=1.):
    """One weight per food, the same for every wave, on the foods a wave prices: the mean over countries of its spending share."""
    many = pd.DataFrame(np.isfinite(P)).groupby(names).any().sum().to_numpy() >= 2
    W = shares(np.where(np.isfinite(P) & many, S, 0.))
    basket = pd.DataFrame(W).groupby(names).mean().mean().to_numpy()
    return shares(np.where(W > 0, basket, 0.) * ef)


def between_levels(P, S, names, ef=1.):
    x = robust(P, common_basket(P, S, names, ef))
    return x - x.mean()


def between(a):
    st, pt = pd.read_pickle(WORK / 'study.pkl'), pd.read_pickle(WORK / 'point.pkl')
    base, mid = pt['V']['main'], year_mid(st.cts, st.D['date'])
    k = np.nonzero((mid >= WINDOW[0]) & (mid <= WINDOW[1]))[0]
    cts = st.cts[k]
    names = cts.get_level_values(0).str.replace('GhanaLSS|GhanaSPS', 'Ghana', regex=True).to_numpy()      # two surveys, one country
    P, S = base['P'][k], base['S'][k]
    W, x = common_basket(P, S, names), between_levels(P, S, names)
    first = base['country'][k] - base['country'][k].mean()
    f = [np.load(p) for p in sorted(WORK.glob('ps_*.npz')) if p.stem != 'ps_000']
    f = {n: np.concatenate([z[n] for z in f]) for n in ('P', 'S', 'ef')}
    B = np.array([between_levels(p[k], s[k], names) for p, s in zip(f['P'], f['S'])])
    BF = np.array([between_levels(p[k], s[k], names, e) for p, s, e in zip(f['P'], f['S'], f['ef'])])
    lo, hi, se = basic(B, x)
    lof, hif, sef = basic(BF, x)
    out = cts.to_frame(index=False).assign(level=np.exp(x), lo90=np.exp(lof), hi90=np.exp(hif), lo90_sampling=np.exp(lo), hi90_sampling=np.exp(hi),
        n_foods=(W > 0).sum(1), spend_cover=np.where(W > 0, S, 0).sum(1) / st.all_food[k], year_mid=mid[k], level_first=np.exp(first))
    out.to_parquet(a.out / 'levels_between.parquet', index=False)

    pd.set_option('display.width', 220, 'display.max_columns', 40, 'display.max_rows', 400)
    print('draws', len(B), ' waves', len(k), ' countries', len(set(names)), ' foods', int((W > 0).any(0).sum()))
    print(out.round(3).to_string())
    print('median se: clusters', np.median(se).round(4), ' foods too', np.median(sef).round(4))
    print('against the first index: rms', np.sqrt(np.mean((x - first) ** 2)).round(3), ' largest', np.abs(x - first).max().round(3))
    z = np.load(WORK / 'ps_000.npz')
    H = np.array([between_levels(p[k], s[k], names) for p, s in zip(z['P'], z['S'])]).reshape(-1, 2, len(k))
    d = H[:, 0] - H[:, 1]
    print('halves: splits', len(H), ' inside the 90% range', np.mean(np.abs(d) < 1.645 * 2 * se).round(3), ' median difference', np.median(np.abs(d)).round(4))
    print('\n== franc zone, 1 = geometric mean of its countries in that round')
    year = np.where(mid[k] < 2020.5, '2018-19', '2021-22')
    for r in ('2018-19', '2021-22'):
        j = np.nonzero(cts.get_level_values(0).isin(ZONE) & (year == r))[0]
        rel = lambda v: v[..., j] - v[..., j].mean(-1, keepdims=True)
        (l, h, _), (ls, hs, _) = basic(rel(BF), rel(x)), basic(rel(B), rel(x))
        print(pd.DataFrame(dict(round=r, country=cts.get_level_values(0)[j], rel=rel(x), lo90=l, hi90=h, lo90_sampling=ls, hi90_sampling=hs, first=rel(first))
              ).set_index(['round', 'country']).pipe(np.exp).round(3).to_string())
        n, m = 0, 0
        for u, p in enumerate(j):
            for q in j[u + 1:]:
                g, e, es = x[p] - x[q], *(np.std(b[:, p] - b[:, q], ddof=1) for b in (BF, B))
                both = int(((W[p] > 0) & (W[q] > 0)).sum())
                m += abs(g) > 1.645 * es
                n += 1
                if abs(g) > 1.645 * e:
                    print(f'   {names[p]} / {names[q]}: {np.exp(g):.3f} [{np.exp(g - 1.645 * e):.3f}, {np.exp(g + 1.645 * e):.3f}], {both} shared foods')
        print('   pairs', n, ' beyond the range from clusters alone', m)


def main():
    p = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    p.add_argument('step', choices=['prep', 'point', 'boot', 'halves', 'write', 'resample', 'between'])
    p.add_argument('--lines', nargs='+', default=['household_lines.parquet'])
    p.add_argument('--raw', nargs='+', default=['.', 'rest'])
    p.add_argument('--seed', type=int, default=0)
    p.add_argument('--draws', type=int, default=50)
    p.add_argument('--splits', type=int, default=40)
    p.add_argument('--refit', type=int, default=8)
    p.add_argument('--work', type=Path, default=WORK, help='folder of intermediate files')
    p.add_argument('--out', type=Path, default=Path('.'), help='folder of the output parquet files')
    a = p.parse_args()
    globals()['WORK'] = a.work
    warnings.simplefilter('ignore')
    dict(prep=prep, point=point, boot=boot, halves=split, write=write, resample=resample, between=between)[a.step](a)


if __name__ == '__main__':
    main()
