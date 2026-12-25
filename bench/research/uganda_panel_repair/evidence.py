"""Weak classes, reconciliation of counts, position rule, enumeration areas.  Usage: python evidence.py"""
import numpy as np, pandas as pd
import links as L
from links import A, B, C13, COVER, FAMILY, HOME, HOME11, R13, SEEN, family
# 1. HHID_old is the NN-th id of the family's sorted list
D = {h[1:6]: family(o) for h, o in zip(C13.h, C13.old) if o}; hit = []
for h, o in zip(C13.h, C13.old):
    if h[1:6] in D: l = sorted(FAMILY[D[h[1:6]]]); n = int(h[-2:]); hit.append((h, (l[n - 1] if n <= len(l) else '') == o))
print('position rule holds', sum(x for _, x in hit), 'of', len(hit), 'exceptions', [h for h, x in hit if not x]); size = C13.h.str[1:6].map(D).map(lambda f: len(FAMILY.get(f, ())))
A['family_ids'] = size.values; q = A[A.recorded != '']; print('families with one earlier id: relinks', (q[q.family_ids == 1].verdict == 'relink').sum(), 'of', (q.family_ids == 1).sum(), '| several: relink', (q[q.family_ids > 1].verdict == 'relink').sum(), 'keep with evidence', ((q.family_ids > 1) & (q.verdict == 'keep') & (q.found > 0)).sum(), 'keep without', ((q.family_ids > 1) & (q.verdict == 'keep') & (q.found == 0)).sum())
# 2. reconcile with the coordinator's lookup: any 2011-12 listing, no residence status
r = R13[R13.pold != '']; e = SEEN[SEEN.w == '2011-12']; anyh = e.groupby('p').h.agg(set).to_dict(); firsth = e.drop_duplicates('p').set_index('p').h
for n, f in (('any 2011-12 listing counts', lambda p, o: o in anyh[p]), ('first listing in the file', lambda p, o: firsth[p] == o), ('residence status decides', lambda p, o: HOME11.h[p] == o)):
    z = r[r.pold.isin(anyh)].merge(C13[['h', 'old']], on='h').query("old != ''"); z = z.assign(ok=[f(p, o) for p, o in zip(z.pold, z.old)]).groupby('h').ok.agg(['sum', 'size']); print(f'{n}: households with a person in 2011-12 {len(z)}, none from the recorded one {(z["sum"] == 0).sum()}, fewer than half {((z["sum"] > 0) & (2 * z["sum"] < z["size"])).sum()}')
# 3. strength of the relinks
R = A[A.verdict == 'relink'].copy(); R['margin'] = R.from_true - R.from_recorded; hd = SEEN[SEEN.here & (SEEN.rel == 1)].drop_duplicates(['w', 'h']).set_index(['w', 'h']).p; now = r.drop_duplicates('pold').set_index('pold').h
R['has_head'] = [now.get(hd.get((w, t), ''), '') == h for w, t, h in zip(R.seen, R.true, R.h)]
print('relinks', len(R), 'by margin', R.margin.value_counts().sort_index().to_dict(), '| margin 1: holds the former head', R[R.margin == 1].has_head.sum(), '| last seen', R.seen.value_counts().to_dict(), '| person found in 2011-12 none', sum(not set(r.pold[r.h == h]) & set(anyh) for h in R.h), '| ties settled by the head', R.h[R.tie].tolist())
R['rank'] = '-'; print(R[(R.margin == 1) & ~R.has_head][['h', 'recorded', 'true', 'size', 'found', 'from_recorded', 'from_true', 'seen']].to_string())
Q = B[B.verdict == 'relink']; print('step B margins', (Q.from_true - Q.from_recorded).value_counts().sort_index().to_dict(), 'recorded supplies someone', (Q.from_recorded > 0).sum())
v = A[(A.verdict == 'relink')]; w11 = [h for h in v.h if (lambda s: len(s) and (lambda c: c.get(A.recorded[A.h == h].iloc[0], 0) >= c.iloc[0])(s.value_counts()))(HOME11.h.reindex(r.pold[r.h == h]).dropna())]; print('relinks that 2011-12 listings alone would not make', w11)
print('recorded id names no 2011-12 household', (~R.recorded.isin(COVER['2011-12'].h)).sum(), 'of the relinks;', (~q.recorded.isin(COVER['2011-12'].h)).sum(), 'of all recorded')
# 4. enumeration area: is it one per family, so that no route through the old number changes it?
ea = C13.set_index('h').ea; fam_ea = pd.Series(ea.values, index=C13.h.str[1:6].map(D).values).dropna(); fam_ea = fam_ea[fam_ea.index.notna()]; print('2013-14 ea per family: max', fam_ea.groupby(level=0).nunique().max(), '| relinked households whose ea would differ through the true household', sum(ea[h] != fam_ea[family(t)] if np.isscalar(fam_ea[family(t)]) else set(fam_ea[family(t)]) != {ea[h]} for h, t in zip(R.h, R.true)))
old9 = COVER['2009-10']; has = {o for o in C13.old if o}; new, a, _ = L.crosswalk(); tru = {p for p in a.prev if p}
need = old9[old9.comm.isna() | (old9.comm.astype(str).str.strip() == '')] if old9.comm.isna().any() or (old9.comm.astype(str).str.strip() == '').any() else old9.iloc[:0]
print('2009-10 households', len(old9), 'without comm', len(need), 'named by a 2013-14 HHID_old', need.h.isin(has).sum(), 'named by a true link', need.h.isin(tru).sum(), 'only one of the two', (need.h.isin(has) != need.h.isin(tru)).sum(), 'all 2009-10 named by one of the two', (old9.h.isin(has) != old9.h.isin(tru)).sum())
# 5. counts quoted in notes and tests
c11 = COVER['2011-12'].set_index('h').comm; one = lambda s: len({(c11[t], ea[h]) for h, t in s})
rec = [(h, o) for h, o in zip(C13.h, C13.old) if o in c11.index]; nw = [(h, t) for h, t in zip(a.h, a.prev) if t in c11.index]; print('2011-12 -> 2013-14 through the number recorded', len(rec), one(rec), 'pairs; through the repaired links', len(nw), one(nw), 'pairs')
s = lambda ids, w: {ids.get(w, {}).get(h, h) for h in L.RAW[w]}
for x, y in zip(L.ROUNDS, L.ROUNDS[1:]): print('shared served ids', x, y, 'today', len(s(L.COMMITTED, x) & s(L.COMMITTED, y)), 'repaired', len(s(new, x) & s(new, y)))
# 6. checks that do not use the links: sex, age, parish, weight
g = R13[R13.pold != ''].merge(HOME11.reset_index()[['p', 'sex', 'age', 'h']].rename(columns={'p': 'pold', 'h': 'home'}), on='pold').merge(A[['h', 'verdict', 'recorded', 'true']], on='h')
for v, z in (('relink', g[g.verdict == 'relink']), ('keep', g[(g.verdict == 'keep') & (g.home == g.recorded)])):
    if v == 'relink': z = z[z.home == z.true]
    d = z.h2q8 - z.age; print(v, 'persons', len(z), 'sex agrees', round((z.h2q3 == z.sex)[z.h2q3.notna() & z.sex.notna()].mean(), 4), 'age 0-4 years later', round(d[d.notna()].between(0, 4).mean(), 4))
nm = lambda s: s.astype(str).str.upper().str.replace('[^A-Z]', '', regex=True); p11, p13 = nm(COVER['2011-12'].h1aq4).set_axis(COVER['2011-12'].h), nm(C13.h1aq4b).set_axis(C13.h)
K = A[(A.verdict == 'keep') & A.recorded.isin(p11.index)]; Z = R[R.recorded.isin(p11.index) & R.true.isin(p11.index)]; Y = Z[p11[Z.recorded].values != p11[Z.true].values]
sm = lambda a, b: round(float((p11[a].values == p13[b].values).mean()), 3); print('parish name kept: right links', len(K), sm(K.recorded, K.h), '| relinks where the two differ', len(Y), 'recorded', sm(Y.recorded, Y.h), 'true', sm(Y.true, Y.h))
m, w = COVER['2011-12'].set_index('h').mult, C13.set_index('h').wgt; lr = lambda a, b: np.log(w[b].astype(float).values / m[a].astype(float).values); mid = np.nanmedian(lr(K.recorded, K.h)); Y = Z[m[Z.recorded].values != m[Z.true].values]
with np.errstate(divide='ignore'): print('2013-14 weight against 2011-12: relinks', len(Y), 'median distance from the usual log ratio, recorded', round(np.nanmedian(np.abs(lr(Y.recorded, Y.h) - mid)), 3), 'true', round(np.nanmedian(np.abs(lr(Y.true, Y.h) - mid)), 3))
# 7. how the 215 divide
def n11(h, o): s = HOME11.h.reindex(r.pold[r.h == h]).dropna(); return 'nobody in 2011-12' if not len(s) else 'none of the recorded one' if not (s == o).any() else 'fewer than half' if 2 * (s == o).sum() < len(s) else 'half or more'
q = A[A.recorded != '']; print(pd.crosstab([n11(h, o) for h, o in zip(q.h, q.recorded)], q.verdict.values)); print('kept though nobody or a minority in 2011-12 is from the recorded household', q[(q.verdict == 'keep') & (q.found > 0) & np.array([n11(h, o) in ('none of the recorded one', 'fewer than half') for h, o in zip(q.h, q.recorded)])][['h', 'recorded', 'true', 'found', 'from_recorded', 'from_true']].values.tolist())
# 8. right links that rest only on people who had left before 2011-12
k = q[(q.verdict == 'keep') & (q.found > 0) & q.h.isin(pd.read_csv('results/collisions.csv').claimants.str.findall(r'(H\S+?)\(k').explode().dropna())]; here = set(zip(HOME11.index[HOME11.here], HOME11.h[HOME11.here]))
print('kept claimants with nobody still present there in 2011-12:', [(h, o) for h, o in zip(k.h, k.recorded) if o in p11.index and not any((p, o) in here for p in r.pold[r.h == h])])
# 9. the same independent checks for step B and for the missing links
from links import C15, R15
_, a, b = L.crosswalk(); MA, MB = a[a.action == 'missing link'], b[b.action == 'missing link']; pc13, pc15 = C13.set_index('h').h1aq4a, C15.set_index('h').parish_code
p13r = R13.drop_duplicates('p', keep=False).set_index('p'); r15 = R15.assign(home=R15.p.map(p13r.h)).merge(b[['h', 'prev', 'action']], on='h'); r15 = r15[r15.home == r15.prev]
sx = next(c for c in ('h2q3',) if c in R15); ag = next(c for c in ('h2q8',) if c in R15)
for v in ('keep', 'relink', 'missing link'):
    z = r15[r15.action == v]; d = z[ag].values - p13r.h2q8.reindex(z.p).values; ok = ~np.isnan(d.astype(float)); s0 = p13r.h2q3.reindex(z.p).values; m2 = z[sx].notna().values & ~pd.isna(s0); print('step B', v, 'persons', len(z), 'sex agrees', round((z[sx].values == s0)[m2].mean(), 4), 'age 0-4 years later', round(((d[ok] >= 0) & (d[ok] <= 4)).mean(), 4))
sp = lambda t, h: (len(h), round(float((pc13[t].values == pc15[h].values).mean()), 3)); K2, R2 = B[(B.verdict == 'keep') & (B.recorded != '')], B[B.verdict == 'relink']; Y2 = R2[pc13[R2.recorded].values != pc13[R2.true].values]
print('step B parish code kept: right links', sp(K2.recorded, K2.h), 'relinks where the two differ: recorded', sp(Y2.recorded, Y2.h), 'true', sp(Y2.true, Y2.h), '| missing links', sp(MB.prev, MB.h)); M1 = MA[MA.prev.isin(p11.index)]; print('step A missing links, parish name kept', len(M1), sm(M1.prev, M1.h))
g = R13[R13.pold != ''].merge(HOME.reset_index()[['p', 'sex', 'age', 'h', 'w']].rename(columns={'p': 'pold', 'h': 'home'}), on='pold').merge(MA[['h', 'prev']], on='h').query('home == prev and w == "2011-12"'); d = g.h2q8 - g.age; print('step A missing links, persons', len(g), 'sex agrees', round((g.h2q3 == g.sex).mean(), 4), 'age 0-4 years later', round(d.between(0, 4).mean(), 4))
# 10. how strong are the missing links?
hd13 = R13[R13.h2q4 == 1].drop_duplicates('h').set_index('h').p; at15 = R15.drop_duplicates('p').set_index('p').h; here13 = R13.groupby('h').p.agg(set)
def strength(M, step):
    rows = []
    for h, t, w0 in zip(M.h, M.prev, M.seen):
        if step == 'A': mem = set(SEEN.p[(SEEN.w == w0) & (SEEN.h == t) & SEEN.here]); mine = set(r.pold[r.h == h]); head = hd.get((w0, t), '') in mine
        else: mem = here13[t]; mine = set(R15.p[R15.h == h]); head = hd13.get(t, '') in mine
        n = len(mem & mine); rows.append((h, t, w0, n, len(mem), len(mine), head, 2 * n >= len(mem)))
    s = pd.DataFrame(rows, columns='raw_h previous last_round shared previous_people people former_head half_or_more'.split()); s.insert(0, 'step', step); return s
S = pd.concat([strength(MA, 'A'), strength(MB, 'B')]); S.to_csv('results/missing_links.csv', index=False)
for st, z in S.groupby('step'): print('missing links, step', st, len(z), 'former head', z.former_head.sum(), 'half or more of the earlier household', z.half_or_more.sum(), 'either', (z.former_head | z.half_or_more).sum(), 'one person or none', (z.shared <= 1).sum(), '| neither:', z.raw_h[~(z.former_head | z.half_or_more)].tolist())
# 11. counting only people still in the later household
for n, T, ro, hm, cov, rec in (('step A', A, R13.assign(p=R13.pold), HOME.h, C13.h, C13.old), ('step B', B, R15, L._p13.h, C15.h, B.recorded)):
    P = L.propose(ro[~ro.h2q7.isin(L.GONE)], hm, HOME.w if n == 'step A' else hm.map(lambda _: '2013-14'), cov, rec); x = T.merge(P, on='h', suffixes=('', '_p')); print(n, 'people marked left or dead in the later round', int(ro.h2q7.isin(L.GONE).sum()), '| verdicts all listed (rows) against present only (columns)'); print(pd.crosstab(x.verdict, x.verdict_p).to_string()); z = x[(x.verdict != x.verdict_p) | ((x.verdict == 'relink') & (x.true != x.true_p))]; print('  differ:', z[['h', 'recorded', 'true', 'from_recorded', 'from_true', 'verdict', 'verdict_p', 'true_p', 'from_recorded_p', 'from_true_p']].values.tolist()[:60])
