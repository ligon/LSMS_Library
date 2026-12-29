"""Scenarios, collisions, reused suffixes and the changed-id files.  Usage: python plan.py  (writes results/)"""
import collections
import pandas as pd
import links as L
from links import A, B, COMMITTED as OLD, MEMBERS, RAW, right, served_links, shared
pd.set_option('display.width', 220)
SC = {'A only, kept first': ('A', 'kept', True), 'A+B, kept first': ('AB', 'kept', True), 'A+B, cover order': ('AB', 'file', True), 'A+B, most members first': ('AB', 'most', True), 'final: former head first': ('AB', 'head', 'head'), 'final with two suggestions': ('AB', 'head+', 'head'), 'A+B, kept first, no missing links': ('AB', 'kept', False)}
b_all, b_adj = served_links(OLD, False), served_links(OLD); was = {l for l in b_all if right(l)}
line = lambda S: collections.Counter({True: 'right', False: 'wrong', None: 'no person known'}[right(l)] for l in S)
print('served today, consecutive', dict(line(b_adj))); print('served today, all pairs of rounds', dict(line(b_all)))
KEEP, LOST = {}, []
for n, (s, o, m) in SC.items():
    new, a, b = L.crosswalk(s, o, m); KEEP[n] = (new, a, b); aa, ad = served_links(new, False), served_links(new); lost = was - aa; strong = [l for l in lost if 2 * shared(l) >= len(MEMBERS[l[:2]])]
    print('\n##', n); print('  ids changed', {w: sum(OLD[w].get(i, i) != new[w].get(i, i) for i in RAW[w]) for w in L.LATE}, '| duplicate ids', {w: len(RAW[w]) - len({new[w].get(i, i) for i in RAW[w]}) for w in L.LATE}, '| suffixed', {w: sum('_' in new[w].get(i, i) for i in RAW[w]) for w in L.LATE})
    print('  consecutive', dict(line(ad)), '| all pairs', dict(line(aa))); now_from = {}
    for l in aa: now_from.setdefault(l[:3], l)
    print('  panel_ids.json entries', len(L.PAIRS[-1][0].data), 'against', len(L.COMMITTED_PAIRS), 'changed, added or gone', len(set(L.flat(L.PAIRS[-1][0]).items()) ^ set(L.COMMITTED_PAIRS.items())))
    for l in sorted(lost): x = now_from.get(l[:3]); LOST.append((n, *l, shared(l), len(MEMBERS[l[:2]]), len(MEMBERS[l[2:]]), l in b_adj, l in strong and l[0] >= '2011-12', x[3] if x else '', shared(x) if x else 0))
    print('  right consecutive links lost', sum(l in b_adj for l in was & b_adj - ad), '| right links lost over all pairs', len(lost), 'from 2011-12 on', sum(l[0] >= '2011-12' for l in lost), 'holding half the earlier household', len(strong), '| gained', len({l for l in aa if right(l)} - was))
    print('   of the lost, by pair, half or more:', dict(collections.Counter((l[0], l[2]) for l in strong if l[0] >= '2011-12')))
    # one suffixed id, two lineages?
    par = {('2015-16', i): ('2013-14', p) for i, p in zip(b.id, b.prev)}; par.update({('2018-19', h): ('2015-16', t) for h, t in zip(L.text(L.C18.hhid), L.text(L.C18.t0_hhid))}); par.update({('2019-20', h): ('2018-19', t) for h, t in zip(L.text(L.C19.hhid), L.text(L.C19.hhidold))})
    hold = collections.defaultdict(list)
    for w in L.LATE:
        for h in RAW[w]:
            i = new[w].get(h, h)
            if '_' in i: hold[i].append((w, h))
    def descends(x, y):
        while y in par and y[0] > x[0]: y = par[y]
        return y == x
    print('  suffixed ids', len(hold), 'used for two lineages', [(i, v) for i, v in hold.items() if any(not descends(v[k], v[k + 1]) for k in range(len(v) - 1))], '| the 8 suffixed today unchanged', all(new[w].get(h) == i for w in OLD for h, i in OLD[w].items() if '_' in i))
    parts = [L.lt._walk_partition(new[w]) for w in L.LATE]; print('  id_walk: ids on both sides', [len(p[2]) for p in parts], 'raw ids that are also targets', [len(set(RAW[w]) & p[1]) for w, p in zip(L.LATE, parts)])

LOST = pd.DataFrame(LOST, columns='scenario earlier_round earlier_raw_id later_round later_raw_id shared_people earlier_people later_people neighbouring_rounds strong now_linked_to_raw_id now_shared'.split()); LOST.to_csv('results/lost_links.csv', index=False)
print('\nlost under the proposal: strong, or between neighbouring rounds'); print(LOST[(LOST.scenario == 'A+B, kept first') & (LOST.strong | LOST.neighbouring_rounds)].drop(columns='scenario').to_string())
# ---- who gets the plain id where two households descend from one
last = {}
for w in L.EARLY:
    for h, q in L.SEEN[(L.SEEN.w == w) & L.SEEN.here].groupby('h'): last[h] = (w, q)
now = L.R13[L.R13.pold != ''].drop_duplicates('pold').set_index('pold').h
def former_head(x):
    q = last[x][1]; p = q.p[q.rel == 1]; return now.get(p.iloc[0], 'not found') if len(p) else 'none listed'
rows = []
for T, step in ((A, 'A'), (B, 'B')):
    c = T[T.verdict.isin(['keep', 'relink'])].assign(x=lambda d: d.true.where(d.verdict == 'relink', d.recorded)); c = c[c.x.isin(c.x[c.x.duplicated(keep=False)])]
    holder_today = {(OLD['2013-14' if step == 'A' else '2015-16'].get(i, i)): h for i, h in zip(T.h if step == 'A' else T.id, T.h)}
    for x, g in c.groupby('x'):
        if step == 'A': w0, mem = last[x][0], set(last[x][1].p); n = {h: len(mem & set(L.R13.pold[L.R13.h == h])) for h in g.h}; head = former_head(x); tid = x
        else:
            q = L.R13[L.R13.h == x]; w0, mem = '2013-14', set(q.p); n = {h: len(mem & set(L.R15.p[L.R15.h == h])) for h in g.h}; hd = q.p[q.h2q4 == 1]; z = L.R15.h[L.R15.p.isin(hd)]; head = z.iloc[0] if len(z) else 'not found'; tid = OLD['2013-14'].get(x, x)
        kept = g.h[g.verdict == 'keep']; first = kept.iloc[0] if len(kept) else g.h.iloc[0]
        rows.append(dict(step=step, previous=x, last_round=w0, members=len(mem), served_that_id_today=holder_today.get(tid, '-'), claimants=' '.join(f'{h}({v[0]},{n[h]})' for h, v in zip(g.h, g.verdict)), plain_id_kept_first=first, plain_id_cover_order=g.h.iloc[0], most_members=max(n, key=n.get), former_head_in=head))
C = pd.DataFrame(rows); C.to_csv('results/collisions.csv', index=False); print('\ncollisions (k kept, r relinked; number = members of the previous household)'); print(C.to_string())
for s in 'AB':
    c = C[C.step == s]; print(s, 'collisions', len(c), '| cover order differs from kept first', (c.plain_id_kept_first != c.plain_id_cover_order).sum(), '| former head elsewhere: kept first', ((c.plain_id_kept_first != c.former_head_in) & c.former_head_in.str.startswith('H')).sum(), 'cover order', ((c.plain_id_cover_order != c.former_head_in) & c.former_head_in.str.startswith('H')).sum(), '| most members elsewhere: kept first', (c.plain_id_kept_first != c.most_members).sum(), 'cover order', (c.plain_id_cover_order != c.most_members).sum())

# ---- changed ids
inv = lambda T, k: dict(zip(T[k], T.action))
def changes(n):
    new, a, b = KEEP[n]; gives_way = {i for T, k in ((a, 'h'), (b, 'id')) for i in T[k][T.prev.duplicated() & T.prev.notna() & (T.prev != '') & (T.action == 'keep')]}; ia, ib = inv(a, 'h'), inv(b, 'id'); ra, rb = a.set_index('h'), b.set_index('id'); out = []
    for w in L.LATE:
        for i in RAW[w]:
            o, x = OLD[w].get(i, i), new[w].get(i, i)
            if o == x: continue
            act = ia[i] if w == '2013-14' else ib[i] if w == '2015-16' else 'none'
            cl = {'relink': 'wrong link replaced', 'missing link': 'missing link added', 'no earlier id': 'wrong link dropped, no earlier id'}.get(act, 'follows its parent'); r = (ra if w == '2013-14' else rb).loc[i] if act in ('relink', 'missing link', 'no earlier id') else None
            if i in gives_way: cl = 'right link kept, gives the plain id to another: suffix'
            out.append((w, i, o, x, cl + (', shares the household with another: suffix' if '_' in x and act != 'none' and act != 'keep' else ''), *((r.recorded, r.true, r['size'], r.found, r.from_recorded, r.from_true, r.seen) if r is not None else ('',) * 7)))
    return pd.DataFrame(out, columns='round raw_id old_served_id new_served_id class recorded_previous true_previous people people_found from_recorded from_true true_last_seen'.split())
for n, f in (('A+B, kept first', 'changed_ids.csv'), ('A only, kept first', 'changed_ids_step_A_only.csv'), ('A+B, cover order', 'changed_ids_cover_order.csv'), ('A+B, most members first', 'changed_ids_most_members.csv'), ('final: former head first', 'changed_ids_final.csv'), ('final with two suggestions', 'changed_ids_final_suggested.csv')):
    c = changes(n); c.to_csv('results/' + f, index=False); print('\n', f, len(c)); print(c.groupby(['round', 'class']).size().unstack(0, fill_value=0).to_string())
