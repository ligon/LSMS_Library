"""The variant chosen on 2026-12-24: collisions, missing links, dropped links and checks.  Run after plan.py and evidence.py.
Usage: python final.py [head | head+]   (head+ = with the two suggestions of the ledger, section 12)"""
import collections, sys
import pandas as pd
import links as L
from links import A, B, COMMITTED as OLD, RAW, head_in
pd.set_option('display.width', 250, 'display.max_columns', 30, 'display.max_colwidth', 70)
MODE = sys.argv[1] if len(sys.argv) > 1 else 'head'; TAG = '' if MODE == 'head' else '_suggested'
new, a, b = L.crosswalk('AB', MODE, 'head'); kept_first, ka, kb = L.crosswalk('AB', 'kept', True)
print('step A', a.action.value_counts().to_dict(), '\nstep B', b.action.value_counts().to_dict())
served = lambda ids, w, i: ids[w].get(i, i)
# 1. collisions
rows = []
for s, T, K, w in (('A', a, ka, '2013-14'), ('B', b, kb, '2015-16')):
    raw = dict(zip(T.h, T.h if s == 'A' else T.id)); t = T[T.prev.notna() & (T.prev != '')]
    for x, g in t[t.prev.duplicated(keep=False)].groupby('prev', sort=True):
        n = -g.n; f = g.iloc[0]; hd = head_in(x, s); why = 'former head' if f['head'] else 'right link' if (g.action == 'keep').any() else 'most members'
        k = K[K.prev == x]; plain = served(new, w, raw[f.h]); assert '_' not in plain.replace(served(new, '2013-14', x) if s == 'B' else x, ''), (x, plain)
        rows.append(dict(step=s, earlier_household=x, claimants=' '.join(f'{h}({c[0]},{m}{",head" if d else ""})' for h, c, m, d in zip(g.h, g.action, n, g['head'])), plain_id_to=f.h, decided_by=why, former_head_in=' '.join(sorted(hd)) or 'not found', right_link_first_would_give=k.h.iloc[0] if len(k) else '', served_ids=' '.join(served(new, w, raw[h]) for h in g.h)))
C = pd.DataFrame(rows); C['differs'] = C.plain_id_to != C.right_link_first_would_give; C.to_csv(f'results/collisions_final{TAG}.csv', index=False); print('\ncollisions (k right link, r replaced, m missing link; people of the earlier household)'); print(C.to_string())
# 2. missing links
M = pd.read_csv('results/missing_links.csv'); now = {'A': set(a.h[a.action == 'missing link']), 'B': set(b.h[b.action == 'missing link'])}
for s, T in (('A', a), ('B', b)):
    m = M[M.step == s]; print('\nmissing links', s, len(now[s]), 'new against the first list', T[(T.action == 'missing link') & ~T.h.isin(m.raw_h)][['h', 'true', 'from_true', 'size']].values.tolist()); z = m[~m.raw_h.isin(now[s])]; print(z.to_string())
# 3. dropped links
d = a[a.action == 'no earlier id']; print('\ndropped', len(d), d.h.tolist()); print('served id is the own number', all(served(new, '2013-14', h) == h for h in d.h), '| step B', [(i, served(new, '2015-16', i)) for i in b.id[b.action == 'no earlier id']], '| later households under that id', [(h, w, i) for h in d.h for w in L.LATE[1:] for i in RAW[w] if served(new, w, i) == h])
print('earlier household of a dropped link: who carries it now', {h: a.h[a.prev == t].tolist() for h, t in zip(d.h, d.true)})
# 4. does every id kept across a round belong to a descendant?
par = {('2013-14', h): p for h, p in zip(a.h, a.prev) if p}; par.update({('2015-16', i): p for i, p in zip(b.id, b.prev) if p}); par.update({('2018-19', h): t for h, t in zip(L.text(L.C18.hhid), L.text(L.C18.t0_hhid))}); par.update({('2019-20', h): t for h, t in zip(L.text(L.C19.hhid), L.text(L.C19.hhidold))})
for n, ids in (('final', new), ('control: the ids served today against the new links', OLD)):
    bad = []; seen = {}
    for w in L.EARLY: seen.update({h: (w, h) for h in RAW[w]})
    for w in L.LATE:
        cur = {served(ids, w, h): h for h in RAW[w]}; assert len(cur) == len(RAW[w])
        for i, h in cur.items():
            if i in seen:
                v, h0 = seen[i]; p, u = par.get((w, h)), w
                while p is not None and p != h0 and (L.ROUNDS[L.ROUNDS.index(u) - 1], p) in par and L.ROUNDS.index(u) - 1 > L.ROUNDS.index(v): u = L.ROUNDS[L.ROUNDS.index(u) - 1]; p = par[(u, p)]
                if p != h0: bad.append((i, seen[i], (w, h), par.get((w, h))))
        seen.update({i: (w, h) for i, h in cur.items()})
    print('\n', n, 'ids carried by a household that does not descend from the last holder', len(bad), collections.Counter((x[1][0], x[2][0]) for x in bad), bad[:12])
# 5. ids this repair moves whose former head lives somewhere else in the next round
for s, T in (('A', a), ('B', b)):
    f = T[T.prev.notna() & (T.prev != '')].drop_duplicates('prev'); touched = set(T.prev[T.action.isin(['relink', 'missing link'])]); act = dict(zip(T.h, T.action)); pv = dict(zip(T.h, T.prev)); o = []; u = collections.Counter()
    for h, x, n in zip(f.h, f.prev, -f.n):
        hd = head_in(x, s)
        if hd and h not in hd: (o.append((x, h, int(n), [(k, act[k], pv[k]) for k in sorted(hd)])) if x in touched else u.update([act[sorted(hd)[0]]]))
    print('\nstep', s, 'plain id moved by the repair, former head in a household that is no claimant', len(o)); [print('  ', v) for v in o]; print('  the same for ids the repair does not touch (left to #2430): the head is now in a household with', dict(u))
# 6. the step B twins of the 17
q = b[(b.action == 'relink') & (b.from_true - b.from_recorded == 1) & ~b['head']]; print('\nstep B replaced links resting on a margin of one, not the former head', len(q)); print(q[['h', 'id', 'recorded', 'true', 'size', 'found', 'from_recorded', 'from_true']].assign(served_today=[served(OLD, '2015-16', i) for i in q.id], served_final=[served(new, '2015-16', i) for i in q.id]).to_string())
# 7. lost links
l = pd.read_csv('results/lost_links.csv', dtype=str, keep_default_na=False); l = l[l.scenario == ('final: former head first' if MODE == 'head' else 'final with two suggestions')]; print('\nlost', len(l)); print(l[(l.strong == 'True') | (l.neighbouring_rounds == 'True')].drop(columns='scenario').to_string())
