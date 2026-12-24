"""The 260 Uganda households of the panel-link audit whose former head heads the later household but which get a new id, after the repair.

Rows: results/audit_260.csv, from results/head_policy_splits.csv.gz of research/panel-link-audit-20261224 at 0076fe927 (Uganda, takes_id True,
linked0 False).  Writes results/reconciliation_260.csv and results/agsec_only_2018_19.csv; prints the counts.  Run from this directory with
PYTHONPATH on the checkout.
"""
import collections
import pandas as pd
import links as L

audit = pd.read_csv('results/audit_260.csv', dtype=str)
new, a, b = L.crosswalk('AB', 'head+', 'head')
old = L.COMMITTED
raw_of = lambda ids, w: {ids.get(w, {}).get(h, h): h for h in L.RAW[w]}
A, B = a.set_index('h'), b.set_index('id')

# ---- households of 2018-19 on the farm cover (AGSEC1) and not on the household cover (GSEC1), which is what the crosswalk reads
ag = L.read('2018-19/Data/AGSEC1.dta')
ag = ag.assign(h=L.text(ag.hhid), t0=L.text(ag.t0_hhid))
only = ag[~ag.h.isin(set(L.RAW['2018-19']))]
r18 = L.R18.assign(h=L.text(L.R18.hhid), k=L.text(L.R18.pid_unps))
r15 = L.R15[~L.R15.h2q7.isin(L.GONE)].assign(id=lambda d: d.h.map(dict(zip(L.C15.h, L.C15.id))))
at, one = r15.groupby('p').id.agg(set).to_dict(), r15.drop_duplicates('p').set_index('p')
head15 = r15[r15.h2q4 == 1].drop_duplicates('id').set_index('id').p
claims = collections.Counter(L.text(L.C18.t0_hhid))
follow = dict(zip(L.text(L.C19.hhidold), L.text(L.C19.hhid)))
in_audit = set(audit[audit.t1 == '2018-19'].i1)
rows = []
for r in only.itertuples():
    q = r18[r18.h == r.h]
    known = q[q.k.isin(at)]
    from_t0 = known[known.k.map(lambda k: r.t0 in at[k]).astype(bool)]
    most = collections.Counter(i for k in known.k for i in at[k]).most_common(1)
    f = head15.get(r.t0, '')
    here = q[q.k == f] if f else q.iloc[:0]
    is15 = r.t0 in L.RAW['2015-16']
    rows.append(dict(raw_2018_19=r.h, t0_hhid=r.t0, in_2015_16=is15, people=len(q), with_number=int((q.k != '').sum()), found_2015_16=len(known),
                     from_t0=len(from_t0), most_common=most[0][0] if most else '', former_head=f, former_head_here=len(here) > 0,
                     former_head_heads=bool((here.h2q4 == 1).any()), sex_agrees=sum(one.h2q3[k] == v for k, v in zip(from_t0.k, from_t0.h2q3)),
                     age_0_5_later=sum(0 <= v - one.h2q8[k] <= 5 for k, v in zip(from_t0.k, from_t0.h2q8)), also_claimed_on_GSEC1=claims[r.t0],
                     served_2015_16_before=old['2015-16'].get(r.t0, r.t0) if is15 else '',
                     served_2015_16_repaired=new['2015-16'].get(r.t0, r.t0) if is15 else '', follow_2019_20=follow.get(r.h, ''),
                     in_audit=r.h in in_audit))
S = pd.DataFrame(rows)
S.to_csv('results/agsec_only_2018_19.csv', index=False)
AG = dict(zip(only.h, only.t0))

# ---- the 260, one line each
out = []
for r in audit.itertuples():
    h0, h1 = raw_of(old, r.t0).get(r.i0), raw_of(old, r.t1).get(r.i1)
    if r.t1 == '2018-19':
        on_cover = h1 is not None
        out.append((r.t0, r.t1, h0, r.i1, new[r.t0].get(h0, h0), r.i1, False, 'only on AGSEC1, which the crosswalk does not read'
                    if not on_cover and AG.get(r.i1) == h0 else 'CHECK'))
        continue
    n0, n1 = new.get(r.t0, {}).get(h0, h0), new.get(r.t1, {}).get(h1, h1)
    T = {'2013-14': A, '2015-16': B}.get(r.t1)
    was = r.i0 == r.i1
    out.append((r.t0, r.t1, h0, h1, n0, n1, n0 == n1, 'same id before and after' if was and n0 == n1 else 'linked by the repair' if n0 == n1 else
                f'{T.loc[h1].action}: keeps {T.loc[h1].prev or "no link"}; {T.loc[h1].found} people known, {T.loc[h1].from_true} from {T.loc[h1].true or "nobody"}'))
D = pd.DataFrame(out, columns='from_round to_round earlier later earlier_served later_served one_id why'.split())
D.to_csv('results/reconciliation_260.csv', index=False)
print(D.groupby(['from_round', 'to_round', 'one_id']).size().to_string())
print('\nstill without the earlier id, other than 2018-19:')
print(D[~D.one_id & (D.to_round != '2018-19')].to_string(index=False))

q = S[S.in_audit]
print('\n2018-19 households on AGSEC1 only:', len(S), 'name a 2015-16 household:', int(S.in_2015_16.sum()), '; of the audit:', len(q))
print(q[['people', 'found_2015_16', 'from_t0', 'former_head_here', 'former_head_heads', 'also_claimed_on_GSEC1']].sum().to_dict(),
      't0_hhid is the most common home', int((q.t0_hhid == q.most_common).sum()), 'followed in 2019-20', int((q.follow_2019_20 != '').sum()))
r18['t0'] = r18.h.map({**dict(zip(L.text(L.C18.hhid), L.text(L.C18.t0_hhid))), **AG})
m = r18[pd.Series([k in at and t in at[k] for k, t in zip(r18.k, r18.t0)], index=r18.index)]
m = m.assign(s0=m.k.map(one.h2q3), a0=m.k.map(one.h2q8), ag=m.h.isin(set(only.h)), audit=m.h.isin(in_audit))
for name, z in (('linked on GSEC1', m[~m.ag]), ('the audit households', m[m.audit]), ('the other AGSEC1-only', m[m.ag & ~m.audit])):
    s, d = z[z.h2q3.notna() & z.s0.notna()], (z.h2q8 - z.a0).dropna()
    print(f'{name}: {len(z)} people; sex agrees {(s.h2q3 == s.s0).mean():.1%} of {len(s)}; age 0-5 years later {d.between(0, 5).mean():.1%} of {len(d)}')

print('\nkept recorded links with nobody known, whose former head is found in another household (a suggestion, not applied):')
for step, T in (('A', a), ('B', b)):
    k = T[(T.action == 'keep') & (T.found == 0) & (T.recorded != '')]
    found = [(h, p, sorted(L.head_in(p, step))) for h, p in zip(k.h, k.prev) if L.head_in(p, step) - {h}]
    print(' step', step, 'nobody known:', len(k), 'former head elsewhere:', len(found), found)
