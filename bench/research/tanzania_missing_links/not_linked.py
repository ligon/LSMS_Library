"""Households of 2012-13 and 2014-15 (Extended) without a link to the round before under the crosswalk of the checkout, and why."""
from common import *; import csv
N=json.load(open(T+'_/updated_ids.json')); now={k:N.get(k[0],{}).get(k[1],k[1]) for k in COV}; one=lambda k:heads(k)[0]
for t0,t1 in ((W[1],W[2]),(W[2],W[3])):
    held={now[k]:k for k in COV if k[0]==t0}; hd={one(k):k for k in COV if k[0]==t0}; earlier={now[k] for k in COV if W.index(k[0])<W.index(t0)}; who=collections.defaultdict(list)
    for k in COV:
        if k[0]==t0:
            for u in P[k]: who[u].append(k)
    L=[k for k in COV if k[0]==t1 and now[k] in held]; n=collections.Counter(); ex=collections.defaultdict(list)
    for k in sorted(COV):
        if k[0]!=t1 or now[k] in held: continue
        if t1==W[3] and k not in status and not any(u in who for u in P[k]): n['not on the Extended cover, nobody seen before (Refresh)']+=1; continue
        q=hd.get(one(k)); c={x for u in P[k] for x in who.get(u,())}
        if q: r='head headed '+'a household before, but sex or age disagrees'; ex[r].append((q[1],k[1],share(q,k),len(P[q]),len(P[k])))
        elif not c: r='nobody seen in the round before'+(', id of an older household' if now[k] in earlier else '')
        elif one(k) in who: r='head was a member, not the head, of a household before: '+('that household was found again' if any(now[x] in {now[y] for y in COV if y[0]==t1} for x in who[one(k)]) else 'that household was not found again')
        else: r='head not seen in the round before, other members were: '+('that household was found again' if any(now[x] in {now[y] for y in COV if y[0]==t1} for x in c) else 'that household was not found again')
        n[r+' | cover: '+status.get(k,'?')]+=1
    print(f'\n{t0} to {t1}: {len(L)} linked, of {sum(k[0]==t1 for k in COV)}; not linked:')
    for r,v in sorted(n.items(),key=lambda x:-x[1]): print(f'  {v:5d}  {r}')
    for r,v in ex.items(): print('   ',r,'(before, after, shared, size before, size after)',v)
    # the linked ones whose head changed, and former heads who are still members
    print('  linked, same head',sum(one(held[now[k]])==one(k) for k in L),'| linked, other head: former head still a member',sum(one(held[now[k]])!=one(k) and one(held[now[k]]) in P[k] for k in L),', former head gone',sum(one(held[now[k]]) not in P[k] for k in L))
    cont={now[k] for k in COV if k[0]==t1}; fh=[(p[1],k[1]) for u,p in hd.items() for k in COV if k[0]==t1 and u in P[k] and one(k)!=u and now[k]!=now[p]]
    print('  former head is a member (not the head) of a household with another id',len(fh),'; of these the cover says ORIGINAL',sum(status.get((t1,k))=='ORIGINAL HOUSEHOLD' for _,k in fh),'; the id is not served in',t1,sum(now[(t0,p)] not in cont for p,_ in fh))
last=collections.defaultdict(dict)
for k in COV: last[one(k)][k[0]]=k
m=sorted((x[t0],x[t1],now[x[t0]],now[x[t1]]) for t0,t1,mid in ((W[0],W[2],W[1]),(W[1],W[3],W[2]),(W[0],W[3],None)) for u,x in last.items() if t0 in x and t1 in x and (mid is None and W[1] not in x and W[2] not in x or mid and mid not in x) and now[x[t0]]!=now[x[t1]])
print('\nhead of a household again after a round (or two) without heading one, with another id',len(m)); [print('  ',x,'head seen in between',[t for t in W if x[0][0]<t<x[1][0] and any(one(x[0]) in P[k] for k in COV if k[0]==t)],'fits',fit(P[x[0]][one(x[0])],P[x[1]][one(x[0])])) for x in m]
print('\nsame head number, sex or age disagrees, and the same id (8 by decision of 2026-12-24, marked *; the others by map_08_15)'); new={(r['round'],r['raw_id']) for r in csv.DictReader(open(os.path.dirname(os.path.abspath(__file__))+'/results/changed_ids_eight.csv'))}
for t0,t1 in ((W[0],W[1]),(W[1],W[2]),(W[2],W[3])):
    hd={one(k):k for k in COV if k[0]==t0}; q=[(hd[one(k)],k) for k in sorted(COV) if k[0]==t1 and one(k) in hd and now[hd[one(k)]]==now[k] and not fit(P[hd[one(k)]][one(k)],P[k][one(k)])]
    print(t0,t1,len(q),[(p[1],k[1]+'*'*(k in new),f'{share(p,k)} of {len(P[p])}, {len(P[k])}',P[p][one(k)][0]+'>'+P[k][one(k)][0],round(P[p][one(k)][1]-P[k][one(k)][1])) for p,k in q] if t0!=W[0] else '')
