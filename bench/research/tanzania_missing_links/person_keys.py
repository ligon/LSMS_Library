"""How far the person numbers of the two individual panel keys agree with UPI of the uniform panel (upd4_hh_b), row by row through
(round, household, member number)."""
from common import *
L={(W[int(r)-1],h,int(l)):int(u) for r,h,u,l in zip(b['round'],tx(b.r_hhid),b.UPI,b.r_id) if not pd.isna(l)}
print('largest UPI by round',{t:max(max(v) for k,v in P.items() if k[0]==t) for t in W},'| rows',len(b),'distinct (round, household, member)',len(L),'members without number',int(b.r_id.isna().sum()))
for f,num,links in (('2019-20/Data/npssdd.panel.key.dta','UPI',[(w,f'y{n}_hhid',f'indidy{n}') for n,w in enumerate(W,1)]),('2020-21/Data/npsy5.panel.key.dta','upi',[(W[3],'y4_hhid','indidy4')])):
    d=rd(f); print(f,len(d),'rows')
    for w,h,m in links:
        r=[(L.get((w,x,int(y))),int(u)) for x,y,u in zip(tx(d[h]).fillna(''),pd.to_numeric(d[m],errors='coerce'),d[num]) if x and not pd.isna(y)]
        ok=[a==u for a,u in r if a]; big=[u for a,u in r if a and a==u]; print('  ',w,'people',len(r),'in the uniform roster',len(ok),'same number',sum(ok),'| largest number that agrees',max(big or [0]),'| numbers up to 27884 that do not agree',sum(a!=u and u<=27884 for a,u in r if a),'| smallest that does not',min([u for a,u in r if a and a!=u] or [0]))
N=json.load(open(T+'_/updated_ids.json')); d=rd('2019-20/Data/npssdd.panel.key.dta'); S={}
for h,x,u in zip(tx(d.sdd_hhid).fillna(''),tx(d.y4_hhid).fillna(''),d.UPI):
    if h: S.setdefault(h,set()).add(int(u))
own={N['2014-15'].get(k[1],k[1]):k for k in COV if k[0]==W[3]}; q=[(own[i],h) for h,i in N['2019-20'].items() if i in own]
print('links 2014-15 to 2019-20',len(q),'that look empty when the key\'s own UPI is compared with the uniform one',sum(not set(P[a])&S[h] for a,h in q))
