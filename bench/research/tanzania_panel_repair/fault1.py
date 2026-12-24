from base import *
pd.set_option('display.width',240); pd.set_option('display.max_columns',30); pd.set_option('display.max_rows',200)
Z=pd.read_csv(D+'../links_base.csv',dtype=str); Z['common']=Z.common.astype(float)
f1=Z[(Z.t0==W[2])&(Z.t1==W[3])&(Z.map0=='False')&(Z.map1=='False')]; ref=set(X['r4a'].y4_hhid)
print(len(f1),'refresh side',f1.raw1.isin(ref).sum())
r1all=set().union(*[v for (t,_),v in L.items() if t==W[0]])
un=[h for t,h in H if t==W[2] and h not in U[W[2]]]; print('unmapped R3',len(un),'ending 001',sum(h.endswith('-001') for h in un))
r3=X['r3a'].set_index('y3_hhid'); r3.index=r3.index.map(lambda h:{'1875-105':'1877-001','2431-105':'2432-006'}.get(h,h))
q=pd.DataFrame([dict(raw=h,par=r3.hh_a09[h],st=r3.hh_a10[h],minL=min(L[(W[2],h)],key=int),nL=len(L[(W[2],h)]),r1=min(L[(W[2],h)],key=int) in r1all,anyr1=bool(L[(W[2],h)]&r1all),coll=h in set(f1.i),in5=(W[5],) and h in U[W[5]].values()) for h in un if h.endswith('-001')])
print(q.groupby(['st','r1','anyr1','coll']).size()); print(q[q.coll].head(8))
print('R2 parent suffix of those', q.par.str[-2:].value_counts().to_dict())
r1=[(t,h) for t,h in H if t==W[1]]; print('R2 households without R1 line at min UPHI',sum(min(L[k],key=int) not in r1all for k in r1),'unmapped R2',sum(h not in U[W[1]] for t,h in r1),'of which 01',sum(h not in U[W[1]] and h.endswith('01') for t,h in r1))
print(q.head(4)); 
for h in q[q.coll].raw.head(2): print(h,A[A.UPHI.isin(L[(W[2],h)])][['UPHI','t','r_hhid','ha_10','ha_09']].to_string())
# where the 50 go on
for t in (W[4],W[5]): print(t,'served id among the 50',len({served(U)[(a,h)] for a,h in H if a==t}&set(f1.i)))
