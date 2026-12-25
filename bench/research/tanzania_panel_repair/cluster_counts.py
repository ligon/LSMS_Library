from repair import *
A['cl']=A.clusterid if 'clusterid' in A else None
v={(t,h):c for t,h,c in zip(A.t,A.r_hhid,A.clusterid)}; v.update({(W[4],h):c for h,c in zip(X['s19a'].sdd_hhid,X['s19a'].clusterid)}); v.update({(W[5],h):c for h,c in zip(X['s20a'].y5_hhid,X['s20a'].clusterid)})
print('blank clusterid by round',C.Counter(t for (t,h),c in v.items() if not c))
def cnt(sv):
    by=C.defaultdict(dict); [by[t].__setitem__(i,h) for (t,h),i in sv.items()]
    out={}
    for a,b in ((W[0],W[1]),(W[1],W[2]),(W[2],W[3]),(W[3],W[4]),(W[3],W[5])):
        c=[i for i in by[a] if i in by[b]]; q=[(v[(a,by[a][i])],v[(b,by[b][i])]) for i in c]; q=[z for z in q if z[0] and z[1]]
        f,g=C.defaultdict(set),C.defaultdict(set); d=[z for z in q if z[0]!=z[1]]
        for x,y in q: f[x].add(y); g[y].add(x)
        one=sum(x!=y for x in f for y in f[x] if len(f[x])==1 and len(g[y])==1)
        out[(a,b)]=dict(linked=len(c),both=len(q),changed=len(d),one_to_one=one)
    return out
Z={'now':cnt(served(U))}
for n in ('cut','add'): Z[n]=cnt(served(json.load(open(D+f'../out/updated_ids_{n}.json'))))
for k in Z['now']: print(k,{n:Z[n][k] for n in Z})
