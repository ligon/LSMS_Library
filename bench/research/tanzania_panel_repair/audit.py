from base import *
pd.set_option('display.width',220); pd.set_option('display.max_columns',30); pd.set_option('display.max_rows',200)
print('households', C.Counter(t for t,_ in H), 'dups', len(H)-len(set(H)))
print('roster households without cover', {t:len({h for (a,h) in P if a==t}-{h for (a,h) in L if a==t}) for t in W[:4]}, 'cover without roster',{t:len({h for (a,h) in L if a==t}-{h for (a,h) in P if a==t}) for t in W[:4]})
print('map sizes',{t:len(m) for t,m in U.items()}, 'keys not households',{t:len([k for k in m if (t,k) not in set(H)]) for t,m in U.items()})
sv=served(U); by=C.defaultdict(lambda:C.defaultdict(list))
for (t,h),i in sv.items(): by[i][t].append(h)
print('two raw households one served id in a round', C.Counter(t for i,m in by.items() for t,l in m.items() if len(l)>1))
def common(a,b):  # persons shared, best key available
    out={}
    for n,p in (('upi',P),('sdd',PS),('y5',P5)):
        if a in p and b in p: out[n]=len(p[a]&p[b])
    return out
rows=[]
for i,m in by.items():
    for a,b in itertools.combinations(sorted(m),2):
        ha,hb=m[a][0],m[b][0]; c=common((a,ha),(b,hb))
        rows.append(dict(t0=a,t1=b,i=i,raw0=ha,raw1=hb,map0=sv[(a,ha)]!=ha,map1=sv[(b,hb)]!=hb,adjacent=not any(a<x<b for x in m),line=len(L.get((a,ha),set())&L.get((b,hb),set())) if b in W[:4] else None,**c))
Z=pd.DataFrame(rows); Z['common']=Z[['upi','sdd','y5']].max(axis=1); Z.to_csv(D+'../links_base.csv',index=False)
g=Z.groupby(['t0','t1','adjacent'])
print(g.agg(links=('i','size'),mapped_none=('map0',lambda x:int((~x&~Z.loc[x.index,'map1']).sum())),no_person=('common',lambda x:int((x==0).sum())),untestable=('common',lambda x:int(x.isna().sum())),upi0=('upi',lambda x:int((x==0).sum())),sdd0=('sdd',lambda x:int((x==0).sum())),line0=('line',lambda x:int((x==0).sum()))).to_string())
print('raw strings shared between rounds', {(a,b):len({h for t,h in H if t==a}&{h for t,h in H if t==b}) for a,b in itertools.combinations(W,2)})
n=Z[(Z.common==0)]; print(pd.crosstab([n.t0,n.t1,n.adjacent],[~n.map0&~n.map1,n.i.str.contains('-s')]).to_string())
