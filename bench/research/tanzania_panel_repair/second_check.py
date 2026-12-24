"""Second check with each round's own sex and age (not the producer's person number), chains through turnover, heads."""
from repair import *
old=served(U)
B['hh']=list(zip(B.t,B.r_hhid)); YR=dict(zip(W,(2008.8,2010.8,2012.8,2014.9,2019.1,2020.9)))
ros={k:[(s[:1].upper(),float(a)) for s,a in zip(g.hb_02,pd.to_numeric(g.hb_04,errors='coerce')) if a==a] for k,g in B.groupby('hh')}
def agree(a,b,tol=2):   # greedy one-to-one match: same sex, age advanced by the gap within tol years; members old enough to exist in a
    gap=YR[b[0]]-YR[a[0]]; x=sorted(ros.get(a,[]),key=lambda z:z[1]); y=sorted([z for z in ros.get(b,[]) if z[1]>=gap-1],key=lambda z:z[1]); n=0; y=list(y)
    for s,g in x:
        c=[z for z in y if z[0]==s and abs(z[1]-g-gap)<=tol]
        if c: y.remove(min(c,key=lambda z:abs(z[1]-g-gap))); n+=1
    m=min(len(x),n+len(y)); return n,m
import random; random.seed(1)
def rate(pairs):
    q=[agree(a,b) for a,b in pairs]; q=[(n,m) for n,m in q if m]; return len(q),round(sum(n for n,m in q)/max(1,sum(m for n,m in q)),3)
for name in ('cut','add'):
    N=json.load(open(D+f'../out/updated_ids_{name}.json')); nw=served(N)
    def adj(sv):
        by=C.defaultdict(dict); [by[i].__setitem__(t,h) for (t,h),i in sv.items()]
        return {((x,m[x]),(y,m[y])) for m in by.values() for x,y in zip(sorted(m),sorted(m)[1:]) if y in W[:4]}
    o,n=adj(old),adj(nw); cut={p for p in o-n if not share(*p)}; new=n-o
    pool=sorted(o&n); 
    print(name,'cut links',len(cut),'sex-age agreement',rate(cut),'| links new',len(new),rate(new),'| links kept',rate(pool),'| same rounds paired at random',rate([(a[0],b[1]) for a,b in zip(pool,random.sample(pool,len(pool))) if a[0][0]<b[1][0]]))
    for lo,hi in ((W[1],W[2]),(W[2],W[3])):
        f=lambda S:[p for p in S if p[0][0]==lo and p[1][0]==hi]; print('   ',lo,hi,'cut',rate(f(cut)),'new',rate(f(new)),'kept',rate(f(pool)))
    hi=[(p,agree(*p)) for p in cut if agree(*p)[0]>=2]; print('   cut links where two or more persons agree by sex and age',len(hi),[(a[1],b[1],s) for (a,b),s in hi][:12])
    lo=[(p,agree(*p),share(*p)) for p in new if agree(*p)[0]==0]; print('   new links where none agree',lo)
    # links with nobody shared that remain, not consecutive: is every step between them a link that shares someone?
    by=C.defaultdict(dict); [by[i].__setitem__(t,h) for (t,h),i in nw.items()]; bad=0; tot=0
    for i,m in by.items():
        ts=sorted(m)
        for x,y in itertools.combinations(ts,2):
            if share((x,m[x]),(y,m[y]))==0:
                tot+=1; st=[t for t in ts if x<=t<=y]; bad+=not all(share((p,m[p]),(q,m[q])) for p,q in zip(st,st[1:]))
    print('   nobody-shared pairs left',tot,'of which not explained by a chain of links that each share someone',bad)
    # heads
    head=B[B.hb_05=='HEAD'].drop_duplicates('hh').set_index('hh').UPI.to_dict(); at={(t,u):(t,h) for t,h,u in zip(B.t,B.r_hhid,B.UPI)}; c=C.Counter(); L_=[]
    hold={(t,i):(t,h) for (t,h),i in nw.items()}
    for r in (R3,R4):
        for h in byt[r]:
            k=(r,h)
            if old[k]==nw[k]: continue
            for i,w_ in ((nw[k],'new'),(old[k],'freed')):
                p=max([q for q in ((t,hold[(t,i)][1]) for t in W[:W.index(r)] if (t,i) in hold)],default=None)
                if p is None: continue
                loc=at.get((r,head.get(p))); now=hold.get((r,i))
                if loc is None: c[(r,w_,'head not interviewed')]+=1
                elif loc==now: c[(r,w_,'head is in the holder')]+=1
                else: c[(r,w_,'head elsewhere')]+=1; L_.append((r,i,p[1],'holder now',now and now[1],'head in',loc[1],nw[loc],share(p,loc)))
    print('   heads',dict(c)); [print('     ',x) for x in sorted(set(L_))]
# can the producer's person file alone name the previous household?
diff=[]
for r,pr in ((R3,W[1]),(R4,R3)):
    for h in byt[r]:
        k=(r,h); p=par.get(k); s=sharers(k,pr) if k in P else []
        if p and s and s[0][0]!=p[1]: diff.append((r,h,p[1],s[:3]))
ch={(r,h) for n in ('cut','add') for r,h in pd.read_csv(D+f'../out/changed_{n}.csv',dtype=str)[['round','raw_id']].itertuples(index=False)}
print('recorded previous household is not the one sharing most persons',len(diff),'among changed households',[d for d in diff if (d[0],d[1]) in ch])
