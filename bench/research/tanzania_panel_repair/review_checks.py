"""1. Do rounds 1-4 judged on the uniform panel's person number alone give the same crosswalk?  2. The cut links where people agree on sex and age.
3. Ids that end while members of the last holder were interviewed."""
import truth, repair as RP
from repair import *
from second_check import agree, ros
full={v:repair(U,add=v=='add')[0] for v in ('cut','add')}
def share_upd(a,b):
    if a[0] in W[:4] and b[0] in W[:4]: return len(P.get(a,set())&P.get(b,set()))
    return share(a,b)
keep=RP.share; RP.share=share_upd
only={v:RP.repair(U,add=v=='add')[0] for v in ('cut','add')}; RP.share=keep
print('same crosswalk on the uniform panel person number alone',{v:only[v]==full[v] for v in full})
print('cover households with no roster row',{t:sum((t,h) not in P for h in byt[t]) for t in W[:4]})
old=served(U); nw=served(full['cut']); by=C.defaultdict(dict); [by[i].__setitem__(t,h) for (t,h),i in old.items()]
cut=[((x,m[x]),(y,m[y])) for m in by.values() for x,y in zip(sorted(m),sorted(m)[1:]) if y in W[:4] and not share((x,m[x]),(y,m[y]))]
two=[(p,agree(*p)) for p in cut if agree(*p)[0]>=2]; print('consecutive links cut',len(cut),'with two or more agreeing on sex and age',len(two))
geo={(t,h):(c,'/'.join(z)) for t,h,c,*z in zip(A.t,A.r_hhid,A.clusterid,A.ha_01_1,A.ha_02_1)}
def show(k):
    b=B[(B.t==k[0])&(B.r_hhid==k[1])]
    return f"   {k[0]} {k[1]:>16} region/district {geo[k][1]} cluster {geo[k][0]} previous {par.get(k,('','none'))[1]} |"+' '.join(f"{s[:1]}{'' if a!=a else int(a)}{'*' if r=='HEAD' else ''}({m})" for s,a,r,m in zip(b.hb_02,pd.to_numeric(b.hb_04,errors='coerce'),b.hb_05,b.hb_06))
for (a,b),(n,m) in sorted(two): print(f"{n} of {m}; same region and district {geo[a][1]==geo[b][1]}; same cluster {geo[a][0]==geo[b][0]}"); print(show(a)); print(show(b))
for v in full:
    s=served(full[v]); hold=C.defaultdict(dict); [hold[i].__setitem__(t,h) for (t,h),i in s.items()]; o=[]
    for i in {old[(r,h)] for r in (R3,R4) for h in byt[r] if old[(r,h)]!=s[(r,h)]}:
        q=[t for t in hold.get(i,{}) if t in W[:4]]
        if not q: continue
        last=(max(q),hold[i][max(q)])
        for r in W[W.index(last[0])+1:4]:
            for h,n in sharers(last,r): o.append((i,last,'members in',r,h,n,s[(r,h)]))
    print(v,'ids that end while members were interviewed',len({x[0] for x in o})); [print('  ',x) for x in sorted(o)]
