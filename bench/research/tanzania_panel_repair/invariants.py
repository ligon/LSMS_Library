from repair import *
from lsms_library.local_tools import id_walk
import lsms_library.local_tools as LT
pd.set_option('display.width',260); pd.set_option('display.max_columns',40); pd.set_option('display.max_rows',400)
import sys
N,log=repair(U,add=sys.argv[1]=='add'); old=served(U); nw=served(N)
# --- crosswalk invariants
for t in W[1:]:
    k,v=set(N[t]),list(N[t].values()); raw=set(byt[t]); print(t,'entries',len(U[t]),'->',len(k),'injective',len(v)==len(set(v)),'targets that are also keys',len(set(v)&k),'targets held raw by a household that keeps it',len((set(v)&raw)-k),'keys not households',len(k-raw))
def frame(sv=None): return pd.DataFrame({'x':1},index=pd.MultiIndex.from_tuples([(h,t) for t,h in H],names=['i','t']))
f=frame(); a=id_walk(f,N); b=id_walk(pd.DataFrame(a).copy(),N); a.attrs={}; b=id_walk(a,N)
got={(t,h):i for (t,h),i in zip([(t,h) for h,t in f.index],[None]*len(f))}
print('id_walk once equals the map',sorted(zip(a.index.get_level_values('t'),a.index.get_level_values('i')))==sorted((t,i) for (t,h),i in nw.items()),'second pass changes nothing',a.index.equals(b.index) or sorted(a.index)==sorted(b.index))
# --- true continuations by the present choice (numbered 001, share a line), linked or not, before and after
def miss(sv):
    n=C.Counter()
    for k,p in par.items():
        if k[0] in (R3,R4) and one(k) and line(p,k): n[(p[0],k[0],'linked' if sv[p]==sv[k] else 'not linked')]+=1
        if k[0] in (W[1],R3,R4) and not one(k) and line(p,k): 
            og=ORIG.get(k); hasone=any(one(q) and q[0]==k[0] for q in kids[p]); n[(p[0],k[0],'not 001: '+('ORIGINAL' if og else 'split-off')+(', no 001 sibling' if not hasone else ', has 001 sibling'))]+=1
    return n
ORIG={(W[2],h):s.startswith('ORIG') for h,s in zip(r3.y3_hhid.replace(FIX),r3.hh_a10)}; ORIG.update({(W[3],h):s.startswith('ORIG') for h,s in zip(X['exta'].y4_hhid,X['exta'].hh_a10)}); ORIG.update({(t,h):s.startswith('ORIG') for t,h,s in zip(A.t,A.r_hhid,A.ha_10) if t==W[1]})
b0,b1=miss(old),miss(nw); print(pd.DataFrame({'before':b0,'after':b1}).fillna(0).astype(int).sort_index().to_string())
# --- the wider option: every 001 continuation takes its previous household's id
F=copy.deepcopy(N); sf=lambda k:F.get(k[0],{}).get(k[1],k[1])
for r in (R3,R4):
    want={}
    for h in byt[r]:
        k=(r,h); p=par.get(k)
        if p and one(k) and line(p,k): want[k]=sf(p)
    for k,i in want.items():
        if i==k[1]: F[r].pop(k[1],None)
        else: F[r][k[1]]=i
for w in (W[4],W[5]):
    for h in list(F[w]): y=par[(w,h)][1]; F[w][h]=sf((R4,y))
fw=served(F); d=C.Counter((t for (t,h),i in fw.items() if i!=nw[(t,h)])); print('wider option: households whose id changes on top of the repair',dict(d),sum(d.values()))
dup=C.Counter((t,i) for (t,h),i in fw.items()); print('claimed twice under the wider option',sum(v>1 for v in dup.values()),[k for k,v in dup.items() if v>1][:10])
def wrong(sv):
    by=C.defaultdict(dict); [by[i].__setitem__(t,h) for (t,h),i in sv.items()]; n=C.Counter(); l=C.Counter()
    for i,m in by.items():
        ts=sorted(m)
        for x,y in zip(ts,ts[1:]): l[(x,y)]+=1; n[(x,y)]+=share((x,m[x]),(y,m[y]))in (0,None)
    return dict(l),{k:v for k,v in n.items() if v}
print('consecutive links, and those with nobody shared: now',wrong(old),'\n repair',wrong(nw),'\n wider',wrong(fw))
