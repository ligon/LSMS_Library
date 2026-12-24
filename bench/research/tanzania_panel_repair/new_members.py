"""Members recorded as new (hb_06 9999/99999) are the only ones who could be earlier members under a new person number.
For every link cut in rounds 1-4: do the later household's NEW members match the earlier holder's members on sex and age?"""
from repair import *
from second_check import YR
old=served(U)
by=C.defaultdict(dict); [by[i].__setitem__(t,h) for (t,h),i in old.items()]
def ros(k,new=None):
    b=B[(B.t==k[0])&(B.r_hhid==k[1])]; q=[(s[:1],a,r,m,u) for s,a,r,m,u in zip(b.hb_02,pd.to_numeric(b.hb_04,errors='coerce'),b.hb_05,b.hb_06,b.UPI)]
    return q if new is None else [z for z in q if (z[3] in ('9999','99999'))==new]
rows=[]
for m in by.values():
    for x,y in zip(sorted(m),sorted(m)[1:]):
        if y not in W[:4]: continue
        a,b=(x,m[x]),(y,m[y])
        if share(a,b): continue
        gap=YR[y]-YR[x]; nw_=[z for z in ros(b,True) if z[1]>=gap-1]; left=list(ros(a)); n=0
        for s,g,*_ in nw_:
            c=[z for z in left if z[0]==s and abs(g-z[1]-gap)<=1.5]
            if c: left.remove(min(c,key=lambda z:abs(g-z[1]-gap))); n+=1
        rows.append((n,len(nw_),a,b))
rows.sort(key=lambda r:-r[0]); print('new members old enough, matching the earlier holder on sex and age',C.Counter(r[0] for r in rows)); [print('  ',r) for r in rows if r[0]>=2]
print('--- family of 0771-001')
r1='07010080050024'; f=[(W[0],r1)]
for k in f: f+=[q for q in kids[k] if q not in f and q[0] in W[:4]]
for k in f: print(k,'now',old[k],'previous',par.get(k,('',''))[1],'lines',sorted(map(int,L[k])),'|',' '.join(f"{u}:{s}{'' if a!=a else int(a)} {r}({m})" for s,a,r,m,u in ros(k)))
