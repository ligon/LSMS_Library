"""Suffix 001 (01) against member 1 of the household on the cover, and what the crosswalk of the checkout does with the households where they disagree."""
from common import *
N=json.load(open(T+'_/updated_ids.json')); now={k:N.get(k[0],{}).get(k[1],k[1]) for k in COV}; one=lambda k:heads(k)[0]
L={(W[int(r)-1],h,int(l)):int(u) for r,h,u,l in zip(b['round'],tx(b.r_hhid),b.UPI,b.r_id)}; L_={(w,h,u):l for (w,h,l),u in L.items()}
for t in W[1:]:
    q=[(k,prev[k]) for k in COV if k[0]==t and k in prev]; suf=lambda k:k[1][14:]=='01' if t==W[1] else k[1].endswith('-001')
    x=[(k,p) for k,p in q if suf(k)!=(L.get((*p,1)) in P[k])]; print(f'\n{t}: covers that name a household {len(q)}, suffix and member 1 disagree {len(x)}: with 001 {sum(suf(k) for k,_ in x)}, without {sum(not suf(k) for k,_ in x)}')
    if t==W[1]: continue
    by={}; [by.setdefault(now[k],[]).append(k) for k in COV if k[0]<t]; hd={one(k):k for k in COV if k[0]==W[W.index(t)-1]}
    for k,p in sorted(x):
        m1=L.get((*p,1)); where=[z[1] for z in COV if z[0]==t and m1 in P[z]]; last=max(by.get(now[k],[('',None)])); h=hd.get(one(k))
        print(f"  {k[1]} ({status[k][:8]}) cover {p[1]}, {share(p,k)} in common of {len(P[p])} and {len(P[k])}; came as members {sorted(L_[(*p,u)] for u in P[p] if u in P[k])}; member 1 is {'the head there, ' if m1 in heads(p) else ''}now in {where or 'no household'}; own head was {'head of '+h[1] if h else 'not a head'}; change 1 id {ser[k]}, now {now[k]}, held before by {last[1]} ({share(last,k) if last[1] else '-'} in common)")
