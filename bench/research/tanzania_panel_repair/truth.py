"""Recorded previous household of every household; children lists; present served ids."""
from base import *
FIX={'1875-105':'1877-001','2431-105':'2432-006'}   # UPD notes p. 14
HS=set(H); sv=served(U)
par={}   # (t,h) -> (t',h') by the number the survey recorded
for t,h in H:
    if t==W[1]: par[(t,h)]=(W[0],h[:14])
r3=X['r3a']; 
for h,p in zip(r3.y3_hhid.replace(FIX),r3.hh_a09): par[(W[2],h)]=(W[1],p)
for h,p in zip(X['exta'].y4_hhid,X['exta'].hh_a09.replace(FIX)):
    if (W[2],p) in HS: par[(W[3],h)]=(W[2],p)
for h,p in zip(X['s19a'].sdd_hhid,X['s19a'].y4_hhid):
    if p: par[(W[4],h)]=(W[3],p)
for h,p in zip(X['s20a'].y5_hhid,X['s20a'].y4_hhid):
    if p: par[(W[5],h)]=(W[3],p)
assert all(v in HS for v in par.values()), [ (k,v) for k,v in par.items() if v not in HS][:5]
def share(a,b):
    n=[len(p[a]&p[b]) for p in (P,PS,P5) if a in p and b in p]
    return max(n) if n else None
def upi(a,b): return len(P[a]&P[b]) if a in P and b in P else None
kids=C.defaultdict(list)
for k,p in par.items(): kids[p].append(k)
def line(a,b): return len(L.get(a,set())&L.get(b,set()))
def sharers(a,t):  # households of round t that share a person with a, most first
    out={}
    for q in (P,PS,P5):
        if a in q:
            for (tt,h),s in q.items():
                if tt==t and s&q[a]: out[h]=max(out.get(h,0),len(s&q[a]))
    return sorted(out.items(),key=lambda x:-x[1])
