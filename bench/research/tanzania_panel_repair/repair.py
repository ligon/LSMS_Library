"""Candidate repair of the crosswalk: (new, log) = repair(U).  Uses recorded previous numbers and household lines only."""
from truth import *
import copy
R3,R4=W[2],W[3]
byt={t:[h for a,h in H if a==t] for t in W}
def one(k): return k[1].endswith('01') if k[0]==W[1] else k[1].endswith('-001')
def ancestors(k):
    out=[]
    while k in par: k=par[k]; out.append(k)
    return out
def cont(p,r):      # the present rule's choice among p's recorded children of round r: the one numbered 001, if it shares a line
    c=[k for k in kids[p] if k[0]==r and one(k) and line(p,k)]
    assert len(c)<=1; return c[0] if c else None
def follows(p,k):   # the brief's test: the link is right if the two households share a person
    return bool(share(p,k))
def repair(U, y3='Y3-', add=False):
    """add=False: cut wrong links; a household takes its true previous household's id only where that household already has a panel id.
    add=True: also where the previous household is served under its own number, which adds links the present rule leaves out."""
    new=copy.deepcopy(U); log=[]
    sid=lambda k:new.get(k[0],{}).get(k[1],k[1])
    def put(k,i,why):
        if sid(k)==i: return False
        log.append((k[0],k[1],sid(k),i,why)); 
        if i==k[1]: new[k[0]].pop(k[1],None)
        else: new[k[0]][k[1]]=i
        return True
    old=served(U); raw4=set(byt[R4])
    # may k take q's id?  Yes if q has a panel id already, or if q and k are linked now (they then move together).
    named=lambda q,k: add or sid(q)!=q[1] or old[q]==old[k]
    # own number; a 2012-13 number that another household of 2014-15 also carries is prefixed at once
    own=lambda k: y3+k[1] if k[0]==R3 and k[1] in raw4 and not follows(k,(R4,k[1])) else k[1]
    for r in (R3,R4):
        IDX={t:{h:sid((t,h)) for h in byt[t]} for t in W[:W.index(r)]}
        lastby={}
        for t in W[:W.index(r)]:
            for h,i in IDX[t].items(): lastby[i]=(t,h)
        for step in range(20):
            hold={}
            for h in byt[r]: hold.setdefault(sid((r,h)),[]).append((r,h))
            ch=0
            for i,ks in hold.items():
                p=lastby.get(i)
                for k in ks:
                    if p and k[1] in new[r] and not follows(p,k):   # mapped, and the last holder is not its ancestor
                        q=par.get(k); ok=q and one(k) and line(q,k) and named(q,k)
                        ch+=put(k,sid(q) if ok else own(k),'wrong holder: takes the id of its recorded previous household' if ok else 'wrong holder: own number')
            hold={}
            for h in byt[r]: hold.setdefault(sid((r,h)),[]).append((r,h))
            touched={x[2] for x in log if x[0]==r}|{x[3] for x in log if x[0]==r}
            for i in sorted(touched):      # an id let go, or claimed twice: its last holder's own continuation has it
                p=lastby.get(i); c=p and cont(p,r)
                if c: ch+=put(c,i,"last holder's own continuation takes it back")
                if len(hold.get(i,[]))>1:
                    for k in hold[i]:
                        if k!=c and not follows(p,k):
                            q=par.get(k); ok=q and one(k) and line(q,k) and named(q,k); ch+=put(k,sid(q) if ok else own(k),'claimed twice')
            if not ch: break
        else: raise SystemExit('no fixpoint')
    # accidental matches of a 2012-13 number with a 2014-15 id
    s4={sid((R4,h)):(R4,h) for h in byt[R4]}; used={sid((R3,h)) for h in byt[R3]}
    for h in byt[R3]:
        k=(R3,h); i=sid(k)
        if i in s4 and not follows(k,s4[i]):
            q=par[k]; j=sid(q)
            if named(q,k) and one(k) and line(q,k) and j not in used: put(k,j,'number reused in 2014-15: takes the id of its recorded previous household'); used.add(j)
            else: put(k,y3+h,'number reused in 2014-15: prefixed own number')
    # later rounds chain through 2014-15
    for w in (W[4],W[5]):
        for h,i in U[w].items():
            y=par[(w,h)][1]
            if U[R4].get(y,y)!=i: raise SystemExit(('chain',w,h,i,y))
            put((w,h),sid((R4,y)),'follows its 2014-15 household')
    # one source error: the cover of 2446-001-03 names 2450-001, its members and its own number do not
    put((W[5],'2446-001-03'),'2446-001-03','cover names a previous household none of its members lived in'); put((W[5],'2450-001-01'),sid((R4,'2450-001')),'the household its members come from')
    return new,log
