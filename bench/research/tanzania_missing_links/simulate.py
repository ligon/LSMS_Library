"""Change 2, simulated on the crosswalk of change 1.  Each household that is headed by the one head of a household of the round before
takes that household's id.  Variants: A only households that hold an id nobody held before; B also those that hold an older ancestor's
id; C also the four named households."""
from common import *; import csv,sys
OUT=os.path.join(os.path.dirname(os.path.abspath(__file__)),'results')
NAMED={(W[2],'0771-001'),(W[2],'1604-001'),(W[2],'1605-001'),(W[3],'0414-001')}
y4={}
for t,f,c in (('2019-20','2019-20/Data/HH_SEC_A.dta','sdd_hhid'),('2020-21','2020-21/Data/hh_sec_a.dta','y5_hhid')):
    d=rd(f); y4.update({(t,h):(W[3],p) for h,p in zip(tx(d[c]),tx(d.y4_hhid)) if isinstance(p,str)})
    for h in tx(d[c]): ser[(t,h)]=U.get(t,{}).get(h,h)
LATE=[k for k in ser if k[0] in ALL[4:]]; s4={ser[k]:k for k in COV if k[0]==W[3]}
def run(variant):
    new=dict(ser); why={}; kind={}
    for t in W[2:]:
        n=W.index(t); last={}
        for s in W[:n]: last.update({ser[k]:k for k in COV if k[0]==s})
        now=[k for k in COV if k[0]==t]
        par={k:last[ser[k]] for k in now if ser[k] in last}
        for p,k in head_pairs(W[n-1],t):
            q=par.get(k)
            if q==p: continue
            g='C' if k in NAMED else 'B' if q and new[q]!=new[p] else 'A' if not q else None
            if g and g<=variant: par[k]=p; why[k]=p; kind[k]=g
        for k in now:
            if k in par: new[k]=new[par[k]]
    for k in LATE:
        q=s4.get(ser[k])
        if q: new[k]=new[q]
    return new,why,kind
def links(new):
    """pair of rounds -> (links to the last holder of the id, of these nobody shared), over 2008-09 to 2014-15"""
    o={}
    last={}
    for t in W:
        ks=[k for k in COV if k[0]==t]
        for k in ks:
            if new[k] in last: a=o.setdefault((last[new[k]][0],t),[0,0]); a[0]+=1; a[1]+=not share(last[new[k]],k)
        last.update({new[k]:k for k in ks})
    return {k:tuple(v) for k,v in sorted(o.items())}
def pairs(new):
    d=collections.defaultdict(list)
    for k in COV: d[new[k]].append(k)
    return {(a,b_) for v in d.values() for a in v for b_ in v if a[0]<b_[0]}
def main():
    P0=pairs(ser); print('change 1',links(ser)); R={}
    for v in 'ABC':
        new,why,kind=run(v); R[v]=new; ch=[k for k in new if new[k]!=ser[k]]; c=collections.Counter(k[0] for k in ch); print(f'\n{v}: linked by the head',dict(collections.Counter((k[0],kind[k]) for k in why)),'\n   ids that change',dict(sorted(c.items())),'total',len(ch)); print('  ',links(new))
        for t in ALL:
            ids=[new[k] for k in new if k[0]==t]; assert len(ids)==len(set(ids)),(t,[i for i,n in collections.Counter(ids).items() if n>1][:5])
        P1=pairs(new); L=[x for x in P0-P1 if share(*x)]; G=[x for x in P1-P0 if share(*x)]; print('   pairs of households with one id that share a person: lost',dict(collections.Counter((a[0],b_[0]) for a,b_ in L)),'gained',dict(collections.Counter((a[0],b_[0]) for a,b_ in G)),'new pairs sharing nobody',dict(collections.Counter((a[0],b_[0]) for a,b_ in P1-P0 if not share(a,b_))))
        print('   Y3- ids left',sum(new[k].startswith('Y3-') for k in COV if k[0]==W[2]),'of',sum(ser[k].startswith('Y3-') for k in COV if k[0]==W[2]),'| 2010-11 and earlier changed',sum(k[0] in W[:2] for k in ch))
        with open(f'{OUT}/changed_ids_{v}.csv','w',newline='') as f:
            w=csv.writer(f); w.writerow(['round','raw_id','old_served_id','new_served_id','reason','persons_shared_with_other_rounds_under_old_id','persons_shared_with_other_rounds_under_new_id'])
            m0,m1=collections.defaultdict(list),collections.defaultdict(list)
            for k in new: m0[ser[k]].append(k); m1[new[k]].append(k)
            sh=lambda k,ks:'; '.join(f'{x[0]} {x[1]}: {share(x,k) if x in P and k in P else "no common key"}' for x in sorted(ks) if x[0]!=k[0])
            T0={'A':'head of the household before; held an id of no earlier household','B':'head of the household before; held the id of an older household','C':'head of the household before; named case'}
            for k in sorted(ch): w.writerow([k[0],k[1],ser[k],new[k],T0[kind[k]] if k in kind else 'follows its earlier household',sh(k,m0[ser[k]]),sh(k,m1[new[k]])])
    return R
if __name__=='__main__': main()
