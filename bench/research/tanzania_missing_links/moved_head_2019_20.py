"""2019-20 and 2020-21: is the head of a household the head of the 2014-15 household whose id it has?  One was not, person 7962 (0503-001-001), until the
maintainer decided on 2026-12-24 that the id follows him; what that changed.  Persons come from the individual panel keys by (household, member number)."""
from common import *
N=json.load(open(T+'_/updated_ids.json')); now={k:N.get(k[0],{}).get(k[1],k[1]) for k in COV}
L={(h,int(l)):int(u) for r,h,u,l in zip(b['round'],tx(b.r_hhid),b.UPI,b.r_id) if r==4}; hd={heads(k)[0]:k for k in COV if k[0]==W[3]}
num=lambda s:pd.to_numeric(s,errors='coerce').fillna(-1).astype(int)
Q={}
for t,ros,key,h,l,rel in (('2019-20','2019-20/Data/HH_SEC_B.dta','2019-20/Data/npssdd.panel.key.dta','sdd_hhid','sdd_indid','hh_b05'),('2020-21','2020-21/Data/hh_sec_b.dta','2020-21/Data/npsy5.panel.key.dta','y5_hhid','indidy5','hh_b05')):
    r,d=rd(ros),rd(key)
    who={(a,x):(y,m) for a,x,y,m in zip(tx(d[h]).fillna(''),num(d[l]),tx(d.y4_hhid).fillna(''),num(d.indidy4)) if a}
    for a,x in zip(tx(r[h]),num(r[l])):
        Q.setdefault((t,a),set()).add(L.get(who.get((a,x)),None))
    n=collections.Counter()
    for a,x,s in zip(tx(r[h]),num(r[l]),r[rel].astype(str).str.strip().str.upper()):
        if s!='HEAD': continue
        p=hd.get(L.get(who.get((a,x)))); i=N[t].get(a,a)
        if not p: n['head headed no 2014-15 household']+=1; continue
        n['same id' if i==now[p] else 'other id']+=1
        if i!=now[p]: print('   OTHER',t,a,i,'head headed',p,now[p])
    print(t,dict(n))
def table(m19):
    s={**now,**{k:m19.get(k[1],N[k[0]].get(k[1],k[1])) if k[0]=='2019-20' else N[k[0]].get(k[1],k[1]) for k in Q}}; by=collections.defaultdict(dict)
    for k,i in s.items(): assert k[0] not in by[i],(i,k); by[i][k[0]]=k
    A=['2008-09','2010-11','2012-13','2014-15','2019-20']; people=lambda k:(set(P[k]) if k in P else Q[k])-{None}
    c={A[a]+' to 2019-20':sum(all(t in x for t in A[a:]) for x in by.values()) for a in range(4)}
    pairs={(x[t],x['2019-20']) for x in by.values() if '2019-20' in x for t in A[:4] if t in x and people(x[t])&people(x['2019-20'])}
    return c,pairs
WAS={'0503-001-001':'1301002003014503','0502-001-002':'13010020030145'}
c0,p0=table(WAS); c1,p1=table({})
print('ids served in every round, before',c0); print('ids served in every round, now   ',c1)
print('pairs that share a person and lost their common id',sorted(p0-p1)); print('pairs that gained one',sorted(p1-p0))
print('people of both rounds',{(a,b_):len(set(P[(W[3],a)])&Q[('2019-20',b_)]) for a in ('0502-001','0503-001') for b_ in ('0502-001-002','0503-001-001')},'| in 2014-15',{a:len(P[(W[3],a)]) for a in ('0502-001','0503-001')},'| of the people in 2019-20, in the uniform roster',{b_:len(Q[('2019-20',b_)]-{None}) for b_ in WAS})
for i in ('13010020030145','1301002003014503'): print(i,'served to',[(k[0],k[1]) for k in sorted({**now,**{k:N[k[0]].get(k[1],k[1]) for k in Q}}) if {**now,**{k:N[k[0]].get(k[1],k[1]) for k in Q}}[k]==i])
cov20=rd('2020-21/Data/hh_sec_a.dta'); cov19=rd('2019-20/Data/HH_SEC_A.dta')
for f in ('0502-001','0503-001'): print(f,'named on the covers of 2019-20',list(tx(cov19.sdd_hhid)[tx(cov19.y4_hhid)==f]),'and of 2020-21',list(tx(cov20.y5_hhid)[tx(cov20.y4_hhid)==f]))
key=rd('2020-21/Data/npsy5.panel.key.dta'); print('people of the two in the 2020-21 key',int((tx(key.y4_hhid).isin(['0502-001','0503-001'])&(tx(key.y5_hhid).fillna('')!='')).sum()))
