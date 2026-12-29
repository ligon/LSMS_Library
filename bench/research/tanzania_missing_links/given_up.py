"""Pairs of households that share a person, had one id, and no longer have (results/links_given_up.csv), and how many households can be
followed.  Three crosswalks: 48d407485 (before), fe9f356b1 (change 1), the checkout (change 2).  2019-20 and 2020-21 people are looked up
in the 2008-15 roster by household and member number."""
from simulate import *; import itertools,sys
sv=lambda u:{k:u.get(k[0],{}).get(k[1],k[1]) for k in ser}
M={'before':sv(crosswalk('48d407485')),'change 1':ser,'change 2':sv(json.load(open(T+'_/updated_ids.json')))}
# One person numbering for all six rounds.  UPI of the 2019-20 key is the uniform panel's only for people seen by 2012-13, and the 2020-21 key has
# another numbering, so a person of either is looked up in the uniform roster by (round, household, member number); see results/person_keys.txt.
LINE={}
for r,h,u,l in zip(b['round'],tx(b.r_hhid),b.UPI,pd.to_numeric(b.r_id,errors='coerce')):
    if not pd.isna(l) and not pd.isna(u): LINE[(W[int(r)-1],h,int(l))]=int(u)
P6={k:set(v) for k,v in P.items()}; note=collections.Counter()
def add(f,own,t,links):
    d=rd(f); d=d[tx(d[own]).fillna('')!='']; cols=[(w,tx(d[h]).fillna(''),pd.to_numeric(d[m],errors='coerce')) for w,h,m in links]
    for n,h in enumerate(tx(d[own])):
        us={LINE.get((w,hh.iloc[n],int(m.iloc[n]))) for w,hh,m in cols if hh.iloc[n] and not pd.isna(m.iloc[n])}; miss=None in us; us-={None}
        note[t,'numbers found',len(us),'one lookup failed' if miss else '']+=1; P6.setdefault((t,h),set()).update(us or {f'{t} {h} {n}'}) if len(us)<2 else sys.exit(f'{t} {h}: {us}')
add('2019-20/Data/npssdd.panel.key.dta','sdd_hhid','2019-20',[(w,f'y{n}_hhid',f'indidy{n}') for n,w in enumerate(W,1)])
add('2020-21/Data/npsy5.panel.key.dta','y5_hhid','2020-21',[(W[3],'y4_hhid','indidy4')])
def common(a,k): return P6[a]&P6[k]
def ids(m):
    d=collections.defaultdict(dict)
    for k,i in m.items(): d[i][k[0]]=k
    return d
D={n:ids(m) for n,m in M.items()}; pr={n:{(a,k) for v in d.values() for a,k in itertools.combinations(sorted(v.values()),2)} for n,d in D.items()}
def rule(a,k,step):
    if step=='change 1': return 'change 1: nobody in common with the household that last had the id'
    if k in MOVED: return 'change 2: the id follows the head of 0502-001 (2014-15) to 0503-001-001 (2019-20)'
    q=k
    while True:                                             # the household, or the one it follows, whose head headed another household
        p=next((x for x in hp if x[1]==q),None)
        if p and M['change 1'][p[0]]!=M['change 1'][q]: return f"change 2: the id follows the head of {p[0][1]} ({p[0][0]}) to {q[1]} ({q[0]})"
        e=[x for t,x in D['change 1'][M['change 1'][q]].items() if t<q[0] and t>a[0]]
        if not e: return 'change 2: the id went to another household with its head'
        q=max(e)
MOVED={('2019-20','0503-001-001'):'its head headed 0502-001 in 2014-15; decided 2026-12-24',('2019-20','0502-001-002'):'the head of 0502-001 has taken the id to 0503-001-001; decided 2026-12-24'}
NAMED={'0771-001','1604-001','1605-001','0414-001'}                 # variant C of the plan; all other cuts are variant B
DECIDED=[x for i in (1,2) for x in decided_pairs(W[i],W[i+1]) if M['change 1'][x[0]]!=M['change 1'][x[1]]]      # the eight of 2026-12-24
variant=lambda a,k,step:'' if step=='change 1' else 'moved head' if k in MOVED else 'C' if rule(a,k,step).split(' to ')[1].split(' ')[0] in NAMED else 'B'
hp=[x for i in (1,2) for x in head_pairs(W[i],W[i+1])]+DECIDED; print('same number of the head, other sex or age, linked by decision',len(DECIDED),DECIDED)
with open(OUT+'/links_given_up.csv','w',newline='') as f:
    w=csv.writer(f,lineterminator='\n'); w.writerow(['cut_by','variant','rule','earlier_round','earlier_raw_id','later_round','later_raw_id','shared_id_before','earlier_id_now','later_id_now','persons_shared','persons_earlier','persons_later','shared_persons_UPI'])
    n=collections.Counter()
    for old,step in (('before','change 1'),('change 1','change 2')):
        for a,k in sorted(pr[old]-pr[step]):
            c=common(a,k)
            if not c: n[step,a[0],k[0],'nobody shared']+=1; continue
            n[step,a[0],k[0],'SHARES']+=1; size=lambda x:len(P6[x])
            w.writerow([step,variant(a,k,step),rule(a,k,step),*a,*k,M[old][a],M['change 2'][a],M['change 2'][k],len(c),size(a),size(k),' '.join(map(str,sorted(c)))])
for x,v in sorted(n.items()): print(v,x)
back=[(a,k) for a,k in pr['before']-pr['change 1'] if (a,k) in pr['change 2']]; print('pairs cut by change 1 that have one id again',len(back))
print('\nHOUSEHOLDS THAT CAN BE FOLLOWED: ids served in every one of the rounds (of these, somebody in common at each step)')
EXT=W+['2019-20']
for rs in ([*W[:3]],[*W],EXT,[*W[1:3]],[*W[1:]],EXT[1:],[*W[2:]],EXT[2:],[W[3],'2019-20'],[W[3],'2020-21']):
    o=[]
    for n_,d in D.items():
        x=[v for v in d.values() if all(t in v for t in rs)]; o.append(f"{n_} {len(x)} ({sum(all(common(v[s],v[t]) for s,t in zip(rs,rs[1:])) for v in x)})")
    print(' to '.join([rs[0],rs[-1]]),len(rs),'rounds |',' | '.join(o))
print('\nids by number of rounds they are served in',{n_:dict(sorted(collections.Counter(len(v) for v in d.values()).items())) for n_,d in D.items()})
print('households',{t:sum(k[0]==t for k in ser) for t in ALL},'2014-15 Extended',sum(k[0]==W[3] and k in prev or False for k in COV))
# The final list of changed ids, relative to change 1, with the 2019-20 persons compared too.
why={(r['round'],r['raw_id']):r['reason'].replace('; named case','; it held an id of another 2008-09 or 2010-11 household') for r in csv.DictReader(open(OUT+'/changed_ids_C.csv'))}
for t,h in [k for k in ser if M['change 1'][k]!=M['change 2'][k] and k not in why]: why[t,h]='head of the household before, by its number and another member (sex or age of the head differs); decided 2026-12-24' if (t,h) in {k for _,k in DECIDED} else 'follows its earlier household'
why.update(MOVED); ch=[k for k in ser if M['change 1'][k]!=M['change 2'][k]]; assert set(ch)==set(why)
def with_(k,step):
    o=[(x,common(*sorted((x,k)))) for x in sorted(D[step][M[step][k]].values()) if x!=k]
    return '; '.join(f"{x[0]} {x[1]}: {len(c)}" for x,c in o)
with open(OUT+'/changed_ids.csv','w',newline='') as f:
    w=csv.writer(f,lineterminator='\n'); w.writerow(['round','raw_id','old_served_id','new_served_id','reason','persons_shared_with_other_rounds_under_old_id','persons_shared_with_other_rounds_under_new_id'])
    for k in sorted(ch): w.writerow([*k,M['change 1'][k],M['change 2'][k],why[k],with_(k,'change 1'),with_(k,'change 2')])
print('\nchanged ids',len(ch),dict(sorted(collections.Counter(k[0] for k in ch).items())),collections.Counter(why[k] for k in ch))
print('\nHOUSEHOLDS WHOSE HEAD HEADED ONE OF THE ROUND BEFORE (sex and age agree), and with the same id')
for i in (0,1,2):
    q=head_pairs(W[i],W[i+1]); print(W[i],'to',W[i+1],len(q),{n_:sum(m[a]==m[k] for a,k in q) for n_,m in M.items()},'| new under change 2',sum(M['change 1'][a]!=M['change 1'][k] and M['change 2'][a]==M['change 2'][k] for a,k in q))
print('\nPAIRS WITH ONE ID, and how many of them share nobody (one person numbering for all rounds)')
nx={n_:{(a,k) for v in d.values() for a,k in zip(sorted(v.values()),sorted(v.values())[1:])} for n_,d in D.items()}
for t0,t1 in itertools.combinations(ALL,2):
    o=[f"{n_}: next {len(x)} ({sum(not common(*y) for y in x)}), over a round {len(z)} ({sum(not common(*y) for y in z)})" for n_ in M for x,z in [([y for y in nx[n_] if y[0][0]==t0 and y[1][0]==t1],[y for y in pr[n_]-nx[n_] if y[0][0]==t0 and y[1][0]==t1])]]
    if any('next 0 (0), over a round 0' not in x for x in o): print(t0,'to',t1,'|',' | '.join(o))
new=pr['change 2']-pr['change 1']; print('new pairs of change 2',len(new),'share nobody',sorted((a[0],a[1],k[0],k[1]) for a,k in new if not common(a,k)))
