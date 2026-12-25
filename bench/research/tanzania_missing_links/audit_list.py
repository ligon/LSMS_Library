"""The audit's 977 households (head_policy_splits.csv.gz at 0076fe927), one row each: what change 1 did, and what each variant here does."""
from simulate import *; import subprocess,gzip,io
git=lambda x:subprocess.check_output(['git','-C',T+'../../..','show',x])
base=json.loads(git('48d407485:lsms_library/countries/Tanzania/_/updated_ids.json')); sb={k:base.get(k[0],{}).get(k[1],k[1]) for k in ser}; back={(k[0],v):k for k,v in sb.items()}
aud=[r for r in csv.DictReader(io.StringIO(gzip.decompress(git('0076fe927:bench/research/panel_links/results/head_policy_splits.csv.gz')).decode())) if r['country']=='Tanzania' and r['takes_id']=='True' and r['linked0']=='False']
R={v:run(v)[0] for v in 'ABC'}; rows=[]; seen=set()
def state(p,k):
    if ser[p]==ser[k]: return 'linked by change 1'
    return next((f'linked by {v}' for v in 'ABC' if R[v][p]==R[v][k]),'not linked')
for r in aud:
    p,k=back[r['t0'],r['i0']],back[r['t1'],r['i1']]; seen.add((p,k)); rows.append(('audit',p,k))
for a,b_ in zip(W[1:],W[2:]):
    rows+=[('not in the audit list',p,k) for p,k in head_pairs(a,b_) if ser[p]!=ser[k] and (p,k) not in seen]
with open(OUT+'/head_links.csv','w',newline='') as f:
    w=csv.writer(f); w.writerow(['list','earlier_round','earlier_raw_id','later_round','later_raw_id','id_before_change_1_earlier','id_before_change_1_later','id_after_change_1_earlier','id_after_change_1_later','persons_shared','status'])
    for l,p,k in sorted(rows,key=lambda x:(x[2],x[1])): w.writerow([l,*p,*k,sb[p],sb[k],ser[p],ser[k],share(p,k) if p in P and k in P else '',state(p,k)])
print(len(aud)); [print(n,x) for x,n in sorted(collections.Counter((l,k[0],state(p,k)) for l,p,k in rows).items())]
# the suffix rule of the plan for change 1: a 001 household whose cover names a household with another id
s1=lambda k:k[1].endswith('01') if len(k[1])==16 else k[1].endswith('-001')
for t0,t1 in zip(W[1:],W[2:]):
    held={ser[k] for k in COV if k[0]==t1}; H={(p,k) for p,k in head_pairs(t0,t1) if ser[p]!=ser[k] and ser[p] not in held}
    S={(prev[k],k) for k in COV if k[0]==t1 and s1(k) and k in prev and ser[prev[k]]!=ser[k] and ser[prev[k]] not in held}
    print(t1,'suffix rule',len(S),'head rule',len(H),'both',len(H&S),'| only suffix: former head is a member, not head',sum(heads(p)[0] in P[k] and heads(p)[0] not in heads(k) for p,k in S-H),'of',len(S-H),'| only head: not a 001 household',sum(not s1(k) for p,k in H-S),'the cover names another household',sum(prev.get(k)!=p for p,k in H-S),'| the earlier household is a split-off served under its own number',sum(not s1(p) and ser[p]==p[1] for p,k in H))
