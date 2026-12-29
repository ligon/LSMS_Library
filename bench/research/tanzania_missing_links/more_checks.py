from simulate import *
import re,csv
six=['0842-002','0886-009','1308-107','1624-004','2706-104','3765-004']
for v in ('change 1','A','B','C'):
    new=ser if v=='change 1' else run(v)[0]; o=[]
    for t in W[2:]:
        first=set().union(*[{new[k] for k in COV if k[0]==s} for s in W[:W.index(t)]])
        r=[k for k in COV if k[0]==t and re.search(r'-s\d\d$',new[k])]; o.append((t,'rank ids',len(r),'taken over from an earlier round',sum(new[k] in first for k in r),'first used here',sum(new[k] not in first for k in r)))
        # of the newly ranked: those that share a person with a household of an earlier round that nobody continues
        prv=W[W.index(t)-1]; used={new[k] for k in COV if k[0]==t}
        x=[k for k in r if new[k] not in first and any(q[0]==prv and share(q,k) and re.search(r'-s\d\d$',new[q]) and new[q] not in used for q in COV)]; o.append(('of these, some members were in a ranked household of the round before whose id ends',len(x),[k[1] for k in x][:6]))
    print(v,*o,sep='\n   ')
    if v!='change 1': print('   raw ids of issue 2428 in the list',[r['raw_id'] for r in csv.DictReader(open(f'{OUT}/changed_ids_{v}.csv')) if r['raw_id'] in six], '1497 households',[k for k in new if k[1] in ('0627-001','0228-001','0067-001','0106-001') and new[k]!=ser[k]])
P0=pairs(ser); P1=pairs(run('A')[0]); print('A: same id, nobody shared, new',sorted((a[0],a[1],b_[0],b_[1]) for a,b_ in P1-P0 if not share(a,b_)))
