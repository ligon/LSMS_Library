"""Both variants: ids changed, links added and lost, and the evidence for every changed id."""
from repair import *
import sys
pd.set_option('display.width',280); pd.set_option('display.max_columns',40); pd.set_option('display.max_rows',500); pd.set_option('display.max_colwidth',90)
OUT=D+'../out/'; os.makedirs(OUT,exist_ok=True)
old=served(U); UNT=lambda a,b:share(a,b)
def links(sv):
    by=C.defaultdict(dict)
    for (t,h),i in sv.items():
        assert t not in by[i],('two households, one id',t,i,h,by[i].get(t)); by[i][t]=h
    rows=[]
    for i,m in by.items():
        ts=sorted(m)
        for a,b in itertools.combinations(ts,2): rows.append((a,b,not any(a<x<b for x in ts),i,m[a],m[b],share((a,m[a]),(b,m[b]))))
    return pd.DataFrame(rows,columns='t0 t1 adj i raw0 raw1 common'.split())
def summary(a): return a.assign(nobody=a.common.eq(0),nokey=a.common.isna()).groupby(['t0','t1']).agg(links=('i','size'),nobody=('nobody','sum'),nokey=('nokey','sum'))
a0=links(old); res={'now':summary(a0)}
for name,add in (('cut',False),('add',True)):
    N,log=repair(U,add=add); nw=served(N); a1=links(nw); res[name]=summary(a1)
    why={(a,b):e for a,b,c,d,e in log}
    byo,byn=C.defaultdict(list),C.defaultdict(list)
    for k,i in old.items(): byo[i].append(k)
    for k,i in nw.items(): byn[i].append(k)
    ev=lambda by,i,k:'; '.join(f"{t} {h}: {share(min(k,(t,h)),max(k,(t,h)))}" for t,h in sorted(by[i]) if t!=k[0])
    ch=pd.DataFrame([dict(round=t,raw_id=h,old_served_id=old[(t,h)],new_served_id=nw[(t,h)],reason=why[(t,h)],persons_shared_with_other_rounds_under_old_id=ev(byo,old[(t,h)],(t,h)),persons_shared_with_other_rounds_under_new_id=ev(byn,nw[(t,h)],(t,h))) for t,h in H if old[(t,h)]!=nw[(t,h)]])
    ch['for_ruling']=ch.raw_id.eq('0771-001').map({True:'members recorded as new match the earlier holder: link may be genuine',False:''})
    ch.to_csv(OUT+f'changed_{name}.csv',index=False); json.dump(N,open(OUT+f'updated_ids_{name}.json','w'),indent=1)
    print('=====',name,len(ch),ch['round'].value_counts().sort_index().to_dict()); print(ch.groupby(['round','reason']).size().to_string())
    k=['t0','t1','raw0','raw1']; m=a0.merge(a1,on=k,how='outer',suffixes=('_0','_1'),indicator=True)
    L0=m[m._merge=='left_only']; L1=m[m._merge=='right_only']
    f=lambda x,s:x.assign(kind=x['common_'+s].map(lambda c:'no key' if pd.isna(c) else 'nobody' if c==0 else 'shares'),adj=x['adj_'+s].astype(bool)).groupby(['t0','t1','adj','kind']).size().unstack(fill_value=0)
    print('links removed\n',f(L0,'0').to_string()); print('links added\n',f(L1,'1').to_string() if len(L1) else 'none')
    x=L0[L0.common_0.gt(0)]; x.to_csv(OUT+f'right_links_lost_{name}.csv',index=False); print('right links lost',len(x),'adjacent',int(x.adj_0.astype(bool).sum())); 
    if name=='cut': print(x[['t0','t1','i_0','raw0','raw1','common_0']].to_string())
    z=a1[a1.common.eq(0)]; z.to_csv(OUT+f'nobody_left_{name}.csv',index=False); print('links with nobody shared that stay, adjacent',int(z.adj.sum())); 
    y=L1[L1.common_1.eq(0)]; print('NEW links with nobody shared\n',y[['t0','t1','i_1','raw0','raw1']].to_string() if len(y) else 'none')
print(pd.concat(res,axis=1).fillna(0).astype(int).to_string())
