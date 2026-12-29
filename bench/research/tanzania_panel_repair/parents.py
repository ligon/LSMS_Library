from base import *
pd.set_option('display.width',240); pd.set_option('display.max_columns',30); pd.set_option('display.max_rows',200)
r3=X['r3a']; ext=X['exta']; r2b=X['r2b']; r3b=X['r3b']
h1={h for t,h in H if t==W[0]}; h2={h for t,h in H if t==W[1]}; h3={h for t,h in H if t==W[2]}; h4={h for t,h in H if t==W[3]}
# R2 parent
p2=r2b[r2b.hhid_2008!=''].groupby('y2_hhid').hhid_2008.agg(lambda s:C.Counter(s).most_common(1)[0][0]).to_dict()
print('R2: households',len(h2),'member-recorded parent',len(p2),'equal first 14 digits',sum(k[:14]==v for k,v in p2.items()),'several parents',int((r2b[r2b.hhid_2008!=''].groupby('y2_hhid').hhid_2008.nunique()>1).sum()), 'parent in R1', sum(v in h1 for v in p2.values()))
# R3 parent
fix={'1875-105':'1877-001','2431-105':'2432-006'}
r3['raw']=r3.y3_hhid.replace(fix); r3b['raw']=r3b.y3_hhid.replace(fix)
print('R3 covers',len(r3),'in UPD',r3.raw.isin(h3).sum(),'a09 blank',(r3.hh_a09=='').sum(),'a09 len',r3.hh_a09.str.len().value_counts().to_dict(),'a09 in R2',r3.hh_a09.isin(h2).sum(),'in R1',r3.hh_a09.isin(h1).sum())
print(r3.groupby([r3.hh_a10,r3.raw.str[-3:].eq('001')]).size())
A3=A[A.t==W[2]].drop_duplicates('r_hhid').set_index('r_hhid'); print('UPD ha_09 equals cover hh_a09', (A3.ha_09.reindex(r3.raw).values==r3.hh_a09.values).sum())
pr3=dict(zip(r3.raw,r3.hh_a09))
u=lambda a,b: len(P.get(a,set())&P.get(b,set())); l=lambda a,b: len(L.get(a,set())&L.get(b,set()))
f=lambda v:(W[1],v) if v in h2 else (W[0],v)
z=pd.DataFrame([dict(raw=k,par=v,pr=f(v)[0],known=(v in h2) or (v in h1),pers=u((W[2],k),f(v)),line=l((W[2],k),f(v))) for k,v in pr3.items()])
print(z.groupby(['known','pr']).agg(n=('raw','size'),nopers=('pers',lambda x:(x==0).sum()),noline=('line',lambda x:(x==0).sum()))); print(z[(z.pers==0)|(z.line==0)|~z.known].head(20))
# R4 EXT parent
print('EXT',len(ext),'in UPD R4',ext.y4_hhid.isin(h4).sum(),'a09 in R3',ext.hh_a09.isin(h3).sum(),'in R2',ext.hh_a09.isin(h2).sum(),'blank',(ext.hh_a09=='').sum(), ext.groupby([ext.hh_a07_2,ext.hh_a10,ext.y4_hhid.str[-3:].eq('001')]).size().to_dict())
A4=A[A.t==W[3]].drop_duplicates('r_hhid').set_index('r_hhid'); print('UPD ha_07_1',A4.ha_07_1.value_counts().to_dict(),'ha_09 eq',(A4.ha_09.reindex(ext.y4_hhid).values==ext.hh_a09.values).sum())
f4=lambda v:(W[2],v) if v in h3 else (W[1],v) if v in h2 else (W[0],v)
z4=pd.DataFrame([dict(raw=k,par=v,pr=f4(v)[0],known=f4(v)[1] in h3|h2|h1,pers=u((W[3],k),f4(v)),line=l((W[3],k),f4(v))) for k,v in zip(ext.y4_hhid,ext.hh_a09)])
print(z4.groupby(['known','pr']).agg(n=('raw','size'),nopers=('pers',lambda x:(x==0).sum()),noline=('line',lambda x:(x==0).sum()))); print(z4[(z4.pers==0)|(z4.line==0)|~z4.known].head(30))
print('R4 number ranges: ext',ext.y4_hhid.min(),ext.y4_hhid.max(),'refresh',X['r4a'].y4_hhid.min(),X['r4a'].y4_hhid.max(),'overlap of first four digits',len(set(ext.y4_hhid.str[:4])&set(X['r4a'].y4_hhid.str[:4])),'refresh all -001',X['r4a'].y4_hhid.str.endswith('-001').all(),'R3 range',min(h3),max(h3))
print('refresh households in the crosswalk',sum(k in U[W[3]] for k in X['r4a'].y4_hhid),'refresh lines shared with earlier rounds',sum(any(x in set().union(*[v for (t,_),v in L.items() if t!=W[3]]) for x in L[(W[3],k)]) for k in list(X['r4a'].y4_hhid)[:0]))
low=set().union(*[v for (t,_),v in L.items() if t!=W[3]]); lowp=set().union(*[v for (t,_),v in P.items() if t!=W[3]])
print('refresh with an earlier household line',sum(bool(L[(W[3],k)]&low) for k in X['r4a'].y4_hhid),'with an earlier person',sum(bool(P[(W[3],k)]&lowp) for k in X['r4a'].y4_hhid))
z.to_csv(D+'../par3.csv',index=False); z4.to_csv(D+'../par4.csv',index=False)
