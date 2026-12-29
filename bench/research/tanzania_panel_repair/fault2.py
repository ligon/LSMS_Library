from truth import *
pd.set_option('display.width',300); pd.set_option('display.max_columns',40); pd.set_option('display.max_rows',200); pd.set_option('display.max_colwidth',60)
Z=pd.read_csv(D+'../links_base.csv',dtype=str); Z['common']=Z.common.astype(float); w=Z[(Z.common==0)&(Z.adjacent=='True')&~((Z.map0=='False')&(Z.map1=='False'))]
rows=[]
for r in w.itertuples():
    a,b=(r.t0,r.raw0),(r.t1,r.raw1); p=par.get(b); ka=[k for k in kids[a] if k[0]==r.t1]
    rows.append(dict(t0=r.t0,t1=r.t1,i=r.i,raw0=r.raw0,raw1=r.raw1,true_par=p and p[1],true_par_id=p and sv[p],tp_share=p and share(p,b),tp_line=p and line(p,b),tp_t=p and p[0],kids_of_raw0=[(k[1],sv[k],share(a,k)) for k in ka],par_kids=[(k[1],share(p,k)) for k in kids[p]] if p else None,n0=len(P.get(a,())),n1=len(P.get(b,PS.get(b,P5.get(b,()))))))
R=pd.DataFrame(rows); print(R.to_string())
R.to_csv(D+'../fault2.csv',index=False)
