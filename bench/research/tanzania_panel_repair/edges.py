from truth import *
pd.set_option('display.width',300); pd.set_option('display.max_columns',40); pd.set_option('display.max_rows',200); pd.set_option('display.max_colwidth',60)
o={ (W[2],h):s for h,s in zip(r3.y3_hhid.replace(FIX),r3.hh_a10)}; o.update({(W[3],h):s for h,s in zip(X['exta'].y4_hhid,X['exta'].hh_a10)}); o.update({(W[4],h):s for h,s in zip(X['s19a'].sdd_hhid,X['s19a'].hh_a10)}); o.update({(W[5],h):s for h,s in zip(X['s20a'].y5_hhid,X['s20a'].hh_a10)})
o.update({(t,h):s for t,h,s in zip(A.t,A.r_hhid,A.ha_10) if t==W[1]})
inv=C.defaultdict(dict)
for (t,h),i in sv.items(): inv[i][t]=h
def first(k):
    t,h=k; return (h.endswith('01') if t==W[1] else h.endswith('-001'))
E=pd.DataFrame([dict(t0=p[0],t1=k[0],p=p[1],k=k[1],one=first(k),orig=str(o.get(k,'')).upper().startswith('ORIG'),share=share(p,k),line=line(p,k),ip=sv[p],ik=sv[k],linked=sv[p]==sv[k],pmap=sv[p]!=p[1],kmap=sv[k]!=k[1],nk=len([q for q in kids[p] if q[0]==k[0]]),psuf='-s' in sv[p],ksuf='-s' in sv[k]) for k,p in par.items()])
E['s0']=E.share==0
print(E.groupby(['t0','t1','one','orig','linked','s0']).size().to_string())
m=E[(E.t0.isin(W[1:3]))&(E.t1.isin(W[2:4]))&E.one&~E.linked]; print('missing continuations by member-1 suffix'); print(m.groupby(['t0','t1','s0','pmap','psuf','kmap','ksuf']).size().to_string())
E.to_pickle(D+'../edges.pkl')
# adjacent served links whose recorded previous household is another household
Z=pd.read_csv(D+'../links_base.csv',dtype=str); Z=Z[Z.adjacent=='True']; Z['common']=Z.common.astype(float)
Z['par']=[(par.get((b,q)) or ('',''))for b,q in zip(Z.t1,Z.raw1)]; Z['same']=[p==(a,q) for p,a,q in zip(Z.par,Z.t0,Z.raw0)]; Z['samet']=[p[0]==a for p,a in zip(Z.par,Z.t0)]
print(Z.groupby(['t0','t1','same','samet',Z.common.gt(0)]).size().to_string())
print(Z[~Z.same&(Z.common>0)].head(40).to_string())
