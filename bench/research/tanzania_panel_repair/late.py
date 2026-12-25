from truth import *
# 2020-21: which household does the present rule pick, and is it the one with the former head?
for w,a,b,c in ((W[4],'s19a','s19b','sdd_hhid'),(W[5],'s20a','s20b','y5_hhid')):
    A5,B5=X[a],X[b]; print(w,'relation codes',B5.hh_b05.value_counts().head(3).to_dict())
    fam=A5[A5.y4_hhid!=''].groupby('y4_hhid')[c].apply(list); lk={v:k for k,v in ((k,par[(w,k)][1]) for k in U[w])}
    heads={(r.y4_hhid):getattr(r,c) for r in B5[B5.hh_b06=='1'].itertuples()}   # where member 1 of 2014-15 lives
    hh={getattr(r,c):r.hh_b06 for r in B5[B5.hh_b05.str.lower()=='head'].itertuples()}
    n=C.Counter(); d=[]
    for y,f in fam.items():
        if len(f)<2: n['one household']+=1; continue
        L1=lk.get(y); first=f[0]; trk=[h for h in f if hh.get(h)=='1']; mem=heads.get(y)
        n['split']+=1; n['linked is the first cover row']+=L1==first; n['a household whose head was member 1 exists']+=bool(trk); n['linked is it']+=L1 in trk; n['member 1 seen']+=bool(mem); n['linked holds member 1']+=mem==L1
        if trk and L1 not in trk: d.append((y,L1,trk))
        if mem and mem!=L1: n['member 1 elsewhere, in the family' if mem in f else 'member 1 outside the family']+=1
    print(w,dict(n)); print('   linked differs from head-tracked choice',len(d),d[:12])
