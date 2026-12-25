"""Linked households and changed `v` per boundary, from the served sample() (BUILDS as in compare_tables.py)."""
import os,glob,pickle,json,pandas as pd,sys
S=os.environ['BUILDS']+'/'
def cnt(d,a,b):
    v=d.v.astype('string'); x=pd.concat({'a':v.xs(a,level='t'),'b':v.xs(b,level='t')},axis=1,join='inner'); n=len(x); x=x.dropna(); c=x[x.a!=x.b]
    g=x.groupby('a').b.nunique(); r=x.groupby('b').a.nunique()
    p=c.drop_duplicates(); one=[(i,j) for i,j in p.itertuples(index=False) if g[i]==1 and r[j]==1]
    p1=c.groupby('a').b.nunique(); p2=c.groupby('b').a.nunique(); one2=[(i,j) for i,j in p.itertuples(index=False) if p1[i]==1 and p2[j]==1]
    return dict(matched=n,both_v=len(x),changed=len(c),pairs=len(p),one_to_one_all=len(one),one_to_one_changed=len(one2),last_digit=sum(i[:-1]==j[:-1] and len(i)==len(j) for i,j in one2),oneone_hh=int(sum(((c.a==i)&(c.b==j)).sum() for i,j in one2))),x,c,one2
for n in ('base','head'):
    d=pickle.load(open(glob.glob(S+n+'*/sample.pkl')[0],'rb')); d=d.reset_index().set_index(['i','t']) if 'v' in d.index.names else d
    print(n)
    for a,b in (('2008-09','2010-11'),('2010-11','2012-13'),('2012-13','2014-15'),('2014-15','2019-20'),('2014-15','2020-21')):
        r=cnt(d,a,b); print('  ',a,b,r[0])
        if a=='2012-13': print('     changed served ids by format',r[2].assign(ref=r[2].index.str.fullmatch(r'\d{4}-\d{3}')).ref.value_counts().to_dict())
    _,x,c,one=cnt(d,'2010-11','2012-13'); v=d.v.astype('string'); r4=v.xs('2014-15',level='t'); r2ids=set(v.xs('2010-11',level='t').dropna()); r3=set(v.xs('2012-13',level='t').dropna())
    one=dict((j,i) for i,j in one); w=c[c.b.isin(one)]; w=w.assign(r4=r4.reindex(w.index)); w=w[w.r4.notna()]
    print('   82-pairs: households seen in 2014-15',len(w),'back to round-2 id',int((w.r4==w.a).sum()),'clusters',w[w.r4==w.a].a.nunique(),'keep round-3',int((w.r4==w.b).sum()),'other',int(((w.r4!=w.a)&(w.r4!=w.b)).sum()),'in clusters',w[(w.r4!=w.a)&(w.r4!=w.b)].b.nunique(),'| round-3 ids still in 2014-15',len(set(one)&set(r4.dropna())))
