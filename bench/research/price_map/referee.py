"""Which is nearer to market prices between countries: levels.py or the ICP?  Exploratory; reads the sealed truth after it was scored."""
import pandas as pd,numpy as np
import sys; S=sys.argv[1].rstrip('/')+'/'
C=['country','t','Region','food','unit']
tr=pd.read_parquet(S+'sealed/truth.parquet'); tt=pd.read_parquet(S+'sealed/transfer_truth.parquet')
for x in (tr,tt):
    if 'n' not in x: print([c for c in x if c.startswith('n')])
m=pd.concat([tr[~tr.get('mali_market',pd.Series(False,tr.index)).astype(bool)],tr[tr.get('mali_market',pd.Series(False,tr.index)).astype(bool)],tt]); m=m[~m.thin.astype(bool)]
keep={'Benin':['2018-19'],'Burkina_Faso':['2018-19'],'Senegal':['2018-19'],'Guinea-Bissau':['2018-19'],'Mali':['2018-19'],'Niger':['2018-19'],'Malawi':['2019-20'],'Ethiopia':['2018-19'],'Nigeria':['2018Q3','2019Q1'],'Tanzania':['2019-20'],'GhanaLSS':['2016-17']}
for c in ('country','t','Region','food','unit'): m[c]=m[c].astype(str)
m=m[[t in keep.get(c,[]) for c,t in zip(m.country,m.t)]]
mk=m.groupby(['country','food','unit']).log_price.agg(['mean','size']).rename(columns={'mean':'mk'})
h=pd.concat([pd.read_parquet(S+f'pm/{f}.parquet',columns=['country','t','Region','food','unit','qty','exp']) for f in ('household_lines','household_lines_rest')])
for c in ('country','t','food','unit','Region'): h[c]=h[c].astype(str)
h=h[[t in keep.get(c,[]) for c,t in zip(h.country,h.t)]]
sh=h[h.food.ne('None')&h.food.ne('<NA>')].groupby(['country','food']).exp.sum(); sh=(sh/sh.groupby('country').transform('sum')).unstack(fill_value=0).mean()
v=h[h.qty.gt(0)&h.exp.gt(0)].copy(); v['lp']=np.log(v.exp.astype(float)/v.qty.astype(float))
hh=v.groupby(['country','food','unit','Region']).lp.agg(['median','size']); hh=hh[hh['size']>=5].groupby(['country','food','unit'])['median'].agg(['mean','size']); hh=hh.rename(columns={'mean':'hh','size':'nh'})
j=mk.join(hh,how='left').reset_index(); j['w']=j.food.map(sh).fillna(0)
def cpd(d,y,w=True):
    d=d[d[y].notna()&d.w.gt(0)]; d=d[d.groupby(['food','unit']).country.transform('nunique')>1]
    k=d.food+d.unit; A=np.hstack([pd.get_dummies(d.country).to_numpy(float),pd.get_dummies(k).to_numpy(float)[:,1:]]); q=np.sqrt(d.w.to_numpy() if w else np.ones(len(d)))
    b=np.linalg.lstsq(A*q[:,None],d[y].to_numpy()*q,rcond=None)[0]; c=sorted(d.country.unique()); return pd.Series(b[:len(c)],c)
both=j[j.hh.notna()]
r=pd.DataFrame({'market_all':cpd(j,'mk'),'market_matched':cpd(both,'mk'),'hh_matched':cpd(both,'hh'),'market_eq':cpd(j,'mk',False),'hh_eq':cpd(both,'hh',False),'n':both.groupby('country').size()})
L=pd.read_parquet(S+'pm/levels_country.parquet'); L=L[[t in keep.get(c,[]) for c,t in zip(L.country,L.t)]]; r['ours']=np.log(L.level).groupby(L.country).mean(); yr=L.groupby('country').year_mid.mean()
i=pd.read_csv(S+'sealed/icp/icp2021_food_ppp.csv',dtype={'series':str}); ISO={'Benin':'BEN','Burkina_Faso':'BFA','Ethiopia':'ETH','GhanaLSS':'GHA','Guinea-Bissau':'GNB','Malawi':'MWI','Mali':'MLI','Niger':'NER','Nigeria':'NGA','Senegal':'SEN','Tanzania':'TZA'}
p=np.log(i[i.series.eq('1101100')].pivot_table(index='iso3',columns='year',values='ppp')).reindex([ISO[c] for c in r.index]); r['icp']=p[2017].to_numpy()+(p[2021]-p[2017]).to_numpy()*(yr.reindex(r.index).to_numpy()-2017)/4
r.to_parquet(S+'sealed/referee.parquet'); print(r.round(2).to_string())
CFA=['Benin','Burkina_Faso','Guinea-Bissau','Mali','Niger','Senegal']
def gap(a,b,x=r): 
    g=(x[a]-x[b]); g=g-g.median(); return round(g.abs().median(),3),round(g.std(),3)
for ref in ('market_all','market_matched','market_eq'):
    for y in ('ours','hh_matched','hh_eq','icp'): print(ref,y,'all',gap(y,ref),'CFA',gap(y,ref,r.loc[CFA]),'CFA corr',round(r.loc[CFA,[y,ref]].corr().iloc[0,1],2))
print((r.loc[CFA].drop(columns='n')-r.loc[CFA].drop(columns='n').mean()).round(3).to_string())
