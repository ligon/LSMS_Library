"""The December 7 counts of CONTENTS.org (GH #1135), before and after (BUILDS as in compare_tables.py)."""
import os,glob,pickle,json,pandas as pd,warnings; warnings.simplefilter('ignore')
from lsms_library.local_tools import get_dataframe
T=os.environ['LSMS_COUNTRIES_ROOT']+'/Tanzania/'; S=os.environ['BUILDS']+'/'
a=get_dataframe(T+'2008-15/Data/upd4_hh_a.dta'); a['h']=a.r_hhid.astype(str).str.strip()
r3=get_dataframe(T+'2008-15/Data/NPS-R3/HH_SEC_A.dta'); r3['h']=r3.y3_hhid.astype(str).str.strip().replace({'1875-105':'1877-001','2431-105':'2432-006'}); loc=r3.set_index('h').hh_a11.astype(str)
ext=set(get_dataframe(T+'2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/hh_sec_a.dta').y4_hhid.astype(str).str.strip())
import subprocess
R=T+'../../..'; base=json.loads(subprocess.check_output(['git','-C',R,'show',os.environ.get('BASE_REF','48d407485')+':lsms_library/countries/Tanzania/_/updated_ids.json'])); head=json.load(open(T+'_/updated_ids.json'))
W=['2008-09','2010-11','2012-13','2014-15']; up={(W[int(n)-1],h):set(g) for (n,h),g in a.groupby(['round','h']).UPHI}
for nm,u,p in (('base',base,'base'),('head',head,'head')):
    d=pickle.load(open(glob.glob(S+p+'*/sample.pkl')[0],'rb')).reset_index(); d=d[d.t.isin(W)]; v={(t,i):x for t,i,x in d[['t','i','v']].itertuples(index=False)}
    ids={t:{u.get(t,{}).get(h,h):h for (w,h) in up if w==t} for t in W}
    m=[(i,ids['2010-11'][i],ids['2012-13'][i]) for i in ids['2010-11'] if i in ids['2012-13']]
    f=pd.DataFrame([(loc.get(h3),v[('2010-11',i)]!=v[('2012-13',i)],bool(up[('2010-11',h2)]&up[('2012-13',h3)])) for i,h2,h3 in m],columns=['loc','changed','line']); print(nm,'R2-R3',len(f),'loc missing',int((f['loc'].isna()|f['loc'].isin(['nan',''])).sum())); print(pd.crosstab(f['loc'],f.changed)); print(' shares a line',int(f.line.sum()))
    m=[(i,ids['2012-13'][i],ids['2014-15'][i]) for i in ids['2012-13'] if i in ids['2014-15']]
    q=[(h4 in ext, v[('2012-13',i)],v[('2014-15',i)],bool(up[('2012-13',h3)]&up[('2014-15',h4)])) for i,h3,h4 in m]; q=pd.DataFrame(q,columns=['ext','a','b','line']); q['both']=q.a.notna()&q.b.notna(); q['chg']=[bool(x!=y) if b else None for x,y,b in zip(q.a,q.b,q.both)]
    print(nm,'R3-R4',len(q)); print(q[q.both].groupby(['ext','chg','line']).size())
