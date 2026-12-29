"""Before and after, person by person, from the released files only (no panel_ids.py)."""
import os,json,subprocess,itertools,pandas as pd,warnings; warnings.simplefilter('ignore')
from lsms_library.local_tools import get_dataframe
T=os.environ['LSMS_COUNTRIES_ROOT']+'/Tanzania/'; W=['2008-09','2010-11','2012-13','2014-15']; ALL=W+['2019-20','2020-21']; r=lambda n:get_dataframe(T+n)
def grp(f,h,p): d=pd.DataFrame({'h':f[h].astype('string').str.strip(),'p':f[p]}).dropna(); return {k:set(g) for k,g in d[d.h!=''].groupby('h').p}
b=r('2008-15/Data/upd4_hh_b.dta'); P=[{(W[n-1],h):p for n in (1,2,3,4) for h,p in grp(b[b['round']==n],'r_hhid','UPI').items()}]
for f,c,w,p in (('2019-20/Data/npssdd.panel.key.dta','sdd_hhid','2019-20','UPI'),('2020-21/Data/npsy5.panel.key.dta','y5_hhid','2020-21','upi')):
    k=r(f); P.append({(t,h):x for t,cc in ((W[3],'y4_hhid'),(w,c)) for h,x in grp(k,cc,p).items()})
a=r('2008-15/Data/upd4_hh_a.dta'); H={(W[int(n)-1],h.strip()) for n,h in zip(a['round'],a.r_hhid.astype(str))}|{('2019-20',h) for h in r('2019-20/Data/HH_SEC_A.dta').sdd_hhid.astype(str)}|{('2020-21',h) for h in r('2020-21/Data/hh_sec_a.dta').y5_hhid.astype(str)}
def share(x,y): v=[len(p[x]&p[y]) for p in P if x in p and y in p]; return max(v) if v else None
def pairs(u):
    d={}
    for t,h in H: d.setdefault(u.get(t,{}).get(h,h),{})[t]=(t,h)
    out={}
    for i,m in d.items():
        s=[m[t] for t in ALL if t in m]
        for x,y in itertools.combinations(s,2): out[(x,y)]=(share(x,y),s.index(y)-s.index(x)==1)
    return out
base=json.loads(subprocess.check_output(['git','-C',T+'../../..','show',os.environ.get('BASE_REF','48d407485')+':lsms_library/countries/Tanzania/_/updated_ids.json'])); head=json.load(open(T+'_/updated_ids.json'))
B,Hd=pairs(base),pairs(head)
rows=[]
for x,y in itertools.combinations(ALL,2):
    q=[[ [v for k,v in D.items() if k[0][0]==x and k[1][0]==y and v[1]==c] for c in (True,False)] for D in (B,Hd)]
    if any(len(z) for d in q for z in d): rows.append((x,y,*[f'{len(z)} / {sum(v[0]==0 for v in z)} / {sum(v[0] is None for v in z)}' for d in q for z in d]))
print(pd.DataFrame(rows,columns=['from','to','base next served: links/none shared/no person file','base other','head next served','head other']).to_string())
lost={k:v for k,v in B.items() if k not in Hd}; add={k:v for k,v in Hd.items() if k not in B}
f=lambda D,c:{n:sum(1 for v in D.values() if v[1]==c and ((v[0] or 0)>0)==g) for n,g in (('share a person',True),('share nobody / not checkable',False))}
print('links gone: next served',f(lost,True),'other',f(lost,False)); print('links new: next served',f(add,True),'other',f(add,False))
still=[(k,v) for k,v in Hd.items() if v[0]==0 and v[1]]; print('next-served links sharing nobody at head',still)
nx=sorted(k for k,v in lost.items() if v[1] and (v[0] or 0)>0); print('right next-served links gone',nx)
oth=[(k,v[0]) for k,v in lost.items() if not v[1] and (v[0] or 0)>0]; import collections; print('right other links gone by pair',collections.Counter((k[0][0],k[1][0]) for k,_ in oth))
