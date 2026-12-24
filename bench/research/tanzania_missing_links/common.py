"""People, heads, covers and the crosswalk of change 1 (fe9f356b1), read from git.  Usage of the scripts here: PYTHONPATH and LSMS_COUNTRIES_ROOT on the
checkout, then `python SCRIPT.py`."""
import os,json,subprocess,warnings,collections,pandas as pd; warnings.simplefilter('ignore')
from lsms_library.local_tools import get_dataframe
T=os.environ['LSMS_COUNTRIES_ROOT']+'/Tanzania/'; W=['2008-09','2010-11','2012-13','2014-15']; ALL=W+['2019-20','2020-21']; YR=dict(zip(W,(2008.8,2010.8,2012.8,2014.8)))
rd=lambda n:get_dataframe(T+n); tx=lambda s:s.astype('string').str.strip()
b=rd('2008-15/Data/upd4_hh_b.dta'); b=b[b['round'].isin([1,2,3,4])]
P=collections.defaultdict(dict)       # (round, household) -> {UPI: (sex, birth year, head)}
for r,h,u,s,a,rel in zip(b['round'],tx(b.r_hhid),b.UPI,b.hb_02.astype(str).str.upper().str[:1],pd.to_numeric(b.hb_04,errors='coerce'),b.hb_05.astype(str).str.strip().str.upper()):
    if pd.isna(u): continue
    t=W[int(r)-1]; o=P[(t,h)].get(int(u)); P[(t,h)][int(u)]=(s if s in 'MF' else '',YR[t]-a,rel=='HEAD' or bool(o and o[2]))
P=dict(P)
a=rd('2008-15/Data/upd4_hh_a.dta'); COV={(W[int(r)-1],h) for r,h in zip(a['round'],tx(a.r_hhid))}
crosswalk=lambda r:json.loads(subprocess.check_output(['git','-C',T+'../../..','show',f'{r}:lsms_library/countries/Tanzania/_/updated_ids.json']))
U=crosswalk('fe9f356b1'); ser={k:U.get(k[0],{}).get(k[1],k[1]) for k in COV}
FIX={'1875-105':'1877-001','2431-105':'2432-006'}
prev={}; status={}
for f,c,t in (('2008-15/Data/NPS-R3/HH_SEC_A.dta','y3_hhid',2),('2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/hh_sec_a.dta','y4_hhid',3)):
    d=rd(f)
    for h,p,s in zip(tx(d[c]).replace(FIX),tx(d.hh_a09).replace(FIX),d.hh_a10.astype(str)):
        k,q=(W[t],h),(W[t-1],p)
        if k in COV: status[k]=s
        if k in COV and q in COV: prev[k]=q
for k in COV:
    if k[0]==W[1] and (W[0],k[1][:14]) in COV: prev[k]=(W[0],k[1][:14])
heads=lambda k:[u for u,v in P[k].items() if v[2]]
fit=lambda x,y:(not x[0] or not y[0] or x[0]==y[0]) and not abs(x[1]-y[1])>10
share=lambda x,y:len(set(P[x])&set(P[y]))
def head_pairs(t0,t1):
    """[(earlier, later)]: the one head of the earlier household heads the later one"""
    now=collections.defaultdict(list)
    for k in COV:
        if k[0]==t1:
            for u in heads(k): now[u].append(k)
    out=[]
    for k in sorted(COV):
        if k[0]!=t0: continue
        H=heads(k)
        if len(H)!=1: continue
        for m in now.get(H[0],()):
            if fit(P[k][H[0]],P[m][H[0]]): out.append((k,m))
    return out
def decided_pairs(t0,t1):
    """[(earlier, later)]: same number of the head, sex or age against it, the cover names the earlier household and somebody else in both fits"""
    was={heads(k)[0]:k for k in COV if k[0]==t0}; out=[]
    for k in sorted(COV):
        p=was.get(heads(k)[0]) if k[0]==t1 else None
        if p and not fit(P[p][heads(k)[0]],P[k][heads(k)[0]]) and prev.get(k)==p and any(fit(P[p][u],P[k][u]) for u in set(P[p])&set(P[k])): out.append((p,k))
    return out
