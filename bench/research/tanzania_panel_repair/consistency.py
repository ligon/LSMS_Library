"""check_panel_consistency, one id_walk, and every table's ids against the covers (BUILDS as in compare_tables.py)."""
import os,json,glob,pickle,warnings,collections; warnings.simplefilter('ignore')
import pandas as pd, lsms_library as ll
from lsms_library import diagnostics as D, local_tools as LT
from lsms_library.local_tools import get_dataframe
c=ll.Country('Tanzania'); r=D.check_panel_consistency(c); print('check_panel_consistency:',str(r)[:1500])
T=os.environ['LSMS_COUNTRIES_ROOT']+'/Tanzania/'; u=json.load(open(T+'_/updated_ids.json')); g=lambda n:get_dataframe(T+n)
W=['2008-09','2010-11','2012-13','2014-15']; a=g('2008-15/Data/upd4_hh_a.dta')
H={(W[int(n)-1],h.strip()) for n,h in zip(a['round'],a.r_hhid.astype(str))}|{('2019-20',h) for h in g('2019-20/Data/HH_SEC_A.dta').sdd_hhid.astype(str)}|{('2020-21',h) for h in g('2020-21/Data/hh_sec_a.dta').y5_hhid.astype(str)}
served={(t,u.get(t,{}).get(h,h)) for t,h in H}; print('cover households',len(H),'served ids',len(served))
f=pd.DataFrame(sorted(H),columns=['t','i']).assign(x=1).set_index(['t','i']); w=LT.id_walk(f,u); n=(w.index.get_level_values('i')!=f.index.get_level_values('i')).sum(); w.attrs={}; w2=LT.id_walk(w,u); print('id_walk renames',int(n),'expected',sum(len(m) for m in u.values()),'| second pass changes',int((w2.index!=w.index).sum()),'| equals served',set(w.index)==served)
for p in sorted(glob.glob(os.environ['BUILDS']+'/head*/*.pkl')):
    d=pickle.load(open(p,'rb')).reset_index()
    if {'i','t'}<=set(d.columns):
        s=set(zip(d.t.astype(str),d.i.astype(str))); print(f'{os.path.basename(p)[:-4]:40s} households {len(s):6d}, not a served id of a cover household: {len(s-served)} {sorted(s-served)[:7] if s-served else ""}')
