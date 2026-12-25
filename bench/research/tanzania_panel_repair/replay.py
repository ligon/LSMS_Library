import sys, os; T=os.environ['LSMS_COUNTRIES_ROOT']+'/Tanzania/_'; sys.path[:0]=[T,os.path.dirname(os.path.abspath(__file__))]
import warnings; warnings.filterwarnings('ignore')
from base import *
import lsms_library; print(lsms_library.__file__)
os.chdir(T)
import panel_ids as G
from tanzania import map_08_15,_map_with_head_tracking
from lsms_library.data_access import get_data_file
from lsms_library.local_tools import get_dataframe
rd=lambda f:get_dataframe('../'+f)
c8=rd('2008-15/Data/upd4_hh_a.dta'); l8=map_08_15(c8[['r_hhid','round','UPHI']],['r_hhid','round','UPHI'])
c9,r9=rd('2019-20/Data/HH_SEC_A.dta'),rd('2019-20/Data/HH_SEC_B.dta'); l9=_map_with_head_tracking(c9,r9,'sdd_hhid','y4_hhid'); l9,_=G.original_household_fallback(l9,c9,r9,'sdd_hhid','y4_hhid'); l9['t']='2019-20'
c0,r0=rd('2020-21/Data/hh_sec_a.dta'),rd('2020-21/Data/hh_sec_b.dta')
def go(r):
    l0=_map_with_head_tracking(c0,r,'y5_hhid','y4_hhid'); l0['t']='2020-21'; return G.chain(pd.concat([l8.reset_index(),l9,l0]))
D0,u0=go(r0); print('replay equals the committed file',u0==U, 'and panel_ids.json',{','.join(k):','.join(v) for k,v in D0.data.items()}==PJ)
r2=r0.copy(); r2['hh_b05']=r2.hh_b05.astype(object).replace({'head':'HEAD'}); _,u1=go(r2)
print('2020-21 with the label read in lower case too:',{k:(U[W[5]].get(k),u1[W[5]].get(k)) for k in set(U[W[5]])|set(u1[W[5]]) if U[W[5]].get(k)!=u1[W[5]].get(k)},'others equal',all(u1[t]==U[t] for t in W[1:5]))
