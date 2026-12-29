import warnings; warnings.filterwarnings('ignore')
import pandas as pd
from lsms_library.data_access import get_data_file
S=lambda c: c.map(lambda z: '' if pd.isna(z) else str(int(z)) if isinstance(z,float) and z==int(z) else str(z).strip())
def rd(f,cols,cat=()):
    p=get_data_file('Tanzania/'+f); d=pd.read_stata(p,convert_categoricals=False,columns=list(cols))
    if cat:
        e=pd.read_stata(p,columns=list(cat))
        for c in cat: d[c]=e[c].astype(object).values
    return d
D=__import__('os').environ['TZREPAIR_WORK']+'/x/'   # private work directory: raw extracts written by load.py
F={'a':('2008-15/Data/upd4_hh_a.dta',['UPHI','round','r_hhid','clusterid','weight','ha_01_1','ha_02_1','ha_03_1','ha_04_1','ha_07_1','ha_09','ha_10','ha_11','ha_12_1','ha_18_3'],['ha_07_1','ha_10','ha_11']),
'b':('2008-15/Data/upd4_hh_b.dta',['UPI','round','r_hhid','r_id','hb_02','hb_04','hb_05','hb_06'],['hb_02','hb_05']),
'r2b':('2008-15/Data/NPS-R2/HH_SEC_B.dta',['y2_hhid','hhid_2008','indidy2','hh_b02','hh_b04','hh_b05','hh_b06'],['hh_b02','hh_b05']),
'r3a':('2008-15/Data/NPS-R3/HH_SEC_A.dta',['y3_hhid','hh_a09','hh_a10','hh_a11','hh_a13'],['hh_a10','hh_a11']),
'r3b':('2008-15/Data/NPS-R3/HH_SEC_B.dta',['y3_hhid','y2_hhid','indidy3','hh_b02','hh_b04','hh_b05','hh_b06'],['hh_b02','hh_b05']),
'r4a':('2008-15/Data/NPS-R4/hh_sec_a.dta',['y4_hhid','hh_a07_2','hh_a09','hh_a10'],['hh_a07_2','hh_a10']),
'exta':('2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/hh_sec_a.dta',['y4_hhid','hh_a07_2','hh_a09','hh_a10','hh_a11','hh_a13'],['hh_a07_2','hh_a10','hh_a11']),
'extb':('2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/hh_sec_b.DTA',['y4_hhid','indidy4','hh_b02','hh_b04','hh_b05','hh_b06'],['hh_b02','hh_b05']),
's19a':('2019-20/Data/HH_SEC_A.dta',['sdd_hhid','y4_hhid','hh_a10','clusterid'],['hh_a10']),
's19b':('2019-20/Data/HH_SEC_B.dta',['sdd_hhid','sdd_indid','y4_hhid','hh_b02','hh_b04','hh_b05','hh_b06'],['hh_b02','hh_b05']),
's19k':('2019-20/Data/npssdd.panel.key.dta',['UPI','y1_hhid','indidy1','y2_hhid','indidy2','y3_hhid','indidy3','y4_hhid','indidy4','sdd_hhid','sdd_indid'],[]),
's20a':('2020-21/Data/hh_sec_a.dta',['y5_hhid','y4_hhid','hh_a10','clusterid'],['hh_a10']),
's20b':('2020-21/Data/hh_sec_b.dta',['y5_hhid','y4_hhid','indidy5','hh_b02','hh_b04','hh_b05','hh_b06'],['hh_b02','hh_b05']),
's20k':('2020-21/Data/npsy5.panel.key.dta',['upi','y4_hhid','indidy4','y5_hhid','indidy5'],[])}
if __name__=='__main__':
    for k,(f,c,cat) in F.items():
        try: d=rd(f,c,cat)
        except Exception as e:
            print(k,'ERR',repr(e)[:300]); continue
        for x in d.columns:
            if x not in ('hb_04','hh_b04'): d[x]=S(d[x])
        d.to_parquet(D+k+'.parquet'); print(k,d.shape); print(d.head(2).to_string())
