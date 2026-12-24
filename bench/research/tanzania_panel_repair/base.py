"""Household table (one row per round and raw id), served ids, persons."""
import json, os, re, itertools, collections as C
import pandas as pd
D=os.environ['TZREPAIR_WORK']+'/x/'; T=os.environ['LSMS_COUNTRIES_ROOT']+'/Tanzania/_/'
W=['2008-09','2010-11','2012-13','2014-15','2019-20','2020-21']; RW={'1':W[0],'2':W[1],'3':W[2],'4':W[3]}
X={k[:-8]:pd.read_parquet(D+k) for k in os.listdir(D) if k.endswith('.parquet')}
U=json.load(open(T+'updated_ids.json')); PJ=json.load(open(T+'panel_ids.json'))
A,B=X['a'],X['b']; A['t']=A['round'].map(RW); B['t']=B['round'].map(RW)
B=B[B.r_hhid!='']; 
# persons: (t,raw) -> set of person numbers, UPD numbering for rounds 1-4; NPS-SDD key for 1-4 and 2019-20; NPSY5 key for 2014-15 and 2020-21
P={k:set(g) for k,g in B.groupby(['t','r_hhid']).UPI}
K=X['s19k']; PS={}
for t,c in zip(W[:5],['y1_hhid','y2_hhid','y3_hhid','y4_hhid','sdd_hhid']):
    q=K[K[c]!='']; PS.update({(t,h):set(g) for h,g in q.groupby(c).UPI})
K5=X['s20k']; P5={}
for t,c in ((W[3],'y4_hhid'),(W[5],'y5_hhid')):
    q=K5[K5[c]!='']; P5.update({(t,h):set(g) for h,g in q.groupby(c).upi})
L={k:set(g) for k,g in A.groupby(['t','r_hhid']).UPHI}
H=[(t,h) for t,h in L]+[(W[4],h) for h in X['s19a'].sdd_hhid]+[(W[5],h) for h in X['s20a'].y5_hhid]
def served(u): return {(t,h):u.get(t,{}).get(h,h) for t,h in H}
