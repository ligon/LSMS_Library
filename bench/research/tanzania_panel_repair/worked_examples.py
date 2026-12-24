import sys; from repair import *
old=served(U); NW={v:served(repair(U,add=v=='add')[0]) for v in ('cut','add')}
def show(*hh):
    q=B[[ (t,h) in hh for t,h in zip(B.t,B.r_hhid)]]
    for k in hh:
        t,h=k; b=q[(q.t==t)&(q.r_hhid==h)]
        print(f"{t} {h:>16} UPHI {sorted(map(int,L[k]))[:8]} prev {par.get(k,('',''))[1]:>16} {ORIG.get(k,'')} | now {old[k]}; cut {NW['cut'][k]}; add {NW['add'][k]} |", ' '.join(f"{u}:{s[0]}{'' if pd.isna(a) else int(a)}{'*' if r=='HEAD' else ''}({m})" for u,s,a,r,m in zip(b.UPI,b.hb_02,b.hb_04,b.hb_05,b.hb_06)))
ORIG={(W[2],h):s for h,s in zip(r3.y3_hhid.replace(FIX),r3.hh_a10)}; ORIG.update({(W[3],h):s for h,s in zip(X['exta'].y4_hhid,X['exta'].hh_a10)}); ORIG.update({(t,h):s for t,h,s in zip(A.t,A.r_hhid,A.ha_10) if t==W[1]})
def fam(r1):  # every household of the family of a 2008-09 number
    out=[(W[0],r1)]; 
    for k in out: out+= [q for q in kids[k] if q not in out and q[0] in W[:4]]
    return out
if __name__=='__main__':
    print('--- 1832'); show(*fam('10020140040188')); print('--- 1605'); show(*fam('09020160030115'))
    print('--- fault 2, id 07010163570065'); show(*fam('07010163570065'))
    print('--- fault 2 in 2012-13, 07010211740071'); show(*fam('07010211740071'))
    print('--- fault 1, 0507-001/1062-001'); show(*fam('07020090280054'),(W[3],'1062-001')); show((W[2],'0072-003'),(W[3],'0072-003'),par[(W[2],'0072-003')],par[(W[3],'0072-003')])
    print('--- 0376-001'); show(*fam('09030010160059'))
    for t,c,x in ((W[4],'s19a','sdd_hhid'),(W[5],'s20a','y5_hhid')):
        a=X[c]; print(a[a.y4_hhid.isin(['0414-001','0415-002','0214-001','0228-001','1062-001','0072-003','0376-001'])].assign(old=lambda d:[old[(t,h)] for h in d[x]],cut=lambda d:[NW['cut'][(t,h)] for h in d[x]],add=lambda d:[NW['add'][(t,h)] for h in d[x]]).to_string())
