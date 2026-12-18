import pickle,sys,os,math,glob
import numpy as np,pandas as pd,re
_N=lambda m: re.sub(r'/(xdg|tmp|mpl)/(sue2147-r1p[bh][AB]|r1x-\d+)','/\\1/STEPTMP',re.sub(r'sue2147r1-(par-(base|head)-\d+|x-(base|head))','ROOT',re.sub(r'/work/sue2147-r1(p[bh][AB]|xbase|x)\b','/CLONE',str(m))))
O=sys.argv[1]; sys.argv=[sys.argv[0]]+sys.argv[2:]
def eq(a,b,p=''):
    if type(a)!=type(b) and not (isinstance(a,dict) and isinstance(b,dict)): 
        return [f'{p}: type {type(a).__name__} vs {type(b).__name__}']
    if isinstance(a,dict):
        r=[]
        if list(a)!=list(b): r.append(f'{p}: keys only-base {sorted(map(str,set(a)-set(b)))[:5]} only-head {sorted(map(str,set(b)-set(a)))[:5]} order {list(a)!=list(b)}')
        for k in set(a)&set(b): r+=eq(a[k],b[k],f'{p}/{k}')
        return r
    if isinstance(a,(list,tuple)):
        if len(a)!=len(b): return [f'{p}: len {len(a)} vs {len(b)}']
        return [x for i,(m,n) in enumerate(zip(a,b)) for x in eq(m,n,f'{p}[{i}]')]
    if isinstance(a,float) and math.isnan(a) and math.isnan(b): return []
    if isinstance(a,(pd.DataFrame,pd.Series)):
        return [] if a.equals(b) else [f'{p}: frame differs']
    try:
        if a is pd.NA and b is pd.NA: return []
        return [] if a==b else [f'{p}: {str(a)[:80]} vs {str(b)[:80]}']
    except Exception as e: return [f'{p}: uncomparable {e!r}']
tot=same=errs=0; bad=[]
for c in sys.argv[1:]:
    for f in sorted(glob.glob(O+f'base-{c}/*.pkl')):
        n=os.path.basename(f); g=O+f'head-{c}/'+n
        if not os.path.exists(g): print(c,n,'MISSING head'); continue
        b=pickle.load(open(f,'rb')); h=pickle.load(open(g,'rb')); tot+=1; r=[]
        if b['err'] or h['err']:
            r=[] if (b['err'] and h['err'] and tuple(map(_N,b['err']))==tuple(map(_N,h['err']))) else [f"err {b['err']} vs {h['err']}"]
            if not r: errs+=1
        else:
            try: pd.testing.assert_frame_equal(b['df'],h['df'],check_exact=True,check_flags=False)
            except AssertionError as e: r.append('FRAME '+str(e)[:200])
            r+=['ATTRS '+x for x in eq(b['attrs'],h['attrs'])]
            assert b['df'].attrs.keys()==b['attrs'].keys()
        strip=lambda w:[(a,_N(m)) for a,m in w]
        if strip(b['warn'])!=strip(h['warn']): r.append(f"WARN base {len(b['warn'])} head {len(h['warn'])} "+str([x for x in strip(h['warn']) if x not in strip(b['warn'])][:2])[:300]+' <- '+str([x for x in strip(b['warn']) if x not in strip(h['warn'])][:2])[:300])
        if r: bad.append((c,n,r))
        else: same+=1
print('pairs',tot,'identical',same,'(of which same-error',errs,')','differ',len(bad))
for c,n,r in bad: print(c,n,*r[:6],sep='\n    ')
