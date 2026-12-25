"""Usage: compare_with_development.py FRAMES DEV_COMMIT DEV_ARM BRANCH_ARM TABLE...
Tables built on a development commit and on the branch merged with it: equal once development's ids are renamed?
The id map comes from the two versions of updated_ids.json, not from compare_builds.py."""
import json, subprocess, sys, pandas as pd
D=sys.argv[1].rstrip('/')+'/'; R='.'; F='lsms_library/countries/Uganda/_/updated_ids.json'
get=lambda r: json.loads(subprocess.check_output(['git','-C',R,'show',f'{r}:{F}']))
dev,new=get(sys.argv[2]),get('HEAD'); M={}
for t in sorted(set(dev)|set(new)):
    a,b=dev.get(t,{}),new.get(t,{})
    for raw in set(a)|set(b):
        o,n=a.get(raw,raw),b.get(raw,raw)
        if o!=n: assert (t,o) not in M, (t,o); M[t,o]=n
print('ids changed',{t:sum(k[0]==t for k in M) for t in sorted({k[0] for k in M})})
def flat(x):
    x=x.reset_index(); assert 'i' in x and 't' in x; return x
def key(x): return pd.util.hash_pandas_object(x.astype(object).where(x.notna(),None).astype(str),index=False)
for name in sys.argv[5:]:
    p,q=D+f'{sys.argv[3]}/{name}.pkl',D+f'{sys.argv[4]}/{name}.pkl'; assert p!=q
    a,b=flat(pd.read_pickle(p)),flat(pd.read_pickle(q)); assert list(a.columns)==list(b.columns),name
    raw=(key(a).sort_values().values==key(b).sort_values().values).all() if len(a)==len(b) else False
    k=list(zip(a.t.astype(str),a.i.astype(str))); a['i']=[M.get(x,x[1]) for x in k]; moved=sum(x in M for x in k)
    ka,kb=key(a),key(b); same=len(a)==len(b) and (ka.sort_values().values==kb.sort_values().values).all()
    dt=[c for c in a if a[c].dtype!=b[c].dtype and c!='i']
    print(f'{name}: rows {len(a)} / {len(b)}; rows with a changed id {moved}; equal without renaming {bool(raw)}; equal after renaming {bool(same)}; other types {dt}')
