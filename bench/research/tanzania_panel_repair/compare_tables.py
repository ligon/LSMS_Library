"""Every table, base against head, after giving the listed households their new id.
BUILDS holds the pickles build_tables.py wrote: BUILDS/base*/ and BUILDS/head*/."""
import pandas as pd,pickle,os,glob,csv,json,collections,warnings; warnings.simplefilter('ignore')
S=os.environ['BUILDS']+'/'; W=os.environ.get('RESULTS',os.path.dirname(os.path.abspath(__file__))+'/results')+'/'      # RESULTS: the directory of changed_ids.csv
ch=list(csv.DictReader(open(W+'changed_ids.csv')))
new={(r['round'],r['old_served_id']):r['new_served_id'] for r in ch}; assert len(new)==len(ch); print('listed households',len(ch))
B={os.path.basename(p):p for p in glob.glob(S+'base*/*.pkl')}; H={os.path.basename(p):p for p in glob.glob(S+'head*/*.pkl')}
print('tables base',len(B),'head',len(H),'missing',sorted(set(B)^set(H)))
def flat(d): d=d.reset_index(); d.columns=[str(x) for x in d.columns]; return d
def key(d,cols):
    x=pd.DataFrame({c:d[c].astype('string').fillna('~').astype('category') for c in cols}); return pd.util.hash_pandas_object(x,index=False,categorize=True)
seen=collections.defaultdict(set); tot=0
for n in sorted(set(B)&set(H)):
    b,h=[pickle.load(open(x[n],'rb')) for x in (B,H)]; idx=list(b.index.names); same=b.index.names==h.index.names and list(b.columns)==list(h.columns) and (b.dtypes.astype(str)==h.dtypes.astype(str)).all()
    b,h=flat(b),flat(h); line=f'{n[:-4]:40s} rows {len(b)} -> {len(h)} shape same {same}'
    if {'i','t'}<=set(b.columns):
        t,i=b.t.astype(str),b.i.astype(str); m=[new.get(x) for x in zip(t,i)]; hit=pd.Series(m).notna().values
        for x,y in zip(t[hit],i[hit]): seen[n].add((x,y))
        b.loc[hit,'i']=[x for x in m if x is not None]; line+=f' | rows of listed households {int(hit.sum())}, households {len(seen[n])}'
    cols=list(b.columns); kb,kh=key(b,cols),key(h,cols); cb,chh=collections.Counter(kb),collections.Counter(kh); lost,gain=cb-chh,chh-cb
    line+=f' | after relabelling: {sum(lost.values())} rows only in base, {sum(gain.values())} only in head'
    print(line)
    for a,c,f,k in ((lost,'-',b,kb),(gain,'+',h,kh)):
        if a: x=f[k.isin(set(a)).values]; print('     ',c,'by round',x.t.value_counts().to_dict() if 't' in x else ''); print(x.head(6).to_string(max_colwidth=22))
    import sys; sys.stdout.flush()
