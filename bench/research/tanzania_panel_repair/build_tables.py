"""build_tables.py MODE GROUP: cold = build and save every table of the group; reread = fresh process, checks against the saved frames."""
import sys,os,time,json,pickle,warnings,traceback,logging
warnings.simplefilter('ignore'); logging.disable(logging.CRITICAL)
import pandas as pd, lsms_library as ll
from lsms_library import local_tools as LT, country as CM
mode,group=sys.argv[1:3]; out=os.environ['SUE_OUT']; os.makedirs(out,exist_ok=True)
G={'food':['sample','cluster_features','household_roster','household_characteristics','food_acquired','food_expenditures','food_prices','food_quantities','interview_date','assets','housing','community_prices','community_cluster_xwalk'],
'farm':['crop_production','plot_features','plot_inputs','plot_labor','farm_participation'],
'rest':['shocks','individual_education','anthropometry','life_satisfaction','food_coping','people_last7days','livestock','household_geovariables','plot_geovariables']}
c=ll.Country('Tanzania'); allt=set(c.data_scheme); known=set(sum(G.values(),[]))
if group=='food': print('tables not in any group',sorted(allt-known),'| in a group, not in the scheme',sorted(known-allt),flush=True)
calls=[(t,{}) for t in G[group]]
if group=='food': calls+=[('food_expenditures',{'market':'Region'}),('food_expenditures',{'basis':'total'}),('food_quantities',{'units':'units'}),('household_characteristics',{'market':'Region'})]
def same(a,b):
    try: pd.testing.assert_frame_equal(a,b); return True
    except AssertionError as e: return str(e).replace('\n',' ')[:200]
def canon(d,cols): 
    d=d.reset_index(); d=d.reindex(columns=sorted(set(d.columns)|set(cols)))
    s=d.astype('string').fillna('~'); return d.iloc[s.sort_values(list(s.columns)).index].reset_index(drop=True)
name=lambda t,k: t+''.join(f'__{a}_{b}' for a,b in k.items())
if mode=='cold':
    for t,k in calls:
        s=time.time()
        try:
            d=getattr(c,t)(**k); pickle.dump(d,open(f'{out}/{name(t,k)}.pkl','wb')); 
            w=d.index.get_level_values('t').value_counts().sort_index().to_dict() if 't' in d.index.names else {}
            print(f'COLD {name(t,k)} {len(d)} {round(time.time()-s)}s {w}',flush=True)
        except Exception as e: print('COLD-FAIL',name(t,k),repr(e)[:300],flush=True)
else:
    # Counted with a profile hook: replacing id_walk would move the cache fingerprint and force a rebuild.
    walked=[]; code=getattr(LT.id_walk,'__wrapped__',LT.id_walk).__code__
    def hook(frame,event,arg):
        if event=='call' and frame.f_code is code: walked.append(len(frame.f_locals.get('df',())))
    for t,k in calls:
        s=time.time(); p=f'{out}/{name(t,k)}.pkl'
        if not os.path.exists(p): continue
        want=pickle.load(open(p,'rb')); walked.clear(); r={}
        try:
            sys.setprofile(hook); d=getattr(c,t)(**k); sys.setprofile(None); r['warm']=same(d,want); r['id_walk calls on the warm read']=list(walked)
            f=ll.Country('Tanzania',assume_cache_fresh=True); r['assume_cache_fresh']=same(getattr(f,t)(**k),want)
        except Exception as e: r['fail']=repr(e)[:300]
        if 't' in want.index.names:
            bad=[]; 
            for w in c.waves:
                try: g=getattr(c,t)(waves=[w],**k)
                except Exception as e: bad.append((w,repr(e)[:120])); continue
                sl=want[want.index.get_level_values('t')==w]
                if not len(sl) and not len(g): continue
                x=same(canon(g,sl.reset_index().columns).astype('string').fillna('~'),canon(sl,g.reset_index().columns).astype('string').fillna('~')) if len(g)==len(sl) else f'{len(g)} rows, slice {len(sl)}'
                if x is not True: bad.append((w,x))
            r['one-wave']=bad or True
        if not k:
            try:
                q=ll.Feature(t)(['Tanzania']); q=q.droplevel('country') if 'country' in q.index.names else q
                key=lambda d:sorted(set(zip(d.index.get_level_values('t'),d.index.get_level_values('i')))) if {'t','i'}<=set(d.index.names) else len(d)
                r['Feature ids']=key(q)==key(want); r['Feature rows']=(len(q),len(want))
            except Exception as e: r['Feature']=repr(e)[:160]
        print('REREAD',name(t,k),round(time.time()-s),'s',json.dumps(r,default=str),flush=True)
