"""The committed crosswalk against a list of changed ids.  Usage: check_crosswalk.py LIST.csv BASE_REF, from the top of the checkout."""
import sys,json,csv,subprocess,os
T='lsms_library/countries/Tanzania/_/updated_ids.json'; L,R=sys.argv[1:3]
new=json.load(open(T)); old=json.loads(subprocess.check_output(['git','show',f'{R}:{T}']))
ch={(t,h,old.get(t,{}).get(h,h),new.get(t,{}).get(h,h)) for t in set(old)|set(new) for h in set(old.get(t,{}))|set(new.get(t,{})) if old.get(t,{}).get(h,h)!=new.get(t,{}).get(h,h)}
want={(r['round'],r['raw_id'],r['old_served_id'],r['new_served_id']) for r in csv.DictReader(open(L))}
print(len(ch),'changed,',len(want),'in the list, equal:',ch==want); print(sorted(ch-want)[:5],sorted(want-ch)[:5])
print({t:len(m) for t,m in new.items()},'panel_ids',len(json.load(open(os.path.dirname(T)+'/panel_ids.json'))))
