import os as _os, sys as _sys
_claim = _os.path.join(_os.path.dirname(_os.path.abspath(_sys.argv[2])), 'claims', 'emp-%s-%s' % (_sys.argv[1], '-'.join(_sys.argv[3:])))
_os.makedirs(_os.path.dirname(_claim), exist_ok=True)
if _os.environ.get('SUE_CLAIMED') != _os.path.basename(_claim):  # the runner claims before it calls
    try:
        _os.mkdir(_claim)
    except FileExistsError:
        print('skipped: claimed by another step', _claim, flush=True); _sys.exit(0)
import sys, os, pickle, warnings
warnings.filterwarnings('ignore')
import lsms_library as ll, pandas as pd
out={}
def rec(k,f):
    try:
        d=f(); out[k]={'shape':d.shape,'cols':list(d.columns),'idx':list(d.index.names),'attrs':dict(d.attrs),'df':d}
    except Exception as e: out[k]={'err':(type(e).__name__,str(e)[:300])}
tag,dest=sys.argv[1],sys.argv[2]; assert os.environ['LSMS_DATA_DIR'].startswith('/local/'), os.environ['LSMS_DATA_DIR']; print(ll.__file__, os.environ['LSMS_DATA_DIR'])
for c in sys.argv[3:]:
    C=ll.Country(c)
    for w in C.waves:
        rec((c,w,'default'),lambda:C.food_expenditures(waves=[w]))
        rec((c,w,'total'),lambda:C.food_expenditures(waves=[w],basis='total'))
        os.environ['LSMS_BUILD_BACKEND']='make'
        rec((c,w,'make'),lambda:ll.Country(c).food_expenditures(waves=[w]))
        del os.environ['LSMS_BUILD_BACKEND']
        F=ll.Country(c,assume_cache_fresh=True)
        rec((c,w,'fresh'),lambda:F.food_expenditures(waves=[w]))
    rec((c,'[]','default'),lambda:C.food_expenditures(waves=[]))
pickle.dump(out,open(dest,'wb')); print(tag,len(out))
