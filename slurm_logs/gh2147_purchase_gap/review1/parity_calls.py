"""Run default and existing-rung calls; pickle frame, attrs, warnings. argv: country outdir arm(base|head)"""
import os as _os, sys as _sys
_claim = _os.path.join(_os.path.dirname(_os.path.abspath(_sys.argv[2])), 'claims', 'parity-%s-%s' % (_sys.argv[3], _sys.argv[1]))
_os.makedirs(_os.path.dirname(_claim), exist_ok=True)
if _os.environ.get('SUE_CLAIMED') != _os.path.basename(_claim):  # the runner claims before it calls
    try:
        _os.mkdir(_claim)
    except FileExistsError:
        print('skipped: claimed by another step', _claim, flush=True); _sys.exit(0)
import sys, os, pickle, time, warnings, subprocess, traceback
country, outdir, arm = sys.argv[1:4]
import lsms_library as ll, lsms_library
top = os.environ['REV_CHECKOUT']
assert os.path.realpath(lsms_library.__file__).startswith(os.path.realpath(top)+os.sep), lsms_library.__file__
head = subprocess.check_output(['git','-C',top,'rev-parse','HEAD'],text=True).strip()
print('arm', arm, 'head', head, 'country', country, 'root', os.environ['LSMS_DATA_DIR'], flush=True)
os.makedirs(outdir, exist_ok=True)
C = ll.Country(country)
waves = list(C.waves)
last = [waves[-1]]
calls = {
 'fe_default': lambda: C.food_expenditures(),
 'fe_purchased': lambda: C.food_expenditures(basis='purchased'),
 'fe_total': lambda: C.food_expenditures(basis='total'),
 'fe_total_own': lambda: C.food_expenditures(basis='total', valuation='own_price'),
 'fe_total_med': lambda: C.food_expenditures(basis='total', valuation='median_price'),
 'fe_total_both': lambda: C.food_expenditures(basis='total', valuation=('own_price','median_price')),
 'fe_week': lambda: C.food_expenditures(period='week'),
 'fe_agg': lambda: C.food_expenditures(labels='Aggregate'),
 'fe_region': lambda: C.food_expenditures(market='Region'),
 'fe_last': lambda: C.food_expenditures(waves=last),
 'fe_fx': lambda: C.food_expenditures(numeraire='FX'),
 'fp_default': lambda: C.food_prices(),
 'fq_default': lambda: C.food_quantities(),
 'fq_week': lambda: C.food_quantities(period='week'),
 'feat_default': lambda: ll.Feature('food_expenditures')([country]),
 'feat_week': lambda: ll.Feature('food_expenditures')([country], period='week'),
 'feat_total_med': lambda: ll.Feature('food_expenditures')([country], basis='total', valuation='median_price'),
 'fa': lambda: C.food_acquired(),
}
def fav(r):
    from lsms_library.transformations import food_acquired_valued
    return food_acquired_valued(C.food_acquired(), r, geo=C._valuation_geo(None))
calls['fav_own'] = lambda: fav('own_price')
calls['fav_med'] = lambda: fav('median_price')
for name, f in calls.items():
    t = time.time()
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter('always')
        try:
            df = f(); err = None
        except Exception as e:
            df = None; err = (type(e).__name__, str(e))
    ws = sorted({(x.category.__name__, str(x.message)) for x in w})
    with open(f'{outdir}/{name}.pkl','wb') as fh:
        pickle.dump({'df': df, 'attrs': dict(df.attrs) if df is not None else None, 'err': err, 'warn': ws}, fh)
    print(f'{name:16s} {None if df is None else df.shape} {err and (err[0], err[1][:90])} {time.time()-t:.1f}s', flush=True)
