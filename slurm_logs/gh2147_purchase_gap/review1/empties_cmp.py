"""Per-wave empties: base vs head, with root/clone paths normalised (compare._N)."""
import pickle, sys
O, COUNTRIES = sys.argv[1], list(sys.argv[2:])   # read before compare.py's header rewrites sys.argv
src = open('/global/scratch/users/ligon/tmp/sue-compute/scripts2147r1/compare.py').read().split('tot=same')[0]
ns = {}; exec(src, ns); eq = ns['eq']; _N = ns['_N']
import os, re
if os.environ.get('MASK_BLOB'):  # the make backend names one linked L1 blob; mask which one
    _N0 = _N
    _N = lambda m: re.sub(r'dvc-cache/(files/md5/)?[0-9a-f]{2}/[0-9a-f]{30}', 'dvc-cache/BLOB', _N0(m))
def clean(d):
    return {x: (tuple(map(_N, y)) if x == 'err' else y) for x, y in d.items()}
for c in COUNTRIES:
    b = pickle.load(open(f'{O}/emp-base-{c}.pkl', 'rb')); h = pickle.load(open(f'{O}/emp-head-{c}.pkl', 'rb'))
    assert list(b) == list(h), (c, set(b) ^ set(h))
    nd = 0; shown = 0
    for k in b:
        r = eq(clean(b[k]), clean(h[k]))
        if r:
            nd += 1
            print(k, b[k].get('shape'), str(b[k].get('err'))[:120], r[:4])
            if shown < 1 and 'err' in b[k] and 'err' in h[k]:
                x, y = clean(b[k])['err'][1], clean(h[k])['err'][1]
                i = next((n for n, (p, q) in enumerate(zip(x, y)) if p != q), min(len(x), len(y)))
                print('   first difference at char', i, '| base:', repr(x[max(0, i - 60):i + 60]), '| head:', repr(y[max(0, i - 60):i + 60]))
                shown += 1
    print(c, 'calls', len(b), 'zero-row', sum(1 for v in b.values() if v.get('shape', (1,))[0] == 0),
          'errors', sum('err' in v for v in b.values()), 'differ', nd, flush=True)
