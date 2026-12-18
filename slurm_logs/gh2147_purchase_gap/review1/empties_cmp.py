import pickle, sys
O = sys.argv[1]
src = open('/global/scratch/users/ligon/tmp/sue-compute/scripts2147r1/compare.py').read().split('tot=same')[0]; ns = {}; exec(src, ns); eq = ns['eq']; _N = ns['_N']
def clean(d):
    return {x: (tuple(map(_N, y)) if x == 'err' else y) for x, y in d.items()}
for c in sys.argv[2:]:
    b = pickle.load(open(f'{O}/emp-base-{c}.pkl', 'rb')); h = pickle.load(open(f'{O}/emp-head-{c}.pkl', 'rb'))
    nd = 0
    for k in b:
        r = eq(clean(b[k]), clean(h[k]))
        if r: nd += 1; print(k, b[k].get('shape'), str(b[k].get('err'))[:160], r[:4])
    print(c, 'calls', len(b), 'zero-row', sum(1 for v in b.values() if v.get('shape', (1,))[0] == 0),
          'errors', sum('err' in v for v in b.values()), 'differ', nd)
