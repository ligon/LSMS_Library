import pickle, sys, re
O = sys.argv[1]
for c in sys.argv[2:]:
    for arm in ('base', 'head'):
        d = pickle.load(open(f'{O}/emp-{arm}-{c}.pkl', 'rb'))
        for k, v in d.items():
            if 'err' in v:
                e = v['err']
                msg = re.sub(r'dvc-cache/\S+', 'dvc-cache/BLOB', str(e[1]))[:110]
                print(c, arm, k, e[0], '|', msg)
