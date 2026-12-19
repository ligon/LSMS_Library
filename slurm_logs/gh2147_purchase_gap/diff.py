import json, sys, collections
a, b = (json.load(open(p)) for p in sys.argv[1:3])
keys = sorted((set(a) | set(b)) - {'_lsms_library'})
moved = [k for k in keys if a.get(k) != b.get(k)]
by = collections.Counter(k.split(':')[0] for k in moved)
tot = collections.Counter(k.split(':')[0] for k in keys)
none_both = sum(1 for k in keys if a.get(k) in (None, '') and b.get(k) in (None, ''))
print({kind: f'{by[kind]}/{tot[kind]}' for kind in sorted(tot)}, 'none-both', none_both)
countries = collections.Counter(k.split(':')[1].split('/')[0] for k in moved if k.split(':')[0] in ('tch','wih','fwimp'))
print('countries moved:', dict(countries))
print('sample:', moved[:8])
