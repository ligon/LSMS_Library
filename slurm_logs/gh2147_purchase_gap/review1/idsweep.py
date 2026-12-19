"""Intersect the branch diff's numeric tokens with every household id `i` held in a root's parquets."""
import json, glob, sys, os, collections
import pyarrow.parquet as pq
toks = set(json.load(open('/global/scratch/users/ligon/tmp/sue-compute/scripts2147r1/tokens.json')))
root = sys.argv[1]
hits = collections.defaultdict(set); nfiles = 0; countries = set()
for f in glob.glob(f'{root}/*/var/*.parquet') + glob.glob(f'{root}/*/*/_/*.parquet'):
    try:
        names = pq.read_schema(f).names
    except Exception:
        continue
    if 'i' not in names:
        continue
    try:
        col = pq.read_table(f, columns=['i']).column('i').to_pandas()
    except Exception:
        continue
    nfiles += 1
    c = os.path.relpath(f, root).split('/')[0]; countries.add(c)
    vals = set(col.dropna().astype(str).unique())
    for t in toks & vals:
        hits[t].add(c)
print('files with i', nfiles, 'countries', sorted(countries))
for t in sorted(hits):
    print(t, sorted(hits[t]))
