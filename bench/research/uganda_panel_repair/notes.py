"""Which notes and tests name a changed household id, and the counts the sampling record quotes.  Usage: python notes.py"""
import re, subprocess, pandas as pd
import links as L
c = pd.read_csv('results/changed_ids.csv', dtype=str, keep_default_na=False); ids = {}
for r in c.itertuples():
    for v in (r.raw_id, r.old_served_id, r.new_served_id): ids.setdefault(v, set()).add(r.round)
top = L.ROOT.parents[2]; files = [f for f in subprocess.check_output(['git', 'ls-files'], text=True, cwd=top).split() if re.search(r'\.(py|org|yml|yaml|md|rst|csv|json)$', f) and not re.search(r'panel_ids\.json|updated_ids\.json|uganda_panel_repair', f)]
tok = re.compile(r'H\d{5}-0[45]-\d\d|H\d{7}|\d{10,16}')
for f in files:
    try: t = (top / f).read_text(errors='ignore')
    except OSError: continue
    if 'ganda' not in t and 'ganda' not in f: continue
    hits = {}
    for n, line in enumerate(t.splitlines(), 1):
        for m in tok.findall(line):
            if m in ids: hits.setdefault(m, []).append(n)
    if hits: print(f, {k: v[:6] for k, v in sorted(hits.items())[:12]}, '...' if len(hits) > 12 else '')
new, _, _ = L.crosswalk(); code = lambda s: pd.to_numeric(s, errors='coerce')
p13, p15 = dict(zip(L.C13.h, code(L.C13.h1aq4a))), dict(zip(L.C15.id, code(L.C15.parish_code))); e13, e15 = dict(zip(L.C13.h, L.C13.ea)), dict(zip(L.C15.id, L.C15.ea))
for n, u in (('today', L.COMMITTED), ('repaired', new)):
    a = {u['2013-14'].get(h, h): h for h in L.RAW['2013-14']}; b = {u['2015-16'].get(h, h): h for h in L.RAW['2015-16']}; both = [(a[i], b[i]) for i in a if i in b]
    print(n, '2013-14 -> 2015-16: linked', len(both), 'same parish', sum(p13[x] == p15[y] for x, y in both), 'same ea', sum(e13[x] == e15[y] for x, y in both), 'ea pairs', len({(e13[x], e15[y]) for x, y in both}))
