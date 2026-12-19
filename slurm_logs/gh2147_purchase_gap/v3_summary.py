"""Summarise v3_holdout.py output: accuracy by rung, plain and gap-weighted."""
import json, sys
from pathlib import Path
d = Path(sys.argv[1])
rows = [json.loads(p.read_text()) for p in sorted(d.glob('*.json'))]
lv = ['v', 'District', 'Region', 'national']
tot = {l: [0, 0] for l in lv}
mix = {k: [0, 0.0, 0] for k in ('step', 'package', 'step_package')}
fills = {l: 0 for l in lv}
T = S = H = W = 0
print(f"{'round':22s} {'tests':>7s} {'scored':>7s} {'hit%':>6s} " + ' '.join(f'{l:>14s}' for l in lv))
for r in rows:
    T += r['tests']; S += r['scored']; H += r['hits']; W += r['withheld_tests']
    cells = []
    for l in lv:
        s, h = r['by_level'].get(l, [0, 0])
        tot[l][0] += s; tot[l][1] += h
        cells.append(f'{h/s*100:5.1f}% ({s:6d})' if s else ' ' * 14)
        fills[l] += r['gap_fills_by_level'].get(l, 0)
    for k in mix:
        for i in range(3):
            mix[k][i] += r['mix'][k][i]
    print(f"{r['country']+' '+r['wave']:22s} {r['tests']:7d} {r['scored']:7d} {r['hits']/r['scored']*100:5.1f}% " + ' '.join(cells))
print(f"{'all':22s} {T:7d} {S:7d} {H/S*100:5.1f}% " + ' '.join(f'{tot[l][1]/tot[l][0]*100:5.1f}% ({tot[l][0]:6d})' for l in lv))
print('withheld tests (R11):', W, ' unscored:', T - S)
print('scored share by rung:', {l: round(tot[l][0] / S * 100, 1) for l in lv})
nf = sum(fills.values())
print('gap fills by rung:', fills, {l: round(fills[l] / nf * 100, 1) for l in lv})
print('step-weighted (by real fills of each rung, round-by-round rates):',
      round(mix['step'][1] / mix['step'][0] * 100, 1), 'of', mix['step'][0], 'fills matched of', mix['step'][2])
print('package-weighted:', round(mix['package'][1] / mix['package'][0] * 100, 1), 'matched', mix['package'][0])
print('step x package:', round(mix['step_package'][1] / mix['step_package'][0] * 100, 1), 'matched', mix['step_package'][0])
