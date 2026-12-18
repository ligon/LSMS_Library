"""R11 per country: fills before (PRE tag) and after (POST tag), and the withheld gaps."""
import json, sys
from pathlib import Path
root, pre, post = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
print(f"{'country':14s} {'fills pre':>9s} {'fills post':>10s} {'withheld':>8s} {'priceable':>9s} "
      f"{'amount pre':>14s} {'amount post':>14s} {'withheld amt':>14s} {'check':>6s}")
T = {}
for p in sorted((root / post).glob('*.json')):
    o = json.loads(p.read_text()); c = o['country']
    q = root / pre / p.name
    if not q.exists():
        continue
    a = o['calls'].get('fe_gap', {}).get('attrs')
    b = json.loads(q.read_text())['calls'].get('fe_gap', {}).get('attrs')
    if not a or not b:
        print(f"{c:14s} (no fe_gap)"); continue
    vs, vg = a['valuation_sources'], a['valuation_purchase_gaps']
    w = vg['quantity_implausibly_high']
    f1, f0 = vs['purchase_gap_median'], b['valuation_sources']['purchase_gap_median']
    m1, m0 = vg['filled_amount'], b['valuation_purchase_gaps']['filled_amount']
    ok = (f0 - f1 == w['priceable']) and abs((m0 - m1) - w['amount']) <= 1e-6 * max(1, m0)
    print(f"{c:14s} {f0:9d} {f1:10d} {w['rows']:8d} {w['priceable']:9d} {m0:14,.0f} {m1:14,.0f} "
          f"{w['amount']:14,.0f} {'ok' if ok else 'DIFF':>6s}  {dict((k, v) for k, v in w['levels'].items() if v)}")
