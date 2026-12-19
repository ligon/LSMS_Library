"""R11, both tails, per country: withheld gaps, would-be amounts, flagged donors.

  r11_summary2.py ROOT TAG [PRETAG]

PRETAG (optional) prints the fills and amount of an earlier run beside.
"""
import json, sys
from pathlib import Path
root, tag = Path(sys.argv[1]), sys.argv[2]
pre = sys.argv[3] if len(sys.argv) > 3 else None
hdr = (f"{'country':14s} {'fills':>7s} {'amount':>14s} | {'high rows/priceable':>19s} {'high amount':>13s} | "
       f"{'low rows/priceable':>18s} {'low amount':>10s} | {'donors excl':>11s}")
print(hdr + (f" | {'fills ' + pre:>12s} {'amount ' + pre:>16s}" if pre else ''))
for p in sorted((root / tag).glob('*.json')):
    o = json.loads(p.read_text()); c = o['country']
    a = o['calls'].get('fe_gap', {}).get('attrs')
    if not a:
        print(f"{c:14s} (no fe_gap)"); continue
    vs, vg = a['valuation_sources'], a['valuation_purchase_gaps']
    h, l = vg['quantity_implausibly_high'], vg['quantity_implausibly_low']
    line = (f"{c:14s} {vs['purchase_gap_median']:7d} {vg['filled_amount']:14,.2f} | "
            f"{h['rows']:9d}/{h['priceable']:<9d} {h['amount']:13,.2f} | "
            f"{l['rows']:8d}/{l['priceable']:<9d} {l['amount']:10,.2f} | "
            f"{vg['donors_excluded_implausible_quantity']:11d}")
    if pre and (root / pre / p.name).exists():
        b = json.loads((root / pre / p.name).read_text())['calls'].get('fe_gap', {}).get('attrs')
        if b:
            line += (f" | {b['valuation_sources']['purchase_gap_median']:12d} "
                     f"{b['valuation_purchase_gaps']['filled_amount']:16,.2f}")
    print(line)
