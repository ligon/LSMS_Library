"""Coverage of the purchase-gap rung by country, as a markdown table.

  coverage_table.py ROOT TAG

Reads the fe_gap call's attrs (basis 'purchased', all waves).  Unserved
is the gaps no rung serves: gaps minus those without a unit, those Site Q
flags, and those filled.
"""
import json, sys
from pathlib import Path
root, tag = Path(sys.argv[1]), sys.argv[2]
print('| country | gaps | filled | % | v | District | Region | national | no unit | Site Q high / low | unserved | amount filled |')
print('|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|')
tot = dict(g=0, f=0)
for p in sorted((root / tag).glob('*.json')):
    o = json.loads(p.read_text()); c = o['country']
    a = o['calls'].get('fe_gap', {}).get('attrs')
    if not a:
        print(f'| {c} | (no food_acquired) |' + ' |' * 10); continue
    vs, vg = a['valuation_sources'], a['valuation_purchase_gaps']
    g, f = vs['purchase_gaps'], vs['purchase_gap_median']
    nu = vs['purchase_gaps_without_unit']
    hi, lo = vs['purchase_gaps_quantity_implausibly_high'], vs['purchase_gaps_quantity_implausibly_low']
    lv = vg['levels']
    cell = lambda k: f"{lv[k]:,}" if k in lv else '–'
    pct = f"{100 * f / g:.1f}" if g else '–'
    print(f"| {c} | {g:,} | {f:,} | {pct} | {cell('v')} | {cell('District')} | {cell('Region')} | {cell('national')} | "
          f"{nu:,} | {hi} / {lo} | {g - nu - hi - lo - f:,} | {vg['filled_amount']:,.0f} |")
    tot['g'] += g; tot['f'] += f
print(f"\nall: {tot['f']:,} of {tot['g']:,} gaps filled")
