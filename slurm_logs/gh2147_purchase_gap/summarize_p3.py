"""Summarize the Phase 3 validation JSONs for issue 2147 (V2, V4, V5).

  summarize_p3.py ROOT [HEADTAG [BASETAG]]
"""
import json, sys
from pathlib import Path

root = Path(sys.argv[1])
HEADTAG = sys.argv[2] if len(sys.argv) > 2 else 'head'
head = {p.stem: json.loads(p.read_text()) for p in sorted((root / HEADTAG).glob('*.json'))}
BASETAG = sys.argv[3] if len(sys.argv) > 3 else 'base'
base = {p.stem: json.loads(p.read_text()) for p in sorted((root / BASETAG).glob('*.json'))}
v0dir = Path('/global/scratch/users/ligon/tmp/sue-compute/out/laneA-v0/v0e')
V0 = {}
for p in sorted(v0dir.glob('*.json')):
    r = json.loads(p.read_text())
    V0[(r['country'], r['wave'])] = r['full']['S_a']
LEV = {'0': 'v', '1': 'District', '2': 'Region', '3': 'national'}

print('== V4/V2 coverage per country (gap call, basis purchased)')
print('country | gaps | w/o unit | from zero | filled | none | levels | amount | donors excl | unclassified | recon | stopped | secs')
for c, r in head.items():
    if r.get('error'):
        print(c, 'ERROR', r['error'][-300:].replace('\n', ' | '))
        continue
    g = r['calls'].get('fe_gap', {})
    if g.get('error'):
        print(c, 'fe_gap ERROR', g['error'][:300]); continue
    a = g['attrs']; vs = a.get('valuation_sources', {}); pg = a.get('valuation_purchase_gaps', {})
    rec = r.get('reconcile', {}) or {}
    recs = {k: (v['max_abs'], v['base_rows_missing'], v['negative_rest']) if v else None for k, v in rec.items()}
    st = r.get('stopped') or {}
    print(' | '.join(map(str, (c, vs.get('purchase_gaps'), vs.get('purchase_gaps_without_unit'),
          vs.get('purchase_gaps_from_zero'), vs.get('purchase_gap_median'), vs.get('none'), pg.get('levels'),
          round(pg.get('filled_amount', 0)), sum((pg.get('donors_excluded') or {}).values()),
          pg.get('donors_unclassified'), recs,
          (round(st.get('total_dropped', 0) - st.get('total_stopped', 0), 6), st.get('max_abs_row_diff'),
           st.get('stopped_rows_not_in_dropped')), r.get('seconds')))))
    errs = {k: v['error'][:120] for k, v in r['calls'].items() if v.get('error')}
    if errs:
        print('   call errors:', errs)

print('\n== V2 per EHCVM round: API vs V0 S_a (full pool)')
for c in ('Burkina_Faso', 'Mali', 'Niger'):
    r = head.get(c)
    if not r or 'fe_gap' not in r['calls'] or r['calls']['fe_gap'].get('error'):
        continue
    cov = r['calls']['fe_gap']['attrs'].get('food_purchase_coverage', {}).get(c, {})
    for w, wr in sorted(cov.items()):
        p = wr.get('roles', {}).get('purchased', {})
        av = p.get('after_valuation', {})
        v0 = V0.get((c, w), {})
        print(c, w, '| partial before', p.get('households_with_payment_and_gap'),
              '| completed', av.get('households_completed'), 'V0 bills', v0.get('bills'),
              'V0 bills_served', v0.get('bills_served_recipients'),
              '| filled', av.get('filled'), 'V0 lines', v0.get('estimated_lines'),
              'V0 served', v0.get('lines_served_recipients'),
              '| gaps', p.get('positive_quantity_blank', 0) + p.get('positive_quantity_zero', 0),
              'remaining', av.get('remaining_gaps'))
        print('    levels API', av.get('filled_by_level'), 'V0', {LEV[k]: n for k, n in (v0.get('levels') or {}).items()})
        print('    amount API', round(av.get('filled_amount', 0)), 'V0', round(v0.get('filled_amount_served', 0)),
              '| by key', av.get('filled_by_key'))
    if r.get('ehcvm'):
        for w, e in r['ehcvm'].items():
            print('   extras', c, w, json.dumps(e))
    if r.get('bf_2054') is not None:
        bf = r['bf_2054']  # household ids are not printed (issue 2147 review: no row-level ids)
        if isinstance(bf, list):
            bf = [{k: ('<hh>' if k == 'i' else x) for k, x in row.items()} for row in bf]
        print('   BF 2054:', json.dumps(bf))

if base:
    print('\n== V5 base vs head (common calls)')
    bad = 0; n = 0
    for c in sorted(set(head) | set(base)):
        h, b = head.get(c), base.get(c)
        if not h or not b:
            print(c, 'missing', bool(h), bool(b)); continue
        for k in ['fa'] + [k for k in b['calls'] if k != 'fa']:
            hc, bc = h['calls'].get(k), b['calls'].get(k)
            if hc is None or bc is None:
                print(c, k, 'missing call'); bad += 1; continue
            n += 1
            if 'error' in hc or 'error' in bc:
                if hc.get('error') != bc.get('error'):
                    print(c, k, 'ERROR differs:', bc.get('error', '')[:150], '||', hc.get('error', '')[:150]); bad += 1
                continue
            same = hc['digest'] == bc['digest']
            ha, ba = hc.get('attrs'), bc.get('attrs')
            akeys = sorted(k2 for k2 in set(ha or {}) | set(ba or {}) if (ha or {}).get(k2) != (ba or {}).get(k2)) \
                if (ha is not None or ba is not None) else []
            if not same or akeys:
                bad += 1
                print(c, k, 'frame', 'equal' if same else 'DIFFERS', hc['shape'], bc['shape'], 'attrs differ:', akeys)
    print(f'V5: {n} call pairs compared, {bad} differ')
