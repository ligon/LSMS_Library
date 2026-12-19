"""The six EHCVM rounds' totals from validate.py's JSONs (fe_gap call).

  ehcvm_totals.py ROOT TAG
"""
import json, sys
from pathlib import Path
root, tag = Path(sys.argv[1]), sys.argv[2]
ROUNDS = ('2018-19', '2021-22')
tot = dict(gaps=0, filled=0, amount=0.0, partial=0, completed=0, national=0)
for c in ('Burkina_Faso', 'Mali', 'Niger'):
    a = json.loads((root / tag / f'{c}.json').read_text())['calls']['fe_gap']['attrs']
    cov = a['food_purchase_coverage'][c]
    for w in ROUNDS:
        p = cov[w]['roles']['purchased']; av = p['after_valuation']
        gaps = p.get('positive_quantity_blank', 0) + p.get('positive_quantity_zero', 0)
        row = dict(gaps=gaps, filled=av['filled'], amount=av['filled_amount'],
                   partial=p['households_with_payment_and_gap'], completed=av['households_completed'],
                   national=av['filled_by_level'].get('national', 0))
        print(c, w, {k: (round(v) if isinstance(v, float) else v) for k, v in row.items()},
              'levels', av['filled_by_level'])
        for k in tot:
            tot[k] += row[k]
print('six rounds:', {k: (round(v) if isinstance(v, float) else v) for k, v in tot.items()})
