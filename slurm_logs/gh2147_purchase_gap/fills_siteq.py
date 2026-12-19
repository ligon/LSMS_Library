"""How many purchase-gap fills sit on a quantity Site Q flags (issue 2147)."""
import json, sys, warnings
import pandas as pd
import lsms_library as ll
import lsms_library._food_expenditure_coverage as FC
from lsms_library.quantity_audit import quantity_reports

res = {}
for country in sys.argv[2:]:
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            c = ll.Country(country)
            c.food_expenditures(valuation='purchase_gap_median')
        f = FC.purchase_gap_inputs()
        f = f[f['country'] == country].copy()
        flagged = set()
        for rep in quantity_reports(country=country, table='food_acquired'):
            if rep.get('column') != 'Quantity' or rep.get('direction') != 'high':
                continue
            for o in rep['offenders']:
                flagged.add((str(rep.get('wave')), str(o.get('i')), str(o.get('j')), str(o.get('u'))))
        key = list(zip(f['t'].astype(str), f['i'].astype(str), f['j'].astype(str), f['u'].astype(str)))
        f['siteq'] = [k in flagged for k in key]
        tot = float(f['Expenditure'].sum())
        res[country] = {'fills': int(len(f)), 'amount': tot, 'siteq_flagged_offenders': len(flagged),
                        'fills_flagged': int(f['siteq'].sum()),
                        'amount_flagged': float(f.loc[f['siteq'], 'Expenditure'].sum()),
                        'top_flagged': f[f['siteq']].nlargest(3, 'Expenditure')[
                            ['t', 'i', 'j', 'u', 'Quantity', 'Expenditure', 'valuation_level']].to_dict('records')}
    except Exception as exc:
        res[country] = f'ERR {type(exc).__name__}: {exc}'[:400]
    print(country, json.dumps(res[country], default=str)[:600], flush=True)
json.dump(res, open(sys.argv[1], 'w'), indent=1, default=str)
