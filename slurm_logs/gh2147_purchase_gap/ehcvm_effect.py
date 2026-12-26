"""Issue 2147: the six EHCVM rounds at one commit, for the donor-exclusion and low-tail effect.

  ehcvm_effect.py OUT.json

Per round: purchase gaps, fills by rung, filled amount, bills completed
(after_valuation.households_completed), gaps withheld per tail, and the donor
rows Site Q flags per tail (excluded from donating at a commit that has the
rule).  Read from Country(c).food_expenditures(valuation='purchase_gap_median').
"""
import json, sys, warnings
import numpy as np, pandas as pd
import lsms_library as ll
from lsms_library import transformations as T
from lsms_library.quantity_audit import implausible_quantities
GAP = 'purchase_gap_median'
ROUNDS = {'Burkina_Faso': ['2018-19', '2021-22'], 'Mali': ['2018-19', '2021-22'],
          'Niger': ['2018-19', '2021-22']}
out = {}
for c, waves in ROUNDS.items():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        C = ll.Country(c)
        fe = C.food_expenditures(valuation=GAP)
        fa = C.food_acquired()
    cov = fe.attrs['food_purchase_coverage'][c]
    s = pd.Series(T._level_or_column(fa, 's')).astype(str).to_numpy()
    value = pd.to_numeric(fa['Expenditure'], errors='coerce').to_numpy(dtype=float, na_value=np.nan)
    qty = pd.to_numeric(fa['Quantity'], errors='coerce').to_numpy(dtype=float, na_value=np.nan)
    labels = pd.Series(T._level_or_column(fa, 'u')).astype(str).str.strip()
    has_unit = ~(T._unit_sentinel_mask(fa) | T._is_currency_denominated(labels)
                 | labels.isin(['', '---']).to_numpy())
    pool = ((s == 'purchased') & np.isfinite(value) & (value > 0)
            & has_unit & np.isfinite(qty) & (qty > 0))
    donor, _ = T._purchase_gap_donors(fa, pool)
    flags = {t: implausible_quantities(fa, 'Quantity', table='food_acquired', tail=t)
             for t in ('high', 'low')}
    t = fa.index.get_level_values('t').astype(str).to_numpy()
    for w in waves:
        p = cov[w]['roles']['purchased']
        av = p.get('after_valuation', {})
        inw = t == w
        out[f'{c} {w}'] = {
            'gaps': p.get('positive_quantity_blank', 0) + p.get('positive_quantity_zero', 0),
            'filled': av.get('filled'), 'filled_by_level': av.get('filled_by_level'),
            'filled_amount': av.get('filled_amount'),
            'households_completed': av.get('households_completed'),
            'partial_before': p.get('households_with_payment_and_gap'),
            'remaining_gaps': av.get('remaining_gaps'),
            'withheld_high': av.get('withheld_quantity_implausibly_high'),
            'withheld_low': av.get('withheld_quantity_implausibly_low'),
            'donors_flagged_high': int((donor & flags['high'] & inw).sum()),
            'donors_flagged_low': int((donor & flags['low'] & inw).sum()),
            'donors': int((donor & inw).sum()),
        }
        print(f'{c} {w}', json.dumps(out[f'{c} {w}']), flush=True)
    out[c + ' attrs'] = {k: v for k, v in fe.attrs['valuation_purchase_gaps'].items()
                         if k not in ('gaps_by_key', 'filled_by_key')}
json.dump(out, open(sys.argv[1], 'w'), indent=1, default=str)
