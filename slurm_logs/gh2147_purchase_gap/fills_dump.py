"""Dump the purchase-gap fill ledger per country (issue 2147)."""
import sys, warnings
from pathlib import Path
import pandas as pd
import lsms_library as ll
import lsms_library._food_expenditure_coverage as FC

out = Path(sys.argv[1]); out.mkdir(parents=True, exist_ok=True)
for country in sys.argv[2:]:
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        ll.Country(country).food_expenditures(valuation='purchase_gap_median')
    f = FC.purchase_gap_inputs()
    f = f[f['country'] == country]
    f.to_csv(out / f'{country}_fills.csv', index=False)
    top = f.sort_values('Expenditure', ascending=False).head(8)
    print(country, len(f), f['Expenditure'].sum())
    print(top[['t', 'i', 'j', 'u', 'Quantity', 'valuation_price', 'Expenditure',
               'valuation_level', 'valuation_households']].to_string())
