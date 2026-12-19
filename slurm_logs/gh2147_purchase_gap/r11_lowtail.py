"""How many purchase-gap fills Site Q's LOW tail would name (R11 uses the high tail only)."""
import json, sys, warnings
from pathlib import Path
import numpy as np
COUNTRIES = ['Benin', 'Burkina_Faso', 'CotedIvoire', 'Ethiopia', 'EthiopiaRHS', 'GhanaLSS',
             'GhanaSPS', 'Guinea-Bissau', 'Malawi', 'Mali', 'Niger', 'Nigeria', 'Panama',
             'Senegal', 'Tanzania', 'Togo', 'Uganda']
out = {}
for country in COUNTRIES:
    try:
        import lsms_library as ll
        from lsms_library import transformations as T
        from lsms_library.quantity_audit import implausible_quantities
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            c = ll.Country(country)
            fa = c.food_acquired()
            geo = c._valuation_geo()
            v = T.food_acquired_valued(fa, 'purchase_gap_median', geo=geo)
        low = implausible_quantities(fa, 'Quantity', table='food_acquired', tail='low')
        high = implausible_quantities(fa, 'Quantity', table='food_acquired', tail='high')
        filled = (v['ValuationSource'] == 'purchase_gap_median').to_numpy()
        amt = v['Expenditure'].to_numpy(dtype=float, na_value=np.nan)
        out[country] = dict(fills=int(filled.sum()), low_fills=int((filled & low).sum()),
                            low_amount=float(np.nansum(np.where(filled & low, amt, np.nan))),
                            withheld=int(v['valuation_withheld'].notna().sum()),
                            high_offenders=int(high.sum()), low_offenders=int(low.sum()))
    except Exception as exc:
        out[country] = f'ERR {type(exc).__name__}: {exc}'[:500]
    print(country, out[country], flush=True)
Path(sys.argv[1]).write_text(json.dumps(out, indent=1))
