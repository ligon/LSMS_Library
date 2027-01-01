"""Build crop_production for Mali EHCVM 2018-19 (GH #824; Niger's pattern).

Single source file: s16c_me_mli2018.dta, one row per (field, parcel, crop) with
the harvest and the sale on the same line, so no cross-file join is needed.

    plot_id        "{s16cq02}_{s16cq03}", the spelling of plot_features' plot_id
                   (all 7,992 rows find their plot in s16a)
    crop           s16cq04 -> harmonize_food Preferred Label
    Quantity, u    s16cq12a, s16cq12b; NA on 607 rows with no harvest recorded,
                   236 of them 'Recolte nulle'
    Quantity_sold  s16cq16a
    Unit_sold      s16cq16b, in its own value-label set: code 7 is 'Sacs de
                   100 kg' on s16cq12b and 'Sac-100 Kg' here, so raw labels agree
                   on 705 of 2,101 priced rows and codes on 1,856.  Both go
                   through the u table, and the 245 real disagreements stay.
    Value_sold     s16cq17
    intercropped   s16cq07
    condition      s16cq12c, "Etat du produit", by code through
                   harmonize_crop_condition_ehcvm1 (GH #1436); the sentinel on a
                   blank code
    condition_native  the same answer as recorded, NA on a blank code

Where Mali's file differs from Niger's: the index is (t, i, plot_id, crop, condition),
as in Mali's EAC-I waves, with `u` a column that is NA where no unit is recorded; Niger
indexes `u` and fills `Unknown`.  Everything else is the same rule: served as
recorded, nothing masked; a line whose s16cq15 is 'Non' is 0 sold with
Sale_response = gate-no (GH #2847, ruling 2026-12-31; it was NA until then).

s16cq12a asks the quantity ALREADY harvested.  On a line whose s16cq10 is 'Non' it
is served as recorded and carries the window key
Mali::crop_production::harvest-to-date (GH #1437).

Condition_sold and condition_sold_native carry s16cq16c independently of the
harvest state; the own five-code sold list uses the existing fold (GH1528).

See mali.py, "crop_production: the EHCVM waves".
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet
from mali import (ehcvm_crop_condition_labels, ehcvm_crop_conditions, ehcvm_crop_sold_conditions,
                  ehcvm_crop_labels, ehcvm_household_ids, ehcvm_intercropped,
                  ehcvm_plot_ids, ehcvm_unit_labels,
                  finish_ehcvm_crop_production, sale_gate, serve_sale_answers,
                  stamp_harvest_to_date)

src = get_dataframe('../Data/s16c_me_mli2018.dta', convert_categoricals=True)
src_codes = get_dataframe('../Data/s16c_me_mli2018.dta', convert_categoricals=False)

df = pd.DataFrame({
    'i':             ehcvm_household_ids(src).values,
    'plot_id':       ehcvm_plot_ids(src).values,
    'crop':          ehcvm_crop_labels(src['s16cq04']).values,
    'u':             ehcvm_unit_labels(src['s16cq12b']).values,
    'condition':     ehcvm_crop_conditions(src_codes['s16cq12c']).values,
    'condition_native': ehcvm_crop_condition_labels(src['s16cq12c']).values,
    'Quantity':      src['s16cq12a'].values,
    'Quantity_sold': src['s16cq16a'].values,
    'Unit_sold':     ehcvm_unit_labels(src['s16cq16b']).values,
    'Value_sold':    src['s16cq17'].values,
    'Condition_sold': ehcvm_crop_sold_conditions(src_codes['s16cq16c']).values,
    'condition_sold_native': ehcvm_crop_condition_labels(src['s16cq16c']).values,
    'intercropped':  ehcvm_intercropped(src['s16cq07']).values,
    'finished':      src['s16cq10'].values,
})

df = finish_ehcvm_crop_production(stamp_harvest_to_date(df), '2018-19')


# GH #2847 (rulings D1, D2 of 2026-12-31; replaces the 2026-11-04 ruling).  16C.15 is
# asked on the harvest line ("2=Non -> 16C.21"), so a 'Non' is 0 sold on its own row,
# Sale_response = gate-no.  The form sends a nil harvest, and a harvest not yet begun
# (16C.11, "Si 100% -> culture suivante"), past the gate: an unanswered gate on such a
# line is not-asked; on any other line it would be blank (none is).  A 'Non' on an
# unfinished harvest (16C.10) is no sale to date: 0 like any other, marked
# gate-no-harvest-unfinished.
finished = src['s16cq10'].astype('string').str.strip()
skipped = (finished.eq('Recolte nulle')
           | (finished.eq('Non') & pd.to_numeric(src_codes['s16cq11'], errors='coerce').eq(100)))
df = serve_sale_answers(
    df, pd.DataFrame({'i': ehcvm_household_ids(src).values,
                      'plot_id': ehcvm_plot_ids(src).values,
                      'crop': ehcvm_crop_labels(src['s16cq04']).values}),
    sale_gate(src['s16cq15']), quantity=src['s16cq16a'], value=src['s16cq17'],
    on=['i', 'plot_id', 'crop'], not_asked=skipped.fillna(False).to_numpy(),
    unfinished=finished.eq('Non').fillna(False).to_numpy())

assert len(df) == len(src), 'crop_production 2018-19 lost a source row'
to_parquet(df, 'crop_production.parquet')
