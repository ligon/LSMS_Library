"""Own EHCVM 2018 inputs at two grains, never summed (GH #1483, #1696).

s16b: household inputs, native use=Oui, on plot_id='Farm-level'; never parcel
allocated.  s16a: parcel inorganic fertilizer (16A.27 use answer, 16A.29
amounts) on plot_id="{field}_{parcel}", the plot_features key.  989
households report the DAP catch-all at both grains, so a household total is
one grain or the other, never their sum (Mali CONTENTS.org, GH #1696).
"""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / '_'))

from lsms_library.local_tools import get_dataframe, to_parquet
from mali import (i as household_id, ehcvm_parcel_inorganic_inputs,
                  ehcvm_plot_inputs_with_parcels)
from s16b_header_adapter import s16b_plot_inputs_for_wave


def build():
    raw = get_dataframe('../Data/s16b_me_mli2018.dta', convert_categoricals=False)
    household = s16b_plot_inputs_for_wave(raw, '2018-19', household_id=household_id)
    s16a = get_dataframe('../Data/s16a_me_mli2018.dta', convert_categoricals=True)
    parcels = ehcvm_parcel_inorganic_inputs(s16a, '2018-19')
    frame = ehcvm_plot_inputs_with_parcels(household, parcels)
    to_parquet(frame, 'plot_inputs.parquet')


if __name__ == '__main__':
    build()
