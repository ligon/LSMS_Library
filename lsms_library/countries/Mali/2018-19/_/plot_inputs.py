"""Own EHCVM 2018 inputs at two grains, never summed (GH #1483, #1696).

s16b: household inputs, native use=Oui, on plot_id='Farm-level'; never parcel
allocated.  s16a: parcel inorganic fertilizer, manure and phytosanitary
answers/amounts on plot_id="{field}_{parcel}", the plot_features key.  989
households report the DAP catch-all at both grains, so a household total is
one grain or the other, never their sum (Mali CONTENTS.org, GH #1696).
"""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / '_'))

from lsms_library.local_tools import _capture_dvc_l1_stata, get_dataframe, to_parquet
from mali import (i as household_id, ehcvm_2018_parcel_inputs,
                  ehcvm_plot_inputs_with_parcels)
from s16b_header_adapter import s16b_plot_inputs_for_wave


def build():
    raw = get_dataframe('../Data/s16b_me_mli2018.dta', convert_categoricals=False)
    household = s16b_plot_inputs_for_wave(raw, '2018-19', household_id=household_id)
    with _capture_dvc_l1_stata('../Data/s16a_me_mli2018.dta') as source_receipt:
        s16a = get_dataframe('../Data/s16a_me_mli2018.dta', convert_categoricals=True)
    parcels = ehcvm_2018_parcel_inputs(s16a)
    frame = ehcvm_plot_inputs_with_parcels(household, parcels)
    # This receipt covers only the non-Farm-level operand (GH #1696 §§3-5).
    if source_receipt and not parcels.empty:
        frame.attrs["_mali2018_s16a_operand"] = {
            "version": 1, "role": "plot_inputs", **source_receipt,
        }
    to_parquet(frame, 'plot_inputs.parquet')


if __name__ == '__main__':
    build()
