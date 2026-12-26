"""Own 2021-22 Panel household s16b and parcel s16a input reports.

The own q02 card and closed source diagnosis bind the applied-input gate.
q03a/b describe use, q05/07a/b gifts, q08/09a/b purchases; own q09c is
explicitly Montant. Keep the combined q09a wording and raw answers. Native
panel i uses country i, before exactly one framework walk. s16a parcel
slots are reported beside s16b Farm-level, never allocated or summed
across grains (GH #1696). No Cross_Section or nutrient-grade change.
"""
import sys

sys.path.append('../../_/')
from lsms_library.ehcvm import served_unit_labels
from lsms_library._parcel_operand import attach_wave, capture_wave
from lsms_library.local_tools import (get_dataframe, to_parquet,
                                      get_categorical_mapping, format_id)
from lsms_library.s16b_corrections import correct_s16b, stamp_s16b
from burkina_faso import (i, ehcvm_s16a_plot_inputs,
                          ehcvm_plot_inputs_with_parcels)
from s16b_2021 import build_s16b_candidate

def _write_wave(frame, filename):
    # The Country read-time table named 'u' does not reach these payload
    # columns. Use the same vocabulary, retaining their independent roles.
    for column in ('Unit_purchased', 'Unit_received_as_gift'):
        labels = frame[column].dropna().unique()
        frame[column] = frame[column].replace(dict(zip(
            labels, served_unit_labels('Burkina_Faso', labels))))
    with capture_wave('../Data/Panel/s16a_me_bfa2021.dta', country='Burkina_Faso',
                      wave='2021-22', table='plot_inputs') as source_evidence:
        parcel_source = get_dataframe('../Data/Panel/s16a_me_bfa2021.dta', convert_categoricals=False)
    parcels = ehcvm_s16a_plot_inputs(parcel_source, '2021-22')
    # Keep sanctioned caller inference in this wave, not the country helper.
    frame = ehcvm_plot_inputs_with_parcels(frame, parcels)
    frame = stamp_s16b(frame, reviewed, country='Burkina_Faso', wave='2021-22')
    attach_wave(frame, source_evidence, country='Burkina_Faso',
                wave='2021-22', table='plot_inputs')
    return to_parquet(frame, filename)


SOURCE = '../Data/Panel/s16b_me_bfa2021.dta'
raw, reviewed = correct_s16b(get_dataframe(SOURCE, convert_categoricals=False),
                            country='Burkina_Faso', wave='2021-22')
build_s16b_candidate(read=lambda path, **kwargs: raw, write=_write_wave,
                     get_map=get_categorical_mapping, id_fn=i, format_id=format_id,
                     source_path=SOURCE)
