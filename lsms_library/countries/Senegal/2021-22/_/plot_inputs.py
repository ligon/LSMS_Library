"""Senegal 2021-22 household s16b driver (GH #1483).

Keep sanctioned writer inference in this wave. Public projection retains
full native unresolved/compound seed descriptions and missing-unit rows;
complete unfiltered raw transport lives in s16b_rows.
"""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / '_'))

from lsms_library.ehcvm import derive_unknown_manure_total, stamp_unknown_manure_total
from lsms_library.s16b_corrections import correct_s16b, stamp_s16b
from lsms_library.local_tools import get_dataframe, get_categorical_mapping, to_parquet
from senegal import i
from s16b_2021 import derive_sac_gros, s16b_plot_inputs


def build():
    from lsms_library.ehcvm import served_unit_labels

    maps = {name: get_categorical_mapping(
        tablename=name, idxvars='Original Label',
        **{'Preferred Label': 'Preferred Label'})
        for name in ('harmonize_input', 'harmonize_seed_crop', 'u')}
    original = get_dataframe('../Data/s16b_me_sen2021.dta', convert_categoricals=False)
    # GH #2214. Check the reviewed source lines before mapping units.
    raw, reviewed = correct_s16b(original, country='Senegal', wave='2021-22')
    frame = s16b_plot_inputs(raw, household_id=i,
                            input_map=maps['harmonize_input'],
                            seed_crop_map=maps['harmonize_seed_crop'], unit_map=maps['u'])
    # GH #2343 (ruling @ligon 2026-12-23): an organic total of 98 is unknown where one of the
    # household's own 16A.24 amounts is the corralling code 98.  Quantity is NA and the row
    # carries the registry key; u and the raw transport (s16bq03a included) are unchanged.
    s16a = get_dataframe('../Data/s16a_me_sen2021.dta', convert_categoricals=False)
    frame = stamp_unknown_manure_total(frame, derive_unknown_manure_total(frame, s16a),
                                       'Senegal')
    frame = stamp_s16b(frame, reviewed, country='Senegal', wave='2021-22')
    # As in 2018-19, use the merged u vocabulary for the two independently
    # decoded acquisition units. The Country mapper only reaches u by name.
    for column in ('Unit_received_as_gift', 'Unit_purchased'):
        labels = frame[column].dropna().unique()
        served = dict(zip(labels, served_unit_labels('Senegal', labels)))
        frame[column] = frame[column].replace(served)
    # GH #2485 / #2848 (ruling @ligon 2026-12-31): Section 16C's seed kilograms
    # and planted areas decide the seed lines the classifier leaves open.
    s16c = get_dataframe('../Data/s16c_me_sen2021.dta', convert_categoricals=False)
    frame = derive_sac_gros(frame, original, s16a, s16c)
    to_parquet(frame, 'plot_inputs.parquet')


if __name__ == '__main__':
    build()
