"""Burkina Faso EHCVM 2021–22 crop stands and shares in both samples."""
import pandas as pd

from lsms_library.countries.Burkina_Faso._.burkina_faso import cross_section_i
from lsms_library.ehcvm_plantings import finish, read_roster, section16
from lsms_library.local_tools import code_label_map, get_dataframe, to_parquet
from mapping import _code_labels, _crop_household_ids, _crop_label_table, _crop_maps


def component(name, crop_path, parcel_path):
    codes, labels = read_roster(crop_path)
    parcels = get_dataframe(parcel_path, convert_categoricals=False, missing_codes=False)
    household = (_crop_household_ids(codes) if name == 'Panel' else
                 pd.Series([cross_section_i(g, h) for g, h in zip(codes.grappe, codes.menage)],
                           index=codes.index))
    # The principal-crop dictionary resolves four codes in both files.
    # Apply #1723's display aliases to the other labels exactly as on harvest.
    main = code_label_map('planting_principal_2021', dirs=['../../_/'], dual_keys=False)
    principal = {int(k): v for k, v in main.items()}
    if set(principal) != {55, 58, 64, 65}:
        raise ValueError('Incomplete 2021–22 Burkina Faso principal-crop dictionary')
    raw = _code_labels(labels.s16cq04, codes.s16cq04, 's16cq04')
    food = _crop_maps()
    table = _crop_label_table(raw, principal, food)
    for code, label in principal.items():
        if table[code] != food.get(label, label):
            raise ValueError('Different planting and harvest display labels for a principal crop')
    frame = section16(
        codes, labels, parcels, country='Burkina_Faso', wave='2021-22',
        household=household, crop=codes.s16cq04.map(table).astype('string'))
    frame['SampleComponent'] = pd.Series(name, index=frame.index, dtype='string')
    source = pd.Series('16C.04', index=frame.index, dtype='string')
    frame['CropLabelSource'] = source.mask(frame.CropCode.isin(principal), '16A.08')
    return frame


panel = component('Panel', '../Data/Panel/s16c_me_bfa2021.dta',
                  '../Data/Panel/s16a_me_bfa2021.dta')
cross = component('Cross_Section', '../Data/Cross_Section/s16c_me_bfa2021.dta',
                  '../Data/Cross_Section/s16a_me_bfa2021.dta')
to_parquet(finish(panel, cross, country='Burkina_Faso'), 'plantings.parquet')
