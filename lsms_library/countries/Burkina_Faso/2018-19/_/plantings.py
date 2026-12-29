"""Burkina Faso EHCVM 2018–19. Preserve both fieldwork groups and their screens."""
import pandas as pd

from lsms_library.countries.Burkina_Faso._.burkina_faso import ehcvm_i
from lsms_library.ehcvm_plantings import finish, read_roster, section16
from lsms_library.local_tools import get_categorical_mapping, get_dataframe, to_parquet


codes, labels = read_roster('../Data/s16c_me_bfa2018.dta')
parcels = get_dataframe('../Data/s16a_me_bfa2018.dta', convert_categoricals=False,
                        missing_codes=False)
food = get_categorical_mapping(tablename='harmonize_food', idxvars='Original Label',
                               **{'Preferred Label': 'Preferred Label'})
crop = labels.s16cq04.astype('string').str.strip()
lines = section16(
    codes, labels, parcels, country='Burkina_Faso', wave='2018-19',
    household=pd.Series([ehcvm_i(g, h) for g, h in zip(codes.grappe, codes.menage)],
                        index=codes.index),
    crop=crop.map(food).astype('string').fillna(crop))
to_parquet(finish(lines, country='Burkina_Faso'), 'plantings.parquet')
