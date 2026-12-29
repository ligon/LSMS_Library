"""household_residence, 2019-20 (GH #2290).  See ``_/tanzania_residence.py``."""
from lsms_library.countries.Tanzania._.tanzania_residence import build_2019
from lsms_library.local_tools import to_parquet

to_parquet(build_2019('../Data/HH_SEC_A.dta'), 'household_residence.parquet')
