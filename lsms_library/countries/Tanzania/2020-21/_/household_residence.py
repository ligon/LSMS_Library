"""household_residence, 2020-21 (GH #2290).  See ``_/tanzania_residence.py``."""
from lsms_library.countries.Tanzania._.tanzania_residence import build_2020
from lsms_library.local_tools import to_parquet

to_parquet(build_2020('../Data/hh_sec_a.dta'), 'household_residence.parquet')
