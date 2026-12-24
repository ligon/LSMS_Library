"""household_residence, NPS rounds 2-4 (GH #2290).  Round 1 has nothing to compare with.

The Uniform Panel cover holds all three rounds and both 2014-15 samples, with the two
corrected round 3 keys.  Round 2's distance is in the producer's geovariables.  See ``_/tanzania_residence.py``.
"""
from lsms_library.countries.Tanzania._.tanzania_residence import build_upd
from lsms_library.local_tools import get_categorical_mapping, to_parquet

NAMES = get_categorical_mapping(tablename='upd_district_code', idxvars='Code',
                                **{'District': 'District'})

to_parquet(build_upd('../Data/upd4_hh_a.dta', NAMES,
                     '../Data/NPS-R2/HH.Geovariables_Y2.dta'), 'household_residence.parquet')
