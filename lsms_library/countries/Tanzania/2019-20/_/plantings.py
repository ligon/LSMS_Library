"""Both rainy seasons of Tanzania NPS 2019-20 (SDD, Extended Panel)."""
from lsms_library.countries.Tanzania._.tanzania_plantings import modern_plantings
from lsms_library.local_tools import to_parquet

to_parquet(modern_plantings('2019-20', ('AG_SEC_4A.dta', 'AG_SEC_4B.dta')), 'plantings.parquet')
