"""Both rainy seasons of Tanzania NPS 2020-21 (Y5, Refresh Panel)."""
from lsms_library.countries.Tanzania._.tanzania_plantings import modern_plantings
from lsms_library.local_tools import to_parquet

to_parquet(modern_plantings('2020-21', ('ag_sec_4a.dta', 'ag_sec_4b.dta')), 'plantings.parquet')
