"""NPS-SDD 3A and 3B plot labor (Extended Panel, GH #2003 and #2097).

Both seasons put the family day slots in a separate time file. Check
every shared column on the paired plot before using any day slot.
"""
from lsms_library.countries.Tanzania._.tanzania_nps_labor import modern_plot_labor
from lsms_library.local_tools import get_dataframe, to_parquet

sec3a = get_dataframe('../Data/AG_SEC_3A.dta', convert_categoricals=False)
time3a = get_dataframe('../Data/AG_SEC_3A_time.dta', convert_categoricals=False)
sec3b = get_dataframe('../Data/AG_SEC_3B.dta', convert_categoricals=False)
time3b = get_dataframe('../Data/AG_SEC_3B_time.dta', convert_categoricals=False)

to_parquet(modern_plot_labor('2019-20', sec3a, sec3b, time3a, time3b), 'plot_labor.parquet')
