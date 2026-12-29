"""NPS Y5 plot labor (Refresh Panel, GH #2097).

Each season records its own family day slots, worker IDs and task gates.
Only plots with ag3b_00 answered Yes belong to the short-rains population.
"""
from lsms_library.countries.Tanzania._.tanzania_nps_labor import modern_plot_labor
from lsms_library.local_tools import get_dataframe, to_parquet

sec3a = get_dataframe('../Data/ag_sec_3a.dta', convert_categoricals=False)
sec3b = get_dataframe('../Data/ag_sec_3b.dta', convert_categoricals=False)

to_parquet(modern_plot_labor('2020-21', sec3a, sec3b), 'plot_labor.parquet')
