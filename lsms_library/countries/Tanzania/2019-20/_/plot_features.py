"""plot_features for Tanzania NPS 2019-20 (NPS-SDD, Extended Panel; GH #167).

Merges plot area (AG_SEC_02) onto plot detail (AG_SEC_3A) on
(sdd_hhid, plotnum).  Emits raw sdd_hhid as ``i``; the country-level
concatenator applies id_walk and the framework joins ``v`` from
sample().  GPS coordinates in AG_SEC_02 are confidential / redacted and
are not emitted.

GH #2097: one row per plot and season.  The long-rains rows are the merge
above; the short-rains rows take AG_SEC_3B answers and no area (the roster
measured the plot once, on its long-rains row).  See tanzania_nps_plots.py.

GH #2427: the long-rains rows also carry how the plot was used that season
(ag3a_03).  This release does not ask whether an earlier plot is still held.
"""
import importlib.util
from pathlib import Path

from lsms_library.countries.Tanzania._.tanzania_nps_plots import modern_plot_features
from lsms_library.local_tools import _exec_declared_source_module, get_dataframe, to_parquet

# The Wave key already names this country source.
_spec = importlib.util.spec_from_file_location(
    'tanzania', Path(__file__).absolute().parents[2] / '_' / 'tanzania.py')
_tanzania = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, _tanzania)
plot_features_for_wave = _tanzania.plot_features_for_wave


sec02 = get_dataframe('../Data/AG_SEC_02.dta', convert_categoricals=False)
sec3a = get_dataframe('../Data/AG_SEC_3A.dta', convert_categoricals=False)
sec3b = get_dataframe('../Data/AG_SEC_3B.dta', convert_categoricals=False)

colmap = dict(
    hhid       = 'sdd_hhid',
    plot       = 'plotnum',
    area_est   = 'ag2a_04',
    area_gps   = 'ag2a_09',
    use        = 'ag3a_03',
    soil_type  = 'ag3a_10',
    irrigated  = 'ag3a_18',
    erosion    = 'ag3a_15',
    acquire    = 'ag3a_25',
    legal_cert = 'ag3a_28a',
    cert_other = 'ag3a_28d',
)

colmap3b = dict(
    hhid       = 'sdd_hhid',
    plot       = 'plotnum',
    use        = 'ag3b_03',
    soil_type  = 'ag3b_10',
    irrigated  = 'ag3b_18',
    erosion    = 'ag3b_15',
    acquire    = 'ag3b_25',
    legal_cert = 'ag3b_28a',
    cert_other = 'ag3b_28d',
)

# Short rains (GH #2097): a plot the 3B module says was cultivated in the
# short rains (ruling S2-Q9, 2026-12-22: 3B decides; the roster's ag2a_05a
# only names itself in SourceMember).  This 3B has no gate question, so any
# 3B answer is the module's yes.
df, report = modern_plot_features('2019-20', 3885, sec02, sec3a, sec3b, colmap, colmap3b,
                                  ('ag2a_05a', None), plot_features_for_wave,
                                  ('AG_SEC_02.dta', 'AG_SEC_3A.dta', 'AG_SEC_3B.dta'))
assert df.index.is_unique, "plot_features 2019-20: (t,i,plot_id,season) not unique"
assert len(df) > 0
to_parquet(df, 'plot_features.parquet')
