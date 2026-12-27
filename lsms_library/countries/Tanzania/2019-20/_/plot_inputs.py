"""plot_inputs for Tanzania NPS 2019-20 (NPS-SDD, Extended Panel;
parity-loop GAP 2), both seasons (GH #2097).

Item-level inputs at grain (t, i, plot_id, input, crop, u, season, input_obs) from
two modules per season, the long rains' (A) and the short rains' (B)
(input_obs: one row per native AG_SEC_4A / 4B seed record, GH #637):
  AG_SEC_3A, 3B  plot detail: organic fertilizer (ag3a_41..45), inorganic
                 fertilizer type 1 (ag3a_47..51) and type 2 (ag3a_54..58),
                 herbicide (ag3a_60..63), pesticide (ag3a_65a..65c).
  AG_SEC_4A, 4B  seasonal-crop seed: ag4a_08 improved flag, ag4a_10_1/2 total
                 seed qty+unit, ag4a_10c_1/2 purchased seed qty+unit, ag4a_12
                 amount paid; cropid -> the seed's crop (crop index level).
The short rains ask the same questions as ag3b_ / ag4b_.
Emits raw sdd_hhid as ``i``; the country-level concatenator applies id_walk
and the framework joins ``v`` from sample().  STORES REPORTED VALUES ONLY,
but for the payments entered in thousands (_/derivations.yml).
"""
import sys

sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from tanzania_input_payments import modern_plot_inputs


sec3a = get_dataframe('../Data/AG_SEC_3A.dta', convert_categoricals=False)
sec4a = get_dataframe('../Data/AG_SEC_4A.dta', convert_categoricals=False)
sec3b = get_dataframe('../Data/AG_SEC_3B.dta', convert_categoricals=False)
sec4b = get_dataframe('../Data/AG_SEC_4B.dta', convert_categoricals=False)

colmap = dict(hhid='sdd_hhid', plot='plotnum', crop='cropid')

df = modern_plot_inputs('2019-20', (sec3a, sec4a), (sec3b, sec4b), colmap)
assert df.index.is_unique, "plot_inputs 2019-20: (t,i,plot_id,input,crop,u,season,input_obs) not unique"
assert len(df) > 0
to_parquet(df, 'plot_inputs.parquet')
