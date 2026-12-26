"""plot_inputs for Tanzania NPS 2020-21 (NPS Y5 Refresh Panel;
parity-loop GAP 2), both seasons (GH #2097).

Same modules and variable names as 2019-20 (identical NPS questionnaire);
only the file names (lowercase) and the household / plot id columns differ
(y5_hhid / plot_id).  See ``tanzania.plot_inputs_for_wave`` for the schema and
``tanzania_input_payments.modern_plot_inputs`` for the seasons and payments.
Emits raw y5_hhid as ``i``; the country-level concatenator applies id_walk
and the framework joins ``v`` from sample().
"""
import sys

sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from tanzania_input_payments import modern_plot_inputs


sec3a = get_dataframe('../Data/ag_sec_3a.dta', convert_categoricals=False)
sec4a = get_dataframe('../Data/ag_sec_4a.dta', convert_categoricals=False)
sec3b = get_dataframe('../Data/ag_sec_3b.dta', convert_categoricals=False)
sec4b = get_dataframe('../Data/ag_sec_4b.dta', convert_categoricals=False)

colmap = dict(hhid='y5_hhid', plot='plot_id', crop='cropid')

df = modern_plot_inputs('2020-21', (sec3a, sec4a), (sec3b, sec4b), colmap)
assert df.index.is_unique, "plot_inputs 2020-21: (t,i,plot_id,input,crop,u,season,input_obs) not unique"
assert len(df) > 0
to_parquet(df, 'plot_inputs.parquet')
