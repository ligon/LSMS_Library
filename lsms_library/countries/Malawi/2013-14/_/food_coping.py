"""Build food_coping (rCSI day counts) for Malawi IHPS 2013-14 (GH #332).

Module H (HH_MOD_H_13.dta) carries the 5 rCSI coping strategies in
hh_h02a..hh_h02e (days 0-7 in the past 7).  Items are explicitly labelled
in this wave (a=LessPreferred, b=LimitPortion, c=ReduceMeals,
d=RestrictAdults, e=BorrowFood).  Household id is the IHPS y2_hhid; the
framework's id_walk (panel_ids) converts it to the canonical i at API
time, exactly as for food_security / shocks in this wave.

See lsms_library/countries/Malawi/_/malawi.py:food_coping_for_wave.
"""
import importlib.util
from pathlib import Path

from lsms_library.local_tools import (_exec_declared_source_module,
                                      get_dataframe, to_parquet)

# Bind the helper already fingerprinted by this configured Wave.
_COUNTRY_SOURCE = Path(__file__).absolute().parents[2] / '_' / 'malawi.py'
_spec = importlib.util.spec_from_file_location('_malawi_2013_food_coping_country', _COUNTRY_SOURCE)
_country = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, _country)
food_coping_for_wave = _country.food_coping_for_wave


WAVE = '2013-14'

df = get_dataframe('../Data/HH_MOD_H_13.dta', convert_categoricals=False)

out = food_coping_for_wave(WAVE, df, idcol='y2_hhid', i_prefix='')

assert out.index.is_unique, f"Non-unique (t,i,Strategy) in food_coping {WAVE}"
assert len(out) > 0, f"food_coping {WAVE} produced no rows"

to_parquet(out, 'food_coping.parquet')
