#!/usr/bin/env python
"""Build food_coping for Ethiopia ESS 2015-16 (Wave 3; GH #332, Family B).

Source: sect7_hh_w3.dta (Section 7, "Food Security"), question
hh_s7q02_{a..h} = "In the past 7 days, how many days have you or someone in
your HH had to: [strategy]?" (0-7, the 8-item Coping Strategies Index).

i = household_id2 (matches household_roster / sample for W3).  Long form
index (t, i, Strategy); column Days.  See ethiopia.food_coping_for_wave.
"""
import importlib.util
from pathlib import Path

from lsms_library.local_tools import _exec_declared_source_module, get_dataframe, to_parquet

# Read the configured helper named by this Wave's key, not a bare module import.
_COUNTRY_SOURCE = Path(__file__).absolute().parents[2] / '_' / 'ethiopia.py'
_spec = importlib.util.spec_from_file_location('_ethiopia_w3_food_coping_country', _COUNTRY_SOURCE)
_country = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, _country)
food_coping_for_wave = _country.food_coping_for_wave


df = get_dataframe('../Data/sect7_hh_w3.dta', convert_categoricals=False)

out = food_coping_for_wave('2015-16', df, 'household_id2')

assert out.index.is_unique, "Non-unique (t, i, Strategy) index in food_coping 2015-16"
assert len(out) > 0, "food_coping 2015-16 produced no rows"

to_parquet(out, 'food_coping.parquet')
