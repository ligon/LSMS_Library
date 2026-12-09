#!/usr/bin/env python
"""Build people_last7days for Ethiopia ESS 2015-16 (Wave 3; GAP 3.1).

Individual 7-day activity at (t, i, pid) from §4 (sect4_hh_w3).  Same
hh_s4* variable scheme as W1/W2 (farm/SOB/wage HOURS hh_s4q04/05/07;
industry hh_s4q11_b; gate hh_s4q09; working_age hh_s4q01=="X").
i = household_id2, pid = individual_id2 (match household_roster for W3).
See ../../2011-12/_/people_last7days.py for the column layout.
"""
import importlib.util
from pathlib import Path

from lsms_library.local_tools import _exec_declared_source_module, get_dataframe, to_parquet

# Read the configured helper named by this Wave's key, not a bare module import.
_COUNTRY_SOURCE = Path(__file__).absolute().parents[2] / '_' / 'ethiopia.py'
_spec = importlib.util.spec_from_file_location('_ethiopia_w3_people_last7days_country', _COUNTRY_SOURCE)
_country = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, _country)
people_last7days_for_wave = _country.people_last7days_for_wave


lab = get_dataframe('../Data/sect4_hh_w3.dta', convert_categoricals=False)

colmap = dict(
    hhid='household_id2', pid='individual_id2',
    dummy_from_hours=True,
    farm_hrs='hh_s4q04', sb_hrs='hh_s4q05', wage_hrs='hh_s4q07',
    industry='hh_s4q11_b',
    employed_gate='hh_s4q09', employed_no=2,
    working_age='hh_s4q01', working_age_marker='X',
)

df = people_last7days_for_wave('2015-16', lab, colmap)

assert len(df) > 0, "people_last7days 2015-16 produced no rows"
to_parquet(df, 'people_last7days.parquet')
