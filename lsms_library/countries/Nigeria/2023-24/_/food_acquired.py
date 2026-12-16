"""Nigeria W5 household food, both visits of the v02 release (GH #2000).

PP §6B pp. 77–78 and PH §5B pp. 65–66 ask about food prepared in the
household. Q8 pays for Q7, the most recent purchase within 30 days (Q6).
Q4 and Q5 use Q2's seven-day consumption unit and size. Q3 is consumption
from purchases and cannot supply the quantity bought in Q7.
"""
import sys

import pandas as pd

sys.path.append('../../_/')
from lsms_library.local_tools import to_parquet
from nigeria import food_acquired_for_wave
from mapping import stamp_w5_last_purchase_window

# Keep literal paths for the source fingerprints and visit-specific coverage.
planting = food_acquired_for_wave(
    '../Data/Post Planting Wave 5/Household/sect6b_plantingw5.dta', '2023Q3',
    sources={
        'purchased': {'quantity': 's6bq7a', 'unit': 's6bq7b', 'size': 's6bq7c',
                      'kg_factor': 's6bq7_cvn', 'other': 's6bq7b_os'},
        'produced': {'quantity': 's6bq4', 'unit': 's6bq2b', 'size': 's6bq2c',
                     'kg_factor': 's6bq2_cvn', 'other': 's6bq2b_os'},
        'inkind': {'quantity': 's6bq5', 'unit': 's6bq2b', 'size': 's6bq2c',
                   'kg_factor': 's6bq2_cvn', 'other': 's6bq2b_os'},
    },
    expenditure='s6bq8')

harvest = food_acquired_for_wave(
    '../Data/Post Harvest Wave 5/Household/sect5b_harvestw5.dta', '2024Q1',
    sources={
        'purchased': {'quantity': 's5bq7a', 'unit': 's5bq7b', 'size': 's5bq7c',
                      'kg_factor': 's5bq7_cvn', 'other': 's5bq7b_os'},
        'produced': {'quantity': 's5bq4', 'unit': 's5bq2b', 'size': 's5bq2c',
                     'kg_factor': 's5bq2_cvn', 'other': 's5bq2b_os'},
        'inkind': {'quantity': 's5bq5', 'unit': 's5bq2b', 'size': 's5bq2c',
                   'kg_factor': 's5bq2_cvn', 'other': 's5bq2b_os'},
    },
    expenditure='s5bq8')

df = stamp_w5_last_purchase_window(pd.concat([planting, harvest]).sort_index())
to_parquet(df, 'food_acquired.parquet')
