#!/usr/bin/env python
"""Nigeria W5 (2023-24) non-food expenditure, both visits (GH #2346).

Section 7 of the post-planting household questionnaire (t = 2023Q3) and section 6
of the post-harvest one (t = 2024Q1).  Same table as the older waves; what
is a row, and what ``Answer`` says: ``Nigeria/_/nigeria_nonfood.py``.

W5 asks a different item list, under new item codes, and has no 6-month block:
see Nigeria/_/CONTENTS.org, "Wave 5 asks another list".
"""
import json
import sys

from lsms_library.local_tools import get_dataframe, to_parquet

sys.path.append('../../_/')
from nigeria_nonfood import nonfood_rows

lbls = json.load(open('../../_/nonfood_items.json'))

files = {'2023Q3': ['../Data/Post Planting Wave 5/Household/sect7a_plantingw5.dta',
                    '../Data/Post Planting Wave 5/Household/sect7b_plantingw5.dta',
                    '../Data/Post Planting Wave 5/Household/sect7c_plantingw5.dta'],
         '2024Q1': ['../Data/Post Harvest Wave 5/Household/sect6a_harvestw5.dta',
                    '../Data/Post Harvest Wave 5/Household/sect6b_harvestw5.dta',
                    '../Data/Post Harvest Wave 5/Household/sect6c_harvestw5.dta']}

# The window of each amount question, as the questionnaire prints it (PP pp.
# 101-102, PH pp. 88-89).  The manuals and the variable labels agree.
RECALL_WINDOWS = {
    '2023Q3': {'s7q2': '7 days', 's7q4': '30 days', 's7q6': '12 months'},
    '2024Q1': {'s6q2': '7 days', 's6q4': '30 days', 's6q6': '12 months'},
}

lists = [(t, get_dataframe(fn)) for t in files for fn in files[t]]

to_parquet(nonfood_rows(lists, RECALL_WINDOWS, lbls), 'nonfood_expenditures.parquet')
