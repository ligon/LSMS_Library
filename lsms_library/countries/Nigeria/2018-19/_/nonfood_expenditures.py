#!/usr/bin/env python
"""Nigeria W4 (2018-19) non-food expenditure, both visits.

``t`` is the round, never the wave folder: the two visits are not pooled.  What is a
row, and what ``Answer`` says: ``Nigeria/_/nigeria_nonfood.py``.
"""
import json
import sys

from lsms_library.local_tools import get_dataframe, to_parquet

sys.path.append('../../_/')
from nigeria_nonfood import nonfood_rows

lbls = json.load(open('../../_/nonfood_items.json'))

# Each source is read through the ordinary ../Data/ path that get_dataframe
# resolves beside this script, so the country's missing-value decisions
# (missing_codes.yml) are keyed to the source file and reach the read, and Make
# discovery sees the same literals.  Until GH #2161 (maintainer ruling
# 2026-12-22) this wave read countries-root paths, with checked declarations
# (GH #1288), which the decode keyed beside this script rather than to the
# source file, so no decision could reach them.  All four older waves now read
# ../Data/ (2010-11 since the ruling of 2026-12-21).
files = {'2019Q1':['../Data/sect11a_harvestw4.csv',
                   '../Data/sect11b_harvestw4.csv',
                   '../Data/sect11c_harvestw4.csv',
                   '../Data/sect11d_harvestw4.csv'],
         '2018Q3':['../Data/sect8a_plantingw4.csv',
                   '../Data/sect8b_plantingw4.csv',
                   '../Data/sect8c_plantingw4.csv']}

# GH #2326: the recall window of each submodule, keyed by round and by the
# amount question read, as the instrument states it.  Sources, quotes and pages:
# Nigeria/_/CONTENTS.org, "Recall windows, by round and submodule".
# Nothing is annualised.
# 2018Q3, s8q6: the questionnaire (p. 37) says 6 months; page 49 of the interviewer
# manual says "12 months reference period" and "PAST 6 MONTHS".  Ruling, 2026-12-23:
# serve the questionnaire's window.
RECALL_WINDOWS = {
    '2018Q3': {'s8q2': '7 days', 's8q4': '30 days', 's8q6': '6 months'},
    '2019Q1': {'s11aq2': '7 days', 's11bq4': '30 days', 's11cq6': '6 months',
               's11dq8': '12 months'},
}

lists = [(t, get_dataframe(fn)) for t in files for fn in files[t]]

to_parquet(nonfood_rows(lists, RECALL_WINDOWS, lbls), 'nonfood_expenditures.parquet')
