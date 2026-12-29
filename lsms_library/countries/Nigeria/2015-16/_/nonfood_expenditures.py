#!/usr/bin/env python
"""Nigeria W3 (2015-16) non-food expenditure, both visits.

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
files = {'2016Q1':['../Data/sect11a_harvestw3.csv',
                   '../Data/sect11b_harvestw3.csv',
                   '../Data/sect11c_harvestw3.csv',
                   '../Data/sect11d_harvestw3.csv',
                   '../Data/sect11e_harvestw3.csv'],
         '2015Q3':['../Data/sect8a_plantingw3.csv',
                   '../Data/sect8b_plantingw3.csv',
                   '../Data/sect8c_plantingw3.csv']}

# GH #2326: the recall window of each submodule, keyed by round and by the
# amount question read, as the instrument states it.  Sources, quotes and pages:
# Nigeria/_/CONTENTS.org, "Recall windows, by round and submodule".
# Nothing is annualised.
RECALL_WINDOWS = {
    '2015Q3': {'s8q2': '7 days', 's8q4': '30 days', 's8q6': '6 months'},
    '2016Q1': {'s11aq2': '7 days', 's11bq4': '30 days', 's11cq6': '6 months',
               's11dq8': '12 months', 's11eq10': '12 months'},
}

lists = [(t, get_dataframe(fn)) for t in files for fn in files[t]]

to_parquet(nonfood_rows(lists, RECALL_WINDOWS, lbls), 'nonfood_expenditures.parquet')
